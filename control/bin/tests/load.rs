mod common;

use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use tonic::transport::Channel;
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{
    Change, Learner, ProposeRequest, ReadyDisk, Reported, Transition, UsageRequest, Worker, change,
    learner, reported,
};
use virtax_cluster::{configuration::NodeKey, ports, proof::NodeProof};
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::disk::disk_client::DiskClient;
use virtax_control_api::machine::machine_client::MachineClient;
use virtax_control_api::network::network_client::NetworkClient;
use virtax_control_api::proof::Proof;
use virtax_control_api::{PORT, cluster, disk, machine, network};
use virtax_machine::proto::{
    Device, FromOci, Inside, NetDevice, Phase, Run, Size, Start, device, start,
};
use virtax_program::testing::{Running, loopback, tcp};

type Up = NodesClient<
    tonic::service::interceptor::InterceptedService<Channel, virtax_cluster::proof::Carry>,
>;

fn configure(directory: &Path, address: std::net::Ipv4Addr) -> std::path::PathBuf {
    let config = directory.join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"
            {raise}

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            keep = directory.join("keep").display(),
            raise = match std::env::var("VIRTAX_LOAD_RAISE").is_ok() {
                true => "raise_after = 0",
                false => "",
            },
        ),
    )
    .expect("the configuration is written");
    config
}

async fn report(up: &mut Up, what: reported::Reported) {
    up.propose(ProposeRequest {
        from: "worker-0".to_owned(),
        change: Some(Change {
            change: Some(change::Change::Reported(Reported {
                reported: Some(what),
                ..Default::default()
            })),
        }),
        trace: None,
    })
    .await
    .expect("the control node takes the report");
}

/// One machine's life as the stress stage gives it: a disk made and ready, a
/// machine on it started, stopped and removed, the disk removed; when `stays`,
/// the machine is left running.
async fn life(api: &Channel, proof: &Proof, up: &mut Up, network: &str, stays: bool) {
    let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
    let made = disks
        .create(disk::CreateRequest {
            size: 1 << 30,
            described: None,
        })
        .await
        .expect("a disk")
        .into_inner();
    report(
        up,
        reported::Reported::Ready(ReadyDisk {
            disk: made.id.clone(),
            size: 0,
            says: None,
        }),
    )
    .await;
    let mut machines = MachineClient::with_interceptor(api.clone(), proof.clone());
    let placed = machines
        .create(machine::CreateRequest {
            start: Some(Start {
                from: Some(start::From::Oci(Box::new(FromOci {
                    disk: made.id.clone(),
                    size: Some(Size {
                        cpus: 1,
                        memory: 1 << 29,
                        most: None,
                    }),
                    inside: Some(Inside {
                        run: Some(Run {
                            command: vec!["sleep".to_owned(), "infinity".to_owned()],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                }))),
            }),
            described: None,
            devices: vec![Device {
                kind: Some(device::Kind::Net(NetDevice {
                    scope: None,
                    name: "eth0".to_owned(),
                    network: network.to_owned(),
                    address: None,
                    egress: None,
                    names: Vec::new(),
                })),
            }],
            on: None,
        })
        .await
        .expect("a machine")
        .into_inner();
    if stays {
        report(
            up,
            reported::Reported::Transition(Transition {
                machine: placed.id.clone(),
                to: Phase::Running as i32,
                on: String::new(),
            }),
        )
        .await;
        return;
    }
    for to in [Phase::Running, Phase::Stopped] {
        if to == Phase::Stopped {
            machines
                .stop(machine::StopRequest {
                    machine: placed.id.clone(),
                    ..Default::default()
                })
                .await
                .expect("stopped");
        }
        report(
            up,
            reported::Reported::Transition(Transition {
                machine: placed.id.clone(),
                to: to as i32,
                on: String::new(),
            }),
        )
        .await;
    }
    machines
        .remove(machine::RemoveRequest {
            machine: placed.id.clone(),
        })
        .await
        .expect("removed");
    disks
        .remove(disk::RemoveRequest { disk: made.id })
        .await
        .expect("disk removed");
}

/// How many KiB the files under `path` take.
fn kib(path: &Path) -> u64 {
    std::fs::read_dir(path).map_or(0, |entries| {
        entries
            .flatten()
            .map(
                |entry| match entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                    true => kib(&entry.path()),
                    false => entry.metadata().map_or(0, |meta| meta.len() / 1024),
                },
            )
            .sum()
    })
}

/// How many bytes the process passed to writes, and how many reached the
/// disk, so far.
fn written(pid: u32) -> (u64, u64) {
    let text = std::fs::read_to_string(format!("/proc/{pid}/io")).unwrap_or_default();
    let field = |key: &str| {
        text.lines()
            .find(|line| line.starts_with(key))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
    };
    (field("wchar:"), field("write_bytes:"))
}

fn status(pid: u32) -> (u64, u64) {
    let text = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let kib = |key: &str| {
        text.lines()
            .find(|line| line.starts_with(key))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
    };
    (kib("VmRSS:") / 1024, kib("RssAnon:") / 1024)
}

async fn round_trip(api: &Channel, proof: &Proof) -> Duration {
    let mut networks = NetworkClient::with_interceptor(api.clone(), proof.clone());
    let mut took = Vec::new();
    for _ in 0..20 {
        let started = Instant::now();
        let made = networks
            .create(network::CreateRequest {
                extern_: None,
                described: None,
                range: None,
            })
            .await
            .expect("made")
            .into_inner();
        networks
            .remove(network::RemoveRequest { network: made.id })
            .await
            .expect("removed");
        took.push(started.elapsed() / 2);
    }
    took.sort();
    took[took.len() / 2]
}

/// The pid of the control program: the wrapper's child when one runs it.
fn control_pid(started: u32) -> u32 {
    for _ in 0..100 {
        let children = std::fs::read_to_string(format!("/proc/{started}/task/{started}/children"))
            .unwrap_or_default();
        if let Some(child) = children
            .split_whitespace()
            .next()
            .and_then(|child| child.parse().ok())
        {
            return child;
        }
        if std::env::var("VIRTAX_LOAD_WRAP").is_err() {
            return started;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    started
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a probe: prints control's memory and round trip after each round of stress-like load"]
async fn probe_control_under_load() {
    let rounds: usize = std::env::var("VIRTAX_LOAD_ROUNDS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(10);
    let lives: usize = std::env::var("VIRTAX_LOAD_LIVES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(400);
    let directory = tempfile::tempdir().unwrap();
    let address = loopback();
    let config = configure(directory.path(), address);
    let program = env!("CARGO_BIN_EXE_virtax-control");
    let config_text = config.to_str().unwrap().to_owned();
    let mut running = match std::env::var("VIRTAX_LOAD_WRAP") {
        Ok(wrap) => {
            let mut words: Vec<String> = wrap.split_whitespace().map(String::from).collect();
            let tool = words.remove(0);
            words.extend([
                program.to_owned(),
                "--config".to_owned(),
                config_text.clone(),
            ]);
            let arguments: Vec<&str> = words.iter().map(String::as_str).collect();
            Running::start(&tool, &arguments)
        }
        Err(_) => Running::start(program, &["--config", &config_text]),
    };
    let pid = control_pid(running.id().expect("it runs"));
    let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
    let proof = common::operator(&config).await;
    let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
    tokio::time::timeout(Duration::from_secs(60), async {
        while !cluster
            .nodes(cluster::NodesRequest {})
            .await
            .is_ok_and(|n| n.into_inner().leader.is_some())
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a leader");
    cluster
        .join(cluster::JoinRequest {
            node: Some(Learner {
                kind: Some(learner::Kind::Worker(Worker {
                    name: "worker-0".to_owned(),
                    at: "127.0.0.1".to_owned(),
                })),
            }),
            applies: Some(virtax_cluster::APPLIES),
        })
        .await
        .expect("joined");
    let key: NodeKey = toml::Value::String("node-key".to_owned())
        .try_into()
        .unwrap();
    let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
    let up: Up = NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry());
    {
        let mut up = up.clone();
        tokio::spawn(async move {
            loop {
                let _ = up
                    .usage(UsageRequest {
                        from: "worker-0".to_owned(),
                        usage: Some(virtax_cluster::proto::Usage {
                            cpus: 100_000,
                            memory_total: 1 << 50,
                            memory_in_use: Some(0),
                            ..Default::default()
                        }),
                        build: virtax_cluster::BUILD.to_owned(),
                        applies: Some(virtax_cluster::APPLIES),
                        ..Default::default()
                    })
                    .await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let network = NetworkClient::with_interceptor(api.clone(), proof.clone())
        .create(network::CreateRequest {
            extern_: None,
            described: None,
            range: None,
        })
        .await
        .expect("a network")
        .into_inner()
        .id;
    let base: usize = std::env::var("VIRTAX_LOAD_BASE")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    {
        let mut making = tokio::task::JoinSet::new();
        for _ in 0..6 {
            let (api, proof, up, network) =
                (api.clone(), proof.clone(), up.clone(), network.clone());
            making.spawn(async move {
                let mut up = up;
                for _ in 0..base / 6 {
                    life(&api, &proof, &mut up, &network, true).await;
                }
            });
        }
        making.join_all().await;
    }
    let (rss, anon) = status(pid);
    eprintln!(
        "LOAD round=0 lives=0 rss_mib={rss} anon_mib={anon} round_trip={:?}",
        round_trip(&api, &proof).await
    );
    for round in 1..=rounds {
        let mut working = tokio::task::JoinSet::new();
        for _ in 0..6 {
            let (proof, up, network) = (proof.clone(), up.clone(), network.clone());
            let at = SocketAddr::new(address.into(), PORT);
            working.spawn(async move {
                let mut up = up;
                for _ in 0..lives / 6 {
                    let api = Channel::from_shared(format!("http://{at}"))
                        .unwrap()
                        .connect()
                        .await
                        .expect("a channel");
                    life(&api, &proof, &mut up, &network, false).await;
                }
            });
        }
        working.join_all().await;
        let (rss, anon) = status(pid);
        eprintln!(
            "LOAD round={round} lives={} rss_mib={rss} anon_mib={anon} log_kib={} written_mib={} round_trip={:?}",
            round * lives,
            kib(&directory.path().join("keep").join("control").join("log")),
            written(pid).0 >> 20,
            round_trip(&api, &proof).await
        );
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (rss, anon) = status(pid);
    let rules = ClusterClient::with_interceptor(api.clone(), proof.clone())
        .version(cluster::VersionRequest {})
        .await
        .map_or(0, |version| version.into_inner().rules);
    eprintln!("LOAD rested rss_mib={rss} anon_mib={anon} rules={rules}");
    if std::env::var("VIRTAX_LOAD_WRAP").is_ok() {
        let _ = std::process::Command::new("kill")
            .arg("-TERM")
            .arg(pid.to_string())
            .status();
        while std::path::Path::new(&format!("/proc/{pid}")).exists() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        return;
    }
    assert!(running.stop().await.success());
}
