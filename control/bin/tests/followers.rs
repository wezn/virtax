mod common;

use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use tokio_stream::StreamExt;
use tonic::transport::Channel;
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::network::network_client::NetworkClient;
use virtax_control_api::proof::Proof;
use virtax_control_api::{PORT, cluster, network};
use virtax_program::testing::{Running, loopback, tcp};

const PATIENCE: Duration = Duration::from_secs(20);
/// How many short-lived callers follow the leader and the events and go.
const CALLERS: usize = 3_000;
/// How many changes the control node agrees between the two measures.
const CHANGES: usize = 20_000;
/// How many proposals each measure of the round trip takes.
const MEASURED: usize = 200;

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

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            keep = directory.join("keep").display()
        ),
    )
    .expect("the configuration is written");
    config
}

async fn led(api: &Channel, proof: &Proof) {
    let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let Ok(nodes) = cluster.nodes(cluster::NodesRequest {}).await
                && nodes.into_inner().leader.is_some()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a leader is elected in time");
}

/// A network made and removed: two changes, each answered once agreed.
async fn made_and_removed(api: &Channel, proof: &Proof) {
    let mut networks = NetworkClient::with_interceptor(api.clone(), proof.clone());
    let made = networks
        .create(network::CreateRequest {
            extern_: None,
            described: None,
            range: None,
        })
        .await
        .expect("the network is made")
        .into_inner();
    networks
        .remove(network::RemoveRequest { network: made.id })
        .await
        .expect("the network is removed");
}

/// The middle of how long one change takes from the API, over [`MEASURED`]
/// changes made one after another.
async fn round_trip(api: &Channel, proof: &Proof) -> Duration {
    let mut took = Vec::with_capacity(MEASURED);
    for _ in 0..MEASURED / 2 {
        let started = Instant::now();
        made_and_removed(api, proof).await;
        took.push(started.elapsed() / 2);
    }
    took.sort();
    took[took.len() / 2]
}

/// How much of one core the control node takes over `over` while nothing is
/// asked of it.
async fn idle_cpu(pid: u32, over: Duration) -> f64 {
    let ticks = || {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).expect("its stat");
        let after = &stat[stat.rfind(')').expect("a stat line") + 2..];
        let fields: Vec<&str> = after.split(' ').collect();
        fields[11].parse::<u64>().expect("user ticks")
            + fields[12].parse::<u64>().expect("system ticks")
    };
    let before = ticks();
    tokio::time::sleep(over).await;
    (ticks() - before) as f64 / 100.0 / over.as_secs_f64()
}

/// A caller that follows the leader and the events of one machine, as a
/// command line does while it waits, and goes once it has its answer.
async fn caller(api: &Channel, proof: &Proof) {
    let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
    let mut leaders = cluster
        .leadership(cluster::LeadershipRequest {})
        .await
        .expect("the leader is followed")
        .into_inner();
    leaders
        .next()
        .await
        .expect("the leader is said")
        .expect("a leader");
    let events = cluster
        .events(cluster::EventsRequest {
            machine: Some(String::from("mch_none")),
            ..Default::default()
        })
        .await
        .expect("the events are followed");
    drop((leaders, events));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_control_node_answers_as_fast_after_many_callers_and_changes_as_at_its_start() {
    tokio::time::timeout(Duration::from_secs(600), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = start(&config);
        let pid = running.id().expect("it runs");
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;

        let first = round_trip(&api, &proof).await;
        let resting = idle_cpu(pid, Duration::from_secs(2)).await;

        let mut calling = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let (api, proof) = (api.clone(), proof.clone());
            calling.spawn(async move {
                for _ in 0..CALLERS / 16 {
                    caller(&api, &proof).await;
                }
            });
        }
        calling.join_all().await;
        let mut changing = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let (api, proof) = (api.clone(), proof.clone());
            changing.spawn(async move {
                for _ in 0..CHANGES / 2 / 16 {
                    made_and_removed(&api, &proof).await;
                }
            });
        }
        changing.join_all().await;

        let later = round_trip(&api, &proof).await;
        let rested = idle_cpu(pid, Duration::from_secs(2)).await;
        eprintln!(
            "round trip {first:?} at the start, {later:?} after {CALLERS} callers and {CHANGES} changes; \
             idle {resting:.2} then {rested:.2} of a core"
        );
        assert!(
            later <= first * 2 + Duration::from_millis(1),
            "a change takes {later:?} after {CALLERS} callers and {CHANGES} changes, against {first:?} at the start"
        );
        assert!(
            rested < resting + 0.1,
            "the control node at rest takes {rested:.2} of a core after the callers have gone, against {resting:.2} before"
        );
        assert!(running.stop().await.success());
    })
    .await
    .expect("the test finishes within ten minutes");
}

fn start(config: &Path) -> Running {
    Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().expect("the path is UTF-8")],
    )
}
