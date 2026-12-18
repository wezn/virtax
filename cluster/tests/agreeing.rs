use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use virtax_cluster::proto::{self, Change, CreateNetwork, change};
use virtax_cluster::state::Networks;
use virtax_machine::proto as model;

#[allow(
    dead_code,
    deprecated,
    reason = "the generated logs of the same_state harness, of which this uses one; it builds a start state whole"
)]
#[path = "same_state/generator.rs"]
mod generator;
use virtax_cluster::{Cluster, Common, Control, Node, Position, ports};

const PATIENCE: Duration = Duration::from_secs(20);

fn addresses(count: u8) -> Vec<Ipv4Addr> {
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    (1..=count).map(|d| Ipv4Addr::new(127, b, c, d)).collect()
}

fn common(addresses: &[Ipv4Addr]) -> Common {
    let controls = addresses
        .iter()
        .enumerate()
        .map(|(n, address)| format!("{{ name = \"ctl-{n}\", at = \"{address}\" }}"))
        .collect::<Vec<_>>()
        .join(", ");
    toml::from_str(&format!(
        "controls = [{controls}]\nkek = \"kek\"\nnode_key = \"node\""
    ))
    .expect("the configuration reads")
}

struct Up {
    cluster: Arc<Cluster>,
    stop: CancellationToken,
}

async fn up(common: &Common, n: usize, keep: &Path) -> Up {
    let control: Control = common.controls[n].clone();
    let address: IpAddr = control
        .at
        .as_str()
        .parse()
        .expect("a control node's address is an IP address");
    let cluster = Arc::new(
        Cluster::start(
            Node::Control(control),
            common.clone(),
            &keep.join(format!("ctl-{n}")),
        )
        .await
        .expect("the node starts"),
    );
    let stop = CancellationToken::new();
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(address, ports::REPLICA),
        stop.clone(),
    ));
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.nodes()),
        SocketAddr::new(address, ports::NODES),
        stop.clone(),
    ));
    listening(SocketAddr::new(address, ports::REPLICA)).await;
    listening(SocketAddr::new(address, ports::NODES)).await;
    Up { cluster, stop }
}

/// Waits until `at` takes a connection: the servers [`up`] spawns bind
/// only when their tasks first run, which a loaded machine can put off
/// past a test's first call.
async fn listening(at: SocketAddr) {
    tokio::time::timeout(PATIENCE, async {
        while tokio::net::TcpStream::connect(at).await.is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the node listens");
}

fn network(id: &str) -> Change {
    Change {
        change: Some(change::Change::CreateNetwork(CreateNetwork {
            extern_: None,
            own: None,
            id: id.to_owned(),
            made: None,
            described: None,
            range: None,
        })),
    }
}

fn disk(id: &str) -> Change {
    Change {
        change: Some(change::Change::CreateDisk(
            virtax_cluster::proto::CreateDisk {
                id: id.to_owned(),
                made: None,
                size: 1 << 30,
                described: None,
                base: format!("{id}-base"),
                live: format!("{id}-live"),
            },
        )),
    }
}

async fn propose(cluster: &Cluster, change: Change) -> Position {
    tokio::time::timeout(PATIENCE, async {
        loop {
            match cluster.proposer().propose(change.clone()).await {
                Ok((at, outcome)) => {
                    assert!(outcome.is_some());
                    return at;
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("a change is agreed in time")
}

/// `dir` removed with all it holds, once a stopped node's own threads have
/// let go of it: a file they still write in the meantime makes a removal
/// find the directory not empty, and it is tried again.
async fn wiped(dir: &std::path::Path) {
    tokio::time::timeout(PATIENCE, async {
        loop {
            match std::fs::remove_dir_all(dir) {
                Ok(()) => return,
                Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(error) => panic!("the copy is wiped: {error}"),
            }
        }
    })
    .await
    .expect("the copy is wiped in time");
}

async fn reached(cluster: &Cluster, at: Position) {
    tokio::time::timeout(PATIENCE, cluster.repository().reached(at))
        .await
        .expect("the change reaches the node in time")
        .expect("the node is not held up");
}

#[tokio::test(flavor = "multi_thread")]
async fn one_control_node_agrees_alone_and_keeps_what_it_agreed() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let keep = tempfile::tempdir().unwrap();
        let common = common(&addresses(1)[..1]);
        let node = up(&common, 0, keep.path()).await;
        let first = propose(&node.cluster, network("net-1")).await;
        let second = propose(&node.cluster, network("net-2")).await;
        assert!(second > first);
        reached(&node.cluster, second).await;
        node.stop.cancel();
        drop(node);
        tokio::time::sleep(Duration::from_millis(500)).await;

        let again = up(&common, 0, keep.path()).await;
        reached(&again.cluster, second).await;
        let third = propose(&again.cluster, network("net-3")).await;
        assert!(third > second);
        again.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

#[tokio::test(flavor = "multi_thread")]
async fn three_control_nodes_agree_and_any_of_them_proposes() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let keep = tempfile::tempdir().unwrap();
        let common = common(
            &addresses(3)[1..]
                .iter()
                .copied()
                .chain([addresses(4)[3]])
                .collect::<Vec<_>>(),
        );
        let mut nodes = Vec::new();
        for n in 0..3 {
            nodes.push(up(&common, n, keep.path()).await);
        }
        let mut last = Position::default();
        for (n, node) in nodes.iter().enumerate() {
            last = propose(&node.cluster, network(&format!("net-{n}"))).await;
        }
        for node in &nodes {
            reached(&node.cluster, last).await;
            assert!(node.cluster.leader().is_some());
        }
        for node in nodes {
            node.stop.cancel();
        }
    })
    .await
    .expect("the test finishes within two minutes");
}

async fn learner(common: &Common, address: std::net::Ipv4Addr, keep: &Path) -> Up {
    let worker = virtax_cluster::Worker {
        name: virtax_cluster::NodeName::from("worker-0".to_owned()),
        at: virtax_cluster::NodeAddress::from(address.to_string()),
    };
    let cluster = Arc::new(
        Cluster::start(
            Node::Learner(virtax_cluster::Learner::Worker(worker)),
            common.clone(),
            &keep.join("worker-0"),
        )
        .await
        .expect("the learner starts"),
    );
    let stop = CancellationToken::new();
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(address.into(), ports::REPLICA),
        stop.clone(),
    ));
    Up { cluster, stop }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_learner_whose_copy_was_lost_learns_everything_again() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let all = addresses(9);
        let common = common(&all[4..5]);
        let control = up(&common, 0, keep.path()).await;
        let at = all[8];
        let worker = learner(&common, at, keep.path()).await;
        propose(&control.cluster, network("net-0")).await;
        control
            .cluster
            .learns(&virtax_cluster::Learner::Worker(virtax_cluster::Worker {
                name: virtax_cluster::NodeName::from("worker-0".to_owned()),
                at: virtax_cluster::NodeAddress::from(at.to_string()),
            }))
            .await
            .expect("the leader takes the learner");
        let first = propose(&control.cluster, network("net-1")).await;
        reached(&worker.cluster, first).await;

        worker.stop.cancel();
        drop(worker);
        tokio::time::sleep(Duration::from_millis(500)).await;
        wiped(&keep.path().join("worker-0")).await;
        let again = learner(&common, at, keep.path()).await;
        let second = propose(&control.cluster, network("net-2")).await;
        reached(&again.cluster, second).await;
        let (_, state) = again.cluster.repository().agreed();
        assert_eq!(state.table::<Networks>().len(), 3);
        again.stop.cancel();
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

#[tokio::test(flavor = "multi_thread")]
async fn from_rules_five_a_learner_is_sent_the_state_row_by_row_into_a_store_of_its_own() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let all = addresses(21);
        let common = common(&all[18..19]);
        let control = up(&common, 0, keep.path()).await;
        let at = all[20];
        let worker = learner(&common, at, keep.path()).await;
        for change in a_row_of_each_kind() {
            propose(&control.cluster, change).await;
        }
        propose(&control.cluster, account("le", 1)).await;
        propose(
            &control.cluster,
            Change {
                change: Some(change::Change::Identify(virtax_cluster::proto::Identify {
                    id: vec![6; 16],
                })),
            },
        )
        .await;
        propose(
            &control.cluster,
            Change {
                change: Some(change::Change::SetLicense(
                    virtax_cluster::proto::SetLicense {
                        text: Some(String::from("virtax-lic1_rows")),
                    },
                )),
            },
        )
        .await;
        propose(
            &control.cluster,
            Change {
                change: Some(change::Change::RaiseRules(
                    virtax_cluster::proto::RaiseRules { to: 5 },
                )),
            },
        )
        .await;
        control
            .cluster
            .learns(&virtax_cluster::Learner::Worker(virtax_cluster::Worker {
                name: virtax_cluster::NodeName::from("worker-0".to_owned()),
                at: virtax_cluster::NodeAddress::from(at.to_string()),
            }))
            .await
            .expect("the leader takes the learner");
        let last = propose(&control.cluster, network("net-0")).await;
        reached(&worker.cluster, last).await;
        worker.stop.cancel();
        drop(worker);
        tokio::time::sleep(Duration::from_millis(500)).await;
        wiped(&keep.path().join("worker-0")).await;
        compact(&common, all[18]).await;

        let again = learner(&common, at, keep.path()).await;
        reached(&again.cluster, last).await;
        let (_, leader) = control.cluster.repository().agreed();
        let (_, learned) = again.cluster.repository().agreed();
        assert_eq!(
            virtax_cluster::rules_of(&learned),
            virtax_cluster::APPLIES.to,
            "founded at the newest rules this build applies"
        );
        assert!(
            *learned == *leader,
            "the learner holds the leader's state whole"
        );
        assert_eq!(
            (learned.id(), learned.license()),
            (Some([6; 16]), Some("virtax-lic1_rows")),
            "the rows sent carry the cluster's id and its license"
        );
        assert!(
            keep.path().join("worker-0").join("state.rows").is_dir(),
            "the rows received are the learner's store"
        );
        assert!(
            !keep
                .path()
                .join("worker-0")
                .join("state.receiving")
                .exists(),
            "nothing is left where they were received"
        );
        again.stop.cancel();
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_learner_is_sent_a_state_whose_places_are_held_as_runs_and_holds_it_whole() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let all = addresses(25);
        let common = common(&all[22..23]);
        let control = up(&common, 0, keep.path()).await;
        let at = all[24];
        propose(
            &control.cluster,
            Change {
                change: Some(change::Change::RaiseRules(
                    virtax_cluster::proto::RaiseRules { to: 5 },
                )),
            },
        )
        .await;
        let mut last = Position(0);
        for change in generator::generated(7, 300, virtax_cluster::APPLIES.to) {
            last = propose(&control.cluster, change).await;
        }
        let (_, leader) = control.cluster.repository().agreed();
        assert!(
            leader.runs().rows().count() > 0,
            "the leader holds the pool's places as runs"
        );
        control
            .cluster
            .learns(&virtax_cluster::Learner::Worker(virtax_cluster::Worker {
                name: virtax_cluster::NodeName::from("worker-0".to_owned()),
                at: virtax_cluster::NodeAddress::from(at.to_string()),
            }))
            .await
            .expect("the leader takes the learner");
        compact(&common, all[22]).await;
        let worker = learner(&common, at, keep.path()).await;
        reached(&worker.cluster, last).await;
        let (_, leader) = control.cluster.repository().agreed();
        let (_, learned) = worker.cluster.repository().agreed();
        assert_eq!(
            virtax_cluster::rules_of(&learned),
            virtax_cluster::APPLIES.to,
            "founded at the newest rules this build applies"
        );
        assert!(
            *learned == *leader,
            "the learner holds the leader's state whole, its places included"
        );
        worker.stop.cancel();
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

async fn compact(common: &Common, address: Ipv4Addr) {
    let proof = virtax_cluster::proof::NodeProof::new(common.node_key.as_ref());
    let channel = virtax_program::tcp_channel(&address.to_string(), ports::NODES)
        .expect("a channel to the control node");
    let mut nodes =
        virtax_cluster::proto::nodes_client::NodesClient::with_interceptor(channel, proof.carry());
    let compacted = nodes
        .compact(virtax_cluster::proto::CompactRequest {})
        .await
        .expect("the control node compacts its log")
        .into_inner();
    assert!(compacted.purged > 0, "the log is purged up to a snapshot");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_learner_on_an_empty_copy_is_told_of_the_state_a_snapshot_gives_it_with_nothing_agreed_after()
 {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let all = addresses(12);
        let common = common(&all[9..10]);
        let control = up(&common, 0, keep.path()).await;
        let at = all[11];
        let worker = learner(&common, at, keep.path()).await;
        propose(&control.cluster, network("net-0")).await;
        control
            .cluster
            .learns(&virtax_cluster::Learner::Worker(virtax_cluster::Worker {
                name: virtax_cluster::NodeName::from("worker-0".to_owned()),
                at: virtax_cluster::NodeAddress::from(at.to_string()),
            }))
            .await
            .expect("the leader takes the learner");
        let last = propose(&control.cluster, network("net-1")).await;
        reached(&worker.cluster, last).await;
        worker.stop.cancel();
        drop(worker);
        tokio::time::sleep(Duration::from_millis(500)).await;
        wiped(&keep.path().join("worker-0")).await;
        compact(&common, all[9]).await;

        let again = learner(&common, at, keep.path()).await;
        let mut moves = again
            .cluster
            .repository()
            .moves()
            .expect("a learner keeps a copy");
        let told = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let moved = moves.moved().await.expect("the learner goes on");
                if moved >= last {
                    return moved;
                }
            }
        })
        .await
        .expect(
            "the learner is told of the state the snapshot gave it, with nothing agreed after it",
        );
        assert!(told >= last);
        let (_, state) = again.cluster.repository().agreed();
        assert_eq!(state.table::<Networks>().len(), 2);
        again.stop.cancel();
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_learner_hears_each_change_with_the_trace_it_was_proposed_with() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let all = addresses(14);
        let common = common(&all[12..13]);
        let control = up(&common, 0, keep.path()).await;
        let at = all[13];
        let worker = learner(&common, at, keep.path()).await;
        propose(&control.cluster, network("net-0")).await;
        control
            .cluster
            .learns(&virtax_cluster::Learner::Worker(virtax_cluster::Worker {
                name: virtax_cluster::NodeName::from("worker-0".to_owned()),
                at: virtax_cluster::NodeAddress::from(at.to_string()),
            }))
            .await
            .expect("the leader takes the learner");
        let first = propose(&control.cluster, network("net-1")).await;
        reached(&worker.cluster, first).await;
        let mut heard = worker.cluster.repository().subscribe().expect("a copy");
        let trace = virtax_program::TraceContext {
            traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned(),
            tracestate: None,
        };
        let (traced, _) = control
            .cluster
            .proposer()
            .propose_traced(network("net-traced"), Some(trace.clone()))
            .await
            .expect("agreed");
        let agreed = loop {
            let agreed = heard.recv().await.expect("agreed changes");
            if agreed.at == traced {
                break agreed;
            }
        };
        assert_eq!(agreed.trace, Some(trace));
        let state = worker.cluster.repository().agreed().1.encode();
        assert!(
            !state
                .windows(b"4bf92f3577b34da6".len())
                .any(|at| at == b"4bf92f3577b34da6"),
            "the trace is never kept in the learner's state"
        );
        worker.stop.cancel();
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

fn from_image(disk: &str) -> Change {
    Change {
        change: Some(change::Change::DiskFromImage(
            virtax_cluster::proto::DiskFromImage {
                id: disk.to_owned(),
                image: String::from("alpine:3.20"),
                live: format!("{disk}-live"),
                ..Default::default()
            },
        )),
    }
}

/// A worker's stamped report that `disk`'s image resolved to a digest: an
/// image, a making with its digest, and the worker's stamp.
fn resolved(disk: &str) -> Change {
    Change {
        change: Some(change::Change::Reported(virtax_cluster::proto::Reported {
            reported: Some(virtax_cluster::proto::reported::Reported::Resolved(
                virtax_cluster::proto::reported::Resolved {
                    disk: disk.to_owned(),
                    digest: format!("sha256:{}", "ab".repeat(32)),
                },
            )),
            by: String::from("worker-9"),
            incarnation: 1,
            sequence: 1,
            made_of: None,
        })),
    }
}

/// A node of `name` joins: a worker, or an ingress node for a name that
/// starts with "ingress".
fn joined(name: &str) -> Change {
    let kind = match name.starts_with("ingress") {
        true => virtax_cluster::proto::NodeKind::Ingress,
        false => virtax_cluster::proto::NodeKind::Worker,
    };
    Change {
        change: Some(change::Change::Join(virtax_cluster::proto::JoinNode {
            name: name.to_owned(),
            at: String::from("10.0.0.9"),
            kind: kind as i32,
            applies: Some(virtax_cluster::APPLIES),
        })),
    }
}

fn account(issuer: &str, credential: u8) -> Change {
    Change {
        change: Some(change::Change::AcmeAccount(
            virtax_cluster::proto::AcmeAccount {
                issuer: issuer.to_owned(),
                directory: format!("https://{issuer}.example/dir"),
                credentials: vec![credential],
            },
        )),
    }
}

fn granted(at: u64) -> Change {
    Change {
        change: Some(change::Change::Reported(virtax_cluster::proto::Reported {
            reported: Some(virtax_cluster::proto::reported::Reported::Granted(
                virtax_cluster::proto::reported::Granted {
                    runs: Vec::new(),
                    granted: Some(virtax_cluster::proto::Segment {
                        on: String::from("storage-1"),
                        at,
                        r#use: None,
                    }),
                    to: Some(virtax_cluster::proto::StoredLayerName {
                        name: Some(virtax_cluster::proto::stored_layer_name::Name::Disk(
                            String::from("d0-live"),
                        )),
                    }),
                    by: String::from("worker-0"),
                    also: Vec::new(),
                },
            )),
            ..Default::default()
        })),
    }
}

/// The changes that give a row to each of the sessions, sign-ins, pairings,
/// HTTP challenges and own names.
fn access_and_names() -> Vec<Change> {
    use virtax_cluster::proto as p;
    let at = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
    let http = || {
        Some(p::IssuerChosen {
            name: "le".to_owned(),
            proof: p::Proof::Http01 as i32,
        })
    };
    let person = || {
        Some(p::Person {
            id: "ada".to_owned(),
            ..Default::default()
        })
    };
    [
        change::Change::StartSession(p::StartSession {
            person: person(),
            hash: vec![1],
            until: None,
        }),
        change::Change::BeginSignIn(p::BeginSignIn {
            attempt: Some(p::SignInAttempt {
                id: "a-1".to_owned(),
                nonce: "n".to_owned(),
                until: at(4_000_000_000),
            }),
            made: at(1),
        }),
        change::Change::Pair(p::Pair {
            pairing: Some(p::WaitingPairing {
                id: "p-1".to_owned(),
                code: "AB12".to_owned(),
                until: at(4_000_000_000),
                ..Default::default()
            }),
            made: at(1),
        }),
        change::Change::CreateZone(p::CreateZone {
            id: "z-1".to_owned(),
            domain: "example.com".to_owned(),
            ..Default::default()
        }),
        change::Change::IssueCertificate(p::IssueCertificate {
            id: "c-1".to_owned(),
            hostnames: vec!["app.example.com".to_owned()],
            issuer: http(),
            ..Default::default()
        }),
        change::Change::Prove(p::Prove {
            certificate: "c-1".to_owned(),
            dns: Vec::new(),
            http: vec![p::Http01 {
                token: "t".to_owned(),
                answer: "t.print".to_owned(),
                hostname: "app.example.com".to_owned(),
                certificate: String::new(),
            }],
        }),
        change::Change::SetOwnNames(p::SetOwnNames {
            names: vec![p::set_own_names::Named {
                name: Some(p::OwnName {
                    hostname: "api.example.com".to_owned(),
                    certificate: "c-api".to_owned(),
                    ..Default::default()
                }),
                issuer: http(),
            }],
            made: None,
        }),
    ]
    .into_iter()
    .map(|change| Change {
        change: Some(change),
    })
    .collect()
}

/// A range held by an ingress node that answers DNS, and a port and a
/// gateway taken from it.
fn public() -> Vec<Change> {
    use virtax_cluster::proto::{
        Allocation, CreateGateway, Dns, HoldAddresses, Protocol, RangeConfig, RangeHeld, RangeUse,
        gateway::HostKey,
    };
    let range = RangeConfig {
        name: "edge".to_owned(),
        r#use: RangeUse::Ports.into(),
        blocks: vec!["203.0.113.0/30".to_owned()],
        only: Vec::new(),
    };
    let ask = |seed| Allocation {
        range: Some(range.clone()),
        protocol: Protocol::Tcp.into(),
        address: None,
        port: None,
        seed,
    };
    [
        change::Change::HoldAddresses(HoldAddresses {
            node: "ingress-0".to_owned(),
            held: vec![RangeHeld {
                range: "edge".to_owned(),
                address: "203.0.113.1".to_owned(),
                r#use: RangeUse::Ports.into(),
                blocks: range.blocks.clone(),
                only: Vec::new(),
            }],
            dns: Some(Dns {
                name: "ns.example.com".to_owned(),
                address: "203.0.113.1".to_owned(),
            }),
        }),
        change::Change::AllocatePort(virtax_cluster::proto::AllocatePort {
            id: "prt_1".to_owned(),
            ask: Some(ask(1)),
            ..Default::default()
        }),
        change::Change::CreateGateway(CreateGateway {
            id: "gtw_1".to_owned(),
            ask: Some(ask(2)),
            host_key: Some(HostKey {
                key: "ssh-ed25519 host".to_owned(),
                fingerprint: "SHA256:host".to_owned(),
            }),
            sealed_host_key: vec![1, 2, 3],
            ..Default::default()
        }),
    ]
    .into_iter()
    .map(|change| Change {
        change: Some(change),
    })
    .collect()
}

/// A row of each kind held as a table beside the accounts: the rules raised
/// first, so that a host may go nowhere.
fn a_row_of_each_kind() -> Vec<Change> {
    use virtax_cluster::proto as cluster;
    use virtax_machine::proto as model;
    [
        change::Change::RaiseRules(cluster::RaiseRules { to: 4 }),
        change::Change::CreateZone(cluster::CreateZone {
            id: String::from("zon-1"),
            domain: String::from("example.test"),
            ..Default::default()
        }),
        change::Change::CreateHost(cluster::CreateHost {
            id: String::from("hst-1"),
            hostname: String::from("www.example.test"),
            mode: cluster::Mode::Pass as i32,
            ..Default::default()
        }),
        change::Change::IssueCertificate(cluster::IssueCertificate {
            id: String::from("crt-1"),
            hostnames: vec![String::from("api.example.test")],
            issuer: Some(cluster::IssuerChosen {
                name: String::from("le"),
                proof: cluster::Proof::Http01 as i32,
            }),
            ..Default::default()
        }),
        change::Change::CreateStore(cluster::CreateStore {
            id: String::from("sto-1"),
            sealed: std::collections::HashMap::from([(String::from("token"), vec![1])]),
            ..Default::default()
        }),
        change::Change::CreateKey(cluster::CreateKey {
            id: String::from("key-1"),
            of: String::from("ann"),
            hash: vec![1],
            ..Default::default()
        }),
        change::Change::CreateCredential(cluster::CreateCredential {
            credential: Some(model::RegistryCredential {
                id: String::from("rgc-1"),
                registry: String::from("ghcr.io"),
                username: String::from("someone"),
                ..Default::default()
            }),
            sealed: vec![2],
        }),
    ]
    .into_iter()
    .map(|change| Change {
        change: Some(change),
    })
    .collect()
}

/// A machine on `worker-9` (joined before, and never running) captured at
/// point `pnt-1`, which it reports taken: the changes that make a point and
/// what was taken of it.
fn captured_and_taken() -> Vec<Change> {
    use virtax_cluster::proto;
    use virtax_cluster::proto::reported::Reported;
    use virtax_machine::proto as model;
    let reported = |reported: Reported| {
        change::Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        })
    };
    [
        change::Change::CreateNetwork(CreateNetwork {
            extern_: None,
            own: None,
            id: String::from("net-1"),
            made: None,
            described: None,
            range: None,
        }),
        change::Change::CreateDisk(proto::CreateDisk {
            id: String::from("dsk-1"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from("dsk-1-live"),
            base: String::from("dsk-1-base"),
        }),
        reported(Reported::Ready(proto::ReadyDisk {
            disk: String::from("dsk-1"),
            size: 0,
            says: None,
        })),
        change::Change::CreateMachine(proto::CreateMachine {
            id: String::from("mch-1"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk: String::from("dsk-1"),
                    size: Some(model::Size {
                        cpus: 2,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("net-1"),
                    address: String::from("10.1.0.2"),
                    egress: None,
                    names: Vec::new(),
                    pick_from: String::new(),
                    kept: Vec::new(),
                })),
            }],
            on: String::from("worker-9"),
        }),
        reported(Reported::Transition(proto::Transition {
            machine: String::from("mch-1"),
            to: model::Phase::Running as i32,
            on: String::new(),
        })),
        change::Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("mch-1"),
            point: String::from("pnt-1"),
            made: None,
            described: None,
            disks: vec![proto::CapturedDisk {
                name: String::from(virtax_cluster::apply::BOOT_BLOCK),
                disk: String::from("dsk-2"),
                live: String::from("dsk-2-live"),
            }],
        }),
        reported(Reported::Taken(proto::TakenHere {
            point: String::from("pnt-1"),
            of: Some(proto::Taken::default()),
            machine: String::new(),
        })),
    ]
    .into_iter()
    .map(|change| Change {
        change: Some(change),
    })
    .collect()
}

/// The changes that give the machines a row: a disk, ready, and a machine
/// made from it.
fn a_machine() -> Vec<Change> {
    use virtax_cluster::proto as p;
    use virtax_machine::proto as model;
    [
        change::Change::CreateDisk(p::CreateDisk {
            id: "dsk_1".to_owned(),
            size: 1 << 30,
            live: "dsk_1-live".to_owned(),
            base: "dsk_1-base".to_owned(),
            ..Default::default()
        }),
        change::Change::Reported(p::Reported {
            reported: Some(p::reported::Reported::Ready(p::ReadyDisk {
                disk: "dsk_1".to_owned(),
                size: 0,
                says: None,
            })),
            ..Default::default()
        }),
        change::Change::CreateMachine(p::CreateMachine {
            id: "mch_1".to_owned(),
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk: "dsk_1".to_owned(),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 28,
                        most: None,
                    }),
                })),
            }),
            ..Default::default()
        }),
    ]
    .into_iter()
    .map(|change| Change {
        change: Some(change),
    })
    .collect()
}

/// A machine on worker-9 with its disk, and the worker's report of the
/// machine's memory regions, stamped after its report of an image.
fn a_machine_with_its_regions() -> Vec<Change> {
    use virtax_cluster::proto as cluster;
    use virtax_machine::proto as model;
    let report = |sequence: u64, reported: cluster::reported::Reported| {
        change::Change::Reported(cluster::Reported {
            reported: Some(reported),
            by: String::from("worker-9"),
            incarnation: 1,
            sequence,
            made_of: None,
        })
    };
    [
        change::Change::CreateDisk(cluster::CreateDisk {
            id: String::from("dsk-r"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from("dsk-r-live"),
            base: String::from("dsk-r-base"),
        }),
        report(
            2,
            cluster::reported::Reported::Ready(cluster::ReadyDisk {
                disk: String::from("dsk-r"),
                size: 0,
                says: None,
            }),
        ),
        change::Change::CreateMachine(cluster::CreateMachine {
            id: String::from("mch-r"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk: String::from("dsk-r"),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from("worker-9"),
        }),
        report(
            3,
            cluster::reported::Reported::Regions(cluster::Regions {
                machine: String::from("mch-r"),
                are: vec![cluster::MemoryRegion {
                    at: 0,
                    size: 1 << 30,
                    layers: vec![String::from("mem-r")],
                }],
                ..Default::default()
            }),
        ),
    ]
    .into_iter()
    .map(|change| Change {
        change: Some(change),
    })
    .collect()
}

/// Whether every item of `some` is in `all`, in the order of `all`.
fn in_order(some: &[u64], all: &[u64]) -> bool {
    let mut all = all.iter();
    some.iter().all(|item| all.any(|other| other == item))
}

/// Kinds written only from the fifth rules, at the raise and after: this
/// test's cluster stays at the fourth, whose order of rows it holds the
/// learner to, so each is looked for in the leader's state raised to the
/// fifth rules instead.
const FROM_THE_FIFTH_RULES: &[&str] = &[
    "people",
    "members_taken",
    "counted",
    "networks_taken",
    "ports_taken",
    "gateways_taken",
    "machines_taken",
    "hosts_taken",
    "zones_taken",
    "certificates_taken",
    "stores_taken",
    "keys_taken",
    "credentials_taken",
    "points_taken",
    "disks_taken",
];

#[tokio::test(flavor = "multi_thread")]
async fn a_learner_given_the_leader_s_state_by_a_snapshot_holds_every_row_of_every_held_kind() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let all = addresses(17);
        let common = common(&all[14..15]);
        let control = up(&common, 0, keep.path()).await;
        let at = all[16];
        let worker = learner(&common, at, keep.path()).await;
        for change in generator::generated_holding_every_kind(7, 300, virtax_cluster::APPLIES.to) {
            propose(&control.cluster, change).await;
        }
        let (_, made) = control.cluster.repository().agreed();
        let waiting = made
            .table::<virtax_cluster::state::Machines>()
            .in_order()
            .filter(|machine| machine.wanted() == model::Phase::Stopped)
            .find_map(|machine| {
                let disks: Vec<&str> = machine
                    .shape
                    .iter()
                    .flat_map(|shape| &shape.devices)
                    .filter_map(|device| match device.kind.as_ref()? {
                        model::device::Kind::Block(block) => Some(block.disk.as_str()),
                        model::device::Kind::Net(_) => None,
                    })
                    .collect();
                let holder = made
                    .table::<virtax_cluster::state::Volumes>()
                    .in_order()
                    .filter(|volume| disks.contains(&volume.name.as_str()))
                    .find_map(|volume| volume.held.clone())?;
                let other = ["w1", "w2", "w3"].into_iter().find(|worker| *worker != holder)?;
                Some((machine.id.clone(), String::from(other)))
            })
            .expect("a stopped machine whose disk a worker holds");
        propose(
            &control.cluster,
            Change {
                change: Some(change::Change::StartMachine(proto::StartMachine {
                    machine: waiting.0,
                    on: waiting.1,
                })),
            },
        )
        .await;
        propose(&control.cluster, account("le", 1)).await;
        propose(&control.cluster, account("zs", 2)).await;
        for change in a_row_of_each_kind() {
            propose(&control.cluster, change).await;
        }
        propose(
            &control.cluster,
            Change {
                change: Some(change::Change::Built(proto::Built {
                    node: String::from("ctl-9"),
                    build: String::from("b"),
                    applies: Some(proto::Applies { from: 1, to: 4 }),
                    size: None,
                })),
            },
        )
        .await;
        propose(&control.cluster, granted(64 << 20)).await;
        propose(&control.cluster, granted(0)).await;
        for change in access_and_names() {
            propose(&control.cluster, change).await;
        }
        for name in ["worker-9", "ingress-9"] {
            let mut join = joined(name);
            if let Some(change::Change::Join(join)) = &mut join.change {
                join.applies = Some(virtax_cluster::APPLIES);
            }
            propose(&control.cluster, join).await;
        }
        for change in public() {
            propose(&control.cluster, change).await;
        }
        for change in captured_and_taken() {
            propose(&control.cluster, change).await;
        }
        propose(&control.cluster, disk("dsk-0")).await;
        for made in a_machine() {
            propose(&control.cluster, made).await;
        }
        for disk in ["dsk-a", "dsk-b"] {
            propose(&control.cluster, from_image(disk)).await;
        }
        propose(&control.cluster, resolved("dsk-a")).await;
        propose(&control.cluster, disk("dsk_b")).await;
        propose(&control.cluster, disk("dsk_a")).await;
        for change in a_machine_with_its_regions() {
            propose(&control.cluster, change).await;
        }
        control
            .cluster
            .learns(&virtax_cluster::Learner::Worker(virtax_cluster::Worker {
                name: virtax_cluster::NodeName::from("worker-0".to_owned()),
                at: virtax_cluster::NodeAddress::from(at.to_string()),
            }))
            .await
            .expect("the leader takes the learner");
        let last = propose(&control.cluster, network("net-0")).await;
        reached(&worker.cluster, last).await;
        worker.stop.cancel();
        drop(worker);
        tokio::time::sleep(Duration::from_millis(500)).await;
        wiped(&keep.path().join("worker-0")).await;
        compact(&common, all[14]).await;

        let again = learner(&common, at, keep.path()).await;
        reached(&again.cluster, last).await;
        let (_, leader) = control.cluster.repository().agreed();
        let (_, learned) = again.cluster.repository().agreed();
        let written = leader.encode();
        let mut raised = (*leader).clone();
        virtax_cluster::rules::fifth::raised(&mut raised);
        let written_raised = raised.encode();
        for held in virtax_cluster::proto::HELD_FIELDS {
            let number = virtax_cluster::proto::STATE_FIELDS
                .iter()
                .find(|(name, _)| name == held)
                .map(|(_, number)| *number)
                .expect("a field of the state");
            let mut left = match FROM_THE_FIFTH_RULES.contains(held) {
                true => written_raised.as_slice(),
                false => written.as_slice(),
            };
            let mut rows = 0;
            while !left.is_empty() {
                let (field, wire) =
                    prost::encoding::decode_key(&mut left).expect("the state's bytes");
                rows += usize::from(field == number);
                prost::encoding::skip_field(wire, field, &mut left, Default::default())
                    .expect("the state's bytes");
            }
            assert!(
                rows > 0,
                "every kind held as a table has rows in the leader's state (raised, for a kind of the fifth rules), {held} too: make one above"
            );
        }
        let issuers = |state: &virtax_cluster::state::State| -> Vec<String> {
            state
                .table::<virtax_cluster::state::Accounts>()
                .in_order()
                .map(|account| account.issuer.clone())
                .collect()
        };
        assert!(
            issuers(&leader).ends_with(&[String::from("le"), String::from("zs")]),
            "{:?}",
            issuers(&leader)
        );
        assert_eq!(
            learned.table::<virtax_cluster::state::Volumes>(),
            leader.table::<virtax_cluster::state::Volumes>(),
            "the snapshot carried every volume"
        );
        assert_eq!(
            learned.table::<virtax_cluster::state::Layers>(),
            leader.table::<virtax_cluster::state::Layers>(),
            "the snapshot carried every stored layer"
        );
        assert_eq!(
            issuers(&learned),
            issuers(&leader),
            "the snapshot carried every account"
        );
        assert_eq!(leader.id(), Some([6; 16]), "the log gave the cluster its id");
        assert_eq!(leader.license(), Some("virtax-lic1_generated"));
        assert_eq!(
            (learned.id(), learned.license()),
            (leader.id(), leader.license()),
            "the snapshot carried the cluster's id and its license"
        );
        let places = |state: &virtax_cluster::state::State| -> Vec<virtax_cluster::proto::Segment> {
            state.segments().iter().cloned().collect()
        };
        let had = |state: &virtax_cluster::state::State| {
            let mut places: Vec<_> = places(state)
                .into_iter()
                .filter(|place| {
                    !matches!(
                        place.r#use,
                        Some(virtax_cluster::proto::segment::Use::Free(_)) | None
                    )
                })
                .collect();
            places.sort_by(|one, other| (&one.on, one.at).cmp(&(&other.on, other.at)));
            places
        };
        assert_eq!(
            had(&learned),
            had(&leader),
            "the snapshot carried every place someone has: from rules 5 the places are kept as runs, in the order of their keys, and a free one is in no run"
        );
        let granted: Vec<u64> = places(&leader)
            .iter()
            .filter(|place| {
                matches!(
                    &place.r#use,
                    Some(virtax_cluster::proto::segment::Use::Held(held)) if held.by == "worker-0"
                )
            })
            .map(|place| place.at)
            .collect();
        assert!(
            !granted.is_empty() && in_order(&granted, &[64 << 20, 0]),
            "the places granted here are there in the order they were granted: {granted:?}"
        );
        let members = |state: &virtax_cluster::state::State| -> Vec<virtax_cluster::proto::Member> {
            state
                .table::<virtax_cluster::state::Members>()
                .in_order()
                .cloned()
                .collect()
        };
        let names: Vec<String> = members(&leader)
            .iter()
            .filter_map(virtax_cluster::state::member_name)
            .map(String::from)
            .collect();
        assert!(
            names.contains(&String::from("worker-9")) && names.contains(&String::from("ingress-9")),
            "{names:?}"
        );
        assert_eq!(
            members(&learned),
            members(&leader),
            "the snapshot carried every member, in the order of their keys"
        );
        let points = |state: &virtax_cluster::state::State| {
            (
                state.table::<virtax_cluster::state::Points>().len(),
                state.table::<virtax_cluster::state::Taken>().len(),
            )
        };
        let ids = |state: &virtax_cluster::state::State| -> (Vec<String>, Vec<String>) {
            (
                state
                    .table::<virtax_cluster::state::Points>()
                    .in_order()
                    .map(|point| point.id.clone())
                    .collect(),
                state
                    .table::<virtax_cluster::state::Taken>()
                    .in_order()
                    .map(|taken| taken.point.clone())
                    .collect(),
            )
        };
        assert_eq!(ids(&learned), ids(&leader), "in blob order");
        let (made, taken) = ids(&leader);
        assert!(
            made.contains(&String::from("pnt-1")) && taken.contains(&String::from("pnt-1")),
            "the point captured here and what was taken of it are there: {made:?} {taken:?}"
        );
        assert_eq!(
            points(&learned),
            points(&leader),
            "the snapshot carried the point and what was taken of it"
        );
        let disks = |state: &virtax_cluster::state::State| -> Vec<String> {
            state
                .table::<virtax_cluster::state::Disks>()
                .in_order()
                .map(|disk| disk.id.clone())
                .collect()
        };
        let made = disks(&leader);
        assert!(
            ["dsk-a", "dsk-b", "dsk_b", "dsk_a", "dsk-r"]
                .iter()
                .all(|disk| made.contains(&String::from(*disk))),
            "the disks made here are there: {made:?}"
        );
        assert_eq!(
            disks(&learned),
            disks(&leader),
            "the snapshot carried every disk, in the order of their keys"
        );
        assert!(
            *learned == *leader,
            "the learner holds the leader's state whole"
        );
        again.stop.cancel();
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_control_node_answers_its_volumes_in_the_order_the_state_lists_them() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let all = addresses(18);
        let common = common(&all[17..18]);
        let control = up(&common, 0, keep.path()).await;
        propose(&control.cluster, disk("dsk-b")).await;
        propose(&control.cluster, disk("dsk-a")).await;
        let proof = virtax_cluster::proof::NodeProof::new(common.node_key.as_ref());
        let channel = virtax_program::tcp_channel(&all[17].to_string(), ports::NODES)
            .expect("a channel to the control node");
        let mut nodes = virtax_cluster::proto::nodes_client::NodesClient::with_interceptor(
            channel,
            proof.carry(),
        );
        let names = |answer: virtax_cluster::proto::VolumesAnswer| -> Vec<String> {
            answer
                .volumes
                .into_iter()
                .map(|volume| volume.name)
                .collect()
        };
        let every = nodes
            .volumes(virtax_cluster::proto::VolumesRequest { of: None })
            .await
            .expect("the volumes")
            .into_inner();
        assert_eq!(
            names(every),
            ["dsk-a", "dsk-b"],
            "as the state lists them: from rules 5, every kind in the order of its keys"
        );
        let one = nodes
            .volumes(virtax_cluster::proto::VolumesRequest {
                of: Some(virtax_cluster::proto::volumes_request::Of::Disk(
                    String::from("dsk-a"),
                )),
            })
            .await
            .expect("one volume")
            .into_inner();
        assert_eq!(names(one), ["dsk-a"]);
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}
