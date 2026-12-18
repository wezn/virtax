#![cfg(feature = "telemetry")]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use virtax_cluster::proto::{Change, CreateNetwork, change};
use virtax_cluster::{Cluster, Common, Control, Learner, Node, NodeAddress, NodeName, ports};
use virtax_program::TraceContext;

const PATIENCE: Duration = Duration::from_secs(20);

type Points = Vec<(String, Vec<(String, String)>, u64)>;

#[derive(Debug, Clone, Default)]
struct Captured(Arc<Mutex<Points>>);

impl PushMetricExporter for Captured {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let mut points = Vec::new();
        for scope in metrics.scope_metrics() {
            for metric in scope.metrics() {
                if let AggregatedMetrics::U64(MetricData::Gauge(gauge)) = metric.data() {
                    for point in gauge.data_points() {
                        points.push((
                            metric.name().to_owned(),
                            point
                                .attributes()
                                .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                                .collect(),
                            point.value(),
                        ));
                    }
                }
            }
        }
        *self.0.lock().expect("captured points") = points;
        Ok(())
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        Ok(())
    }

    fn temporality(&self) -> Temporality {
        Temporality::Cumulative
    }
}

fn address(d: u8) -> Ipv4Addr {
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    Ipv4Addr::new(127, b, c, d)
}

fn common(controls: &[Ipv4Addr]) -> Common {
    let controls = controls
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

async fn serve(node: Node, common: &Common, address: Ipv4Addr, keep: &Path) -> Up {
    let control = matches!(node, Node::Control(_));
    let name = node.name().as_str().to_owned();
    let cluster = Arc::new(
        Cluster::start(node, common.clone(), &keep.join(name))
            .await
            .expect("the node starts"),
    );
    let stop = CancellationToken::new();
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(IpAddr::V4(address), ports::REPLICA),
        stop.clone(),
    ));
    if control {
        tokio::spawn(virtax_program::serve_tcp(
            Server::builder().add_service(cluster.nodes()),
            SocketAddr::new(IpAddr::V4(address), ports::NODES),
            stop.clone(),
        ));
    }
    Up { cluster, stop }
}

async fn control(common: &Common, n: usize, keep: &Path) -> Up {
    let control: Control = common.controls[n].clone();
    let address = control.at.as_str().parse().expect("an address");
    serve(Node::Control(control), common, address, keep).await
}

fn worker(at: Ipv4Addr) -> Learner {
    Learner::Worker(virtax_cluster::Worker {
        name: NodeName::from("worker-0".to_owned()),
        at: NodeAddress::from(at.to_string()),
    })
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
                live: format!("{id}-live"),
                base: format!("{id}-base"),
            },
        )),
    }
}

async fn propose(
    cluster: &Cluster,
    change: Change,
    trace: Option<TraceContext>,
) -> virtax_cluster::Position {
    tokio::time::timeout(PATIENCE, async {
        loop {
            match cluster
                .proposer()
                .propose_traced(change.clone(), trace.clone())
                .await
            {
                Ok((at, _)) => return at,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("a change is agreed in time")
}

async fn learns(control: &Cluster, learner: &Learner) {
    tokio::time::timeout(PATIENCE, async {
        while control.learns(learner).await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the leader takes the learner in time");
}

#[tokio::test(flavor = "multi_thread")]
async fn raft_metrics_follow_the_log_and_only_the_leader_says_how_far_behind_others_are() {
    let captured = Captured::default();
    let provider = SdkMeterProvider::builder()
        .with_reader(
            PeriodicReader::builder(captured.clone())
                .with_interval(Duration::from_secs(3600))
                .build(),
        )
        .build();
    opentelemetry::global::set_meter_provider(provider.clone());
    let collect = || {
        provider.force_flush().expect("collected");
        captured.0.lock().expect("captured points").clone()
    };
    let value = |points: &Points, name: &str| {
        points
            .iter()
            .find(|(found, _, _)| found == name)
            .map(|(_, _, value)| *value)
    };

    let keep = tempfile::tempdir().expect("a directory");
    let common = common(&[address(20)]);
    let leader = control(&common, 0, keep.path()).await;
    let at = propose(&leader.cluster, network("net-0"), None).await;
    tokio::time::timeout(PATIENCE, leader.cluster.repository().reached(at))
        .await
        .expect("applied in time")
        .expect("the node is not held up");
    let points = tokio::time::timeout(PATIENCE, async {
        loop {
            let points = collect();
            if value(&points, "virtax.raft.applied.index").is_some_and(|index| index >= at.0) {
                return points;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the applied index is told in time");
    assert_eq!(value(&points, "virtax.raft.is_leader"), Some(1));
    assert!(value(&points, "virtax.raft.term").is_some_and(|term| term >= 1));
    assert!(value(&points, "virtax.raft.log.index").is_some_and(|index| index >= at.0));
    assert!(value(&points, "virtax.raft.applied.index").is_some_and(|index| index >= at.0));
    assert_eq!(value(&points, "virtax.raft.replication.lag"), None);

    let learner = serve(
        Node::Learner(worker(address(21))),
        &common,
        address(21),
        keep.path(),
    )
    .await;
    propose(
        &leader.cluster,
        Change {
            change: Some(change::Change::Join(virtax_cluster::proto::JoinNode {
                name: "worker-0".to_owned(),
                at: address(21).to_string(),
                kind: virtax_cluster::proto::NodeKind::Worker as i32,
                applies: Some(virtax_cluster::APPLIES),
            })),
        },
        None,
    )
    .await;
    learns(&leader.cluster, &worker(address(21))).await;
    propose(&leader.cluster, network("net-1"), None).await;
    let lags = tokio::time::timeout(PATIENCE, async {
        loop {
            let lags: Vec<_> = collect()
                .into_iter()
                .filter(|(name, _, _)| name == "virtax.raft.replication.lag")
                .map(|(_, attributes, _)| attributes)
                .collect();
            if !lags.is_empty() {
                return lags;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the leader tells its learner's lag in time");
    assert_eq!(
        lags,
        [vec![("virtax.peer.name".to_owned(), "worker-0".to_owned())]],
        "the leader says how far behind its learner is, and nobody else says anything"
    );

    for id in ["dsk_b", "dsk_a"] {
        propose(&leader.cluster, disk(id), None).await;
    }
    let points = collect();
    let mut disks: Vec<(String, u64)> = points
        .iter()
        .filter(|(name, _, _)| name == "virtax.cluster.disks")
        .flat_map(|(_, attrs, value)| {
            attrs
                .iter()
                .filter(|(key, _)| key == "virtax.disk.state")
                .map(move |(_, state)| (state.clone(), *value))
        })
        .collect();
    disks.sort();
    assert_eq!(
        disks,
        [
            ("failed".to_owned(), 0),
            ("frozen".to_owned(), 0),
            ("making".to_owned(), 2),
            ("ready".to_owned(), 0),
        ],
        "the leader counts the disks the cluster holds, by state"
    );
    assert!(
        points.iter().any(|(name, attrs, value)| {
            name == "virtax.cluster.member.status"
                && *value == 1
                && attrs
                    .iter()
                    .any(|(k, v)| k == "virtax.member.name" && v == "worker-0")
                && attrs
                    .iter()
                    .any(|(k, v)| k == "virtax.member.role" && v == "worker")
        }),
        "the leader reports each joined member's health and role"
    );
    assert!(
        points
            .iter()
            .any(|(name, _, _)| name == "virtax.cluster.machines"),
        "the leader reports cluster-wide machine counts"
    );
    assert!(
        points
            .iter()
            .any(|(name, _, _)| name == "virtax.cluster.disks"),
        "the leader reports cluster-wide disk counts"
    );
    assert_eq!(value(&points, "virtax.cluster.points"), Some(0));
    assert!(
        points
            .iter()
            .any(|(name, _, _)| name == "virtax.cluster.certificates"),
        "the leader reports cluster-wide certificate counts"
    );

    learner.stop.cancel();
    leader.stop.cancel();
}
