use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use virtax_cluster::proto::{Change, CreateNetwork, change};
use virtax_cluster::{Cluster, Common, Control, Node, ports};
use virtax_program::TraceContext;

const PATIENCE: Duration = Duration::from_secs(20);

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

async fn heard(
    heard: &mut virtax_cluster::agreed::Receiver,
    at: virtax_cluster::Position,
) -> virtax_cluster::Agreed {
    tokio::time::timeout(PATIENCE, async {
        loop {
            let agreed = heard.recv().await.expect("agreed changes");
            if agreed.at == at {
                return agreed;
            }
        }
    })
    .await
    .expect("the change arrives in time")
}

fn traced() -> TraceContext {
    TraceContext {
        traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned(),
        tracestate: Some("vendor=1".to_owned()),
    }
}

fn keeps_no_trace(cluster: &Cluster) {
    let state = cluster.repository().agreed().1.encode_to_vec();
    assert!(
        !state
            .windows(b"4bf92f3577b34da6".len())
            .any(|at| at == b"4bf92f3577b34da6"),
        "the trace is never kept in the state"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_s_trace_reaches_a_follower_but_never_the_state() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = common(&[address(22), address(23)]);
    let first = control(&common, 0, keep.path()).await;
    let second = control(&common, 1, keep.path()).await;
    propose(&first.cluster, network("net-0"), None).await;
    let mut followed = match first.cluster.is_leader() {
        true => second.cluster.repository().subscribe(),
        false => first.cluster.repository().subscribe(),
    }
    .expect("a copy");
    let at = propose(&second.cluster, network("net-traced"), Some(traced())).await;
    assert_eq!(heard(&mut followed, at).await.trace, Some(traced()));
    keeps_no_trace(&first.cluster);
    keeps_no_trace(&second.cluster);
    first.stop.cancel();
    second.stop.cancel();
}
