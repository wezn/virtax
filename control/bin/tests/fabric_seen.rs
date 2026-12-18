//! What the cluster's hosts say of a connected network, asked of control
//! nodes that do not lead: they ask the leader, keep its last answer for
//! when it cannot be asked, and a new leader counts only the workers it has
//! heard itself.

use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tonic::Code;
use tonic::transport::Channel;
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{
    Learner, NetworkSeen, SeenRequest, Usage, UsageRequest, Worker, learner,
};
use virtax_cluster::{configuration::NodeKey, ports, proof::NodeProof};
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::network::network_client::NetworkClient;
use virtax_control_api::proof::Proof;
use virtax_control_api::{PORT, cluster, network};
use virtax_machine::proto as model;
use virtax_program::testing::{Running, loopback, tcp};

mod common;

const PATIENCE: Duration = Duration::from_secs(30);

type Up = NodesClient<
    tonic::service::interceptor::InterceptedService<Channel, virtax_cluster::proof::Carry>,
>;

struct Node {
    name: String,
    at: Ipv4Addr,
    running: Option<Running>,
    api: Channel,
    up: Up,
}

fn configure(directory: &Path, own: usize, nodes: &[(String, Ipv4Addr)]) -> PathBuf {
    let (name, at) = &nodes[own];
    let controls = nodes
        .iter()
        .map(|(name, at)| format!("{{ name = \"{name}\", at = \"{at}\" }}"))
        .collect::<Vec<_>>()
        .join(", ");
    let config = directory.join(format!("{name}.toml"));
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{controls}]
            kek = "kek"
            node_key = "node-key"
            dead_after = 2

            [own]
            name = "{name}"
            at = "{at}"
            listen = "{at}"
            keep = "{keep}"
            "#,
            keep = directory.join(name).display()
        ),
    )
    .expect("the configuration is written");
    config
}

/// `count` control nodes of one cluster, and the operator's proof.
async fn controls(directory: &Path, count: usize) -> (Vec<Node>, Proof) {
    let named: Vec<(String, Ipv4Addr)> = (0..count)
        .map(|n| (format!("ctl-{n}"), loopback()))
        .collect();
    let configs: Vec<PathBuf> = (0..count)
        .map(|n| configure(directory, n, &named))
        .collect();
    let key: NodeKey = toml::Value::String("node-key".to_owned())
        .try_into()
        .expect("a key");
    let mut nodes = Vec::new();
    for (n, (name, at)) in named.iter().enumerate() {
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", configs[n].to_str().expect("UTF-8")],
        );
        let api = tcp(&mut running, SocketAddr::new((*at).into(), PORT)).await;
        let nodes_at = tcp(&mut running, SocketAddr::new((*at).into(), ports::NODES)).await;
        nodes.push(Node {
            name: name.clone(),
            at: *at,
            running: Some(running),
            api,
            up: NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry()),
        });
    }
    let proof = common::operator(&configs[0]).await;
    (nodes, proof)
}

/// The control node that leads, by its place, as `asked` answers.
async fn leader(nodes: &[Node], asked: usize, proof: &Proof) -> usize {
    let mut cluster = ClusterClient::with_interceptor(nodes[asked].api.clone(), proof.clone());
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let Ok(answer) = cluster.nodes(cluster::NodesRequest {}).await
                && let Some(leader) = answer.into_inner().leader
                && let Some(at) = nodes
                    .iter()
                    .position(|node| node.name == leader && node.running.is_some())
            {
                return at;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a leader is elected in time")
}

fn usage(learned: u64, network: &str) -> UsageRequest {
    UsageRequest {
        from: String::from("worker-0"),
        usage: Some(Usage {
            networks: vec![NetworkSeen {
                network: String::from(network),
                learned,
                announced: 3,
            }],
            ..Default::default()
        }),
        build: virtax_cluster::BUILD.to_owned(),
        applies: Some(virtax_cluster::APPLIES),
        ..Default::default()
    }
}

/// A worker joined, and a network connected to a fabric made, through the
/// leader at `led`: the network's id.
async fn connected(nodes: &[Node], led: usize, proof: &Proof) -> String {
    ClusterClient::with_interceptor(nodes[led].api.clone(), proof.clone())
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
        .expect("the worker joins");
    NetworkClient::with_interceptor(nodes[led].api.clone(), proof.clone())
        .create(network::CreateRequest {
            described: None,
            range: Some("172.16.4.0/24".to_owned()),
            extern_: Some(model::Extern {
                kind: Some(model::extern_::Kind::Evpn(model::Evpn {
                    vni: 10_042,
                    import: vec!["65000:1".to_owned()],
                    export: vec!["65000:2".to_owned()],
                })),
            }),
        })
        .await
        .expect("connected")
        .into_inner()
        .id
}

/// The routes learned the control node at `asked` answers for `network`.
async fn learned(nodes: &[Node], asked: usize, proof: &Proof, network: &str) -> Option<u64> {
    let read = NetworkClient::with_interceptor(nodes[asked].api.clone(), proof.clone())
        .get(network::GetRequest {
            network: network.to_owned(),
        })
        .await
        .ok()?
        .into_inner();
    match read.extern_.and_then(|extern_| extern_.kind) {
        Some(model::extern_seen::Kind::Evpn(evpn)) => evpn.routes.map(|routes| routes.learned),
        None => None,
    }
}

/// Reports `learned` to the leader at `led` until the control node at
/// `asked` answers it.
async fn heard_through(
    nodes: &mut [Node],
    led: usize,
    asked: usize,
    proof: &Proof,
    network: &str,
    learned_said: u64,
) {
    tokio::time::timeout(PATIENCE, async {
        loop {
            let _ = nodes[led].up.usage(usage(learned_said, network)).await;
            if learned(nodes, asked, proof, network).await == Some(learned_said) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("the control node asked answers what the leader heard");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_control_node_that_does_not_lead_answers_the_leader_s_figures_and_keeps_them_when_it_cannot_ask()
 {
    tokio::time::timeout(Duration::from_secs(150), async {
        let directory = tempfile::tempdir().expect("a directory");
        let (mut nodes, proof) = controls(directory.path(), 2).await;
        let led = leader(&nodes, 0, &proof).await;
        let other = 1 - led;
        let network = connected(&nodes, led, &proof).await;
        heard_through(&mut nodes, led, other, &proof, &network, 40).await;

        let refused = nodes[other]
            .up
            .seen(SeenRequest {})
            .await
            .expect_err("a control node that does not lead answers no figures");
        assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
        let at = nodes[led].at;
        let channel = tcp(
            nodes[led].running.as_mut().expect("it runs"),
            SocketAddr::new(at.into(), ports::NODES),
        )
        .await;
        let unproven = NodesClient::new(channel)
            .seen(SeenRequest {})
            .await
            .expect_err("a caller without the node key is refused");
        assert_eq!(unproven.code(), Code::PermissionDenied, "{unproven:?}");

        drop(nodes[led].running.take());
        let started = std::time::Instant::now();
        assert_eq!(
            learned(&nodes, other, &proof, &network).await,
            Some(40),
            "with no leader to ask it answers what it was last told"
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "after waiting for the leader no longer than a few seconds: {:?}",
            started.elapsed()
        );
    })
    .await
    .expect("the test ends in time");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_leader_counts_only_the_workers_it_has_heard_itself() {
    tokio::time::timeout(Duration::from_secs(200), async {
        let directory = tempfile::tempdir().expect("a directory");
        let (mut nodes, proof) = controls(directory.path(), 3).await;
        let led = leader(&nodes, 0, &proof).await;
        let asked = (led + 1) % 3;
        let network = connected(&nodes, led, &proof).await;
        heard_through(&mut nodes, led, asked, &proof, &network, 40).await;

        drop(nodes[led].running.take());
        let next = tokio::time::timeout(PATIENCE, async {
            loop {
                let next = leader(&nodes, asked, &proof).await;
                if next != led {
                    return next;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await
        .expect("another control node leads");
        let zero = tokio::time::timeout(PATIENCE, async {
            loop {
                if learned(&nodes, asked, &proof, &network).await == Some(0) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await;
        assert!(
            zero.is_ok(),
            "the new leader has heard no worker yet: its figures are nothing"
        );
        heard_through(&mut nodes, next, asked, &proof, &network, 12).await;
    })
    .await
    .expect("the test ends in time");
}

/// The endpoint a worker says in a usage report, with its links' sessions.
fn endpoint(up: bool) -> virtax_cluster::proto::EndpointSeen {
    virtax_cluster::proto::EndpointSeen {
        r#as: 4_200_001_021,
        endpoint: String::from("192.0.2.21"),
        links: vec![virtax_cluster::proto::LinkSeen {
            link: String::from("ens6f0np0"),
            up,
        }],
    }
}

/// Reports `said` as worker-0's endpoint to the leader at `led` until the
/// control node at `asked` answers worker-0 with it as its member's endpoint.
async fn endpoint_reaches_the_member(
    nodes: &mut [Node],
    led: usize,
    asked: usize,
    proof: &Proof,
    said: Option<virtax_cluster::proto::EndpointSeen>,
) {
    let mut cluster = ClusterClient::with_interceptor(nodes[asked].api.clone(), proof.clone());
    tokio::time::timeout(PATIENCE, async {
        loop {
            let report = UsageRequest {
                usage: Some(Usage {
                    endpoint: said.clone(),
                    ..usage(0, "net_none").usage.unwrap_or_default()
                }),
                ..usage(0, "net_none")
            };
            let _ = nodes[led].up.usage(report).await;
            if let Ok(answer) = cluster
                .node(cluster::NodeRequest {
                    node: String::from("worker-0"),
                })
                .await
                && let Some(cluster::node_answer::Node::Member(member)) = answer.into_inner().node
                && member.endpoint == said
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the member's endpoint becomes {said:?}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_s_reported_endpoint_becomes_its_member_s_endpoint_on_every_control_node() {
    tokio::time::timeout(Duration::from_secs(150), async {
        let directory = tempfile::tempdir().expect("a directory");
        let (mut nodes, proof) = controls(directory.path(), 2).await;
        let led = leader(&nodes, 0, &proof).await;
        let other = 1 - led;
        connected(&nodes, led, &proof).await;
        endpoint_reaches_the_member(&mut nodes, led, other, &proof, Some(endpoint(true))).await;
        endpoint_reaches_the_member(&mut nodes, led, other, &proof, Some(endpoint(false))).await;
        endpoint_reaches_the_member(&mut nodes, led, led, &proof, None).await;
    })
    .await
    .expect("the test ends in time");
}
