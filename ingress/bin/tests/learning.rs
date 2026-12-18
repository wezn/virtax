use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use virtax_cluster::proto::{Change, CreateNetwork, change};
use virtax_cluster::{Cluster, Common, Learner, Node, NodeAddress, NodeName, Position, ports};

const PATIENCE: Duration = Duration::from_secs(20);

struct Up {
    cluster: Arc<Cluster>,
    stop: CancellationToken,
}

fn serve(cluster: &Arc<Cluster>, address: IpAddr, control: bool) -> CancellationToken {
    let stop = CancellationToken::new();
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(address, ports::REPLICA),
        stop.clone(),
    ));
    if control {
        tokio::spawn(virtax_program::serve_tcp(
            Server::builder().add_service(cluster.nodes()),
            SocketAddr::new(address, ports::NODES),
            stop.clone(),
        ));
    }
    stop
}

async fn control(common: &Common, keep: &Path) -> Up {
    let control = common.controls[0].clone();
    let address: IpAddr = control.at.as_str().parse().expect("an IP address");
    let cluster = Arc::new(
        Cluster::start(Node::Control(control), common.clone(), &keep.join("ctl-0"))
            .await
            .expect("the control node starts"),
    );
    let stop = serve(&cluster, address, true);
    Up { cluster, stop }
}

fn ingress_node(at: Ipv4Addr) -> Learner {
    Learner::Ingress(virtax_cluster::Ingress {
        name: NodeName::from("virtax-ingress-0".to_owned()),
        at: NodeAddress::from(at.to_string()),
    })
}

async fn ingress(common: &Common, at: Ipv4Addr, keep: &Path) -> Up {
    let cluster = Arc::new(
        Cluster::start(
            Node::Learner(ingress_node(at)),
            common.clone(),
            &keep.join("ingress"),
        )
        .await
        .expect("the ingress node starts"),
    );
    let stop = serve(&cluster, at.into(), false);
    Up { cluster, stop }
}

async fn propose(cluster: &Cluster, id: &str) -> Position {
    let change = Change {
        change: Some(change::Change::CreateNetwork(CreateNetwork {
            extern_: None,
            own: None,
            id: id.to_owned(),
            made: None,
            described: None,
            range: None,
        })),
    };
    tokio::time::timeout(PATIENCE, async {
        loop {
            match cluster.proposer().propose(change.clone()).await {
                Ok((at, _)) => return at,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("a change is agreed in time")
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ingress_node_on_an_empty_copy_serves_the_state_a_snapshot_gave_it_with_nothing_agreed_after()
 {
    tokio::time::timeout(Duration::from_secs(120), async {
        let [_, b, c, _] = virtax_program::testing::loopback().octets();
        let (control_at, ingress_at) = (Ipv4Addr::new(127, b, c, 41), Ipv4Addr::new(127, b, c, 42));
        let common: Common = toml::from_str(&format!(
            "controls = [{{ name = \"ctl-0\", at = \"{control_at}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
        ))
        .expect("the configuration reads");
        let keep = tempfile::tempdir().expect("a directory");
        let control = control(&common, keep.path()).await;
        let first = ingress(&common, ingress_at, keep.path()).await;
        propose(&control.cluster, "net-0").await;
        control
            .cluster
            .learns(&ingress_node(ingress_at))
            .await
            .expect("the leader takes the ingress node");
        let last = propose(&control.cluster, "net-1").await;
        tokio::time::timeout(PATIENCE, first.cluster.repository().reached(last))
            .await
            .expect("the ingress node has it all")
            .expect("the ingress node is not held up");
        first.stop.cancel();
        drop(first);
        tokio::time::sleep(Duration::from_millis(500)).await;
        std::fs::remove_dir_all(keep.path().join("ingress")).expect("the copy is wiped");
        let proof = virtax_cluster::proof::NodeProof::new(common.node_key.as_ref());
        let channel = virtax_program::tcp_channel(&control_at.to_string(), ports::NODES)
            .expect("a channel to the control node");
        virtax_cluster::proto::nodes_client::NodesClient::with_interceptor(channel, proof.carry())
            .compact(virtax_cluster::proto::CompactRequest {})
            .await
            .expect("the control node compacts its log, so the ingress node gets a snapshot");

        let again = ingress(&common, ingress_at, keep.path()).await;
        let stop = CancellationToken::new();
        let mut learned = virtax_ingress::cluster::learn(
            Arc::clone(again.cluster.repository()),
            None,
            Vec::new(),
            stop.clone(),
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            while learned.borrow_and_update().at < last.0 {
                learned.changed().await.expect("the ingress node goes on learning");
            }
        })
        .await
        .expect("the ingress node serves the snapshot's state within two seconds, with nothing agreed after it");
        stop.cancel();
        again.stop.cancel();
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

async fn agreed(cluster: &Cluster, change: change::Change) -> Position {
    let change = Change {
        change: Some(change),
    };
    tokio::time::timeout(PATIENCE, async {
        loop {
            match cluster.proposer().propose(change.clone()).await {
                Ok((at, Some(_))) => return at,
                _ => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("a change is agreed in time")
}

/// What the ingress serves is learned from the whole state, its kinds held
/// as tables too: the HTTP challenges and the cluster's own names, each in
/// the order the state lists them.
#[tokio::test(flavor = "multi_thread")]
async fn an_ingress_node_learns_the_challenges_and_own_names_in_the_state_s_order() {
    use virtax_cluster::proto as p;
    tokio::time::timeout(Duration::from_secs(120), async {
        let [_, b, c, _] = virtax_program::testing::loopback().octets();
        let (control_at, ingress_at) = (Ipv4Addr::new(127, b, c, 43), Ipv4Addr::new(127, b, c, 44));
        let common: Common = toml::from_str(&format!(
            "controls = [{{ name = \"ctl-0\", at = \"{control_at}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
        ))
        .expect("the configuration reads");
        let keep = tempfile::tempdir().expect("a directory");
        let control = control(&common, keep.path()).await;
        let node = ingress(&common, ingress_at, keep.path()).await;
        control
            .cluster
            .learns(&ingress_node(ingress_at))
            .await
            .expect("the leader takes the ingress node");
        let http = || {
            Some(p::IssuerChosen {
                name: "le".to_owned(),
                proof: p::Proof::Http01 as i32,
            })
        };
        agreed(
            &control.cluster,
            change::Change::IssueCertificate(p::IssueCertificate {
                id: "c-1".to_owned(),
                hostnames: vec!["app.example.com".to_owned()],
                issuer: http(),
                ..Default::default()
            }),
        )
        .await;
        agreed(
            &control.cluster,
            change::Change::Prove(p::Prove {
                certificate: "c-1".to_owned(),
                dns: Vec::new(),
                http: ["t2", "t1"]
                    .into_iter()
                    .map(|token| p::Http01 {
                        token: token.to_owned(),
                        answer: format!("{token}.print"),
                        hostname: "app.example.com".to_owned(),
                        certificate: String::new(),
                    })
                    .collect(),
            }),
        )
        .await;
        let named = |program: p::own_name::Program, hostname: &str| {
            let mut name = p::OwnName {
                hostname: hostname.to_owned(),
                certificate: format!("c-{hostname}"),
                ..Default::default()
            };
            name.set_program(program);
            p::set_own_names::Named {
                name: Some(name),
                issuer: http(),
            }
        };
        let last = agreed(
            &control.cluster,
            change::Change::SetOwnNames(p::SetOwnNames {
                names: vec![
                    named(p::own_name::Program::Console, "z.example.com"),
                    named(p::own_name::Program::Api, "a.example.com"),
                ],
                made: None,
            }),
        )
        .await;
        let stop = CancellationToken::new();
        let mut learned = virtax_ingress::cluster::learn(
            Arc::clone(node.cluster.repository()),
            None,
            Vec::new(),
            stop.clone(),
        );
        tokio::time::timeout(PATIENCE, async {
            while learned.borrow_and_update().at < last.0 {
                learned.changed().await.expect("the ingress node goes on learning");
            }
        })
        .await
        .expect("the ingress node learns every change");
        let view = learned.borrow().clone();
        let virtax_ingress::state::View {
            challenges,
            own_names,
            ..
        } = &*view;
        assert_eq!(
            challenges
                .iter()
                .map(|challenge| challenge.token.as_str())
                .collect::<Vec<_>>(),
            ["t1", "t2"],
            "the challenges, in the state's order: their tokens' at rules 5"
        );
        assert_eq!(
            own_names
                .iter()
                .map(|own| own.hostname.to_string())
                .collect::<Vec<_>>(),
            ["a.example.com", "z.example.com"],
            "the own names, in the state's order: their names' at rules 5"
        );
        stop.cancel();
        node.stop.cancel();
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

/// What the ingress node serves of the ranges, ports and gateways comes from
/// the state it holds, kinds held as tables: the range's holder, every port
/// in the order they were allocated and the gateway with its key opened.
#[tokio::test(flavor = "multi_thread")]
async fn an_ingress_node_serves_the_ranges_ports_and_gateways_of_the_state_it_holds() {
    use virtax_cluster::proto::{
        AllocatePort, Allocation, CreateGateway, HoldAddresses, Protocol, PublicPort, RangeConfig,
        RangeHeld, RangeUse, gateway::HostKey,
    };
    tokio::time::timeout(Duration::from_secs(120), async {
        let [_, b, c, _] = virtax_program::testing::loopback().octets();
        let (control_at, ingress_at) = (Ipv4Addr::new(127, b, c, 45), Ipv4Addr::new(127, b, c, 46));
        let common: Common = toml::from_str(&format!(
            "controls = [{{ name = \"ctl-0\", at = \"{control_at}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
        ))
        .expect("the configuration reads");
        let keep = tempfile::tempdir().expect("a directory");
        let control = control(&common, keep.path()).await;
        let ingress = ingress(&common, ingress_at, keep.path()).await;
        let kek: virtax_cluster::configuration::SecretKey =
            toml::Value::String("kek".to_owned()).try_into().expect("a key");
        let range = RangeConfig {
            name: "edge".to_owned(),
            r#use: RangeUse::Ports.into(),
            blocks: vec!["203.0.113.7/32".to_owned()],
            only: Vec::new(),
        };
        let ask = |seed| Allocation {
            range: Some(range.clone()),
            protocol: Protocol::Tcp.into(),
            address: None,
            port: None,
            seed,
        };
        let agree = |change: change::Change| {
            let cluster = Arc::clone(&control.cluster);
            async move {
                tokio::time::timeout(PATIENCE, async {
                    loop {
                        if let Ok((at, Some(virtax_cluster::apply::Outcome::Done(answer)))) = cluster
                            .proposer()
                            .propose(Change {
                                change: Some(change.clone()),
                            })
                            .await
                        {
                            return (at, answer);
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                })
                .await
                .expect("a change is agreed in time")
            }
        };
        agree(change::Change::HoldAddresses(HoldAddresses {
            node: "virtax-ingress-0".to_owned(),
            held: vec![RangeHeld {
                range: "edge".to_owned(),
                address: "203.0.113.7".to_owned(),
                r#use: RangeUse::Ports.into(),
                blocks: range.blocks.clone(),
                only: Vec::new(),
            }],
            dns: None,
        }))
        .await;
        control
            .cluster
            .learns(&ingress_node(ingress_at))
            .await
            .expect("the leader takes the ingress node");
        let mut allocated = Vec::new();
        for (id, seed) in [("prt_b", 1), ("prt_a", 2)] {
            let (_, answer) = agree(change::Change::AllocatePort(AllocatePort {
                id: id.to_owned(),
                ask: Some(ask(seed)),
                ..Default::default()
            }))
            .await;
            let port: PublicPort = answer.decode().expect("a port");
            allocated.push(port.port);
        }
        let (last, _) = agree(change::Change::CreateGateway(CreateGateway {
            id: "gtw_1".to_owned(),
            ask: Some(ask(3)),
            host_key: Some(HostKey {
                key: "ssh-ed25519 host".to_owned(),
                fingerprint: "SHA256:host".to_owned(),
            }),
            sealed_host_key: virtax_cluster::kek::seal(&kek, b"HOST KEY PEM").expect("sealed"),
            ..Default::default()
        }))
        .await;
        let stop = CancellationToken::new();
        let configured = vec![virtax_ingress::state::RangeConfig {
            name: virtax_ingress::state::RangeName::from("edge"),
            range_use: virtax_ingress::state::RangeUse::Ports,
            blocks: vec!["203.0.113.7/32".parse().expect("a block")],
            only: Vec::new(),
        }];
        let mut learned = virtax_ingress::cluster::learn(
            Arc::clone(ingress.cluster.repository()),
            Some(kek),
            configured,
            stop.clone(),
        );
        tokio::time::timeout(PATIENCE, async {
            while learned.borrow_and_update().at < last.0 {
                learned.changed().await.expect("the ingress node goes on learning");
            }
        })
        .await
        .expect("the ingress node learns every change");
        let view = learned.borrow().clone();
        let held: Vec<String> = view.ranges[0]
            .held
            .iter()
            .map(|held| held.address.to_string())
            .collect();
        assert_eq!(held, ["203.0.113.7"], "the range's holder");
        let mut ports: Vec<u32> = view.ports.iter().map(|port| u32::from(port.port)).collect();
        ports.sort_unstable();
        allocated.sort_unstable();
        assert_eq!(
            ports, allocated,
            "every port allocated: at rules 5 in the order of their ids, which are drawn at random"
        );
        assert_eq!(view.gateways.len(), 1, "the gateway");
        assert_eq!(view.gateways[0].host_key, "HOST KEY PEM");
        stop.cancel();
        ingress.stop.cancel();
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}
