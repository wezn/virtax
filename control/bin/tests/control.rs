mod common;

use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::time::Duration;

use tokio_stream::StreamExt;
use tonic::Code;
use tonic::transport::Channel;
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{
    Change, Health, HereRequest, IngressConfig, Learner, ProposeRequest, ReadyDisk, Reported,
    Transition, UsageRequest, Worker, change, learner, reported,
};
use virtax_cluster::{configuration::NodeKey, ports, proof::NodeProof};
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::disk::disk_client::DiskClient;
use virtax_control_api::machine::machine_client::MachineClient;
use virtax_control_api::network::network_client::NetworkClient;
use virtax_control_api::range::range_client::RangeClient;
use virtax_control_api::secret::secret_client::SecretClient;
use virtax_control_api::{PORT, cluster, disk, machine, network, range, secret};
use virtax_machine::proto::{
    BlockDevice, Described, Device, DiskInUse, Egress, FromOci, FromPoint, Inside, Matching,
    NetDevice, NotAName, OverLimit, Phase, PortOrRange, PortRange, Rule, RuleNotRead, Rules, Run,
    SecretRef, Size, Start, device, egress, over_limit, port_or_range, rule, rule_not_read, start,
};
use virtax_program::testing::{Running, loopback, tcp};

const PATIENCE: Duration = Duration::from_secs(20);

fn start(config: &Path) -> Running {
    Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().expect("the path is UTF-8")],
    )
}

fn configure(directory: &Path, address: Ipv4Addr) -> std::path::PathBuf {
    configure_with(directory, address, "")
}

fn configure_with(directory: &Path, address: Ipv4Addr, more: &str) -> std::path::PathBuf {
    let config = directory.join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"
            dead_after = 2
            ranges = [{{ name = "ports", use = "ports", blocks = ["10.99.0.0/30"] }}]
            {more}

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

async fn led(api: &Channel, proof: &virtax_control_api::proof::Proof) {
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

async fn report(
    up: &mut NodesClient<
        tonic::service::interceptor::InterceptedService<Channel, virtax_cluster::proof::Carry>,
    >,
    what: reported::Reported,
) {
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

fn named(name: &str) -> Option<Described> {
    Some(Described {
        name: Some(name.to_owned()),
        labels: None,
        tags: None,
    })
}

#[tokio::test]
async fn networks_disks_and_machines_are_kept_by_the_cluster_and_refused_as_the_spec_says() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = start(&config);
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;

        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .unwrap();
        let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
        let mut up =
            NodesClient::with_interceptor(nodes_at.clone(), NodeProof::new(Some(&key)).carry());
        let refused = NodesClient::new(nodes_at)
            .usage(virtax_cluster::proto::UsageRequest::default())
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);

        let mut networks = NetworkClient::with_interceptor(api.clone(), proof.clone());
        let network = networks
            .create(network::CreateRequest {
                extern_: None,
                described: named("front"), range: None, })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(network.name, "front");
        let listed = networks
            .list(network::ListRequest {
                matching: Some(Matching {
                    name: Some("front".to_owned()),
                    ..Default::default()
                }),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(listed.networks, vec![network.clone()]);
        let missing = networks
            .get(network::GetRequest {
                network: "net-none".to_owned(),
            })
            .await
            .unwrap_err();
        assert_eq!(missing.code(), Code::NotFound);

        let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
        let mut events = cluster
            .events(cluster::EventsRequest::default())
            .await
            .unwrap()
            .into_inner();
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
            .unwrap();

        let refused = cluster
            .join(cluster::JoinRequest {
                node: Some(Learner {
                    kind: Some(learner::Kind::Worker(Worker {
                        name: "worker-9".to_owned(),
                        at: "127.0.0.9".to_owned(),
                    })),
                }),
                applies: Some(virtax_cluster::proto::Applies { from: 2, to: 3 }),
            })
            .await
            .expect_err("a node whose build cannot apply the agreed rules is not let in");
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused:?}");
        assert!(
            refused.message().contains("cannot apply the rules"),
            "{refused:?}"
        );

        let node = |health: Health| {
            let mut cluster = cluster.clone();
            async move {
                tokio::time::timeout(PATIENCE, async {
                    loop {
                        let answer = cluster
                            .node(cluster::NodeRequest {
                                node: "worker-0".to_owned(),
                            })
                            .await
                            .expect("the worker is a member")
                            .into_inner();
                        if let Some(cluster::node_answer::Node::Member(member)) = answer.node
                            && member.health() == health
                        {
                            return;
                        }
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                })
                .await
                .expect("the health check finds it in time");
            }
        };
        node(Health::Dead).await;
        up.usage(UsageRequest {
            from: "worker-0".to_owned(),
            usage: None,
            build: virtax_cluster::BUILD.to_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
        node(Health::Alive).await;
        up.usage(UsageRequest {
            from: "worker-0".to_owned(),
            usage: Some(virtax_cluster::proto::Usage {
                cpus: 64,
                memory_total: 1 << 40,
                ..Default::default()
            }),
            build: virtax_cluster::BUILD.to_owned(),
            applies: Some(virtax_cluster::APPLIES),
            ..Default::default()
        })
        .await
        .unwrap();

        let newer = virtax_cluster::proto::Applies {
            from: virtax_cluster::APPLIES.from,
            to: virtax_cluster::APPLIES.to + 1,
        };
        let raise = tokio::time::timeout(PATIENCE, async {
            loop {
                up.usage(UsageRequest {
                    from: "worker-0".to_owned(),
                    usage: None,
                    build: virtax_cluster::BUILD.to_owned(),
                    applies: Some(newer),
                    ..Default::default()
                })
                .await
                .unwrap();
                let version = cluster
                    .clone()
                    .version(cluster::VersionRequest {})
                    .await
                    .unwrap()
                    .into_inner();
                if let Some(raise) = version.raise {
                    assert_eq!(
                        version.rules,
                        virtax_cluster::APPLIES.to,
                        "the cluster is at the rules it was founded at"
                    );
                    return raise;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .expect("a raise to the worker's newer rules is shown in time");
        assert_eq!(raise.to, newer.to, "the newest rules some node applies");
        assert_eq!(
            raise
                .waits_for
                .iter()
                .map(|one| one.node.as_str())
                .collect::<Vec<_>>(),
            ["ctl-0"],
            "the control node, whose build does not apply the worker's newer rules, holds it back"
        );
        assert!(
            raise.waits_for[0]
                .applies
                .is_none_or(|applies| applies.to == virtax_cluster::APPLIES.to),
            "{raise:?}"
        );

        up.usage(UsageRequest {
            from: "worker-8".to_owned(),
            build: virtax_cluster::BUILD.to_owned(),
            applies: Some(virtax_cluster::proto::Applies { from: 2, to: 3 }),
            ..Default::default()
        })
        .await
        .unwrap();
        let refused = cluster
            .join(cluster::JoinRequest {
                node: Some(Learner {
                    kind: Some(learner::Kind::Worker(Worker {
                        name: "worker-8".to_owned(),
                        at: "127.0.0.8".to_owned(),
                    })),
                }),
                applies: None,
            })
            .await
            .expect_err("what a node said before it asked counts when the join does not say");
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused:?}");

        for held in [Some("its build cannot apply rules 3"), None] {
            up.usage(UsageRequest {
                from: "worker-0".to_owned(),
                build: virtax_cluster::BUILD.to_owned(),
                held: held.map(String::from),
                ..Default::default()
            })
            .await
            .unwrap();
            let shown = match cluster
                .clone()
                .node(cluster::NodeRequest {
                    node: "worker-0".to_owned(),
                })
                .await
                .unwrap()
                .into_inner()
                .node
            {
                Some(cluster::node_answer::Node::Member(member)) => member.held,
                other => panic!("worker-0 is a member: {other:?}"),
            };
            assert_eq!(
                shown.as_deref(),
                held,
                "a member shows what holds it up as it last said"
            );
        }

        up.here(HereRequest {
            from: "ingress-0".to_owned(),
            config: Some(IngressConfig {
                addresses: vec!["10.99.0.1/32".to_owned(), "192.0.2.1/32".to_owned()],
                dns: None,
            }),
            build: virtax_cluster::BUILD.to_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
        let range = RangeClient::with_interceptor(api.clone(), proof.clone())
            .get(range::GetRequest {
                range: "ports".to_owned(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            range
                .held
                .iter()
                .map(|held| (held.address.as_str(), held.by.as_str()))
                .collect::<Vec<_>>(),
            vec![("10.99.0.1", "ingress-0")]
        );

        let mut secrets = SecretClient::with_interceptor(api.clone(), proof.clone());
        let store = secrets
            .create_store(secret::CreateStoreRequest {
                secrets: [("TOKEN".to_owned(), b"t0ken".to_vec())].into(),
                described: named("app"),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(store.secrets, vec!["TOKEN".to_owned()]);
        let gone = secrets
            .remove(secret::RemoveRequest {
                secret: Some(SecretRef {
                    store: store.id.clone(),
                    name: "NONE".to_owned(),
                }),
            })
            .await
            .unwrap_err();
        assert_eq!(gone.code(), Code::NotFound);

        let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
        let made = disks
            .create(disk::CreateRequest {
                size: 1 << 30,
                described: named("root"),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(!made.ready);
        report(
            &mut up,
            reported::Reported::Ready(ReadyDisk {
                disk: made.id.clone(),
                size: 0,
                says: None,
            }),
        )
        .await;
        let ready = disks
            .ready(disk::ReadyRequest {
                disk: made.id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(ready.ready);

        let creating = |disk: &str| machine::CreateRequest {
            start: Some(Start {
                from: Some(start::From::Oci(Box::new(FromOci {
                    disk: disk.to_owned(),
                    size: Some(Size {
                        cpus: 1,
                        memory: 1 << 30,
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
            described: named("one"),
            devices: vec![Device {
                kind: Some(device::Kind::Net(NetDevice {
                    scope: None,
                    name: "eth0".to_owned(),
                    network: network.id.clone(),
                    address: None,
                    egress: None,
                    names: Vec::new(),
                })),
            }],
            on: None,
        };
        let mut machines = MachineClient::with_interceptor(api.clone(), proof.clone());
        // The held said above is agreed by a change the leader proposes on its
        // own: one said not held before the held is agreed is seen as
        // nothing to change, and a worker heals so only at its next report.
        // So the worker says it again until the cluster's state places on it.
        let placed = tokio::time::timeout(PATIENCE, async {
            loop {
                match machines.create(creating(&made.id)).await {
                    Ok(placed) => return placed.into_inner(),
                    Err(refused) if refused.code() == Code::ResourceExhausted => {
                        up.usage(UsageRequest {
                            from: "worker-0".to_owned(),
                            build: virtax_cluster::BUILD.to_owned(),
                            held: None,
                            ..Default::default()
                        })
                        .await
                        .unwrap();
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    Err(refused) => panic!("{refused:?}"),
                }
            }
        })
        .await
        .expect("worker-0 takes the machine once it is not held");
        assert_eq!(placed.on.as_deref(), Some("worker-0"));
        assert_eq!(placed.wanted, Phase::Running as i32);
        let shape = placed.shape.clone().unwrap();
        assert!(shape.devices.iter().any(|device| matches!(
            &device.kind,
            Some(device::Kind::Net(net)) if net.address.as_deref() == Some("10.64.0.2")
        )));
        assert!(shape.devices.iter().any(|device| matches!(
            &device.kind,
            Some(device::Kind::Block(BlockDevice { name, disk, .. })) if name == "boot" && disk == &made.id
        )));

        let twice = machines.create(creating(&made.id)).await.unwrap_err();
        assert_eq!(twice.code(), Code::FailedPrecondition);
        let detail: DiskInUse =
            virtax_program::failure_detail(&twice, "virtax.machine.DiskInUse").unwrap();
        assert_eq!(detail.machine, placed.id);

        report(
            &mut up,
            reported::Reported::Transition(Transition {
                machine: placed.id.clone(),
                to: Phase::Running as i32,
                on: String::new(),
            }),
        )
        .await;
        let moved = machines
            .r#move(machine::MoveRequest {
                machine: placed.id.clone(),
                to: Some("worker-9".to_owned()), held_still_at_most: None, })
            .await
            .unwrap_err();
        assert_ne!(moved.code(), Code::Ok);
        let resized = machines
            .resize(machine::ResizeRequest {
                machine: placed.id.clone(),
                cpus: Some(2),
                memory: None,
            })
            .await;
        assert!(
            resized.as_ref().map_or_else(|status| status.code() != Code::Unavailable, |_| true),
            "a resize is the cluster's to answer: {resized:?}"
        );
        let still = machines
            .get(machine::GetRequest {
                machine: placed.id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(still.on, placed.on, "nothing but the worker moves a machine");
        let wanted = machines
            .stop(machine::StopRequest {
                machine: placed.id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(wanted.wanted, Phase::Stopped as i32);
        let early = machines
            .remove(machine::RemoveRequest {
                machine: placed.id.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(early.code(), Code::FailedPrecondition);
        report(
            &mut up,
            reported::Reported::Transition(Transition {
                machine: placed.id.clone(),
                to: Phase::Stopped as i32,
                on: String::new(),
            }),
        )
        .await;
        let removed = machines
            .remove(machine::RemoveRequest {
                machine: placed.id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(removed.removed, placed.id);
        assert_eq!(removed.left, std::slice::from_ref(&made.id), "the disks it leaves, boot first");

        let mut seen = Vec::new();
        let mut first = None;
        tokio::time::timeout(PATIENCE, async {
            while let Some(event) = events.next().await {
                let event = event.unwrap();
                first.get_or_insert(event.at);
                seen.push(event.what.clone());
                if matches!(event.what, Some(cluster::event::What::MachineRemoved(_))) {
                    break;
                }
            }
        })
        .await
        .expect("the events arrive in time");
        assert!(
            seen.iter()
                .any(|what| matches!(what, Some(cluster::event::What::NodeJoined(_))))
        );
        assert!(
            seen.iter()
                .any(|what| matches!(what, Some(cluster::event::What::MachineCreated(_))))
        );
        assert!(seen.iter().any(|what| matches!(
            what,
            Some(cluster::event::What::MachinePhase(phase)) if phase.to == Phase::Running as i32
        )));

        let mut again = cluster
            .events(cluster::EventsRequest {
                after: first.map(|at| at - 1),
                follow: Some(false),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let mut replayed = Vec::new();
        tokio::time::timeout(PATIENCE, async {
            while let Some(event) = again.next().await {
                replayed.push(event.unwrap().what);
            }
        })
        .await
        .expect("what happened is told again, and the stream ends");
        assert!(replayed.len() >= seen.len());
        assert_eq!(replayed[..seen.len()], seen[..]);
        let mut from_start = cluster
            .events(cluster::EventsRequest {
                after: Some(0),
                follow: Some(false),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let mut elected = false;
        while let Some(event) = from_start.next().await {
            elected |= matches!(
                event.unwrap().what,
                Some(cluster::event::What::LeaderElected(ref leader)) if leader.node == "ctl-0"
            );
        }
        assert!(elected, "the leader's election is an event");

        drop((networks, disks, machines, cluster, events, up, secrets));
        assert!(running.stop().await.success());

        let mut running = start(&config);
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        led(&api, &proof).await;
        let kept = NetworkClient::with_interceptor(api.clone(), proof.clone())
            .get(network::GetRequest {
                network: network.id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(kept, network);
        drop(api);
        assert!(running.stop().await.success());
    })
    .await
    .expect("the test finishes within two minutes");
}

#[tokio::test]
async fn a_new_cluster_is_at_the_newest_rules_of_its_build_from_its_first_change_with_nothing_due()
{
    tokio::time::timeout(Duration::from_secs(90), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure_with(directory.path(), address, "raise_after = 4");
        let mut running = start(&config);
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
        let founded = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let version = cluster
                    .version(cluster::VersionRequest {})
                    .await
                    .unwrap()
                    .into_inner();
                if version.rules == virtax_cluster::APPLIES.to {
                    return version;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the cluster is raised by its first change, without waiting for raise_after");
        assert_eq!(
            founded.raise, None,
            "nothing is due in a cluster of one build"
        );
    })
    .await
    .expect("the test ends in time");
}

fn one_of_two(
    directory: &Path,
    own: (&str, Ipv4Addr),
    other: (&str, Ipv4Addr),
) -> std::path::PathBuf {
    let config = directory.join(format!("{}.toml", own.0));
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "{own_name}", at = "{own_at}" }}, {{ name = "{other_name}", at = "{other_at}" }}]
            kek = "kek"
            node_key = "node-key"
            raise_after = 600

            [own]
            name = "{own_name}"
            at = "{own_at}"
            listen = "{own_at}"
            keep = "{keep}"
            "#,
            own_name = own.0,
            own_at = own.1,
            other_name = other.0,
            other_at = other.1,
            keep = directory.join(own.0).display()
        ),
    )
    .expect("the configuration is written");
    config
}

#[tokio::test]
#[ignore = "a raise is due only when a build applies rules newer than the agreed ones: none does while every build knows rules 5 alone; back with rules 6"]
async fn every_control_node_says_when_the_raise_is_due_and_one_that_cannot_ask_the_leader_says_so()
{
    tokio::time::timeout(Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let addresses = [loopback(), loopback()];
        assert_ne!(addresses[0], addresses[1]);
        let names = ["ctl-0", "ctl-1"];
        let configs = [
            one_of_two(
                directory.path(),
                (names[0], addresses[0]),
                (names[1], addresses[1]),
            ),
            one_of_two(
                directory.path(),
                (names[1], addresses[1]),
                (names[0], addresses[0]),
            ),
        ];
        let mut running = [Some(start(&configs[0])), Some(start(&configs[1]))];
        let mut apis = Vec::new();
        for (n, address) in addresses.iter().enumerate() {
            let node = running[n].as_mut().expect("it runs");
            apis.push(tcp(node, SocketAddr::new((*address).into(), PORT)).await);
        }
        let proof = common::operator(&configs[0]).await;
        led(&apis[0], &proof).await;
        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .unwrap();
        let nodes_at = tcp(
            running[0].as_mut().expect("it runs"),
            SocketAddr::new(addresses[0].into(), ports::NODES),
        )
        .await;
        let mut up = NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry());
        let clusters: Vec<_> = apis
            .iter()
            .map(|api| ClusterClient::with_interceptor(api.clone(), proof.clone()))
            .collect();
        let newer = virtax_cluster::APPLIES;
        clusters[0]
            .clone()
            .join(cluster::JoinRequest {
                node: Some(Learner {
                    kind: Some(learner::Kind::Worker(Worker {
                        name: "worker-0".to_owned(),
                        at: "127.0.0.1".to_owned(),
                    })),
                }),
                applies: Some(newer),
            })
            .await
            .unwrap();
        let due_of = |version: &cluster::VersionAnswer| {
            version
                .raise
                .as_ref()
                .filter(|raise| raise.waits_for.is_empty())
                .map(|raise| raise.due)
        };
        let dues = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                up.usage(UsageRequest {
                    from: "worker-0".to_owned(),
                    build: virtax_cluster::BUILD.to_owned(),
                    applies: Some(newer),
                    ..Default::default()
                })
                .await
                .unwrap();
                let mut dues = Vec::new();
                for cluster in &clusters {
                    let version = cluster
                        .clone()
                        .version(cluster::VersionRequest {})
                        .await
                        .unwrap()
                        .into_inner();
                    dues.push(due_of(&version).flatten());
                }
                if dues.iter().all(Option::is_some) {
                    return dues;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await
        .expect("both control nodes say when the raise is due");
        assert_eq!(
            dues[0], dues[1],
            "the same answer whichever control node is asked"
        );

        let leader = clusters[0]
            .clone()
            .nodes(cluster::NodesRequest {})
            .await
            .unwrap()
            .into_inner()
            .leader
            .expect("a leader");
        let led_by = names
            .iter()
            .position(|name| *name == leader)
            .expect("one of the two");
        let other = 1 - led_by;
        drop(running[led_by].take());
        let unknown = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(version) = clusters[other]
                    .clone()
                    .version(cluster::VersionRequest {})
                    .await
                    && let Some(None) = due_of(&version.into_inner())
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await;
        assert!(
            unknown.is_ok(),
            "with the leader gone, the other control node says the raise without when it is due"
        );
    })
    .await
    .expect("the test ends in time");
}

/// Rules that count as `counted`: one rule naming no port, one naming a
/// span, and one naming the rest port by port.
fn rules_counting(counted: u32) -> Option<Egress> {
    let rule = |to: &str, ports: Vec<port_or_range::PortOrRange>| Rule {
        to: to.to_owned(),
        ports: ports
            .into_iter()
            .map(|ports| PortOrRange {
                port_or_range: Some(ports),
            })
            .collect(),
        ..Default::default()
    };
    Some(Egress {
        egress: Some(egress::Egress::Rules(Rules {
            rules: vec![
                rule("10.9.0.0/16", Vec::new()),
                rule(
                    "10.8.0.0/16",
                    vec![port_or_range::PortOrRange::Ports(PortRange {
                        from: 8000,
                        to: 8999,
                    })],
                ),
                rule(
                    "10.7.0.0/16",
                    (0..counted - 2)
                        .map(|at| port_or_range::PortOrRange::Port(1000 + at))
                        .collect(),
                ),
            ],
        })),
    })
}

fn over_the_rules(refused: &tonic::Status) {
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    let detail: OverLimit = virtax_program::failure_detail(refused, "virtax.machine.OverLimit")
        .expect("the refusal says what is over");
    assert_eq!(detail.what(), over_limit::What::Rules);
}

#[tokio::test]
async fn a_nets_rules_counted_by_their_ports_and_its_names_are_limited_where_every_call_takes_them()
{
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = start(&config);
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .unwrap();
        let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
        let mut up = NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry());

        let network = NetworkClient::with_interceptor(api.clone(), proof.clone())
            .create(network::CreateRequest {
                extern_: None,
                described: named("front"),
                range: None,
            })
            .await
            .unwrap()
            .into_inner();
        ClusterClient::with_interceptor(api.clone(), proof.clone())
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
            .unwrap();
        up.usage(UsageRequest {
            from: "worker-0".to_owned(),
            build: virtax_cluster::BUILD.to_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
        let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
        let disk = disks
            .create(disk::CreateRequest {
                size: 1 << 30,
                described: named("root"),
            })
            .await
            .unwrap()
            .into_inner();
        report(
            &mut up,
            reported::Reported::Ready(ReadyDisk {
                disk: disk.id.clone(),
                size: 0,
                says: None,
            }),
        )
        .await;

        let net = |name: &str, counted: u32| Device {
            kind: Some(device::Kind::Net(NetDevice {
                scope: None,
                name: name.to_owned(),
                network: network.id.clone(),
                address: None,
                egress: rules_counting(counted),
                names: Vec::new(),
            })),
        };
        let oci = |counted: u32| machine::CreateRequest {
            start: Some(Start {
                from: Some(start::From::Oci(Box::new(FromOci {
                    disk: disk.id.clone(),
                    size: Some(Size {
                        cpus: 1,
                        memory: 1 << 30,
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
            described: named("counted"),
            devices: vec![net("eth0", counted)],
            on: None,
        };
        let mut machines = MachineClient::with_interceptor(api.clone(), proof.clone());

        over_the_rules(&machines.create(oci(33)).await.unwrap_err());
        over_the_rules(
            &machines
                .create(machine::CreateRequest {
                    devices: vec![net("eth0", 32), net("eth1", 33)],
                    ..oci(32)
                })
                .await
                .unwrap_err(),
        );
        let from_point = machine::CreateRequest {
            start: Some(Start {
                from: Some(start::From::Point(FromPoint {
                    point: "pnt_none".to_owned(),
                    disk: disk.id.clone(),
                })),
            }),
            ..oci(33)
        };
        over_the_rules(&machines.create(from_point).await.unwrap_err());

        let placed = machines.create(oci(32)).await.unwrap().into_inner();
        let egress_of = |placed: &virtax_cluster::proto::Placed, name: &str| {
            placed
                .shape
                .iter()
                .flat_map(|shape| &shape.devices)
                .find_map(|device| match &device.kind {
                    Some(device::Kind::Net(net)) if net.name == name => net.egress.clone(),
                    _ => None,
                })
        };
        assert_eq!(egress_of(&placed, "eth0"), rules_counting(32));

        let plugging = |counted: u32| machine::PlugRequest {
            machine: placed.id.clone(),
            device: Some(net("eth1", counted)),
        };
        over_the_rules(&machines.plug(plugging(33)).await.unwrap_err());
        let plugged = machines.plug(plugging(32)).await.unwrap().into_inner();
        assert_eq!(egress_of(&plugged, "eth1"), rules_counting(32));

        let setting = |counted: u32| machine::EgressRequest {
            machine: placed.id.clone(),
            net: "eth0".to_owned(),
            egress: rules_counting(counted),
        };
        over_the_rules(&machines.egress(setting(33)).await.unwrap_err());
        let set = machines.egress(setting(3)).await.unwrap().into_inner();
        assert_eq!(egress_of(&set, "eth0"), rules_counting(3));
        let set = machines.egress(setting(32)).await.unwrap().into_inner();
        assert_eq!(egress_of(&set, "eth0"), rules_counting(32));
        let kept = machines
            .get(machine::GetRequest {
                machine: placed.id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(egress_of(&kept, "eth0"), rules_counting(32));
        assert_eq!(egress_of(&kept, "eth1"), rules_counting(32));

        use port_or_range::PortOrRange::{Port, Ports};
        let span = |from, to| Ports(PortRange { from, to });
        let tcp = rule::Protocol::Tcp as i32;
        let unread: Vec<(
            i32,
            &str,
            i32,
            Vec<port_or_range::PortOrRange>,
            rule_not_read::What,
        )> = vec![
            (
                7,
                "10.9.0.0/16",
                tcp,
                Vec::new(),
                rule_not_read::What::Action,
            ),
            (
                0,
                "10.9.0.0/16",
                9,
                Vec::new(),
                rule_not_read::What::Protocol,
            ),
            (0, "", tcp, Vec::new(), rule_not_read::What::To),
            (0, "10.0.0.0/33", tcp, Vec::new(), rule_not_read::What::To),
            (0, "10.0.0/8", tcp, Vec::new(), rule_not_read::What::To),
            (0, "example.com", tcp, Vec::new(), rule_not_read::What::To),
            (
                0,
                "10.9.0.0/16",
                tcp,
                vec![Port(0)],
                rule_not_read::What::Ports,
            ),
            (
                0,
                "10.9.0.0/16",
                tcp,
                vec![Port(70000)],
                rule_not_read::What::Ports,
            ),
            (
                0,
                "10.9.0.0/16",
                tcp,
                vec![span(0, 80)],
                rule_not_read::What::Ports,
            ),
            (
                0,
                "10.9.0.0/16",
                tcp,
                vec![span(80, 65536)],
                rule_not_read::What::Ports,
            ),
            (
                0,
                "10.9.0.0/16",
                tcp,
                vec![span(90, 80)],
                rule_not_read::What::Ports,
            ),
        ];
        for (action, to, protocol, ports, what) in unread {
            let written = Some(Egress {
                egress: Some(egress::Egress::Rules(Rules {
                    rules: vec![
                        Rule {
                            to: "10.8.0.0/16".to_owned(),
                            ..Default::default()
                        },
                        Rule {
                            action,
                            to: to.to_owned(),
                            protocol: Some(protocol),
                            ports: ports
                                .into_iter()
                                .map(|ports| PortOrRange {
                                    port_or_range: Some(ports),
                                })
                                .collect(),
                        },
                    ],
                })),
            });
            let net = Device {
                kind: Some(device::Kind::Net(NetDevice {
                    scope: None,
                    name: "eth2".to_owned(),
                    network: network.id.clone(),
                    address: None,
                    egress: written.clone(),
                    names: Vec::new(),
                })),
            };
            let not_read = |refused: tonic::Status| {
                assert_eq!(refused.code(), Code::InvalidArgument, "{to} {refused:?}");
                let detail: RuleNotRead =
                    virtax_program::failure_detail(&refused, "virtax.machine.RuleNotRead")
                        .expect("the refusal says which rule");
                assert_eq!((detail.rule, detail.what()), (1, what), "{to}");
            };
            not_read(
                machines
                    .create(machine::CreateRequest {
                        devices: [oci(32).devices, vec![net.clone()]].concat(),
                        ..oci(32)
                    })
                    .await
                    .unwrap_err(),
            );
            not_read(
                machines
                    .plug(machine::PlugRequest {
                        machine: placed.id.clone(),
                        device: Some(net),
                    })
                    .await
                    .unwrap_err(),
            );
            not_read(
                machines
                    .egress(machine::EgressRequest {
                        machine: "mch_none".to_owned(),
                        net: "eth0".to_owned(),
                        egress: written.clone(),
                    })
                    .await
                    .unwrap_err(),
            );
            not_read(
                machines
                    .egress(machine::EgressRequest {
                        machine: placed.id.clone(),
                        net: "eth0".to_owned(),
                        egress: written,
                    })
                    .await
                    .unwrap_err(),
            );
        }
        let kept = machines
            .get(machine::GetRequest {
                machine: placed.id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            egress_of(&kept, "eth0"),
            rules_counting(32),
            "no refused list is kept, not even in part"
        );

        let not_given = |field: &str, refused: tonic::Status| {
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
            assert_eq!(refused.message(), format!("the request leaves out {field}"));
            let detail: virtax_machine::refused::NotGiven =
                virtax_program::failure_detail(&refused, "virtax.NotGiven")
                    .expect("the refusal names the field");
            assert_eq!(detail.field, field);
        };
        let says_nothing = Some(Egress { egress: None });
        for (field, machine, egress) in [
            ("egress", placed.id.clone(), None),
            ("egress.egress", placed.id.clone(), says_nothing.clone()),
            ("egress", "mch_none".to_owned(), None),
        ] {
            not_given(
                field,
                machines
                    .egress(machine::EgressRequest {
                        machine,
                        net: "eth0".to_owned(),
                        egress,
                    })
                    .await
                    .unwrap_err(),
            );
        }
        let silent = Device {
            kind: Some(device::Kind::Net(NetDevice {
                scope: None,
                name: "eth3".to_owned(),
                network: network.id.clone(),
                address: None,
                egress: says_nothing,
                names: Vec::new(),
            })),
        };
        not_given(
            "devices[1].net.egress.egress",
            machines
                .create(machine::CreateRequest {
                    devices: [oci(32).devices, vec![silent.clone()]].concat(),
                    ..oci(32)
                })
                .await
                .unwrap_err(),
        );
        not_given(
            "device.net.egress.egress",
            machines
                .plug(machine::PlugRequest {
                    machine: placed.id.clone(),
                    device: Some(silent),
                })
                .await
                .unwrap_err(),
        );
        let kept = machines
            .get(machine::GetRequest {
                machine: placed.id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            egress_of(&kept, "eth0"),
            rules_counting(32),
            "a request that leaves out egress changes nothing"
        );
        let open = machines
            .plug(machine::PlugRequest {
                machine: placed.id.clone(),
                device: Some(Device {
                    kind: Some(device::Kind::Net(NetDevice {
                        scope: None,
                        name: "eth4".to_owned(),
                        network: network.id.clone(),
                        address: None,
                        egress: None,
                        names: Vec::new(),
                    })),
                }),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            egress_of(&open, "eth4"),
            Some(Egress {
                egress: Some(egress::Egress::Everything(true)),
            }),
            "a net plugged without its optional egress lets everything out"
        );

        let names = |count: usize| -> Vec<String> {
            (0..count).map(|at| format!("n{at}.internal")).collect()
        };
        let over_the_names = |refused: tonic::Status| {
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
            let detail: OverLimit =
                virtax_program::failure_detail(&refused, "virtax.machine.OverLimit")
                    .expect("the refusal says what is over");
            assert_eq!(detail.what(), over_limit::What::Names);
        };
        let named_net = |name: &str, count: usize| Device {
            kind: Some(device::Kind::Net(NetDevice {
                scope: None,
                name: name.to_owned(),
                network: network.id.clone(),
                address: None,
                egress: None,
                names: names(count),
            })),
        };
        over_the_names(
            machines
                .create(machine::CreateRequest {
                    devices: [oci(32).devices, vec![named_net("eth5", 17)]].concat(),
                    ..oci(32)
                })
                .await
                .unwrap_err(),
        );
        over_the_names(
            machines
                .plug(machine::PlugRequest {
                    machine: placed.id.clone(),
                    device: Some(named_net("eth5", 17)),
                })
                .await
                .unwrap_err(),
        );
        for machine in [placed.id.clone(), "mch_none".to_owned()] {
            over_the_names(
                machines
                    .names(machine::NamesRequest {
                        machine,
                        net: "eth0".to_owned(),
                        names: names(17),
                    })
                    .await
                    .unwrap_err(),
            );
        }
        let names_of = |placed: &virtax_cluster::proto::Placed, name: &str| {
            placed
                .shape
                .iter()
                .flat_map(|shape| &shape.devices)
                .find_map(|device| match &device.kind {
                    Some(device::Kind::Net(net)) if net.name == name => Some(net.names.clone()),
                    _ => None,
                })
        };
        let plugged = machines
            .plug(machine::PlugRequest {
                machine: placed.id.clone(),
                device: Some(named_net("eth5", 16)),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(names_of(&plugged, "eth5"), Some(names(16)));
        let set = machines
            .names(machine::NamesRequest {
                machine: placed.id.clone(),
                net: "eth0".to_owned(),
                names: names(16),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(names_of(&set, "eth0"), Some(names(16)));

        let ruled = |rules: Vec<Rule>| {
            Some(Egress {
                egress: Some(egress::Egress::Rules(Rules { rules })),
            })
        };
        let to = |to: &str, ports: Vec<u32>| Rule {
            to: to.to_owned(),
            ports: ports
                .into_iter()
                .map(|port| PortOrRange {
                    port_or_range: Some(port_or_range::PortOrRange::Port(port)),
                })
                .collect(),
            ..Default::default()
        };
        let unreadable = || vec![to("10.8.0.0/16", Vec::new()), to("nope", Vec::new())];
        let counted = |count: u32| {
            (0..count)
                .map(|at| to("10.0.0.0/8", vec![1000 + at]))
                .collect::<Vec<_>>()
        };
        let netted = |egress: Option<Egress>, names: Vec<String>| Device {
            kind: Some(device::Kind::Net(NetDevice {
                scope: None,
                name: "eth6".to_owned(),
                network: network.id.clone(),
                address: None,
                egress,
                names,
            })),
        };
        let not_read = |refused: tonic::Status, rule: u32, what: rule_not_read::What| {
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
            let detail: RuleNotRead =
                virtax_program::failure_detail(&refused, "virtax.machine.RuleNotRead")
                    .expect("the refusal says which rule");
            assert_eq!((detail.rule, detail.what()), (rule, what));
        };
        let not_a_name = |refused: tonic::Status, name: &str| {
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
            let detail: NotAName =
                virtax_program::failure_detail(&refused, "virtax.machine.NotAName")
                    .expect("the refusal names the name");
            assert_eq!(detail.name, name);
        };
        let creating = |device: Device, name: &str| machine::CreateRequest {
            devices: [oci(32).devices, vec![device]].concat(),
            described: named(name),
            ..oci(32)
        };
        not_read(
            machines
                .create(creating(netted(ruled(unreadable()), names(17)), "counted"))
                .await
                .unwrap_err(),
            1,
            rule_not_read::What::To,
        );
        for machine in [placed.id.clone(), "mch_none".to_owned()] {
            not_read(
                machines
                    .plug(machine::PlugRequest {
                        machine,
                        device: Some(netted(ruled(unreadable()), names(17))),
                    })
                    .await
                    .unwrap_err(),
                1,
                rule_not_read::What::To,
            );
        }
        let past = [counted(32), vec![to("10.0.0.0/8", vec![70000])]].concat();
        not_read(
            machines
                .create(creating(netted(ruled(past), Vec::new()), "counted"))
                .await
                .unwrap_err(),
            32,
            rule_not_read::What::Ports,
        );
        let bad_names = [names(15), vec!["a_b".to_owned()]].concat();
        not_a_name(
            machines
                .create(creating(netted(None, bad_names.clone()), &"n".repeat(129)))
                .await
                .unwrap_err(),
            "a_b",
        );
        over_the_names(
            machines
                .create(creating(
                    netted(
                        None,
                        [bad_names.clone(), vec!["x.internal".to_owned()]].concat(),
                    ),
                    "counted",
                ))
                .await
                .unwrap_err(),
        );
        not_a_name(
            machines
                .names(machine::NamesRequest {
                    machine: "mch_none".to_owned(),
                    net: "eth0".to_owned(),
                    names: bad_names,
                })
                .await
                .unwrap_err(),
            "a_b",
        );
        over_the_rules(
            &machines
                .egress(machine::EgressRequest {
                    machine: placed.id.clone(),
                    net: "eth0".to_owned(),
                    egress: ruled(counted(33)),
                })
                .await
                .unwrap_err(),
        );
        not_read(
            machines
                .egress(machine::EgressRequest {
                    machine: "mch_none".to_owned(),
                    net: "eth0".to_owned(),
                    egress: ruled([unreadable(), counted(33)].concat()),
                })
                .await
                .unwrap_err(),
            1,
            rule_not_read::What::To,
        );
        let kept = machines
            .names(machine::NamesRequest {
                machine: placed.id.clone(),
                net: "eth0".to_owned(),
                names: vec!["Web.Internal.".to_owned()],
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            names_of(&kept, "eth0"),
            Some(vec!["web.internal".to_owned()])
        );
    })
    .await
    .expect("the test ends in time");
}

#[tokio::test]
async fn a_most_that_gives_one_half_lets_that_half_grow_and_keeps_the_other_at_its_start() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = start(&config);
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .unwrap();
        let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
        let mut up = NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry());
        ClusterClient::with_interceptor(api.clone(), proof.clone())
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
            .unwrap();
        up.usage(UsageRequest {
            from: "worker-0".to_owned(),
            build: virtax_cluster::BUILD.to_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
        let disks = DiskClient::with_interceptor(api.clone(), proof.clone());
        let creating = MachineClient::with_interceptor(api.clone(), proof.clone());
        let mut machines = MachineClient::with_interceptor(api.clone(), proof.clone());
        let running_with = async |most: virtax_machine::proto::MostGiven| {
            let disk = disks
                .clone()
                .create(disk::CreateRequest {
                    size: 1 << 30,
                    described: None,
                })
                .await
                .unwrap()
                .into_inner();
            report(
                &mut up.clone(),
                reported::Reported::Ready(ReadyDisk {
                    disk: disk.id.clone(),
                    size: 0,
                    says: None,
                }),
            )
            .await;
            let placed = creating
                .clone()
                .create(machine::CreateRequest {
                    start: Some(Start {
                        from: Some(start::From::Oci(Box::new(FromOci {
                            disk: disk.id,
                            size: Some(Size {
                                cpus: 1,
                                memory: 1 << 30,
                                most: Some(most),
                            }),
                            inside: Some(Inside {
                                run: Some(Run {
                                    command: vec!["sleep".to_owned()],
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }),
                        }))),
                    }),
                    on: Some("worker-0".to_owned()),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            report(
                &mut up.clone(),
                reported::Reported::Transition(Transition {
                    machine: placed.id.clone(),
                    to: Phase::Running as i32,
                    on: String::new(),
                }),
            )
            .await;
            placed
        };
        let resize =
            |machine: &str, cpus: Option<u32>, memory: Option<u64>| machine::ResizeRequest {
                machine: machine.to_owned(),
                cpus,
                memory,
            };
        let over_most = |refused: tonic::Status| {
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
            let detail: virtax_machine::proto::OverMost =
                virtax_program::failure_detail(&refused, "virtax.machine.OverMost")
                    .expect("the refusal says how far the machine grows");
            detail.most.expect("the most it grows to")
        };
        let step = 128 << 20;

        let cpus_only = running_with(virtax_machine::proto::MostGiven {
            cpus: Some(4),
            memory: None,
        })
        .await;
        let grown = machines
            .resize(resize(&cpus_only.id, Some(2), None))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(grown.shape.as_ref().map(|shape| shape.cpus), Some(2));
        let most = over_most(
            machines
                .resize(resize(&cpus_only.id, None, Some((1 << 30) + step)))
                .await
                .unwrap_err(),
        );
        assert_eq!((most.cpus, most.memory), (4, 1 << 30));

        let memory_only = running_with(virtax_machine::proto::MostGiven {
            cpus: None,
            memory: Some(2 << 30),
        })
        .await;
        let grown = machines
            .resize(resize(&memory_only.id, None, Some((1 << 30) + step)))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            grown.shape.as_ref().map(|shape| shape.memory),
            Some((1 << 30) + step)
        );
        let most = over_most(
            machines
                .resize(resize(&memory_only.id, Some(2), None))
                .await
                .unwrap_err(),
        );
        assert_eq!((most.cpus, most.memory), (1, 2 << 30));
    })
    .await
    .expect("the test ends in time");
}

/// The name of a member, worker or ingress.
fn member_named(member: &virtax_cluster::proto::Member) -> String {
    match member.node.as_ref().and_then(|node| node.kind.as_ref()) {
        Some(learner::Kind::Worker(worker)) => worker.name.clone(),
        Some(learner::Kind::Ingress(ingress)) => ingress.name.clone(),
        None => String::new(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_service_answers_for_the_members_it_holds_in_the_order_they_joined() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = start(&config);
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
        for (name, at) in [("wb", "127.0.0.2"), ("wa", "127.0.0.3")] {
            cluster
                .join(cluster::JoinRequest {
                    node: Some(Learner {
                        kind: Some(learner::Kind::Worker(Worker {
                            name: name.to_owned(),
                            at: at.to_owned(),
                        })),
                    }),
                    applies: Some(virtax_cluster::APPLIES),
                })
                .await
                .unwrap();
        }
        let listed: Vec<String> = cluster
            .nodes(cluster::NodesRequest {})
            .await
            .unwrap()
            .into_inner()
            .members
            .iter()
            .map(member_named)
            .collect();
        assert_eq!(listed, ["wb", "wa"], "the members in the order they joined");
        let found = cluster
            .node(cluster::NodeRequest {
                node: "wa".to_owned(),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(
            matches!(
                &found.node,
                Some(cluster::node_answer::Node::Member(member)) if member_named(member) == "wa"
            ),
            "{found:?}"
        );
        let drained = cluster
            .drain(cluster::DrainRequest {
                node: "wb".to_owned(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(member_named(&drained), "wb");
        assert_eq!(
            drained.membership(),
            virtax_cluster::proto::Membership::Drained,
            "a worker with nothing on it drains at once"
        );
        let missing = cluster
            .node(cluster::NodeRequest {
                node: "nobody".to_owned(),
            })
            .await
            .unwrap_err();
        assert_eq!(missing.code(), Code::NotFound);
    })
    .await
    .expect("the test finishes within two minutes");
}

/// Disks made out of the order of their ids, asked of the service itself:
/// it answers each by its id, lists them in the order they were made, and
/// waits for one until it is ready, all from the disks the cluster holds.
#[tokio::test]
async fn the_disk_service_answers_from_the_disks_the_cluster_holds_in_the_order_they_were_made() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = start(&config);
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .unwrap();
        let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
        let mut up =
            NodesClient::with_interceptor(nodes_at.clone(), NodeProof::new(Some(&key)).carry());
        ClusterClient::with_interceptor(api.clone(), proof.clone())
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
            .unwrap();

        let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
        let mut made: Vec<String> = Vec::new();
        while made.len() < 2 || made.is_sorted() {
            assert!(made.len() < 16, "ids are minted at random: {made:?}");
            let disk = disks
                .create(disk::CreateRequest {
                    size: 1 << 30,
                    described: None,
                })
                .await
                .unwrap()
                .into_inner();
            made.push(disk.id);
        }

        let listed: Vec<String> = disks
            .list(disk::ListRequest::default())
            .await
            .unwrap()
            .into_inner()
            .disks
            .into_iter()
            .map(|disk| disk.id)
            .collect();
        assert_eq!(listed, made, "in the order they were made, not by id");
        for id in &made {
            let got = disks
                .get(disk::GetRequest { disk: id.clone() })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(&got.id, id);
        }
        let missing = disks
            .get(disk::GetRequest {
                disk: "dsk_none".to_owned(),
            })
            .await
            .unwrap_err();
        assert_eq!(missing.code(), Code::NotFound);

        let first = made[0].clone();
        report(
            &mut up,
            reported::Reported::Ready(ReadyDisk {
                disk: first.clone(),
                size: 0,
                says: None,
            }),
        )
        .await;
        let ready = disks
            .ready(disk::ReadyRequest {
                disk: first.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!((ready.id, ready.ready), (first, true));
        let missing = disks
            .ready(disk::ReadyRequest {
                disk: "dsk_none".to_owned(),
            })
            .await
            .unwrap_err();
        assert_eq!(missing.code(), Code::NotFound);
    })
    .await
    .expect("the test finishes in time");
}

/// Machines made until their ids are out of the order they were made in:
/// the list, a get of each, the unused disks and a secret's users are read
/// through the services from the tables, in the order they were made.
#[tokio::test]
async fn machines_are_answered_through_the_services_in_the_order_they_were_made() {
    use virtax_machine::proto::{EnvValue, Environment, env_value};
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = start(&config);
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .unwrap();
        let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
        let mut up = NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry());
        let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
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
            .unwrap();
        tokio::time::timeout(PATIENCE, async {
            loop {
                up.usage(UsageRequest {
                    from: "worker-0".to_owned(),
                    usage: None,
                    build: virtax_cluster::BUILD.to_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
                let answer = cluster
                    .node(cluster::NodeRequest {
                        node: "worker-0".to_owned(),
                    })
                    .await
                    .unwrap()
                    .into_inner();
                if let Some(cluster::node_answer::Node::Member(member)) = answer.node
                    && member.health() == Health::Alive
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .expect("the worker is alive in time");
        let mut secrets = SecretClient::with_interceptor(api.clone(), proof.clone());
        let store = secrets
            .create_store(secret::CreateStoreRequest {
                secrets: [("TOKEN".to_owned(), b"t0ken".to_vec())].into(),
                described: named("app"),
            })
            .await
            .unwrap()
            .into_inner();
        let token = SecretRef {
            store: store.id.clone(),
            name: "TOKEN".to_owned(),
        };
        let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
        let mut machines = MachineClient::with_interceptor(api.clone(), proof.clone());
        let mut made: Vec<(String, String)> = Vec::new();
        while made.len() < 2 || made.windows(2).all(|pair| pair[0].0 < pair[1].0) {
            assert!(
                made.len() < 12,
                "ids out of order come within a few machines"
            );
            let disk = disks
                .create(disk::CreateRequest {
                    size: 1 << 30,
                    described: None,
                })
                .await
                .unwrap()
                .into_inner();
            report(
                &mut up,
                reported::Reported::Ready(ReadyDisk {
                    disk: disk.id.clone(),
                    size: 0,
                    says: None,
                }),
            )
            .await;
            let placed = machines
                .create(machine::CreateRequest {
                    start: Some(Start {
                        from: Some(start::From::Oci(Box::new(FromOci {
                            disk: disk.id.clone(),
                            size: Some(Size {
                                cpus: 1,
                                memory: 1 << 28,
                                most: None,
                            }),
                            inside: Some(Inside {
                                run: Some(Run {
                                    command: vec!["sleep".to_owned(), "infinity".to_owned()],
                                    ..Default::default()
                                }),
                                environment: Some(Environment {
                                    env: [(
                                        "TOKEN".to_owned(),
                                        EnvValue {
                                            env_value: Some(env_value::EnvValue::Secret(
                                                token.clone(),
                                            )),
                                        },
                                    )]
                                    .into(),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }),
                        }))),
                    }),
                    described: None,
                    devices: Vec::new(),
                    on: None,
                })
                .await
                .unwrap()
                .into_inner();
            made.push((placed.id, disk.id));
        }
        let ids: Vec<String> = made.iter().map(|(id, _)| id.clone()).collect();
        let listed = |machine::ListAnswer { machines, .. }: machine::ListAnswer| -> Vec<String> {
            machines.into_iter().map(|placed| placed.id).collect()
        };
        assert_eq!(
            listed(
                machines
                    .list(machine::ListRequest::default())
                    .await
                    .unwrap()
                    .into_inner()
            ),
            ids,
            "the list, in the order they were made"
        );
        assert_eq!(
            listed(
                machines
                    .list(machine::ListRequest {
                        on: Some("worker-0".to_owned()),
                        ..Default::default()
                    })
                    .await
                    .unwrap()
                    .into_inner()
            ),
            ids,
            "the list of a worker's machines, in the order they were made"
        );
        for id in &ids {
            let got = machines
                .get(machine::GetRequest {
                    machine: id.clone(),
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(&got.id, id, "a get finds it");
        }
        let unused: Vec<String> = disks
            .list(disk::ListRequest {
                unused: Some(true),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .disks
            .into_iter()
            .map(|disk| disk.id)
            .collect();
        assert!(
            made.iter().all(|(_, disk)| !unused.contains(disk)),
            "a machine's disk is in use: {unused:?}"
        );
        let mut users = ids.clone();
        users.sort();
        assert_eq!(
            secrets
                .get(secret::GetRequest {
                    secret: Some(token.clone()),
                })
                .await
                .unwrap()
                .into_inner()
                .used_by,
            users,
            "every machine that names the secret"
        );
    })
    .await
    .expect("the test finishes within two minutes");
}
