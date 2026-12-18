#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use std::time::Duration;

use fake::{Fake, failure};
use prost::Message;
use tokio_stream::StreamExt;
use tonic::Code;
use virtax::{
    Applies, Bytes, Conflict, Error, Health, Learner, Member, Membership, Node, Overcommit,
    Placement, Transport,
};
use virtax_client::api::cluster as api;
use virtax_cluster_proto as cluster;

fn a_worker(membership: cluster::Membership) -> cluster::Member {
    cluster::Member {
        endpoint: None,
        node: Some(cluster::Learner {
            kind: Some(cluster::learner::Kind::Worker(cluster::Worker {
                name: "worker-1".into(),
                at: "10.0.0.11".into(),
            })),
        }),
        membership: membership.into(),
        placement: Some(cluster::Placement::Excluded.into()),
        health: cluster::Health::Dead.into(),
        build: Some("b1".into()),
        cpus: Some(8),
        memory_total: Some(32 << 30),
        memory_in_use: Some(4 << 30),
        memory_given: Some(8 << 30),
        overcommit: Some(cluster::Overcommit {
            most: Some(cluster::overcommit::Most::Times(1.5)),
        }),
        memory_reclaimable: Some(1 << 30),
        memory_put_away: Some(0),
        put_away_room: Some(2 << 30),
        pool: Some(100 << 30),
        pool_free: Some(60 << 30),
        held: Some("its disk is full".into()),
        disk: Some(200 << 30),
        disk_used: Some(10 << 30),
        disk_unpushed: Some(1 << 20),
        disk_cached: Some(2 << 20),
        applies: Some(cluster::Applies { from: 1, to: 5 }),
    }
}

fn ingress() -> cluster::Member {
    cluster::Member {
        node: Some(cluster::Learner {
            kind: Some(cluster::learner::Kind::Ingress(cluster::Ingress {
                name: "ingress-1".into(),
                at: "10.0.0.21".into(),
            })),
        }),
        health: cluster::Health::Alive.into(),
        ..Default::default()
    }
}

fn control() -> cluster::Control {
    cluster::Control {
        name: "ctl-0".into(),
        at: "10.0.0.1".into(),
        build: Some("b1".into()),
        held: None,
        applies: Some(cluster::Applies { from: 1, to: 5 }),
        cpus: None,
        memory_total: None,
    }
}

#[tokio::test]
async fn each_node_call_sends_the_node_it_names_and_is_one_call() {
    let (fake, client) = Fake::start().await;
    fake.answer("Cluster.Drain", &a_worker(cluster::Membership::Draining));
    fake.answer("Cluster.Undrain", &a_worker(cluster::Membership::Serving));
    fake.answer("Cluster.Exclude", &a_worker(cluster::Membership::Serving));
    fake.answer("Cluster.Include", &a_worker(cluster::Membership::Serving));
    fake.answer("Cluster.Join", &ingress());
    fake.answer(
        "Cluster.Node",
        &api::NodeAnswer {
            node: Some(api::node_answer::Node::Control(control())),
        },
    );
    let node = client.node("worker-1");
    node.drain().await.unwrap();
    node.undrain().await.unwrap();
    node.exclude().await.unwrap();
    node.include().await.unwrap();
    node.leave().await.unwrap();
    node.get().await.unwrap();
    client
        .join(
            Learner::Ingress {
                name: "ingress-1".into(),
                at: "10.0.0.21".into(),
            },
            Some(Applies::new(1, 5)),
        )
        .await
        .unwrap();
    client
        .join(
            Learner::Worker {
                name: "worker-2".into(),
                at: "10.0.0.12".into(),
            },
            None,
        )
        .await
        .unwrap();
    client.nodes().await.unwrap();
    client.pool().await.unwrap();
    client.totals().await.unwrap();
    let asked: Vec<String> = fake
        .methods()
        .into_iter()
        .filter(|method| method != "Cluster.Leadership")
        .collect();
    assert_eq!(
        asked,
        [
            "Cluster.Drain",
            "Cluster.Undrain",
            "Cluster.Exclude",
            "Cluster.Include",
            "Cluster.Leave",
            "Cluster.Node",
            "Cluster.Join",
            "Cluster.Join",
            "Cluster.Nodes",
            "Cluster.Pool",
            "Cluster.Totals"
        ]
    );
    for method in [
        "Cluster.Drain",
        "Cluster.Undrain",
        "Cluster.Exclude",
        "Cluster.Include",
        "Cluster.Leave",
        "Cluster.Node",
    ] {
        let [asked] = fake.asked::<api::NodeRequest>(method).try_into().unwrap();
        assert_eq!(asked.node, "worker-1", "{method}");
    }
    let [first, second] = fake
        .asked::<api::JoinRequest>("Cluster.Join")
        .try_into()
        .unwrap();
    assert_eq!(
        first,
        api::JoinRequest {
            node: Some(cluster::Learner {
                kind: Some(cluster::learner::Kind::Ingress(cluster::Ingress {
                    name: "ingress-1".into(),
                    at: "10.0.0.21".into(),
                })),
            }),
            applies: Some(cluster::Applies { from: 1, to: 5 }),
        }
    );
    assert_eq!(
        second.applies, None,
        "what the node said itself, unless given"
    );
}

#[tokio::test]
async fn a_worker_an_ingress_node_and_a_control_node_read_back_whole() {
    let (fake, client) = Fake::start().await;
    fake.answer(
        "Cluster.Nodes",
        &api::NodesAnswer {
            controls: vec![control()],
            members: vec![a_worker(cluster::Membership::Drained), ingress()],
            leader: Some("ctl-0".into()),
        },
    );
    let nodes = client.nodes().await.unwrap();
    assert_eq!(
        nodes.leader.as_ref().map(|name| name.as_str()),
        Some("ctl-0")
    );
    let [ctl] = nodes.controls.as_slice() else {
        panic!("{nodes:?}")
    };
    assert_eq!(
        (ctl.name.as_str(), ctl.at.as_str(), ctl.build.as_deref()),
        ("ctl-0", "10.0.0.1", Some("b1"))
    );
    assert_eq!(ctl.applies, Some(Applies::new(1, 5)));
    let [Member::Worker(worker), Member::Ingress(ingress)] = nodes.members.as_slice() else {
        panic!("{nodes:?}")
    };
    assert_eq!(worker.name.as_str(), "worker-1");
    assert_eq!(
        (worker.membership, worker.placement, worker.health),
        (Membership::Drained, Placement::Excluded, Health::Dead)
    );
    assert_eq!(worker.cpus, Some(8));
    assert_eq!(worker.memory_total, Some(Bytes::gib(32)));
    assert_eq!(worker.memory_in_use, Some(Bytes::gib(4)));
    assert_eq!(worker.memory_given, Some(Bytes::gib(8)));
    assert_eq!(worker.memory_reclaimable, Some(Bytes::gib(1)));
    assert_eq!(worker.memory_put_away, Some(Bytes::new(0)));
    assert_eq!(worker.put_away_room, Some(Bytes::gib(2)));
    assert_eq!(
        (worker.pool, worker.pool_free),
        (Some(Bytes::gib(100)), Some(Bytes::gib(60)))
    );
    assert_eq!(
        (
            worker.disk,
            worker.disk_used,
            worker.disk_unpushed,
            worker.disk_cached
        ),
        (
            Some(Bytes::gib(200)),
            Some(Bytes::gib(10)),
            Some(Bytes::mib(1)),
            Some(Bytes::mib(2))
        )
    );
    assert_eq!(worker.overcommit, Some(Overcommit::Times(1.5)));
    assert_eq!(worker.held.as_deref(), Some("its disk is full"));
    assert_eq!(worker.applies, Some(Applies::new(1, 5)));
    assert_eq!(
        (ingress.name.as_str(), ingress.health),
        ("ingress-1", Health::Alive)
    );
    assert_eq!(nodes.members[1].name().as_str(), "ingress-1");

    fake.answer(
        "Cluster.Node",
        &api::NodeAnswer {
            node: Some(api::node_answer::Node::Member(cluster::Member {
                overcommit: Some(cluster::Overcommit {
                    most: Some(cluster::overcommit::Most::Disabled(true)),
                }),
                placement: None,
                ..a_worker(cluster::Membership::Serving)
            })),
        },
    );
    let Node::Member(Member::Worker(worker)) = client.node("worker-1").get().await.unwrap() else {
        panic!("a worker")
    };
    assert_eq!(worker.overcommit, Some(Overcommit::Disabled));
    assert_eq!(
        worker.placement,
        Placement::Included,
        "included unless said"
    );

    fake.answer("Cluster.Node", &api::NodeAnswer { node: None });
    let error = client.node("worker-1").get().await.unwrap_err();
    assert!(
        matches!(error, Error::Transport(Transport::Broken { .. })),
        "{error:?}"
    );
    fake.answer(
        "Cluster.Nodes",
        &api::NodesAnswer {
            members: vec![cluster::Member::default()],
            ..Default::default()
        },
    );
    let error = client.nodes().await.unwrap_err();
    assert!(
        matches!(error, Error::Transport(Transport::Broken { .. })),
        "{error:?}"
    );
    assert_eq!(
        std::error::Error::source(&error).unwrap().to_string(),
        "the answer leaves out node"
    );
}

#[tokio::test]
async fn the_pool_totals_and_who_leads_read_back_whole() {
    let (fake, client) = Fake::start().await;
    fake.answer(
        "Cluster.Pool",
        &api::PoolAnswer {
            volumes: vec![api::PoolVolumeSeen {
                volume: "nvme-0".into(),
                size: 1 << 40,
                used: 1 << 30,
                handed: 2 << 30,
                by: vec![api::PoolHandedTo {
                    node: "worker-1".into(),
                    handed: 2 << 30,
                    used: 1 << 30,
                }],
            }],
            reserve: 5 << 30,
        },
    );
    let pool = client.pool().await.unwrap();
    assert_eq!(pool.reserve, Bytes::gib(5));
    let [volume] = pool.volumes.as_slice() else {
        panic!("{pool:?}")
    };
    assert_eq!(
        (
            volume.volume.as_str(),
            volume.size,
            volume.used,
            volume.handed
        ),
        ("nvme-0", Bytes::tib(1), Bytes::gib(1), Bytes::gib(2))
    );
    let [by] = volume.by.as_slice() else {
        panic!("{volume:?}")
    };
    assert_eq!(
        (by.node.as_str(), by.handed, by.used),
        ("worker-1", Bytes::gib(2), Bytes::gib(1))
    );

    fake.answer(
        "Cluster.Totals",
        &api::Totals {
            workers: 3,
            machines: 7,
            cpus: 24,
            memory: 96 << 30,
            memory_used: 12 << 30,
            pool: 3 << 40,
            pool_used: 1 << 40,
        },
    );
    let totals = client.totals().await.unwrap();
    assert_eq!((totals.workers, totals.machines, totals.cpus), (3, 7, 24));
    assert_eq!(
        (totals.memory, totals.memory_used),
        (Bytes::gib(96), Bytes::gib(12))
    );
    assert_eq!(
        (totals.pool, totals.pool_used),
        (Bytes::tib(3), Bytes::tib(1))
    );

    let mut leaders = client.leadership().await.unwrap();
    let first = leaders.next().await.unwrap().unwrap();
    assert_eq!(first.name.as_str(), "ctl-0");
}

#[tokio::test]
async fn a_drain_waited_on_ends_when_the_worker_is_drained() {
    let (fake, client) = Fake::start().await;
    fake.answer("Cluster.Drain", &a_worker(cluster::Membership::Draining));
    fake.answer(
        "Cluster.Node",
        &api::NodeAnswer {
            node: Some(api::node_answer::Node::Member(a_worker(
                cluster::Membership::Draining,
            ))),
        },
    );
    let waiting = tokio::spawn({
        let client = client.clone();
        async move { client.node("worker-1").drain().wait().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    fake.state
        .emit(api::event::What::NodeHealth(api::NodeHealth {
            node: "worker-1".into(),
            to: api::node_health::To::Dead.into(),
        }));
    fake.state
        .emit(api::event::What::NodeMembership(api::NodeMembership {
            node: "worker-1".into(),
            to: api::node_membership::To::Draining.into(),
        }));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiting.is_finished(), "still draining");
    fake.answer(
        "Cluster.Node",
        &api::NodeAnswer {
            node: Some(api::node_answer::Node::Member(a_worker(
                cluster::Membership::Drained,
            ))),
        },
    );
    fake.state
        .emit(api::event::What::NodeMembership(api::NodeMembership {
            node: "worker-1".into(),
            to: api::node_membership::To::Drained.into(),
        }));
    let drained = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Member::Worker(worker) = drained else {
        panic!("a worker")
    };
    assert_eq!(worker.membership, Membership::Drained);
    let events = fake.asked::<api::EventsRequest>("Cluster.Events");
    assert_eq!(events[0].node.as_deref(), Some("worker-1"));
    let order: Vec<String> = fake
        .methods()
        .into_iter()
        .filter(|m| m != "Cluster.Leadership")
        .collect();
    assert_eq!(
        &order[..2],
        ["Cluster.Events", "Cluster.Drain"],
        "it follows the events from before it asks"
    );
}

#[tokio::test]
async fn a_node_whose_build_cannot_follow_is_refused_with_what_it_applies() {
    let (fake, client) = Fake::start().await;
    fake.fail(
        "Cluster.Join",
        failure(
            Code::FailedPrecondition,
            "the node's build cannot apply the rules the cluster has agreed to",
            "virtax.cluster.CannotFollow",
            cluster::CannotFollow {
                applies: Some(cluster::Applies { from: 1, to: 3 }),
                agreed: 4,
            }
            .encode_to_vec(),
        ),
    );
    let error = client
        .join(
            Learner::Worker {
                name: "worker-9".into(),
                at: "10.0.0.19".into(),
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Conflict(Conflict::CannotFollow { applies, agreed: 4 }) if *applies == Applies::new(1, 3)),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "the node's build cannot apply the rules the cluster has agreed to (applies 1-3, agreed 4)"
    );
}
