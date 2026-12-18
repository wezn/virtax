use super::*;
use crate::cluster::Local;
use crate::state::{Boot, Kept, MemoryLayer, Point, Shape, State, Volume};

fn point(of: &str, kept_in_pool: bool) -> Point {
    Point {
        of: MachineId::from(of),
        kept: Kept::ForCallers,
        shape: Shape {
            cpus: 1,
            memory: 64 << 20,
            boot: "root".into(),
            nets: Vec::new(),
        },
        boot: Boot::Firmware {
            firmware: "/firmware.fd".into(),
        },
        taken: None,
        kept_in_pool,
        segments: Vec::new(),
        disks: Vec::new(),
        ready: false,
        failed: false,
    }
}

fn told(told: wire::told::Told) -> wire::talk_answer::Said {
    wire::talk_answer::Said::Told(wire::Told { told: Some(told) })
}

/// What a storage server tells again on a new link that the cluster's state
/// shows already is not reported again, however much of it there is, so
/// that no disk's writes wait behind a replay of what the cluster knows;
/// what the state does not show is reported, for the cluster to apply.
#[tokio::test]
async fn what_the_cluster_shows_already_is_not_reported_again_when_it_is_told_again() {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || State::new(64 << 20, Vec::new()),
    )
    .unwrap();
    cluster
        .change(|state| {
            for at in 0..100 {
                state.points.insert(
                    PointId::from(format!("kept-{at}").as_str()),
                    point("m", true),
                );
                state.memory.insert(
                    MemoryLayerName::from(format!("whole-{at}").as_str()),
                    MemoryLayer {
                        size: 4096,
                        segments: Vec::new(),
                        whole: true,
                        here: ["worker-0".into()].into(),
                    },
                );
            }
            state.points.insert(PointId::from("new"), point("m", false));
            state.volumes.insert(
                VolumeName::from("dsk_a"),
                Volume {
                    size: 64 << 20,
                    frozen: vec!["dsk_a.1".into()],
                    live: Some("dsk_a.2".into()),
                    open: Some("worker-0".into()),
                    held: None,
                    left: None,
                },
            );
        })
        .unwrap();
    for at in 0..100 {
        hear(
            &cluster,
            &heard,
            told(wire::told::Told::Kept(wire::TellKept {
                point: format!("kept-{at}"),
                of: None,
            })),
        )
        .await;
        let layer = || {
            Some(wire::AnyLayer {
                kind: Some(wire::any_layer::Kind::Memory(format!("whole-{at}"))),
            })
        };
        hear(
            &cluster,
            &heard,
            told(wire::told::Told::Whole(wire::TellWhole {
                layer: layer(),
                of: None,
            })),
        )
        .await;
        hear(
            &cluster,
            &heard,
            told(wire::told::Told::Here(wire::TellHere {
                layer: format!("whole-{at}"),
            })),
        )
        .await;
    }
    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Frozen(wire::TellFrozen {
            volume: "dsk_a".into(),
            live: "dsk_a.2".into(),
        })),
    )
    .await;
    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Kept(wire::TellKept {
            point: "new".into(),
            of: None,
        })),
    )
    .await;
    assert_eq!(
        cluster.registered(),
        vec![Change::Kept {
            point: PointId::from("new"),
            of: None,
        }],
        "only what the state does not show is reported"
    );
    assert_eq!(
        heard.read(|heard| heard.kept.len()),
        101,
        "though this worker hears every point kept"
    );
}

fn sizes(fresh: bool) -> wire::talk_answer::Said {
    told(wire::told::Told::Sizes(wire::TellSizes {
        pools: Vec::new(),
        keeps_logs: true,
        store: "store-new".into(),
        fresh,
        answers_known_store: true,
    }))
}

/// A storage server's word that a KnownStore of `store` failed.
fn failed_known(store: &str) -> wire::talk_answer::Said {
    let order = Order::KnownStore {
        store: store.to_owned(),
        volumes: Vec::new(),
    };
    told(wire::told::Told::Failed(wire::TellFailed {
        order: Some(wire::Ordered {
            order: Some(ordered_wire(order, None).order.expect("an order")),
            trace: None,
        }),
        why: "the store's identity was not written".into(),
        ..Default::default()
    }))
}

/// A KnownStore the storage server fails (its identity not written, a pool
/// read that failed) is ordered again after a pause that grows with each
/// failure in a row, not at every look: warms wait while it is not answered,
/// and open once the store is told known.
#[tokio::test]
async fn a_known_store_that_fails_is_ordered_again_and_warms_open_after_it() {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || State::new(64 << 20, Vec::new()),
    )
    .unwrap();
    hear(&cluster, &heard, sizes(true)).await;
    assert!(heard.read(Heard::warms_wait), "a new store not known yet");
    let store = heard.take_fresh_store().expect("ordered once");
    let order = Order::KnownStore {
        store: store.clone(),
        volumes: Vec::new(),
    };
    assert_eq!(heard.take_fresh_store(), None, "once a link");

    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Failed(wire::TellFailed {
            order: Some(wire::Ordered {
                order: Some(ordered_wire(order, None).order.expect("an order")),
                trace: None,
            }),
            why: "the store's identity was not written".into(),
            ..Default::default()
        })),
    )
    .await;
    assert!(
        heard.read(Heard::warms_wait),
        "still waits: the store is not known"
    );
    assert_eq!(
        heard.take_fresh_store(),
        None,
        "not at the very next look: after a pause"
    );
    std::thread::sleep(Duration::from_millis(1100));
    assert_eq!(
        heard.take_fresh_store(),
        Some(store.clone()),
        "the failed KnownStore is ordered again after its pause"
    );

    hear(&cluster, &heard, failed_known(&store)).await;
    let pause = heard.read(|heard| {
        heard
            .store
            .as_ref()
            .and_then(|kept| kept.again_at)
            .map(|again_at| again_at.saturating_duration_since(Instant::now()))
    });
    assert!(
        pause.is_some_and(|pause| pause > Duration::from_millis(1500)),
        "a second failure in a row waits twice as long: {pause:?}"
    );
    assert_eq!(heard.take_fresh_store(), None);

    hear(&cluster, &heard, sizes(false)).await;
    assert!(
        !heard.read(Heard::warms_wait),
        "warms open once the store is known"
    );
}
