//! A storage server that starts with a store new to it, under a machine
//! running here: the machine's disk, open here and not in that store, is not
//! served, whatever the pool has of it; the worker stops the machine and holds the disk,
//! a start of it fails, its points still make machines, and removing it
//! frees the disk.

use super::*;

/// What the storage server's store keeps: whether it is new, and the live
/// layers it does not serve, with their volumes.
fn store_of(staged: &Staged) -> (bool, toml::Table) {
    let kept: toml::Table =
        std::fs::read_to_string(staged.directory.path().join("local").join("store"))
            .expect("the store has an identity")
            .parse()
            .expect("the identity reads");
    let behind = kept
        .get("behind")
        .and_then(|behind| behind.as_table())
        .cloned()
        .unwrap_or_default();
    (kept["fresh"].as_bool().expect("fresh or not"), behind)
}

async fn until(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(PATIENCE, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_store_is_emptied_under_it_is_stopped_and_its_disk_is_never_served_empty() {
    let mut staged = Staged::up(42).await;
    until("the store, new at the start, is known", || {
        !store_of(&staged).0
    })
    .await;
    assert!(
        store_of(&staged).1.is_empty(),
        "a new store on a worker where nothing is open refuses nothing"
    );
    staged.machine("mch-kept", SMALL).await;
    staged.capture("mch-kept", "pnt-kept").await;
    let saved = staged.states.last("mch-kept").expect("a state");

    staged.restart_storage(true).await;
    staged.until_phase("mch-kept", model::Phase::Stopped).await;
    assert!(
        crate::waiting::reason(&MachineId::from("mch-kept"), crate::waiting::Source::Lost)
            .is_some_and(|why| why.contains("it was stopped") && why.contains("dsk-mch-kept")),
        "why it stopped is said at the stop, without a start: {:?}",
        crate::waiting::reason(&MachineId::from("mch-kept"), crate::waiting::Source::Lost)
    );
    until("the emptied store is known", || !store_of(&staged).0).await;
    let behind = store_of(&staged).1;
    assert_eq!(
        behind
            .values()
            .filter_map(|volume| volume.as_str())
            .collect::<Vec<_>>(),
        ["dsk-mch-kept"],
        "the machine's disk is not served: {behind:?}"
    );
    assert!(
        !behind.keys().any(|live| staged
            .directory
            .path()
            .join("local")
            .join("layers")
            .join(live)
            .exists()),
        "its live layer is never opened in the new store"
    );
    let held = |staged: &Staged| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-mch-kept"))
            .and_then(|found| found.held.clone())
    };
    assert_eq!(
        held(&staged).as_deref(),
        Some("worker-0"),
        "the stopped machine's disk stays held here"
    );

    staged
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: "mch-kept".into(),
                on: String::new(),
            },
        ))
        .await;
    until("the start says why it fails", || {
        worker_says("mch-kept").is_some_and(|why| why.contains("not in the server's store"))
    })
    .await;
    assert_eq!(
        staged.placed("mch-kept").map(|placed| placed.phase()),
        Some(model::Phase::Stopped),
        "a start of the machine fails"
    );

    staged
        .start_from("mch-from-point", "pnt-kept", &saved)
        .await;

    staged.stop_and_remove("mch-kept").await;
    let freed = tokio::time::timeout(PATIENCE, async {
        while !(store_of(&staged).1.is_empty() && held(&staged).is_none()) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        freed.is_ok(),
        "the removal frees the disk: the store refuses {:?}, the disk is held by {:?}",
        store_of(&staged).1,
        held(&staged)
    );
    staged.down().await;
}

/// The worker started again, the storage server left up, after it stopped a
/// machine whose disk is not served: it knows nothing of that disk until the
/// new link says so, and lets nothing go before it has, so the disk stays
/// held here and refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_started_again_never_lets_a_disk_not_served_go() {
    let mut staged = Staged::up(43).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-again", SMALL).await;
    staged.restart_storage(true).await;
    staged.until_phase("mch-again", model::Phase::Stopped).await;
    until("the disk is refused", || !store_of(&staged).1.is_empty()).await;
    let held = |staged: &Staged| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-mch-again"))
            .and_then(|found| found.held.clone())
    };
    for _ in 0..3 {
        staged.restart_worker().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            store_of(&staged).1.len(),
            1,
            "the disk is still refused after the worker started again"
        );
        assert_eq!(
            held(&staged).as_deref(),
            Some("worker-0"),
            "the disk is still held here after the worker started again"
        );
    }
    staged.down().await;
}

/// A machine stopped while its storage server is down: the Drop of its disk
/// is cut, and given again as the link opens, before the worker names what
/// is open here, to a server started on an emptied store. The Drop is
/// refused, the disk stays held here and not served, and the machine is
/// stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_drop_cut_by_a_restart_on_an_emptied_store_leaves_the_disk_held() {
    let mut staged = Staged::up(44).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-cut-drop", SMALL).await;
    staged.stop_storage().await;
    staged
        .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: "mch-cut-drop".into(),
            force: true,
            grace: 0,
        }))
        .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    staged.start_storage(true);
    staged
        .until_phase("mch-cut-drop", model::Phase::Stopped)
        .await;
    until("the disk is refused", || {
        store_of(&staged)
            .1
            .values()
            .any(|volume| volume.as_str() == Some("dsk-mch-cut-drop"))
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-mch-cut-drop"))
            .and_then(|found| found.held.clone())
            .as_deref(),
        Some("worker-0"),
        "the disk stays held here"
    );
    staged.down().await;
}

/// The store that comes back, under a worker that runs on: the real store
/// set aside (a disk that did not mount), the server started on an empty
/// one, which refuses the disk and stops the machine; then the real store
/// in its place again and the server started on it. What the server said
/// on the link before is not believed: nothing is refused, and the machine
/// starts again on its store. (Thanks to vf-s3a's read of #1447.)
#[tokio::test(flavor = "multi_thread")]
async fn the_store_that_comes_back_under_a_running_worker_starts_the_machine_again() {
    let mut staged = Staged::up(45).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-back", SMALL).await;
    let local = staged.directory.path().join("local");
    let aside = staged.directory.path().join("local-aside");

    staged.stop_storage().await;
    std::fs::rename(&local, &aside).unwrap();
    staged.start_storage(false);
    staged.until_phase("mch-back", model::Phase::Stopped).await;
    until("the disk is refused", || !store_of(&staged).1.is_empty()).await;

    staged.stop_storage().await;
    std::fs::remove_dir_all(&local).unwrap();
    std::fs::rename(&aside, &local).unwrap();
    staged.start_storage(false);
    staged
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: "mch-back".into(),
                on: String::new(),
            },
        ))
        .await;
    staged.until_phase("mch-back", model::Phase::Running).await;
    let (fresh, behind) = store_of(&staged);
    assert!(!fresh, "the store that came back is the one the server had");
    assert!(
        behind.is_empty(),
        "nothing of the empty store's marks follows"
    );
    staged.down().await;
}

/// A disk plugged onto a running machine while its worker's store is new and
/// the worker's KnownStore is on its way: made before, never opened, nothing
/// of it written here. The machine's own disk, served before, is refused by
/// the new store as it must be; the plugged one is never named to it, and is
/// not refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_plugged_while_known_store_is_on_its_way_is_not_refused() {
    let mut staged = Staged::up(47).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-window", SMALL).await;
    staged.disk("dsk-plugged", SMALL).await;
    staged.stop_storage().await;
    staged.between.known_held.store(true, Ordering::SeqCst);
    staged.start_storage(true);
    let identity = staged.directory.path().join("local").join("store");
    until("the emptied store is new", || {
        identity.exists() && store_of(&staged).0
    })
    .await;
    staged
        .propose(cluster::change::Change::PlugDevice(cluster::PlugDevice {
            machine: "mch-window".into(),
            device: Some(cluster::NewDevice {
                kind: Some(cluster::new_device::Kind::Block(model::BlockDevice {
                    name: "data".into(),
                    disk: "dsk-plugged".into(),
                    mount_at: None,
                })),
            }),
        }))
        .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(store_of(&staged).0, "the KnownStore is still held");
    staged.between.known_held.store(false, Ordering::SeqCst);

    let refused = |staged: &Staged, disk: &str| {
        store_of(staged)
            .1
            .values()
            .any(|volume| volume.as_str() == Some(disk))
    };
    until("the machine's own disk is refused", || {
        refused(&staged, "dsk-mch-window")
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !refused(&staged, "dsk-plugged"),
        "the disk plugged in the window is not refused: {:?}",
        store_of(&staged).1
    );
    staged.down().await;
}

/// What a machine's storage server served is on this worker's disk before
/// the machine runs: so a worker gone at any moment after (a crash), started
/// again over an emptied store, names the disk to the new store, which
/// refuses it. A KnownStore never skips a disk that could have been written
/// here.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_served_is_kept_as_served_before_its_machine_runs() {
    let mut staged = Staged::up(48).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-served", SMALL).await;
    let held: serde_json::Value = serde_json::from_slice(
        &std::fs::read(staged.directory.path().join("held.json")).expect("the held file"),
    )
    .expect("it reads");
    assert_eq!(
        held["mch-served"]["served"],
        serde_json::json!(["dsk-mch-served"]),
        "the disk is kept as served once the machine runs: {held}"
    );

    staged.stop_worker().await;
    staged.restart_storage(true).await;
    staged.start_worker();
    let identity = staged.directory.path().join("local").join("store");
    until("the disk is refused by the new store", || {
        identity.exists()
            && store_of(&staged)
                .1
                .values()
                .any(|volume| volume.as_str() == Some("dsk-mch-served"))
    })
    .await;
    staged.down().await;
}

/// A second disk of a machine whose store is emptied under it: both disks
/// are refused and the machine stopped. The second is unplugged from the
/// stopped machine and removed alone, with the machine kept: it is let go
/// as removed, so the store refuses it no longer, and the machine's own disk
/// stays refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_not_served_removed_alone_is_let_go() {
    let mut staged = Staged::up(46).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-plugged", SMALL).await;
    staged.disk("dsk-data", SMALL).await;
    staged
        .propose(cluster::change::Change::PlugDevice(cluster::PlugDevice {
            machine: "mch-plugged".into(),
            device: Some(cluster::NewDevice {
                kind: Some(cluster::new_device::Kind::Block(model::BlockDevice {
                    name: "data".into(),
                    disk: "dsk-data".into(),
                    mount_at: None,
                })),
            }),
        }))
        .await;
    let open_here = |staged: &Staged| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-data"))
            .is_some_and(|volume| volume.open.as_deref() == Some("worker-0"))
    };
    until("the plugged disk is open here", || open_here(&staged)).await;
    // Served on the old store, and so named to the new one: a disk never
    // served there had nothing written to it, and a new store refuses
    // only what was.
    let held = staged.directory.path().join("held.json");
    until("the plugged disk is served", || {
        std::fs::read(&held)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .is_some_and(|held| {
                held["mch-plugged"]["served"]
                    .as_array()
                    .is_some_and(|served| served.iter().any(|disk| disk == "dsk-data"))
            })
    })
    .await;

    staged.restart_storage(true).await;
    staged
        .until_phase("mch-plugged", model::Phase::Stopped)
        .await;
    let refused = |staged: &Staged, disk: &str| {
        store_of(staged)
            .1
            .values()
            .any(|volume| volume.as_str() == Some(disk))
    };
    until("both disks are refused", || {
        refused(&staged, "dsk-mch-plugged") && refused(&staged, "dsk-data")
    })
    .await;

    staged
        .propose(cluster::change::Change::UnplugDevice(
            cluster::UnplugDevice {
                machine: "mch-plugged".into(),
                name: "data".into(),
            },
        ))
        .await;
    staged
        .propose(cluster::change::Change::RemoveDisk(cluster::RemoveDisk {
            disk: "dsk-data".into(),
        }))
        .await;
    until("the disk removed alone is refused no longer", || {
        !refused(&staged, "dsk-data")
    })
    .await;
    assert!(
        refused(&staged, "dsk-mch-plugged"),
        "the machine's own disk stays refused"
    );
    staged.down().await;
}
