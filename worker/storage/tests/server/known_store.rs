//! A storage server keeps an identity of its local store, and does not serve
//! a volume whose live layer, open on this worker, is not in a store new to
//! it, whatever the pool has of it.

use super::*;

/// The store's identity as kept in `local`.
fn store_of(local: &Path) -> (String, bool) {
    let kept: toml::Table = std::fs::read_to_string(local.join("store"))
        .expect("the store has an identity")
        .parse()
        .expect("the identity reads");
    (
        kept["id"].as_str().expect("an id").to_owned(),
        kept["fresh"].as_bool().expect("fresh or not"),
    )
}

/// The volume's record as `worker` answers it, open on no worker.
fn open_nowhere(to: answered::To) -> answered::To {
    match to {
        answered::To::Volume(mut answer) => {
            if let Some(volume) = answer.volume.as_mut() {
                volume.open = None;
            }
            answered::To::Volume(answer)
        }
        other => other,
    }
}

async fn start(local: &Path) -> Server {
    std::fs::create_dir_all(local).expect("the local store is made");
    let module = FakeModule::default();
    Server::start_in(
        module.clone(),
        Arc::new(module),
        None,
        Some(local.to_path_buf()),
    )
    .await
}

/// Attaches `volume` as a vmm does, answering the volume's record with
/// `record`, and answers whether it is served.
async fn attach(
    server: &Server,
    worker: &mut FakeWorker,
    volume: &str,
    record: impl Fn(answered::To) -> answered::To,
) -> Result<(), tonic::Status> {
    let attaching = tokio::spawn({
        let mut storage = server.storage();
        let volume = volume.to_owned();
        async move {
            storage
                .attach(AttachRequest {
                    volume,
                    r#as: "data".to_owned(),
                })
                .await
        }
    });
    let asked = worker.asked().await;
    let to = record(worker.cluster.volume(volume, 1 << 20));
    worker.answer(asked.question, to);
    attaching.await.expect("the attach runs").map(|_| ())
}

/// The next tell of `volume` not served, past any other tell.
async fn told_behind(worker: &mut FakeWorker, volume: &str) -> virtax_storage::TellBehind {
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let told::Told::Behind(behind) = worker.told().await
                && behind.volume == volume
            {
                return behind;
            }
        }
    })
    .await
    .expect("the worker is told the volume is not served")
}

/// A store emptied under a running machine, as a new disk or an emptied
/// directory leaves it, and the server started again: the volume the record
/// has open here is not in the store, and is refused,
/// never opened empty, on this start and on the next, before and after a
/// worker knows the store, until the volume is dropped for its machine's
/// removal.
#[tokio::test]
async fn a_volume_open_here_in_neither_a_new_store_nor_the_pool_is_refused_until_dropped() {
    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    let server = start(&local).await;
    let (store, fresh) = store_of(&local);
    assert!(fresh, "a store made in an empty place is new");
    let mut worker = server.talk().await;
    let refused = attach(&server, &mut worker, "disk-behind", |to| to)
        .await
        .expect_err("the volume is not served");
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused:?}");
    let behind = told_behind(&mut worker, "disk-behind").await;
    assert_eq!(behind.live, "disk-behind-live");
    drop(worker);
    server.stop().await;

    let server = start(&local).await;
    assert_eq!(
        store_of(&local),
        (store.clone(), true),
        "the same store, still new"
    );
    let mut worker = server.talk().await;
    told_behind(&mut worker, "disk-behind").await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-behind".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-behind", 1 << 20).await;
    let failed = tokio::time::timeout(PATIENCE, async {
        loop {
            if let told::Told::Failed(failed) = worker.told().await {
                return failed;
            }
        }
    })
    .await
    .expect("the warm fails");
    assert!(failed.why.contains("disk-behind-live"), "{}", failed.why);
    worker.order(ordered::Order::KnownStore(
        virtax_storage::OrderKnownStore {
            store: store.clone(),
            volumes: Vec::new(),
        },
    ));
    tokio::time::timeout(PATIENCE, async {
        while store_of(&local).1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a worker that knows the store makes it no longer new");
    drop(worker);
    server.stop().await;

    let server = start(&local).await;
    let mut worker = server.talk().await;
    told_behind(&mut worker, "disk-behind").await;
    attach(&server, &mut worker, "disk-behind", |to| to)
        .await
        .expect_err("still refused once the store is known");
    worker.order(ordered::Order::Drop(virtax_storage::OrderDrop {
        volume: "disk-behind".to_owned(),
        removed: true,
    }));
    worker.answer_volume("disk-behind", 1 << 20).await;
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let told::Told::Dropped(dropped) = worker.told().await
                && dropped.volume == "disk-behind"
            {
                return;
            }
        }
    })
    .await
    .expect("the volume is dropped");
    attach(&server, &mut worker, "disk-behind", open_nowhere)
        .await
        .expect("a volume dropped is served anew");
    drop(worker);
    server.stop().await;
}

/// A store new to the server on a worker where the record has nothing open
/// (one that just joined, or a place the installer made): what a machine
/// starts there is served, and nothing is refused.
#[tokio::test]
async fn a_new_store_where_nothing_is_open_refuses_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    std::fs::create_dir_all(&local).unwrap();
    let server = start(&local).await;
    assert!(store_of(&local).1);
    let mut worker = server.talk().await;
    attach(&server, &mut worker, "disk-new", open_nowhere)
        .await
        .expect("a volume open nowhere is served from a new store");
    drop(worker);
    server.stop().await;
}

/// A store a build before kept, with its layers and no identity: it is the
/// store the server had, never new, and a volume open here whose live layer
/// it holds is served as before.
#[tokio::test]
async fn a_store_kept_by_a_build_before_is_adopted_and_refuses_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    let server = start(&local).await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::KnownStore(
        virtax_storage::OrderKnownStore {
            store: store_of(&local).0,
            volumes: Vec::new(),
        },
    ));
    attach(&server, &mut worker, "disk-kept", open_nowhere)
        .await
        .expect("served");
    drop(worker);
    server.stop().await;
    std::fs::remove_file(local.join("store")).unwrap();
    assert!(local.join("layers").exists());

    let server = start(&local).await;
    assert!(
        !store_of(&local).1,
        "a store with layers and no identity is adopted"
    );
    let mut worker = server.talk().await;
    attach(&server, &mut worker, "disk-kept", |to| to)
        .await
        .expect("a volume open here whose layer the adopted store holds is served");
    drop(worker);
    server.stop().await;
}

/// A store moved whole to another place keeps its identity, and is the same
/// store: nothing is refused.
#[tokio::test]
async fn a_store_moved_whole_is_the_same_store() {
    let directory = tempfile::tempdir().unwrap();
    let (local, moved) = (
        directory.path().join("local"),
        directory.path().join("moved"),
    );
    let server = start(&local).await;
    let (store, _) = store_of(&local);
    let mut worker = server.talk().await;
    worker.order(ordered::Order::KnownStore(
        virtax_storage::OrderKnownStore {
            store: store.clone(),
            volumes: Vec::new(),
        },
    ));
    attach(&server, &mut worker, "disk-moved", open_nowhere)
        .await
        .expect("served");
    drop(worker);
    server.stop().await;
    std::fs::rename(&local, &moved).unwrap();

    let server = start(&moved).await;
    assert_eq!(store_of(&moved), (store, false));
    let mut worker = server.talk().await;
    attach(&server, &mut worker, "disk-moved", |to| to)
        .await
        .expect("the same store serves the volume open here");
    drop(worker);
    server.stop().await;
}

/// The store of a running machine as the build before keeps it, by that
/// build's own storage server (`VIRTAX_TRY_BEFORE_WORKER`, that build's
/// worker program), and this build started on it as a roll does: the store
/// is adopted, never new, and the volume open here is served.
#[tokio::test]
#[ignore = "runs the storage server of the build before: needs VIRTAX_TRY_BEFORE_WORKER (its worker program)"]
async fn a_store_the_build_before_wrote_is_adopted_and_its_volume_served() {
    let Ok(before) = std::env::var("VIRTAX_TRY_BEFORE_WORKER") else {
        println!("virtax-try: VIRTAX_TRY_BEFORE_WORKER is not given: nothing is tried");
        return;
    };
    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    let config = directory.path().join("storage.toml");
    std::fs::write(
        &config,
        format!(
            "node = \"worker-test\"\nlocal = \"{}\"\nqueues = 2\npush_before_stop_seconds = 1\n\n[pools.scratch]\nfile = \"{}\"\nsize = {POOL}\n",
            local.display(),
            directory.path().join("pool").display(),
        ),
    )
    .unwrap();
    let (blocks, link) = (
        directory.path().join("before-blocks.sock"),
        directory.path().join("before-link.sock"),
    );
    let mut server = std::process::Command::new(&before)
        .arg("storage")
        .arg("--config")
        .arg(&config)
        .arg("--blocks")
        .arg(&blocks)
        .arg("--link")
        .arg(&link)
        .spawn()
        .expect("the build before's storage server starts");
    tokio::time::timeout(PATIENCE, async {
        while !link.exists() || !blocks.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the build before's storage server listens");
    let mut worker = FakeWorker::open(&link).await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-before".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-before", 1 << 20).await;
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let told::Told::Warm(warm) = worker.told().await
                && warm.volume == "disk-before"
            {
                return;
            }
        }
    })
    .await
    .expect("the build before warms the volume");
    drop(worker);
    // SAFETY: the pid is of the child this test started and has not waited for.
    let ended = unsafe { libc::kill(i32::try_from(server.id()).unwrap(), libc::SIGTERM) };
    assert_eq!(
        ended, 0,
        "the build before's storage server is told to stop"
    );
    server.wait().unwrap();
    assert!(
        !local.join("store").exists(),
        "the build before names no store"
    );
    assert!(local.join("layers").exists());

    let module = FakeModule::default();
    let server = Server::start_in(
        module.clone(),
        Arc::new(module),
        Some(format!(
            "[pools.scratch]\nfile = \"{}\"\nsize = {POOL}\n",
            directory.path().join("pool").display()
        )),
        Some(local.clone()),
    )
    .await;
    assert!(
        !store_of(&local).1,
        "the store the build before kept is adopted, not new"
    );
    let mut worker = server.talk().await;
    attach(&server, &mut worker, "disk-before", |to| to)
        .await
        .expect("the volume open here is served from the adopted store");
    drop(worker);
    server.stop().await;
}

/// A local store that is not there, as a disk to be mounted there that is
/// not: the server does not start, and says so, naming it; it makes nothing.
#[tokio::test]
async fn a_server_whose_local_store_is_not_there_does_not_start() {
    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("not-mounted");
    let config = directory.path().join("storage.toml");
    std::fs::write(
        &config,
        format!(
            "node = \"worker-test\"\nlocal = \"{}\"\nqueues = 2\n\n[pools.scratch]\nfile = \"{}\"\nsize = {POOL}\n",
            local.display(),
            directory.path().join("pool").display(),
        ),
    )
    .unwrap();
    let served = tokio::time::timeout(
        PATIENCE,
        virtax_storage::serve(
            Config::load(&config).unwrap(),
            Arc::new(FakeModule::default()),
            &Sockets {
                blocks: directory.path().join("blocks.sock"),
                link: directory.path().join("link.sock"),
            },
            CancellationToken::new(),
        ),
    )
    .await
    .expect("the server answers at once");
    let refused = served.expect_err("the server does not start");
    let said = refused.to_string();
    assert!(
        said.contains("not-mounted") && said.contains("is not there"),
        "{said}"
    );
    assert!(!local.exists(), "nothing is made in its place");
}

/// A point cut by a restart: the volume's live layer frozen here and whole in
/// the pool, the cluster never told. The store is then new (emptied), and the
/// vmm attaches the volume before any worker knows the store: the frozen
/// layer is told again and a new live layer made here, new by construction,
/// with nothing of it ever in the old store: it is served, never refused.
#[tokio::test]
async fn a_point_cut_by_a_restart_and_attached_again_on_a_new_store_is_served() {
    let first = Server::start().await;
    let mut worker = first.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-cut".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-cut", 1 << 20).await;
    worker.order(ordered::Order::Freeze(virtax_storage::OrderFreeze {
        volume: "disk-cut".to_owned(),
        live: "disk-cut-live-2".to_owned(),
    }));
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let told::Told::Whole(whole) = worker.told().await
                && whole.layer
                    == Some(AnyLayer {
                        kind: Some(any_layer::Kind::Disk("disk-cut-live".to_owned())),
                    })
            {
                return;
            }
        }
    })
    .await
    .expect("the frozen layer is whole in the pool");
    let cluster = worker.cluster.clone();
    drop(worker);
    let pool = first.directory.path().join("pool");
    first.stop.cancel();
    first
        .served
        .await
        .expect("the fixture works")
        .expect("the fixture works");

    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    std::fs::create_dir_all(&local).unwrap();
    let module = FakeModule::default();
    let second = Server::start_in(
        module.clone(),
        Arc::new(module),
        Some(format!(
            "[pools.scratch]\nfile = \"{}\"\nsize = {POOL}\n",
            pool.display()
        )),
        Some(local.clone()),
    )
    .await;
    assert!(store_of(&local).1, "the store is new");
    let mut again = second.talk().await;
    again.cluster = cluster;
    attach(&second, &mut again, "disk-cut", |to| to)
        .await
        .expect("the volume of a cut point is served on a new store");
    assert!(
        !std::fs::read_to_string(local.join("store"))
            .unwrap()
            .contains("disk-cut"),
        "nothing of it is refused"
    );
    drop(again);
    second.stop().await;
    drop(first.directory);
}

/// A move's arrival on a worker whose store is new: the volume's record has
/// it open here and left by the worker it came from, its live layer carried
/// on from there, nothing of it ever in a store this server had: served.
#[tokio::test]
async fn a_volume_arriving_by_a_move_on_a_new_store_is_served() {
    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    let server = start(&local).await;
    assert!(store_of(&local).1);
    let mut worker = server.talk().await;
    attach(&server, &mut worker, "disk-arriving", |to| match to {
        answered::To::Volume(mut answer) => {
            if let Some(volume) = answer.volume.as_mut() {
                volume.left = Some(virtax_storage::LiveLeft {
                    layer: "disk-arriving-live".to_owned(),
                    end: 0,
                    sequence: 0,
                });
            }
            answered::To::Volume(answer)
        }
        other => other,
    })
    .await
    .expect("a volume left by the worker it came from is served on a new store");
    drop(worker);
    server.stop().await;
}

/// A Drop of a volume open here, on a store new to the server and before any
/// worker knows it, as a Drop cut by the restart is given again as the link
/// opens: its live layer is not in the store, and letting it go would let a
/// worker open it from what the pool has of it. It is refused, never told
/// dropped, and the volume is told not served.
#[tokio::test]
async fn a_drop_before_known_store_on_a_new_store_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    let server = start(&local).await;
    assert!(store_of(&local).1);
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Drop(virtax_storage::OrderDrop {
        volume: "disk-dropped".to_owned(),
        removed: false,
    }));
    worker.answer_volume("disk-dropped", 1 << 20).await;
    let mut said = Vec::new();
    let behind = tokio::time::timeout(PATIENCE, async {
        loop {
            match worker.told().await {
                told::Told::Behind(behind) if behind.volume == "disk-dropped" => return behind,
                told::Told::Dropped(dropped) => said.push(dropped.volume),
                _ => {}
            }
        }
    })
    .await
    .expect("the volume is told not served");
    assert_eq!(behind.live, "disk-dropped-live");
    while let Ok(told) = tokio::time::timeout(Duration::from_millis(300), worker.told()).await {
        if let told::Told::Dropped(dropped) = told {
            said.push(dropped.volume);
        }
    }
    assert!(said.is_empty(), "never told dropped: {said:?}");
    assert!(
        std::fs::read_to_string(local.join("store"))
            .unwrap()
            .contains("disk-dropped"),
        "the store keeps it refused"
    );
    drop(worker);
    server.stop().await;
}

/// What a Drop of `volume` came to: dropped, or failed with why.
async fn dropped_or_failed(worker: &mut FakeWorker, volume: &str) -> Result<(), String> {
    tokio::time::timeout(PATIENCE, async {
        loop {
            match worker.told().await {
                told::Told::Dropped(dropped) if dropped.volume == volume => return Ok(()),
                told::Told::Failed(virtax_storage::TellFailed {
                    order:
                        Some(Ordered {
                            order: Some(ordered::Order::Drop(drop)),
                            ..
                        }),
                    why,
                    ..
                }) if drop.volume == volume => return Err(why),
                _ => {}
            }
        }
    })
    .await
    .expect("the Drop is answered")
}

/// Orders `volume` dropped, for a removal of its machine or not, answers the
/// question of its record, and answers what the Drop came to.
async fn drop_for(worker: &mut FakeWorker, volume: &str, removed: bool) -> Result<(), String> {
    worker.order(ordered::Order::Drop(virtax_storage::OrderDrop {
        volume: volume.to_owned(),
        removed,
    }));
    worker.answer_volume(volume, 1 << 20).await;
    dropped_or_failed(worker, volume).await
}

/// Orders the store known with `volume` open here, answers the question of
/// its record, and waits until the store is no longer new.
async fn known_with(worker: &mut FakeWorker, local: &Path, volume: &str) {
    worker.order(ordered::Order::KnownStore(
        virtax_storage::OrderKnownStore {
            store: store_of(local).0,
            volumes: vec![volume.to_owned()],
        },
    ));
    worker.answer_volume(volume, 1 << 20).await;
    tokio::time::timeout(PATIENCE, async {
        while store_of(local).1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the store is known");
}

fn kept_refused(local: &Path, volume: &str) -> bool {
    std::fs::read_to_string(local.join("store"))
        .expect("the store has an identity")
        .contains(volume)
}

/// KnownStore's answer first, then a Drop not for a removal, as a Drop cut by
/// a restart and given again on the new link can meet the server after the
/// worker's KnownStore: the Drop is refused, the volume is told not served
/// again, and the store keeps it refused.
#[tokio::test]
async fn a_drop_after_known_store_refused_it_is_refused_unless_for_a_removal() {
    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    let server = start(&local).await;
    let mut worker = server.talk().await;
    known_with(&mut worker, &local, "disk-after").await;
    told_behind(&mut worker, "disk-after").await;
    let refused = drop_for(&mut worker, "disk-after", false)
        .await
        .expect_err("a Drop not for a removal is refused");
    assert!(refused.contains("disk-after"), "{refused}");
    assert!(
        kept_refused(&local, "disk-after"),
        "the store keeps it refused"
    );
    attach(&server, &mut worker, "disk-after", |to| to)
        .await
        .expect_err("still not served");

    drop_for(&mut worker, "disk-after", true)
        .await
        .expect("a Drop for its machine's removal lets it go");
    assert!(
        !kept_refused(&local, "disk-after"),
        "no longer refused once dropped"
    );
    drop(worker);
    server.stop().await;
}

/// The Drop's answer first, on a store still new, then KnownStore: a Drop not
/// for a removal is refused and the volume stays refused once the store is
/// known; a Drop for a removal lets it go at once, without opening it, and
/// KnownStore after it refuses nothing.
#[tokio::test]
async fn a_drop_before_known_store_is_refused_unless_for_a_removal() {
    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    let server = start(&local).await;
    let mut worker = server.talk().await;
    drop_for(&mut worker, "disk-stopped", false)
        .await
        .expect_err("a Drop not for a removal is refused");
    known_with(&mut worker, &local, "disk-stopped").await;
    assert!(
        kept_refused(&local, "disk-stopped"),
        "the store keeps it refused"
    );
    drop_for(&mut worker, "disk-stopped", false)
        .await
        .expect_err("refused again once the store is known");
    attach(&server, &mut worker, "disk-stopped", |to| to)
        .await
        .expect_err("still not served");
    drop(worker);
    server.stop().await;

    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    let server = start(&local).await;
    let mut worker = server.talk().await;
    drop_for(&mut worker, "disk-removed", true)
        .await
        .expect("a Drop for its machine's removal lets it go on a new store");
    assert!(!kept_refused(&local, "disk-removed"), "nothing is refused");
    assert!(store_of(&local).1, "the store is still new");
    drop(worker);
    server.stop().await;
}
