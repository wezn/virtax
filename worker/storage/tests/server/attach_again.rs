use super::*;

fn open_on(to: answered::To, node: &str) -> answered::To {
    match to {
        answered::To::Volume(mut answer) => {
            if let Some(volume) = answer.volume.as_mut() {
                volume.open = Some(node.to_owned());
            }
            answered::To::Volume(answer)
        }
        other => other,
    }
}

/// After a storage restart the running VMM can reopen its disk before
/// any Warm order. A worker restarted too needs the live layer to freeze
/// the right chain for a point or hibernation.
#[tokio::test]
async fn a_disk_reopened_by_its_vmm_is_told_warm_also_on_the_next_link() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    let attaching = tokio::spawn({
        let mut storage = server.storage();
        async move {
            storage
                .attach(AttachRequest {
                    volume: "disk-reopen".to_owned(),
                    r#as: "data".to_owned(),
                })
                .await
        }
    });
    let asked = worker.asked().await;
    worker.answer(
        asked.question,
        open_on(worker.cluster.volume("disk-reopen", 1 << 20), "worker-test"),
    );
    attaching.await.unwrap().expect("the VMM attaches again");
    let warm = told::Told::Warm(virtax_storage::TellWarm {
        volume: "disk-reopen".to_owned(),
        live: "disk-reopen-live".to_owned(),
        held: false,
    });
    assert_eq!(worker.told().await, warm);
    drop(worker);

    let mut again = server.talk().await;
    assert_eq!(again.told().await, warm);
    drop(again);
    server.stop().await;
}

#[tokio::test]
async fn a_volume_the_cluster_has_open_on_another_worker_is_not_served_to_a_vmm_that_attaches() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    let attaching = tokio::spawn({
        let mut storage = server.storage();
        async move {
            storage
                .attach(AttachRequest {
                    volume: "disk-elsewhere".to_owned(),
                    r#as: "data".to_owned(),
                })
                .await
        }
    });
    let asked = worker.asked().await;
    let to = open_on(
        worker.cluster.volume("disk-elsewhere", 1 << 20),
        "worker-other",
    );
    worker.answer(asked.question, to);
    let refused = attaching.await.unwrap().unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused:?}");
    let detail: virtax_storage::CannotServe =
        virtax_program::failure_detail(&refused, "virtax.storage.CannotServe").unwrap();
    assert_eq!(detail.volume, "disk-elsewhere");
    let socket = virtax_storage::vhost_socket(&server.blocks(), &"disk-elsewhere".into());
    assert!(!socket.exists(), "nothing is served for it");
    drop(worker);
    server.stop().await;
}

#[tokio::test]
async fn a_vmm_that_attaches_again_after_a_drop_that_was_called_off_is_served_at_once() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-back".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-back", 1 << 20).await;
    assert!(matches!(worker.told().await, told::Told::Warm(_)));
    let attach = || {
        let mut storage = server.storage();
        async move {
            storage
                .attach(AttachRequest {
                    volume: "disk-back".to_owned(),
                    r#as: "data".to_owned(),
                })
                .await
        }
    };
    attach().await.expect("the first attach is served");
    let socket = virtax_storage::vhost_socket(&server.blocks(), &"disk-back".into());
    assert!(socket.exists());

    worker.order(ordered::Order::Drop(virtax_storage::OrderDrop {
        volume: "disk-back".to_owned(),
        removed: false,
    }));
    assert!(matches!(worker.told().await, told::Told::Dropped(_)));
    assert!(!socket.exists(), "a drop ends what was served");

    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-back".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-back", 1 << 20).await;
    assert!(matches!(worker.told().await, told::Told::Warm(_)));
    let again = tokio::time::timeout(Duration::from_secs(5), attach())
        .await
        .expect("the attach is answered at once, with no question to the worker");
    again.expect("the same vmm attaches again and is served");
    assert!(
        socket.exists(),
        "the volume is served again at the same place"
    );
    drop(worker);
    server.stop().await;
}

/// A detach that names an earlier attachment of the volume, arriving after
/// the same vmm attached it again (with or without letting it go between),
/// lets go of nothing and says it was superseded; one that names the current
/// attachment, or none, lets it go.
#[tokio::test]
async fn a_late_detach_of_an_earlier_attachment_lets_go_of_no_later_one() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-twice".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-twice", 1 << 20).await;
    assert!(matches!(worker.told().await, told::Told::Warm(_)));
    let mut storage = server.storage();
    let attach = |storage: &mut StorageClient<Channel>| {
        let mut storage = storage.clone();
        async move {
            storage
                .attach(AttachRequest {
                    volume: "disk-twice".to_owned(),
                    r#as: "data".to_owned(),
                })
                .await
                .expect("served")
                .into_inner()
                .attachment
        }
    };
    let detach = |storage: &mut StorageClient<Channel>, attachment: u64| {
        let mut storage = storage.clone();
        async move {
            storage
                .detach(DetachRequest {
                    volume: "disk-twice".to_owned(),
                    attachment,
                })
                .await
        }
    };
    let first = attach(&mut storage).await;
    assert_ne!(first, 0, "an attachment is never numbered 0");
    let socket = virtax_storage::vhost_socket(&server.blocks(), &"disk-twice".into());
    let again = attach(&mut storage).await;
    assert!(
        again > first,
        "the vmm that has the volume attaches again under a new number"
    );
    let late = detach(&mut storage, first).await.unwrap().into_inner();
    assert!(
        late.superseded,
        "a detach of the number it had lets nothing go"
    );
    assert!(socket.exists(), "the same link is still served");
    assert!(
        !detach(&mut storage, again)
            .await
            .unwrap()
            .into_inner()
            .superseded
    );
    assert!(!socket.exists());
    let second = attach(&mut storage).await;
    assert!(second > first, "{second} after {first}");
    let late = detach(&mut storage, first).await.unwrap().into_inner();
    assert!(
        late.superseded,
        "the late detach names an attachment that is gone"
    );
    assert!(socket.exists(), "the later attachment is still served");
    assert!(
        !detach(&mut storage, 0)
            .await
            .unwrap()
            .into_inner()
            .superseded
    );
    assert!(!socket.exists(), "0 lets go of the current attachment");
    drop(worker);
    server.stop().await;
}

/// A storage server started again answers attachment numbers greater than
/// any it answered before, so a request held up since names no attachment
/// of the new one.
#[tokio::test]
async fn attachment_numbers_go_on_growing_across_a_storage_server_started_again() {
    let mut numbers = Vec::new();
    for _ in 0..2 {
        let server = Server::start().await;
        let mut worker = server.talk().await;
        worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
            volume: "disk-again".to_owned(),
            ..Default::default()
        }));
        worker.answer_volume("disk-again", 1 << 20).await;
        assert!(matches!(worker.told().await, told::Told::Warm(_)));
        let number = server
            .storage()
            .attach(AttachRequest {
                volume: "disk-again".to_owned(),
                r#as: "data".to_owned(),
            })
            .await
            .expect("served")
            .into_inner()
            .attachment;
        numbers.push(number);
        drop(worker);
        server.stop().await;
    }
    assert!(numbers[1] > numbers[0], "{numbers:?}");
}

/// A storage server says what it serves and follows now: nothing at first,
/// a warm volume, then the same volume attached by a vmm, and nothing again
/// once it is let go and dropped.
#[tokio::test]
async fn a_storage_server_says_what_it_serves_and_follows_now() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    let mut storage = server.storage();
    let serving = |storage: &mut StorageClient<Channel>| {
        let mut storage = storage.clone();
        async move {
            let answer = storage
                .serving(virtax_storage::ServingRequest {})
                .await
                .expect("answered")
                .into_inner();
            (answer.warm, answer.followed, answer.attached)
        }
    };
    let none = (
        Vec::<String>::new(),
        Vec::<String>::new(),
        Vec::<String>::new(),
    );
    assert_eq!(serving(&mut storage).await, none);
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-served".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-served", 1 << 20).await;
    assert!(matches!(worker.told().await, told::Told::Warm(_)));
    let served = vec![String::from("disk-served")];
    assert_eq!(
        serving(&mut storage).await,
        (served.clone(), Vec::new(), Vec::new())
    );
    storage
        .attach(AttachRequest {
            volume: "disk-served".to_owned(),
            r#as: "data".to_owned(),
        })
        .await
        .expect("served");
    assert_eq!(
        serving(&mut storage).await,
        (served.clone(), Vec::new(), served)
    );
    storage
        .detach(DetachRequest {
            volume: "disk-served".to_owned(),
            ..Default::default()
        })
        .await
        .expect("let go");
    worker.order(ordered::Order::Drop(virtax_storage::OrderDrop {
        volume: "disk-served".to_owned(),
        removed: false,
    }));
    assert!(matches!(worker.told().await, told::Told::Dropped(_)));
    assert_eq!(serving(&mut storage).await, none);
    drop(worker);
    server.stop().await;
}

/// The next tell of `volume` warm `worker` hears, past any other tell.
async fn told_warm(worker: &mut FakeWorker, volume: &str) -> virtax_storage::TellWarm {
    loop {
        if let told::Told::Warm(warm) = worker.told().await
            && warm.volume == volume
        {
            return warm;
        }
    }
}

/// A storage server started again under a running machine: its vmm attaches
/// the volume again before any worker orders it warm, as nothing here said it
/// was. The worker is told it is warm, with the layer its writes go to, on
/// this link and on the next (a worker started again too): a point or a
/// hibernation of the machine waits for that word.
#[tokio::test]
async fn a_volume_a_vmm_attaches_to_a_storage_server_started_again_is_told_warm_on_every_link() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    let attaching = tokio::spawn({
        let mut storage = server.storage();
        async move {
            storage
                .attach(AttachRequest {
                    volume: "disk-reattached".to_owned(),
                    r#as: "data".to_owned(),
                })
                .await
        }
    });
    worker.answer_volume("disk-reattached", 1 << 20).await;
    attaching.await.unwrap().expect("served");
    let warm = tokio::time::timeout(PATIENCE, told_warm(&mut worker, "disk-reattached"))
        .await
        .expect("the worker is told the volume attached again is warm");
    assert!(!warm.live.is_empty(), "it names the layer its writes go to");
    drop(worker);
    let mut again = server.talk().await;
    tokio::time::timeout(PATIENCE, told_warm(&mut again, "disk-reattached"))
        .await
        .expect("a worker started again is told it too");
    drop(again);
    server.stop().await;
}

/// A storage server stopped after this worker froze a volume's live layer
/// and before the cluster heard of it, as a point cut by a restart leaves
/// it, and started again over the same pool: the vmm attaches the volume
/// again, its opening tells the freeze again, and the worker is still told
/// the volume is warm, with the layer its writes now go to.
#[tokio::test]
async fn a_volume_frozen_here_and_unheard_and_attached_again_is_told_warm() {
    let first = Server::start().await;
    let mut worker = first.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-unheard".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-unheard", 1 << 20).await;
    told_warm(&mut worker, "disk-unheard").await;
    worker.order(ordered::Order::Freeze(virtax_storage::OrderFreeze {
        volume: "disk-unheard".to_owned(),
        live: "disk-unheard-live-2".to_owned(),
    }));
    let whole = tokio::time::timeout(PATIENCE, async {
        loop {
            if let told::Told::Whole(whole) = worker.told().await
                && whole.layer
                    == Some(AnyLayer {
                        kind: Some(any_layer::Kind::Disk("disk-unheard-live".to_owned())),
                    })
            {
                return;
            }
        }
    })
    .await;
    whole.expect("the frozen layer is whole in the pool");
    let cluster = worker.cluster.clone();
    drop(worker);
    let pool = first.directory.path().join("pool");
    first.stop.cancel();
    first
        .served
        .await
        .expect("the fixture works")
        .expect("the fixture works");

    let fake = FakeModule::default();
    let second = Server::start_with(
        fake.clone(),
        Arc::new(fake),
        Some(format!(
            "[pools.scratch]\nfile = \"{}\"\nsize = {POOL}\n",
            pool.display()
        )),
    )
    .await;
    let mut again = second.talk().await;
    again.cluster = cluster;
    let attaching = tokio::spawn({
        let mut storage = second.storage();
        async move {
            storage
                .attach(AttachRequest {
                    volume: "disk-unheard".to_owned(),
                    r#as: "data".to_owned(),
                })
                .await
        }
    });
    again.answer_volume("disk-unheard", 1 << 20).await;
    attaching.await.unwrap().expect("served");
    let warm = tokio::time::timeout(PATIENCE, told_warm(&mut again, "disk-unheard"))
        .await
        .expect("the worker is told the volume frozen here and unheard is warm");
    assert_ne!(
        warm.live, "disk-unheard-live",
        "it names the layer after the freeze"
    );
    drop(again);
    second.stop().await;
    drop(first.directory);
}

/// A storage server started again is ordered a volume warm and held, for a
/// machine arriving, and a vmm attaches the volume before the order is
/// carried out (its question is answered after the attach's): the worker
/// hears the volume warm only as the order says, held, never as the attach
/// opened it.
#[tokio::test]
async fn a_volume_ordered_warm_and_held_and_attached_meanwhile_is_told_only_as_ordered() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-held".to_owned(),
        until_resumed: true,
    }));
    let asked = worker.asked().await;
    let attaching = tokio::spawn({
        let mut storage = server.storage();
        async move {
            storage
                .attach(AttachRequest {
                    volume: "disk-held".to_owned(),
                    r#as: "data".to_owned(),
                })
                .await
        }
    });
    let attach_asked = tokio::time::timeout(Duration::from_secs(2), worker.asked())
        .await
        .expect("the attach asks for the volume too");
    let to = worker.cluster.volume("disk-held", 1 << 20);
    worker.answer(attach_asked.question, to);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let to = worker.cluster.volume("disk-held", 1 << 20);
    worker.answer(asked.question, to);
    let mut warm = Vec::new();
    while let Ok(told) = tokio::time::timeout(Duration::from_millis(500), worker.told()).await {
        if let told::Told::Warm(said) = told
            && said.volume == "disk-held"
        {
            warm.push(said.held);
        }
    }
    let _ = attaching.await;
    assert!(
        !warm.is_empty() && warm.iter().all(|held| *held),
        "told warm: {warm:?}"
    );
    drop(worker);
    server.stop().await;
}
