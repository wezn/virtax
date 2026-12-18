use super::*;

/// A worker-1 that a machine `m` of worker-0 moves to: its memory is a region
/// over a layer the pool has whole, which worker-1 does not hold, and its own
/// layer on worker-0.
struct Destination {
    local: Arc<Local>,
    here: Arc<Mutex<Here>>,
    memory: FakeMemory,
    client: crate::proto::workers_client::WorkersClient<tonic::transport::Channel>,
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
    layer: MemoryLayerName,
    _directory: tempfile::TempDir,
}

impl Destination {
    async fn new() -> Self {
        Self::with_storage_following(&[]).await
    }

    /// As [`Destination::new`], its storage server telling it follows
    /// `followed` whenever the worker opens the link.
    async fn with_storage_following(followed: &[&str]) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(
            Local::open(
                "worker-1".into(),
                directory.path().join("record.json"),
                || State::new(64 * MIB, Vec::new()),
            )
            .unwrap(),
        );
        want(
            &local,
            Want::Volume {
                volume: "m.root".into(),
                size: 64 * MIB,
                over: Vec::new(),
            },
        )
        .await;
        want(
            &local,
            Want::Create {
                machine: "m".into(),
                shape: Shape {
                    cpus: 1,
                    memory: 64 * MIB,
                    boot: "root".into(),
                    nets: Vec::new(),
                },
                boot: Boot::Kernel {
                    kernel: "/kernel".into(),
                    command_line: String::new(),
                    assets: None,
                },
                disks: vec![Disk {
                    name: "root".into(),
                    volume: "m.root".into(),
                }],
            },
        )
        .await;
        let layer = MemoryLayerName::from("m.18ed0001");
        local
            .change(|state| {
                state.memory.insert(
                    layer.clone(),
                    crate::state::MemoryLayer {
                        size: 64 * MIB,
                        segments: Vec::new(),
                        whole: true,
                        here: BTreeSet::from([NodeName::from("worker-0")]),
                    },
                );
                if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                    m.on = Some("worker-0".into());
                    m.moving = Some("worker-1".into());
                    m.regions = vec![crate::state::Region {
                        at: 0,
                        size: 64 * MIB,
                        layers: vec![layer.clone(), MemoryLayerName::from("m.18ed0002")],
                    }];
                }
            })
            .unwrap();
        let stop = CancellationToken::new();
        let here: Arc<Mutex<Here>> = Arc::default();
        here.lock().unwrap().followed_on_connect =
            followed.iter().map(|volume| (*volume).to_owned()).collect();
        let link_at = directory.path().join("link.sock");
        let storage = FakeStorage {
            cluster: local.clone(),
            kept: Arc::default(),
            here: here.clone(),
            lives: Arc::default(),
        };
        let (at, serving_stop) = (link_at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                serving_stop,
            )
            .await
        });
        let memory = FakeMemory::default();
        let (peers, asked) = crate::peers::peers();
        let workers_at = directory.path().join("workers.sock");
        {
            let (at, stop) = (workers_at.clone(), stop.clone());
            tokio::spawn(async move {
                virtax_program::serve_unix(
                    tonic::transport::Server::builder()
                        .add_service(crate::proto::workers_server::WorkersServer::new(peers)),
                    &at,
                    stop,
                )
                .await
            });
        }
        let client = crate::proto::workers_client::WorkersClient::new(
            virtax_program::unix_channel(workers_at),
        );
        let worker = Worker::new(Parts {
            cluster: local.clone(),
            link: Link::open(link_at, local.clone()),
            memory: Arc::new(memory.clone()),
            processes: Arc::new(FakeProcesses::default()),
            paths: Paths {
                vmm: "virtax-vmm".into(),
                vmms: directory.path().join("vmm"),
                blocks: directory.path().join("blocks.sock"),
                held: directory.path().join("held.json"),
                taps: "vx".into(),
            },
            spare: 0,
            sockets: Sockets::default(),
            maker: None,
            network: None,
            nets: nets(),
        })
        .unwrap()
        .with_silences(crate::work::Silences {
            any: Duration::from_secs(60),
            saving: Duration::from_secs(60),
        })
        .answering(asked);
        let working = tokio::spawn(worker.work(stop.clone()));
        Self {
            local,
            here,
            memory,
            client,
            stop,
            working,
            layer,
            _directory: directory,
        }
    }

    async fn expect(&self) -> Result<tonic::Response<crate::proto::ExpectAnswer>, tonic::Status> {
        self.client
            .clone()
            .expect(tonic::Request::new(crate::proto::ExpectRequest {
                assets: false,
                attempt: String::new(),
                machine: "m".into(),
                from: "worker-0".into(),
                built: None,
            }))
            .await
    }

    fn holds(&self) -> bool {
        self.memory.0.lock().unwrap().layers.contains(&self.layer)
    }

    fn ordered(&self) -> bool {
        self.here.lock().unwrap().brings.contains(&self.layer.0)
    }

    async fn end(self) {
        self.stop.cancel();
        self.working.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn a_worker_a_machine_moves_to_brings_the_layers_of_its_memory_the_pool_has_before_its_rounds()
 {
    let destination = Destination::new().await;
    assert!(!destination.holds(), "worker-1 holds none of its layers");

    tokio::time::timeout(Duration::from_secs(20), destination.expect())
        .await
        .expect("the machine is expected within the bound")
        .expect("the machine is expected");
    assert!(
        destination.ordered(),
        "the layer under its region is ordered brought from the pool"
    );
    assert!(
        destination.holds(),
        "and it is here before the source is told to send round 0"
    );
    assert!(
        destination.local.state().memory[&destination.layer]
            .here
            .contains(&NodeName::from("worker-1")),
        "the cluster lists it here"
    );
    destination.end().await;
}

#[tokio::test]
async fn a_layer_the_pool_is_slow_to_give_is_waited_for_and_the_machine_is_expected_once_it_is_here()
 {
    let destination = Destination::new().await;
    destination.here.lock().unwrap().bringing_slowly = true;

    let expecting = {
        let mut client = destination.client.clone();
        tokio::spawn(async move {
            client
                .expect(tonic::Request::new(crate::proto::ExpectRequest {
                    assets: false,
                    attempt: String::new(),
                    machine: "m".into(),
                    from: "worker-0".into(),
                    built: None,
                }))
                .await
                .map(|_| ())
        })
    };
    tokio::pin!(expecting);
    let early = tokio::time::timeout(Duration::from_secs(2), &mut expecting).await;
    assert!(
        early.is_err(),
        "the machine is not said expected while its layer is still on its way: {early:?}"
    );
    assert!(
        destination.holds(),
        "the layer was ordered: the host module is receiving it"
    );
    assert!(
        !destination.local.state().memory[&destination.layer]
            .here
            .contains(&NodeName::from("worker-1")),
        "and is not here yet"
    );

    destination.here.lock().unwrap().bringing_slowly = false;
    tokio::time::timeout(Duration::from_secs(20), &mut expecting)
        .await
        .expect("the machine is expected once the layer came")
        .unwrap()
        .expect("the machine is expected");
    assert!(destination.holds(), "the late layer is here");
    destination.end().await;
}

#[tokio::test]
async fn round_0s_own_frozen_layer_is_not_waited_for_even_when_the_view_already_lists_it() {
    let destination = Destination::new().await;
    let frozen = MemoryLayerName::from("m.18ed0002");
    destination
        .local
        .change(|state| {
            state.memory.insert(
                frozen.clone(),
                crate::state::MemoryLayer {
                    size: 64 * MIB,
                    segments: Vec::new(),
                    whole: false,
                    here: BTreeSet::from([NodeName::from("worker-0")]),
                },
            );
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), destination.expect())
        .await
        .expect("the machine is expected within the bound")
        .expect("the machine is expected");
    destination
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.regions = vec![crate::state::Region {
                    at: 0,
                    size: 64 * MIB,
                    layers: vec![
                        destination.layer.clone(),
                        frozen.clone(),
                        MemoryLayerName::from("m.18ed0003"),
                    ],
                }];
            }
        })
        .unwrap();
    let held = tokio::time::timeout(
        Duration::from_secs(10),
        destination
            .client
            .clone()
            .pages(tokio_stream::iter(vec![crate::proto::PageChunk {
                machine: "m".into(),
                round: 0,
                over: frozen.0.clone(),
                at: 0,
                data: vec![0xab; 4096].into(),
                ..Default::default()
            }])),
    )
    .await
    .expect("round 0 is held at once: its own frozen layer is not waited for")
    .expect("round 0 is held");
    assert_eq!(held.into_inner().bytes, 4096);
    let under = {
        let module = destination.memory.0.lock().unwrap();
        module
            .regions
            .values()
            .next()
            .expect("a region is made for the pages")
            .0
            .clone()
    };
    assert_eq!(
        under,
        vec![destination.layer.clone()],
        "the region is made over the layer the pool had, not over round 0's own frozen layer"
    );
    destination.end().await;
}

#[tokio::test]
async fn a_machine_of_two_regions_as_after_a_resize_is_held_with_each_regions_own_frozen_layer_left_out()
 {
    let destination = Destination::new().await;
    tokio::time::timeout(Duration::from_secs(20), destination.expect())
        .await
        .expect("the machine is expected within the bound")
        .expect("the machine is expected");
    let (first, second) = (
        MemoryLayerName::from("m.18ed0004"),
        MemoryLayerName::from("m.18ed0005"),
    );
    destination
        .local
        .change(|state| {
            for layer in [&first, &second] {
                state.memory.insert(
                    layer.clone(),
                    crate::state::MemoryLayer {
                        size: 64 * MIB,
                        segments: Vec::new(),
                        whole: false,
                        here: BTreeSet::from([NodeName::from("worker-0")]),
                    },
                );
            }
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.regions = vec![
                    crate::state::Region {
                        at: 0,
                        size: 64 * MIB,
                        layers: vec![
                            destination.layer.clone(),
                            first.clone(),
                            MemoryLayerName::from("m.18ed0006"),
                        ],
                    },
                    crate::state::Region {
                        at: 64 * MIB,
                        size: 64 * MIB,
                        layers: vec![second.clone(), MemoryLayerName::from("m.18ed0007")],
                    },
                ];
            }
        })
        .unwrap();
    let held = tokio::time::timeout(
        Duration::from_secs(10),
        destination
            .client
            .clone()
            .pages(tokio_stream::iter(vec![crate::proto::PageChunk {
                machine: "m".into(),
                round: 0,
                over: format!("{},{}", first.0, second.0),
                at: 64 * MIB,
                data: vec![0xcd; 4096].into(),
                ..Default::default()
            }])),
    )
    .await
    .expect("round 0 is held at once")
    .expect("round 0 is held");
    assert_eq!(held.into_inner().bytes, 4096);
    let unders: Vec<Vec<MemoryLayerName>> = {
        let module = destination.memory.0.lock().unwrap();
        module
            .regions
            .values()
            .map(|(under, _)| under.clone())
            .collect()
    };
    assert_eq!(unders.len(), 2, "one region here for each of its regions");
    assert!(
        unders.contains(&vec![destination.layer.clone()]) && unders.contains(&Vec::new()),
        "each region is made over what the pool had under it, never over a round-0 frozen layer: {unders:?}"
    );
    destination.end().await;
}

#[tokio::test]
async fn a_machine_moved_here_again_soon_after_a_move_was_forgotten_has_its_layers_brought_again() {
    let destination = Destination::new().await;
    let whole = |whole: bool, here: &[&str]| {
        let layer = destination.layer.clone();
        let here: BTreeSet<NodeName> = here.iter().map(|node| NodeName::from(*node)).collect();
        destination
            .local
            .change(move |state| {
                if let Some(found) = state.memory.get_mut(&layer) {
                    found.whole = whole;
                    found.here = here;
                }
            })
            .unwrap();
    };
    let frozen = MemoryLayerName::from("m.18ed0002");
    destination
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.regions = vec![crate::state::Region {
                    at: 0,
                    size: 64 * MIB,
                    layers: vec![
                        destination.layer.clone(),
                        frozen.clone(),
                        MemoryLayerName::from("m.18ed0003"),
                    ],
                }];
            }
        })
        .unwrap();
    let round_0 = || {
        let mut client = destination.client.clone();
        let over = frozen.0.clone();
        async move {
            tokio::time::timeout(
                Duration::from_secs(10),
                client.pages(tokio_stream::iter(vec![crate::proto::PageChunk {
                    machine: "m".into(),
                    round: 0,
                    over,
                    at: 0,
                    data: vec![0xab; 4096].into(),
                    ..Default::default()
                }])),
            )
            .await
            .expect("round 0 is held within the bound")
            .expect("round 0 is held")
        }
    };
    let brings = || {
        destination
            .here
            .lock()
            .unwrap()
            .brings
            .iter()
            .filter(|layer| **layer == destination.layer.0)
            .count()
    };

    whole(false, &["worker-0"]);
    destination.expect().await.expect("the machine is expected");
    whole(true, &["worker-0"]);
    round_0().await;
    assert_eq!(
        brings(),
        1,
        "round 0 brings the layer its view now has whole"
    );

    destination
        .client
        .clone()
        .forget(crate::proto::ForgetRequest {
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
        })
        .await
        .expect("the move is forgotten");
    destination
        .memory
        .0
        .lock()
        .unwrap()
        .layers
        .remove(&destination.layer);
    whole(true, &["worker-0"]);

    destination
        .expect()
        .await
        .expect("the machine is expected again");
    round_0().await;
    assert_eq!(
        brings(),
        2,
        "the same machine moved here again within moments has its layer brought again, not waited for"
    );
    destination.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_sender_whose_pages_are_slow_to_lay_holds_up_no_other_sender_of_the_round() {
    let destination = Destination::new().await;
    tokio::time::timeout(Duration::from_secs(20), destination.expect())
        .await
        .expect("the machine is expected within the bound")
        .expect("the machine is expected");
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    destination.memory.0.lock().unwrap().gated_write = Some((0, Arc::clone(&gate)));
    let chunk = |at: u64| crate::proto::PageChunk {
        machine: "m".into(),
        round: 0,
        at,
        data: vec![0xab; 4096].into(),
        ..Default::default()
    };
    let slow = {
        let mut client = destination.client.clone();
        let chunk = chunk(0);
        tokio::spawn(async move { client.pages(tokio_stream::iter(vec![chunk])).await })
    };
    std::thread::sleep(Duration::from_millis(300));
    let other = tokio::time::timeout(
        Duration::from_secs(5),
        destination
            .client
            .clone()
            .pages(tokio_stream::iter(vec![chunk(1 << 20)])),
    )
    .await;
    let (open, opened) = &*gate;
    *open.lock().unwrap() = true;
    opened.notify_all();
    other
        .expect("the other sender's pages are held while the slow one's are still being laid")
        .expect("the other sender's pages are held");
    slow.await
        .unwrap()
        .expect("the slow sender's pages are held too");
    destination.end().await;
}

impl Destination {
    /// The disk orders given so far, in order.
    fn disks(&self) -> Vec<(&'static str, String)> {
        self.here.lock().unwrap().disks.clone()
    }

    /// Waits, at most 10 s, until an order to stop following `volume` was
    /// given; the orders given until then.
    async fn until_unfollowed(&self, volume: &str) -> Vec<(&'static str, String)> {
        let since = Instant::now();
        loop {
            let disks = self.disks();
            if disks
                .iter()
                .any(|(what, of)| *what == "unfollow" && of == volume)
            {
                return disks;
            }
            assert!(
                since.elapsed() < Duration::from_secs(10),
                "disk {volume} is no longer followed within 10 s: {disks:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn forget(&self) {
        self.client
            .clone()
            .forget(crate::proto::ForgetRequest {
                attempt: String::new(),
                machine: "m".into(),
                from: "worker-0".into(),
            })
            .await
            .expect("the move is forgotten");
    }
}

/// A disk the worker a machine moved from tells pushed after the move was
/// called off here is never followed again: a follow ordered after its own
/// unfollow would outlive the move, keep the disk's layers in use here and
/// keep the worker from draining clean.
#[tokio::test]
async fn a_disk_told_pushed_after_its_machine_stopped_coming_here_is_not_followed_again() {
    let destination = Destination::new().await;
    tokio::time::timeout(Duration::from_secs(20), destination.expect())
        .await
        .expect("the machine is expected within the bound")
        .expect("the machine is expected");
    destination.forget().await;
    let pushed = destination
        .client
        .clone()
        .pushed(crate::proto::PushedRequest {
            machine: "m".into(),
            volume: "m.root".into(),
            through: 8192,
            ..Default::default()
        })
        .await;
    assert!(
        pushed.is_err(),
        "the push of a disk whose machine no longer comes here is refused"
    );
    let disks = destination.until_unfollowed("m.root").await;
    let unfollowed = disks
        .iter()
        .position(|(what, of)| *what == "unfollow" && of == "m.root")
        .expect("the disk is no longer followed");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let after: Vec<_> = destination
        .disks()
        .into_iter()
        .skip(unfollowed + 1)
        .filter(|(what, _)| what.starts_with("follow"))
        .collect();
    assert_eq!(
        after,
        Vec::new(),
        "nothing follows the disk after it was no longer followed"
    );
    destination.end().await;
}

/// A machine on its way here that the cluster removes, with its disk, has
/// its disk no longer followed, though the cluster no longer names it.
#[tokio::test]
async fn a_machine_coming_here_that_the_cluster_removes_has_its_disk_no_longer_followed() {
    let destination = Destination::new().await;
    tokio::time::timeout(Duration::from_secs(20), destination.expect())
        .await
        .expect("the machine is expected within the bound")
        .expect("the machine is expected");
    destination
        .local
        .change(|state| {
            state.machines.remove(&MachineId::from("m"));
            state.volumes.remove(&VolumeName::from("m.root"));
        })
        .unwrap();
    destination.until_unfollowed("m.root").await;
    destination.end().await;
}

/// A volume the storage server follows for no machine coming here, as one
/// left from before this worker's restart, or whose disk the cluster
/// removed, is no longer followed; a disk followed for a machine coming here
/// stays followed.
#[tokio::test]
async fn a_volume_followed_for_no_machine_coming_here_is_no_longer_followed_and_a_coming_one_is() {
    let destination = Destination::with_storage_following(&["gone.root"]).await;
    destination.until_unfollowed("gone.root").await;
    tokio::time::timeout(Duration::from_secs(20), destination.expect())
        .await
        .expect("the machine is expected within the bound")
        .expect("the machine is expected");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !destination
            .disks()
            .iter()
            .any(|(what, of)| *what == "unfollow" && of == "m.root"),
        "the disk of the machine coming here stays followed: {:?}",
        destination.disks()
    );
    destination.end().await;
}

/// A coming machine's layer whose bring the storage server's restart cuts is
/// ordered again at once, and the machine is expected once it is here.
#[tokio::test]
async fn a_layer_whose_bring_a_storage_restart_cuts_is_ordered_again_and_the_machine_is_expected() {
    let destination = Destination::new().await;
    destination.here.lock().unwrap().bringing_slowly = true;
    let expecting = {
        let mut client = destination.client.clone();
        tokio::spawn(async move {
            client
                .expect(tonic::Request::new(crate::proto::ExpectRequest {
                    assets: false,
                    attempt: String::new(),
                    machine: "m".into(),
                    from: "worker-0".into(),
                    built: None,
                }))
                .await
                .map(|_| ())
        })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while destination.here.lock().unwrap().bring_orders == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the bring is ordered");
    restart_storage(&destination.here);
    tokio::time::sleep(Duration::from_millis(200)).await;
    destination.here.lock().unwrap().bringing_slowly = false;
    let expected = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if destination.holds()
                && destination.local.state().memory[&destination.layer]
                    .here
                    .contains(&NodeName::from("worker-1"))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        destination.here.lock().unwrap().bring_orders >= 2,
        "the bring was ordered again"
    );
    expected.expect("the layer is here once brought again");
    let _ = tokio::time::timeout(Duration::from_secs(20), expecting).await;
    destination.end().await;
}
