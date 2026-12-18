use super::*;

mod prepared;
mod promised;
mod receiving;
mod redirected;
mod restarted;
mod transport;
mod unfrozen;
mod unsaved;

/// A worker a machine is moving to, with the machine expected and its regions
/// known: what each test of a move's last starts from.
struct Coming {
    _directory: tempfile::TempDir,
    local: Arc<Local>,
    memory: FakeMemory,
    here: Arc<Mutex<Here>>,
    processes: Arc<FakeProcesses>,
    client: crate::proto::workers_client::WorkersClient<tonic::transport::Channel>,
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
    shared: Arc<crate::work::Shared<Local, FakeProcesses>>,
    steps: Arc<durable::recording::Recording>,
}

async fn coming() -> Coming {
    coming_built(None).await
}

/// As [`coming`], with the worker it moves from telling how the machine is
/// built there.
async fn coming_built(built: Option<vmm::AsBuilt>) -> Coming {
    coming_shaped(built, |_| {}).await
}

/// As [`coming_built`], with the cluster's state shaped further before the
/// machine is expected.
async fn coming_shaped(built: Option<vmm::AsBuilt>, shape: impl FnOnce(&mut State)) -> Coming {
    coming_networked(built, shape, None).await
}

/// As [`coming_shaped`], with the worker's taps made on `network`.
async fn coming_networked(
    built: Option<vmm::AsBuilt>,
    shape: impl FnOnce(&mut State),
    network: Option<Arc<Mutex<virtax_network::Network>>>,
) -> Coming {
    let mut shape = Some(shape);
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
                nets: eth0("10.64.0.3"),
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
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-0".into());
                m.wanted = Phase::Stopped;
            }
        })
        .unwrap();
    let stop = CancellationToken::new();
    let here: Arc<Mutex<Here>> = Arc::default();
    let kept: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::default();
    kept.lock()
        .unwrap()
        .insert(String::from("m.moved"), vec![4, 2]);
    let serving = {
        let storage = FakeStorage {
            cluster: local.clone(),
            kept: kept.clone(),
            here: here.clone(),
            lives: Arc::default(),
        };
        let (at, stop) = (directory.path().join("link.sock"), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    let memory = FakeMemory::default();
    memory
        .0
        .lock()
        .unwrap()
        .layers
        .insert(MemoryLayerName::from("m.base"));
    let (peers, asked) = crate::peers::peers();
    let workers_at = directory.path().join("workers.sock");
    let workers_serving = {
        let (at, stop) = (workers_at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder()
                    .add_service(crate::proto::workers_server::WorkersServer::new(peers)),
                &at,
                stop,
            )
            .await
        })
    };
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
        memory: Arc::new(memory.clone()),
        processes: processes.clone(),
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
        network,
        nets: nets(),
    })
    .unwrap()
    .answering(asked);
    let steps = Arc::new(durable::recording::Recording::default());
    local.written_with(steps.clone());
    let worker = worker.with_steps(steps.clone());
    let shared = worker.shared();
    let working = tokio::spawn(worker.work(stop.clone()));
    let tap = crate::vmm::tap_name("vx", "m", "eth0");
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
                m.regions = vec![Region {
                    at: 0,
                    size: 64 * MIB,
                    layers: vec!["m.base".into(), "m.own".into()],
                }];
            }
            if let Some(shape) = shape.take() {
                shape(state);
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while std::os::unix::net::UnixStream::connect(&workers_at).is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the workers' socket listens");
    let mut client = crate::proto::workers_client::WorkersClient::new(
        virtax_program::unix_channel(workers_at.clone()),
    );
    client
        .expect(crate::proto::ExpectRequest {
            assets: false,
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
            built,
        })
        .await
        .expect("a machine moving here is expected");
    let _ = (&tap, serving, workers_serving);
    Coming {
        _directory: directory,
        local,
        memory,
        here,
        processes,
        client,
        stop,
        working,
        shared,
        steps,
    }
}

fn page(at: u64, byte: u8) -> crate::proto::PageChunk {
    crate::proto::PageChunk {
        machine: "m".into(),
        round: 0,
        at,
        data: vec![byte; 4096].into(),
        zeros: 0,
        over: String::new(),
        runs: Vec::new(),
        attempt: String::new(),
        again: 0,
    }
}

fn last(state: &[u8], at: u64, byte: u8) -> Vec<crate::proto::LastChunk> {
    vec![
        crate::proto::LastChunk {
            machine: "m".into(),
            state: state.to_vec(),
            at: 0,
            data: bytes::Bytes::new(),
            zeros: 0,
            ..Default::default()
        },
        crate::proto::LastChunk {
            machine: "m".into(),
            state: Vec::new(),
            at,
            data: vec![byte; 4096].into(),
            zeros: 0,
            ..Default::default()
        },
    ]
}

impl Coming {
    /// Round 0 and the last: the pages at 0, the last page at 4096, the state.
    async fn sent(&mut self) -> u64 {
        self.client
            .pages(tokio_stream::iter(vec![page(0, 0xab)]))
            .await
            .expect("the pages are held");
        self.client
            .last(tokio_stream::iter(last(&[9, 9], 4096, 0xcd)))
            .await
            .expect("the last is taken")
            .into_inner()
            .ready_us
    }

    /// The move is agreed: the machine is on this worker, to be carried on
    /// from its point, wanted `wanted`.
    fn agreed(&self, wanted: Phase) {
        self.local
            .change(|state| {
                let shape = state.machines[&MachineId::from("m")].shape.clone();
                let boot = state.machines[&MachineId::from("m")].boot.clone();
                state.points.insert(
                    PointId::from("m.moved"),
                    Point {
                        of: MachineId::from("m"),
                        kept: Kept::ForTheMachineAlone,
                        shape,
                        boot,
                        taken: Some(crate::state::Taken {
                            on: "worker-0".into(),
                            state: Saved(Vec::new()),
                            memory: vec![Region {
                                at: 0,
                                size: 64 * MIB,
                                layers: vec!["m.base".into(), "m.last".into()],
                            }],
                            disks: Vec::new(),
                        }),
                        kept_in_pool: false,
                        segments: Vec::new(),
                        disks: Vec::new(),
                        ready: false,
                        failed: false,
                    },
                );
                if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                    m.on = Some("worker-1".into());
                    m.moving = None;
                    m.from = Some(PointId::from("m.moved"));
                    m.phase = Phase::Stopped;
                    m.wanted = wanted;
                }
            })
            .unwrap();
    }

    /// The machine runs on the region made for its pages, with its pages and
    /// the state its last carried, and nothing of it came from the pool.
    fn ran_from_its_last(&self) {
        let letting_go = Instant::now() + Duration::from_secs(5);
        while self.memory.0.lock().unwrap().unmapped.is_empty() && Instant::now() < letting_go {
            std::thread::sleep(Duration::from_millis(5));
        }
        let module = self.memory.0.lock().unwrap();
        assert_eq!(
            module.regions.len(),
            1,
            "the region made for its pages is its own"
        );
        let (under, _) = module.regions.values().next().unwrap();
        assert_eq!(under, &vec![MemoryLayerName::from("m.base")]);
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 0)),
            Some(&vec![0xab; 4096])
        );
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 4096)),
            Some(&vec![0xcd; 4096])
        );
        assert_eq!(module.unmapped, vec!["virtax-m".to_owned()]);
        drop(module);
        assert_eq!(
            self.processes.taken_states(),
            vec![vec![9, 9]],
            "taken from the state its last carried"
        );
        let here = self.here.lock().unwrap();
        assert!(
            here.fetches.is_empty(),
            "no state is fetched: {:?}",
            here.fetches
        );
        assert!(
            here.brings.is_empty(),
            "nothing is brought: {:?}",
            here.brings
        );
    }

    async fn end(self) {
        self.stop.cancel();
        self.working.await.unwrap().unwrap();
    }
}

/// Letting go of this worker's own mapping of the machine's memory, which
/// takes long with many pages mapped, waits until the machine runs: the run
/// is answered without it.
#[tokio::test]
async fn a_machine_whose_last_came_runs_before_this_worker_lets_go_of_its_mapping() {
    let mut coming = coming().await;
    coming.memory.0.lock().unwrap().unmap_takes = Some(Duration::from_millis(800));
    coming.sent().await;
    coming.agreed(Phase::Running);
    let told = Instant::now();
    coming
        .client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: 1,
            ..Default::default()
        })
        .await
        .expect("it runs");
    assert!(
        told.elapsed() < Duration::from_millis(600),
        "the run is answered before the mapping is let go: {:?}",
        told.elapsed()
    );
    coming.ran_from_its_last();
    coming.end().await;
}

/// The last, then the run: the machine runs at once on what was sent.
#[tokio::test]
async fn a_machine_whose_last_came_runs_on_being_told_with_the_memory_and_state_sent() {
    let mut coming = coming().await;
    coming.sent().await;
    coming.agreed(Phase::Running);
    let ran = coming
        .client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: 1,
            ..Default::default()
        })
        .await
        .expect("it runs")
        .into_inner();
    assert_eq!(ran.machine, "m");
    assert_eq!(
        coming.local.state().machines[&MachineId::from("m")].phase,
        Phase::Running
    );
    let held = coming._directory.path().join("held.json");
    let windows = coming
        .steps
        .windows_hold(&held, &allowed_in_a_window(&held));
    assert!(
        wrote_in_a_window(&windows, &held),
        "held.json is written in the window: {windows:?}"
    );
    coming.ran_from_its_last();
    coming.end().await;
}

/// The last, and no run told: the machine runs once this worker sees the
/// move agreed.
#[tokio::test]
async fn a_machine_whose_last_came_runs_when_the_move_is_seen_agreed_without_being_told() {
    let mut coming = coming().await;
    coming.sent().await;
    coming.agreed(Phase::Running);
    want(&coming.local, phase_of("m", Phase::Running)).await;
    coming.ran_from_its_last();
    coming.end().await;
}

/// The last, then the move called off: nothing is left of it here.
#[tokio::test]
async fn a_move_called_off_after_its_last_leaves_nothing_here() {
    let mut coming = coming().await;
    coming.sent().await;
    coming
        .client
        .forget(crate::proto::ForgetRequest {
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
        })
        .await
        .expect("a move called off is forgotten");
    {
        let module = coming.memory.0.lock().unwrap();
        assert!(
            module.regions.is_empty(),
            "the region made for its pages is let go"
        );
        assert_eq!(module.unmapped, vec!["virtax-m".to_owned()]);
    }
    assert!(coming.processes.taken_states().is_empty(), "no vmm took it");
    coming.end().await;
}

/// A paused machine that moved is paused here, not run, once told.
#[tokio::test]
async fn a_paused_machine_whose_last_came_stays_paused_when_it_is_told_to_run() {
    let mut coming = coming().await;
    coming.sent().await;
    coming.agreed(Phase::Paused);
    coming
        .client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: 1,
            ..Default::default()
        })
        .await
        .expect("it is carried on");
    assert_eq!(
        coming.local.state().machines[&MachineId::from("m")].phase,
        Phase::Paused
    );
    coming.ran_from_its_last();
    coming.end().await;
}

impl Coming {
    async fn expect_attempt(&mut self, attempt: &str) {
        self.client
            .expect(crate::proto::ExpectRequest {
                assets: false,
                machine: "m".into(),
                from: "worker-0".into(),
                built: None,
                attempt: attempt.into(),
            })
            .await
            .expect("the machine is expected");
    }
}

/// A move asked again under another attempt, as after the worker it moves
/// from was stopped in its rounds, starts over here: nothing the earlier
/// attempt sent is kept, so a page the machine gave back since, which the new
/// attempt does not send, is not left here as it was.
#[tokio::test]
async fn a_move_expected_again_under_another_attempt_keeps_nothing_of_the_earlier_one() {
    let mut coming = coming().await;
    coming.expect_attempt("first").await;
    coming
        .client
        .pages(tokio_stream::iter(vec![page(0, 0xab)]))
        .await
        .expect("the pages are held");
    coming.expect_attempt("second").await;
    coming
        .client
        .pages(tokio_stream::iter(vec![page(4096, 0xcd)]))
        .await
        .expect("the pages are held");
    {
        let module = coming.memory.0.lock().unwrap();
        assert!(
            !module.pages.contains_key(&("virtax-m".to_owned(), 0)),
            "the page the earlier attempt sent is not kept: {:?}",
            module.pages.keys().collect::<Vec<_>>()
        );
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 4096)),
            Some(&vec![0xcd; 4096]),
            "the new attempt's page is here"
        );
    }
    coming.end().await;
}

/// A move's attempt called off after a newer attempt is expected leaves the
/// newer one as it is; the same attempt expected again makes nothing more.
#[tokio::test]
async fn a_called_off_attempt_that_is_no_longer_expected_leaves_the_newer_one() {
    let mut coming = coming().await;
    coming.expect_attempt("second").await;
    coming
        .client
        .pages(tokio_stream::iter(vec![page(0, 0xab)]))
        .await
        .expect("the pages are held");
    coming.expect_attempt("second").await;
    coming
        .client
        .forget(crate::proto::ForgetRequest {
            machine: "m".into(),
            from: "worker-0".into(),
            attempt: "first".into(),
        })
        .await
        .expect("the call-off is answered");
    {
        let module = coming.memory.0.lock().unwrap();
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 0)),
            Some(&vec![0xab; 4096]),
            "the attempt expected keeps what it was sent"
        );
    }
    coming.end().await;
}

/// A machine whose last came here before this worker started again, and
/// whose switch is then agreed with no point, is never started from its
/// disks: what was sent is gone with the restart, and it says so.
#[tokio::test]
async fn a_machine_whose_last_came_before_this_worker_started_again_is_never_started_from_its_disks()
 {
    let mut coming = coming().await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    coming.stop.cancel();
    (&mut coming.working).await.unwrap().unwrap();
    let directory = coming._directory.path().to_owned();
    let stop = CancellationToken::new();
    let worker = Worker::new(Parts {
        cluster: coming.local.clone(),
        link: Link::open(directory.join("link.sock"), coming.local.clone()),
        memory: Arc::new(coming.memory.clone()),
        processes: coming.processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.join("vmm"),
            blocks: directory.join("blocks.sock"),
            held: directory.join("held.json"),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-1".into());
                m.moving = None;
                m.from = None;
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    let said = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(why) =
                crate::waiting::reason(&MachineId::from("m"), crate::waiting::Source::Worker)
                && why.contains("its memory did not come with it")
            {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("it says why it is not started");
    assert!(
        coming.processes.taken_states().is_empty(),
        "it is never taken and started from its disks: {said}"
    );
    stop.cancel();
    let _ = working.await;
}

/// A worker that started again after a machine's last came, asked to run it
/// once its switch is agreed, never says that it runs: what was sent is gone,
/// and the worker it moved from must keep its copy.
#[tokio::test]
async fn a_worker_that_started_again_after_a_machines_last_came_never_says_it_runs() {
    let mut coming = coming().await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    coming.stop.cancel();
    (&mut coming.working).await.unwrap().unwrap();
    let directory = coming._directory.path().to_owned();
    let stop = CancellationToken::new();
    let (peers, asked) = crate::peers::peers();
    let at = directory.join("workers-again.sock");
    {
        let (at, stop) = (at.clone(), stop.clone());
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
    let worker = Worker::new(Parts {
        cluster: coming.local.clone(),
        link: Link::open(directory.join("link.sock"), coming.local.clone()),
        memory: Arc::new(coming.memory.clone()),
        processes: coming.processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.join("vmm"),
            blocks: directory.join("blocks.sock"),
            held: directory.join("held.json"),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap()
    .answering(asked);
    let working = tokio::spawn(worker.work(stop.clone()));
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-1".into());
                m.moving = None;
                m.from = None;
                m.wanted = Phase::Running;
                m.phase = Phase::Running;
            }
        })
        .unwrap();
    let mut client =
        crate::proto::workers_client::WorkersClient::new(virtax_program::unix_channel(at));
    let told = tokio::time::timeout(
        Duration::from_secs(10),
        client.run(crate::proto::RunRequest {
            machine: "m".into(),
            at: coming.local.position(),
            ..Default::default()
        }),
    )
    .await
    .expect("the run is answered");
    let status = told.expect_err("it does not say the machine runs here");
    assert!(
        status.message().contains("does not run here"),
        "it says why: {}",
        status.message()
    );
    assert!(
        coming.processes.taken_states().is_empty(),
        "nothing was started"
    );
    stop.cancel();
    let _ = working.await;
}

/// A machine kept as arriving here whose move was called off while this
/// worker was down is let go at the next pass: nothing of it is kept to
/// refuse a later start here.
#[tokio::test]
async fn a_machine_kept_as_arriving_whose_move_was_called_off_is_let_go() {
    let mut coming = coming().await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    let kept = coming._directory.path().join("arriving.json");
    assert!(
        std::fs::read_to_string(&kept)
            .unwrap_or_default()
            .contains("\"m\""),
        "the machine is kept as arriving once its last came"
    );
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = None;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while std::fs::read_to_string(&kept)
            .unwrap_or_default()
            .contains("\"m\"")
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("it is let go once the state no longer has it on its way here");
    coming.end().await;
}

/// A worker that started again after a machine's last came, and so lost what
/// was sent, is sent the machine again by the worker it moved from: it
/// expects it again though the cluster already has it here, lets go of the
/// disk it followed for the first sending, and runs the machine from what
/// came the second time.
#[tokio::test]
async fn a_worker_that_lost_a_machines_last_runs_it_once_it_is_sent_again() {
    let mut coming = coming().await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    coming.stop.cancel();
    (&mut coming.working).await.unwrap().unwrap();
    let directory = coming._directory.path().to_owned();
    let stop = CancellationToken::new();
    {
        let storage = FakeStorage {
            cluster: coming.local.clone(),
            kept: Arc::default(),
            here: coming.here.clone(),
            lives: Arc::default(),
        };
        let (at, stop) = (directory.join("link-again.sock"), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        });
    }
    let (peers, asked) = crate::peers::peers();
    let at = directory.join("workers-again.sock");
    {
        let (at, stop) = (at.clone(), stop.clone());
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
    let worker = Worker::new(Parts {
        cluster: coming.local.clone(),
        link: Link::open(directory.join("link-again.sock"), coming.local.clone()),
        memory: Arc::new(coming.memory.clone()),
        processes: coming.processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.join("vmm"),
            blocks: directory.join("blocks.sock"),
            held: directory.join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap()
    .answering(asked);
    let working = tokio::spawn(worker.work(stop.clone()));
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-1".into());
                m.moving = None;
                m.from = None;
                m.wanted = Phase::Running;
                m.phase = Phase::Running;
            }
        })
        .unwrap();
    let mut client =
        crate::proto::workers_client::WorkersClient::new(virtax_program::unix_channel(at));
    let refused = client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: coming.local.position(),
            sends_again: false,
        })
        .await
        .expect_err("it does not run what it lost");
    assert_eq!(
        refused.code(),
        tonic::Code::FailedPrecondition,
        "a worker that did not say it sends again is only refused: {}",
        refused.message()
    );
    let lost = client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: coming.local.position(),
            sends_again: true,
        })
        .await
        .expect_err("it does not run what it lost");
    assert_eq!(lost.code(), tonic::Code::NotFound, "{}", lost.message());
    client
        .expect(crate::proto::ExpectRequest {
            assets: false,
            attempt: "again".into(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
        .await
        .expect("it expects the machine again though the cluster has it here");
    let mut round = page(0, 0xab);
    round.attempt = "again".into();
    client
        .pages(tokio_stream::iter(vec![round]))
        .await
        .expect("the pages sent again are held");
    let mut sent = last(&[7, 7], 4096, 0xcd);
    sent[0].attempt = "again".into();
    client
        .last(tokio_stream::iter(sent))
        .await
        .expect("the last sent again is taken");
    let ran = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let told = client
                .run(crate::proto::RunRequest {
                    machine: "m".into(),
                    at: coming.local.position(),
                    ..Default::default()
                })
                .await;
            if told.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        ran.is_ok(),
        "it runs the machine sent again: {:?}",
        crate::waiting::reason(&MachineId::from("m"), crate::waiting::Source::Worker)
    );
    assert_eq!(
        coming.processes.taken_states(),
        vec![vec![7, 7]],
        "from the state the second sending carried"
    );
    assert!(
        coming
            .here
            .lock()
            .unwrap()
            .disks
            .iter()
            .any(|(what, of)| *what == "unfollow" && *of == "m.root"),
        "the disk followed for the first sending is let go"
    );
    stop.cancel();
    let _ = working.await;
}

/// A machine whose last came here and that is then wanted stopped, before it
/// ever ran here, leaves nothing of its coming here: no vmm holds its taps,
/// no tap is left, its regions are gone and it is no longer kept as arriving.
#[tokio::test]
async fn a_machine_stopped_before_it_ran_here_leaves_nothing_of_its_coming() {
    let mut coming = coming().await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    let tap = crate::vmm::tap_name("vx", "m", "eth0");
    assert!(
        coming.processes.taps.lock().unwrap().contains(&tap),
        "the coming machine's tap is made"
    );
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-1".into());
                m.moving = None;
                m.from = None;
                m.wanted = Phase::Stopped;
                m.phase = Phase::Stopped;
            }
        })
        .unwrap();
    let kept = coming._directory.path().join("arriving.json");
    let processes = coming.processes.clone();
    let memory = coming.memory.clone();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let holding_taps = processes
                .running
                .lock()
                .unwrap()
                .values()
                .any(|(_, vmm)| vmm.0.lock().unwrap().held_taps.contains(&tap));
            let tapped = processes.taps.lock().unwrap().contains(&tap);
            let regions = !memory.0.lock().unwrap().regions.is_empty();
            let arriving = std::fs::read_to_string(&kept)
                .unwrap_or_default()
                .contains("\"m\"");
            if !holding_taps && !tapped && !regions && !arriving {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("nothing of its coming is left once it is wanted stopped before it ran");
    assert!(processes.taken_states().is_empty(), "it was never started");
    coming.end().await;
}

/// The worker a machine moves to, started again after the machine's last
/// came: a client of its new program, how to stop it, and its work.
struct Restarted {
    client: crate::proto::workers_client::WorkersClient<tonic::transport::Channel>,
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
}

async fn restart(coming: &mut Coming) -> Restarted {
    coming.stop.cancel();
    (&mut coming.working).await.unwrap().unwrap();
    let directory = coming._directory.path().to_owned();
    let stop = CancellationToken::new();
    {
        let storage = FakeStorage {
            cluster: coming.local.clone(),
            kept: Arc::default(),
            here: coming.here.clone(),
            lives: Arc::default(),
        };
        let (at, stop) = (directory.join("link-again.sock"), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        });
    }
    let (peers, asked) = crate::peers::peers();
    let at = directory.join("workers-again.sock");
    {
        let (at, stop) = (at.clone(), stop.clone());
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
    let worker = Worker::new(Parts {
        cluster: coming.local.clone(),
        link: Link::open(directory.join("link-again.sock"), coming.local.clone()),
        memory: Arc::new(coming.memory.clone()),
        processes: coming.processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.join("vmm"),
            blocks: directory.join("blocks.sock"),
            held: directory.join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap()
    .answering(asked);
    let working = tokio::spawn(worker.work(stop.clone()));
    Restarted {
        client: crate::proto::workers_client::WorkersClient::new(virtax_program::unix_channel(at)),
        stop,
        working,
    }
}

/// The machine's switch to worker-1 agreed, as the cluster agrees it: the
/// machine on worker-1, and its regions let go. Answers the regions it had.
fn switched_without_regions(coming: &Coming) -> Vec<Region> {
    let mut had = Vec::new();
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-1".into());
                m.moving = None;
                m.from = None;
                m.wanted = Phase::Running;
                m.phase = Phase::Running;
                had = std::mem::take(&mut m.regions);
            }
        })
        .unwrap();
    had
}

async fn sent_again(
    client: &mut crate::proto::workers_client::WorkersClient<tonic::transport::Channel>,
    attempt: &str,
    state: &[u8],
) -> Result<(), tonic::Status> {
    client
        .expect(crate::proto::ExpectRequest {
            assets: false,
            attempt: attempt.into(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
        .await?;
    let mut round = page(0, 0xab);
    round.attempt = attempt.into();
    client.pages(tokio_stream::iter(vec![round])).await?;
    let mut sent = last(state, 4096, 0xcd);
    sent[0].attempt = attempt.into();
    client.last(tokio_stream::iter(sent)).await?;
    Ok(())
}

/// Started again after a machine's last came, and the switch agreed (which
/// lets go of the machine's regions in the cluster's state): the worker it
/// moved from tells its regions again and sends it again, and the machine
/// runs here from what was sent, carried on, never booted.
#[tokio::test]
async fn a_machine_sent_again_after_its_switch_runs_from_what_was_sent() {
    let mut coming = coming().await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    let mut restarted = restart(&mut coming).await;
    let regions = switched_without_regions(&coming);
    assert!(!regions.is_empty(), "the machine had regions");
    let lost = restarted
        .client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: coming.local.position(),
            sends_again: true,
        })
        .await
        .expect_err("it does not run what it lost");
    assert_eq!(lost.code(), tonic::Code::NotFound, "{}", lost.message());
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.regions = regions.clone();
            }
        })
        .unwrap();
    sent_again(&mut restarted.client, "again", &[7, 7])
        .await
        .expect("the machine sent again is taken");
    let ran = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let told = restarted
                .client
                .run(crate::proto::RunRequest {
                    machine: "m".into(),
                    at: coming.local.position(),
                    ..Default::default()
                })
                .await;
            if told.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(ran.is_ok(), "it runs the machine sent again");
    assert_eq!(
        coming.processes.taken_states(),
        vec![vec![7, 7]],
        "carried on from the state sent again, never booted"
    );
    restarted.stop.cancel();
    let _ = restarted.working.await;
}

/// Started again after a machine's last came, the switch agreed, and the
/// machine sent again by a worker that does not tell its regions again (a
/// build before): neither sending can be held here. However often the
/// machine's start is tried again, it is never started from its disks: it
/// is not run here, and the worker it moved from keeps it.
#[tokio::test]
async fn a_machine_whose_sending_again_cannot_be_held_is_never_started_from_its_disks() {
    let mut coming = coming().await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    let mut restarted = restart(&mut coming).await;
    switched_without_regions(&coming);
    let lost = restarted
        .client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: coming.local.position(),
            sends_again: true,
        })
        .await
        .expect_err("it does not run what it lost");
    assert_eq!(lost.code(), tonic::Code::NotFound, "{}", lost.message());
    for attempt in ["again-1", "again-2"] {
        assert!(
            sent_again(&mut restarted.client, attempt, &[7, 7])
                .await
                .is_err(),
            "{attempt}: what was sent cannot be held without the machine's regions"
        );
    }
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert_eq!(
        coming
            .processes
            .starts
            .asked
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the machine is never started from its disks"
    );
    assert!(
        coming.processes.taken_states().is_empty(),
        "nor taken from a state"
    );
    let refused = restarted
        .client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: coming.local.position(),
            sends_again: true,
        })
        .await
        .expect_err("it does not run the machine");
    assert_eq!(
        refused.code(),
        tonic::Code::NotFound,
        "{}",
        refused.message()
    );
    restarted.stop.cancel();
    let _ = restarted.working.await;
}

impl Coming {
    fn held(&self) -> std::path::PathBuf {
        self._directory.path().join("held.json")
    }

    fn left_over(&self) -> std::path::PathBuf {
        super::super::left_over::path(&self.held())
    }

    /// Every held-still window here, each checked: nothing in it but what a
    /// window may take, and what was written in it synced as it ended.
    fn windows(&self) -> Vec<Vec<durable::recording::Step>> {
        let held = self.held();
        self.steps.windows_hold(&held, &allowed_in_a_window(&held))
    }
}

/// Whether `file` is on disk as it was last put in place or removed: synced
/// before its rename (a synced write) or after it, and its directory after.
fn synced_after_written(steps: &[durable::recording::Step], file: &std::path::Path) -> bool {
    use durable::recording::Step;
    let Some(written) = steps.iter().rposition(|step| match step {
        Step::Rename(_, to) => to == file,
        Step::Remove(path) => path == file,
        _ => false,
    }) else {
        return false;
    };
    let aside = std::path::PathBuf::from(format!("{}.new", file.display()));
    let before = written
        .checked_sub(1)
        .is_some_and(|before| steps[before] == Step::Sync(aside));
    let after = &steps[written + 1..];
    let directory = file.parent().unwrap().to_owned();
    let synced = match (before, steps[written] == Step::Remove(file.to_owned())) {
        (true, _) | (_, true) => Some(0),
        (false, false) => after
            .iter()
            .position(|step| *step == Step::Sync(file.to_owned())),
    };
    synced.is_some_and(|synced| after[synced..].contains(&Step::Sync(directory)))
}

async fn until_steps(
    coming: &Coming,
    what: &str,
    done: impl Fn(&[durable::recording::Step]) -> bool,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !done(&coming.steps.steps()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}: {:?}", coming.steps.steps()));
}

/// The last in two parts, of which only the first is sent: its regions are
/// made here and named in the record of the regions left over inside the
/// window, and its call fails once the other part is not laid in time. By
/// the time it answers, that record is synced, though no forget came.
#[tokio::test]
async fn a_last_whose_other_part_never_comes_has_its_left_over_record_synced_by_its_answer() {
    let mut coming = coming().await;
    let answered = coming
        .client
        .last(tokio_stream::iter(vec![
            crate::proto::LastChunk {
                machine: "m".into(),
                state: vec![9, 9],
                part: 0,
                parts: 2,
                ..Default::default()
            },
            crate::proto::LastChunk {
                machine: "m".into(),
                at: 4096,
                data: vec![0xcd; 4096].into(),
                ..Default::default()
            },
        ]))
        .await;
    assert!(answered.is_err(), "the other part never comes");
    let left = coming.left_over();
    let windows = coming.windows();
    assert!(wrote_in_a_window(&windows, &left), "{windows:?}");
    assert!(
        synced_after_written(&coming.steps.steps(), &left),
        "{:?}",
        coming.steps.steps()
    );
    coming.end().await;
}

/// A last that came with no pages before it, whose move is then called
/// off: its window ends with the forget, and what was written in it is
/// synced.
#[tokio::test]
async fn a_move_called_off_after_a_last_with_no_pages_before_it_ends_its_window() {
    let mut coming = coming().await;
    coming
        .client
        .last(tokio_stream::iter(last(&[9, 9], 4096, 0xcd)))
        .await
        .expect("the last is taken");
    coming
        .client
        .forget(crate::proto::ForgetRequest {
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
        })
        .await
        .expect("a move called off is forgotten");
    let left = coming.left_over();
    let windows = coming.windows();
    assert!(wrote_in_a_window(&windows, &left), "{windows:?}");
    // The window's sync was checked above. A later sweep can already be
    // between replacing the left-over record and syncing its directory.
    until_steps(
        &coming,
        "the last change to the record is synced",
        |steps| synced_after_written(steps, &left),
    )
    .await;
    coming.end().await;
}

/// The machine whose last came cannot start here, as this worker said it
/// does not run it: the start fails after the regions are taken as the
/// machine's own (held.json written in the window), and the window still
/// ends with what was written in it synced.
#[tokio::test]
async fn a_start_that_fails_after_the_last_was_taken_ends_its_window() {
    let mut coming = coming().await;
    coming
        .processes
        .starts
        .refusing
        .store(true, std::sync::atomic::Ordering::SeqCst);
    coming
        .client
        .last(tokio_stream::iter(last(&[9, 9], 4096, 0xcd)))
        .await
        .expect("the last is taken");
    coming.agreed(Phase::Running);
    let ran = coming
        .client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: 1,
            ..Default::default()
        })
        .await;
    assert!(ran.is_err(), "the start fails here: {ran:?}");
    let (held, left) = (coming.held(), coming.left_over());
    until_steps(&coming, "the window ends", |steps| {
        steps.contains(&durable::recording::Step::HeldStill(durable::Edge::Ends))
    })
    .await;
    let windows = coming.windows();
    assert!(wrote_in_a_window(&windows, &left), "{windows:?}");
    let steps = coming.steps.steps();
    for file in [&held, &left] {
        assert!(
            !wrote_in_a_window(&windows, file) || synced_after_written(&steps, file),
            "{} is synced after the failed start: {steps:?}",
            file.display()
        );
    }
    coming.end().await;
}
