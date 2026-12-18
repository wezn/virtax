use super::*;

/// A worker alone, with the host module stood in for and a storage server
/// that answers, for tests that drive the worker's own steps one by one.
struct Alone {
    worker: Worker<Local, FakeProcesses>,
    memory: FakeMemory,
    local: Arc<Local>,
    stop: CancellationToken,
    directory: tempfile::TempDir,
}

impl Alone {
    fn start() -> Self {
        Self::start_over(tempfile::tempdir().unwrap(), FakeMemory::default())
    }

    /// A worker started again over `directory` (what it holds, what is left
    /// over) and a host module that kept what it held.
    fn start_over(directory: tempfile::TempDir, memory: FakeMemory) -> Self {
        let local = Arc::new(
            Local::open(
                "worker-0".into(),
                directory.path().join("record.json"),
                || State::new(64 * MIB, Vec::new()),
            )
            .unwrap(),
        );
        let stop = CancellationToken::new();
        let link_at = directory.path().join("link.sock");
        let storage = FakeStorage {
            cluster: local.clone(),
            kept: Arc::default(),
            here: Arc::default(),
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
            spare: 1,
            sockets: Sockets::default(),
            maker: None,
            network: None,
            nets: nets(),
        })
        .unwrap();
        Self {
            worker,
            memory,
            local,
            stop,
            directory,
        }
    }

    /// Stops this worker and starts another over what it left.
    fn started_again(mut self) -> Self {
        let directory = std::mem::replace(&mut self.directory, tempfile::tempdir().unwrap());
        let memory = self.memory.clone();
        drop(self);
        Self::start_over(directory, memory)
    }

    /// Places machine `id` in the cluster's state: on `on`, in `phase`.
    fn place(&self, id: &MachineId, on: Option<&str>, phase: Phase) {
        self.local
            .change(|state| {
                state.machines.insert(
                    id.clone(),
                    Machine {
                        most: None,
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
                        disks: Vec::new(),
                        on: on.map(NodeName::from),
                        phase,
                        wanted: phase,
                        from: None,
                        begin: None,
                        regions: Vec::new(),
                        moving: None,
                        gently: None,
                        held_still_at_most: None,
                        arriving: None,
                    },
                );
            })
            .unwrap();
    }

    fn forget_machine(&self, id: &MachineId) {
        self.local
            .change(|state| {
                state.machines.remove(id);
            })
            .unwrap();
    }

    /// Names `layer` as kept for machine `id`, whatever the machine is.
    fn add_kept_now(&self, id: &MachineId, layer: &MemoryLayerName) {
        self.worker
            .shared
            .add_kept(id, &BTreeSet::from([layer.clone()]), "a test keeps it");
    }

    /// What is kept for machine `id`: each entry's layers and why.
    fn kept(&self, id: &MachineId) -> Vec<(Vec<MemoryLayerName>, Option<String>)> {
        crate::work::left_over::load(&crate::work::left_over::path(
            &self.directory.path().join("held.json"),
        ))
        .get(id)
        .map(|entries| {
            entries
                .iter()
                .map(|entry| (entry.under.clone(), entry.kept.clone()))
                .collect()
        })
        .unwrap_or_default()
    }

    /// A layer brought here for a coming machine, as from the pool.
    fn brought(&self, name: &str) -> MemoryLayerName {
        let layer = MemoryLayerName::from(name);
        self.memory.receive(&layer, 64 * MIB).unwrap();
        layer
    }

    /// A region made for a coming machine's pages over `under`.
    fn made_over(&self, under: &MemoryLayerName, own: &str) -> HeldRegion {
        let made = self
            .memory
            .create(64 * MIB, std::slice::from_ref(under), &own.into())
            .unwrap();
        HeldRegion {
            name: made.name,
            at: 0,
            size: 64 * MIB,
            under: made.under,
            own: made.own,
            unsure: false,
        }
    }

    fn hand(&self) -> Hand<Local, FakeProcesses> {
        Hand {
            shared: Arc::clone(&self.worker.shared),
            running: None,
            using: Vec::new(),
            stopping: CancellationToken::new(),
            at: 0,
            triggered: None,
            still: None,
            attempt: String::new(),
            again: 0,
            slowed: None,
            stalls: 0,
            fresh: 0,
        }
    }

    /// The regions and layers the host module still has.
    fn left_in_module(&self) -> (usize, BTreeSet<MemoryLayerName>) {
        let module = self.memory.0.lock().unwrap();
        (module.regions.len(), module.layers.clone())
    }
}

impl Drop for Alone {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// A region made for a coming machine's pages and let go, as when its
/// machine is no longer on its way here, takes with it the layer brought for
/// it to lie on: the host module holds nothing of the machine afterwards.
#[tokio::test]
async fn a_region_let_go_gives_up_the_layers_it_lay_on() {
    let alone = Alone::start();
    let id = MachineId::from("mch_a");
    let under = alone.brought("mch_a.18ed0001");
    let region = alone.made_over(&under, "mch_a.18ed0002");
    alone.worker.shared.let_go_of(&id, &[region]).await;
    assert_eq!(
        alone.left_in_module(),
        (0, BTreeSet::new()),
        "the region and the layer under it are gone from the host module"
    );
}

/// A region still mapped when it is let go is left over; once nothing maps
/// it, it is removed with the layer it lay on.
#[tokio::test]
async fn a_left_over_region_removed_gives_up_the_layers_it_lay_on() {
    let alone = Alone::start();
    let id = MachineId::from("mch_b");
    let under = alone.brought("mch_b.18ed0001");
    let region = alone.made_over(&under, "mch_b.18ed0002");
    alone.memory.0.lock().unwrap().in_use = Some(Arc::new(|| true));
    alone.worker.shared.let_go_of(&id, &[region]).await;
    assert_eq!(
        alone.left_in_module(),
        (1, BTreeSet::from([under.clone()])),
        "a region still mapped is left over, with the layer under it"
    );
    alone.memory.0.lock().unwrap().in_use = None;
    alone.worker.shared.sweep_left_over();
    assert_eq!(
        alone.left_in_module(),
        (0, BTreeSet::new()),
        "the region left over and the layer under it are gone once nothing maps it"
    );
}

/// The layers brought here ahead of a machine that is then not coming are
/// given up when it is forgotten, though no region was made over them.
#[tokio::test]
async fn an_expected_machine_forgotten_gives_up_the_layers_brought_for_it() {
    let alone = Alone::start();
    let id = MachineId::from("mch_c");
    let brought = alone.brought("mch_c.18ed0001");
    lock(&alone.worker.shared.expecting).insert(
        id.clone(),
        Expected {
            from: NodeName::from("worker-1"),
            attempt: String::new(),
            built: None,
            nets: Vec::new(),
            tap_indexes: BTreeMap::new(),
            vmm: None,
            layers: BTreeSet::from([brought]),
            carried: None,
            shows: false,
        },
    );
    alone
        .hand()
        .forget_coming(&id, &NodeName::from("worker-1"))
        .await;
    assert_eq!(
        alone.left_in_module(),
        (0, BTreeSet::new()),
        "the layer brought for the machine is gone from the host module"
    );
}

/// A region let go for a machine placed here that has not run here yet keeps
/// the layer it lay on for the machine, said with why; once the machine runs
/// here its own regions hold that layer, and when it stops the layer goes with
/// its region: nothing is left in the host module.
#[tokio::test]
async fn layers_kept_for_a_machine_placed_here_go_with_its_own_region_when_it_has_run_and_stopped()
{
    let alone = Alone::start();
    let id = MachineId::from("mch_d");
    alone.place(&id, Some("worker-0"), Phase::Running);
    let under = alone.brought("mch_d.18ed0001");
    let region = alone.made_over(&under, "mch_d.18ed0002");
    alone.worker.shared.let_go_of(&id, &[region]).await;
    assert_eq!(
        alone.kept(&id),
        vec![(
            vec![under.clone()],
            Some("it is placed here and has not run here yet".to_owned())
        )],
        "the layer is kept for the machine, with why"
    );
    assert_eq!(alone.left_in_module(), (0, BTreeSet::from([under.clone()])));
    let running = alone.made_over(&under, "mch_d.18ed0003");
    lock(&alone.worker.shared.held).0.insert(
        id.clone(),
        HeldMachine {
            regions: vec![running.clone()],
            taps: Vec::new(),
            volumes: Vec::new(),
            left: Vec::new(),
            served: Default::default(),
        },
    );
    alone.worker.shared.sweep_left_over();
    assert!(
        alone.kept(&id).is_empty(),
        "nothing is kept once it runs here"
    );
    assert_eq!(
        alone.left_in_module(),
        (1, BTreeSet::from([under.clone()])),
        "its own region holds the layer"
    );
    alone.memory.remove(&running.name).unwrap();
    lock(&alone.worker.shared.held).0.remove(&id);
    let _ = alone.worker.shared.give_up_layers_with(
        &BTreeSet::from([running.name.clone()]),
        &BTreeSet::from([under.clone(), running.own.clone()]),
        None,
        true,
    );
    assert_eq!(
        alone.left_in_module(),
        (0, BTreeSet::new()),
        "stopped, the layer goes with its region"
    );
}

/// Layers kept for a machine are given up once it is placed elsewhere, once
/// it stops, and once it is gone: nothing is kept, nothing held.
#[tokio::test]
async fn layers_kept_for_a_machine_go_once_it_is_placed_elsewhere_stops_or_is_gone() {
    for change in ["placed elsewhere", "stopped", "gone"] {
        let alone = Alone::start();
        let id = MachineId::from("mch_e");
        alone.place(&id, Some("worker-0"), Phase::Running);
        let under = alone.brought("mch_e.18ed0001");
        let region = alone.made_over(&under, "mch_e.18ed0002");
        alone.worker.shared.let_go_of(&id, &[region]).await;
        assert_eq!(alone.kept(&id).len(), 1, "{change}: kept first");
        match change {
            "placed elsewhere" => alone.place(&id, Some("worker-1"), Phase::Running),
            "stopped" => alone.place(&id, Some("worker-0"), Phase::Stopped),
            _ => alone.forget_machine(&id),
        }
        alone.worker.shared.sweep_left_over();
        assert!(alone.kept(&id).is_empty(), "{change}: nothing kept");
        assert_eq!(
            alone.left_in_module(),
            (0, BTreeSet::new()),
            "{change}: nothing held"
        );
    }
}

/// While the worker does not follow the cluster, nothing is given up on a
/// guess: the layer is kept, and given up once it follows again.
#[tokio::test]
async fn nothing_is_given_up_while_the_worker_does_not_follow_the_cluster() {
    let alone = Alone::start();
    let id = MachineId::from("mch_f");
    let under = alone.brought("mch_f.18ed0001");
    let region = alone.made_over(&under, "mch_f.18ed0002");
    alone.local.hold(Some("a test holds it up"));
    alone.worker.shared.let_go_of(&id, &[region]).await;
    assert_eq!(
        alone.kept(&id),
        vec![(
            vec![under.clone()],
            Some("this worker does not follow the cluster yet".to_owned())
        )]
    );
    assert_eq!(alone.left_in_module(), (0, BTreeSet::from([under])));
    alone.local.hold(None);
    alone.worker.shared.sweep_left_over();
    assert!(alone.kept(&id).is_empty());
    assert_eq!(alone.left_in_module(), (0, BTreeSet::new()));
}

/// At a start: what an earlier run kept for a machine that has gone since,
/// and a region left over with the merged layers it lay on for a machine
/// removed days ago (the leftovers of worker-0 at a roll), are given up by
/// the first sweep: nothing is left in the host module.
#[tokio::test]
async fn at_a_start_what_was_kept_or_left_over_for_machines_gone_is_given_up() {
    let alone = Alone::start();
    let kept_for = MachineId::from("mch_g");
    alone.place(&kept_for, Some("worker-0"), Phase::Running);
    let under = alone.brought("mch_g.18ed0001");
    let region = alone.made_over(&under, "mch_g.18ed0002");
    alone.worker.shared.let_go_of(&kept_for, &[region]).await;
    assert_eq!(alone.kept(&kept_for).len(), 1);
    let removed = MachineId::from("mch_h");
    let merged = [
        alone.brought("mch_h.18ed0001"),
        alone.brought("mch_h.18ed0002"),
    ];
    let made = alone
        .memory
        .create(64 * MIB, &merged, &"mch_h.18ed0003".into())
        .unwrap();
    alone.worker.shared.leave_over(
        &removed,
        &HeldRegion {
            name: made.name,
            at: 0,
            size: 64 * MIB,
            under: made.under,
            own: made.own,
            unsure: false,
        },
        durable::Keeping::Synced,
    );
    alone.forget_machine(&kept_for);
    let alone = alone.started_again();
    alone.worker.shared.sweep_left_over();
    assert!(alone.kept(&kept_for).is_empty() && alone.kept(&removed).is_empty());
    assert_eq!(
        alone.left_in_module(),
        (0, BTreeSet::new()),
        "nothing is left in the host module"
    );
}

/// The same, the stop going through the worker's own path: a machine whose
/// layer was kept for it runs here on a region over that layer, then stops
/// (give_up_machine): its region and every layer under it go, and nothing is
/// left in the host module or kept.
#[tokio::test]
async fn a_machine_kept_for_that_runs_here_and_stops_leaves_nothing_held() {
    let alone = Alone::start();
    let id = MachineId::from("mch_i");
    alone.place(&id, Some("worker-0"), Phase::Running);
    let under = alone.brought("mch_i.18ed0001");
    let region = alone.made_over(&under, "mch_i.18ed0002");
    alone.worker.shared.let_go_of(&id, &[region]).await;
    assert_eq!(alone.kept(&id).len(), 1, "kept first");
    let running = alone.made_over(&under, "mch_i.18ed0003");
    lock(&alone.worker.shared.held).0.insert(
        id.clone(),
        HeldMachine {
            regions: vec![running],
            taps: Vec::new(),
            volumes: Vec::new(),
            left: Vec::new(),
            served: Default::default(),
        },
    );
    alone.worker.shared.sweep_left_over();
    assert!(alone.kept(&id).is_empty(), "nothing kept once it runs here");
    alone.place(&id, Some("worker-0"), Phase::Stopped);
    alone
        .hand()
        .give_up_machine(&id, Leaving::Stays)
        .await
        .expect("the machine is given up");
    assert!(alone.kept(&id).is_empty());
    assert_eq!(
        alone.left_in_module(),
        (0, BTreeSet::new()),
        "its region and the layer under it are gone"
    );
}

/// A layer the cluster lists here and the pool has whole, as any layer
/// brought from the pool is, stays kept for its machine through the
/// periodic pass that gives up what nothing here uses.
#[tokio::test]
async fn a_kept_layer_the_pool_has_whole_outlives_the_periodic_pass() {
    let alone = Alone::start();
    let id = MachineId::from("mch_j");
    alone.place(&id, Some("worker-0"), Phase::Running);
    let under = alone.brought("mch_j.18ed0001");
    alone
        .local
        .change(|state| {
            state.memory.insert(
                under.clone(),
                crate::state::MemoryLayer {
                    size: 64 * MIB,
                    segments: Vec::new(),
                    whole: true,
                    here: BTreeSet::from([NodeName::from("worker-0")]),
                },
            );
        })
        .unwrap();
    let region = alone.made_over(&under, "mch_j.18ed0002");
    alone.worker.shared.let_go_of(&id, &[region]).await;
    alone.worker.shared.give_up_unused().unwrap();
    assert_eq!(alone.kept(&id).len(), 1, "still kept for the machine");
    assert_eq!(
        alone.left_in_module(),
        (0, BTreeSet::from([under])),
        "and still held"
    );
}

/// Two machines with one layer brought for both: giving up what is kept for
/// one never gives up what is kept for the other.
#[tokio::test]
async fn what_is_kept_for_one_machine_is_not_given_up_with_anothers() {
    let alone = Alone::start();
    let (first, second) = (MachineId::from("mch_k"), MachineId::from("mch_l"));
    let shared = alone.brought("mch_k.18ed0001");
    for id in [&first, &second] {
        alone.place(id, Some("worker-0"), Phase::Running);
        alone
            .worker
            .shared
            .give_up_or_keep_brought(id, &BTreeSet::from([shared.clone()]));
    }
    alone.place(&first, Some("worker-1"), Phase::Running);
    alone.worker.shared.sweep_left_over();
    assert!(alone.kept(&first).is_empty());
    assert_eq!(alone.kept(&second).len(), 1, "kept for the other");
    assert_eq!(alone.left_in_module(), (0, BTreeSet::from([shared])));
    alone.place(&second, Some("worker-1"), Phase::Running);
    alone.worker.shared.sweep_left_over();
    assert_eq!(alone.left_in_module(), (0, BTreeSet::new()));
}

/// A region whose own layer the module still holds after its removal (a
/// region frozen first) keeps that layer for its machine with the others,
/// and gives it up with them.
#[tokio::test]
async fn a_region_s_own_layer_left_behind_is_kept_and_given_up_with_the_rest() {
    let alone = Alone::start();
    let id = MachineId::from("mch_m");
    alone.place(&id, Some("worker-0"), Phase::Running);
    let under = alone.brought("mch_m.18ed0001");
    let region = alone.made_over(&under, "mch_m.18ed0002");
    alone.memory.receive(&region.own, 64 * MIB).unwrap();
    let own = region.own.clone();
    alone.worker.shared.let_go_of(&id, &[region]).await;
    assert_eq!(
        alone
            .kept(&id)
            .first()
            .map(|(layers, _)| layers.iter().cloned().collect::<BTreeSet<_>>()),
        Some(BTreeSet::from([under.clone(), own])),
        "its own is kept with what it lay on"
    );
    alone.place(&id, Some("worker-1"), Phase::Running);
    alone.worker.shared.sweep_left_over();
    assert_eq!(alone.left_in_module(), (0, BTreeSet::new()));
    assert!(alone.kept(&id).is_empty());
}

/// A kept layer whose forget the module refuses stays named, with why; it is
/// tried again only once a region went, and goes then.
#[tokio::test]
async fn a_refused_forget_keeps_its_layer_named_until_it_goes() {
    let alone = Alone::start();
    let id = MachineId::from("mch_n");
    alone.place(&id, Some("worker-0"), Phase::Running);
    let under = alone.brought("mch_n.18ed0001");
    let region = alone.made_over(&under, "mch_n.18ed0002");
    alone.worker.shared.let_go_of(&id, &[region]).await;
    alone
        .memory
        .0
        .lock()
        .unwrap()
        .forget_fails
        .insert(under.clone());
    alone.place(&id, Some("worker-1"), Phase::Running);
    alone.worker.shared.sweep_left_over();
    assert_eq!(
        alone.kept(&id),
        vec![(
            vec![under.clone()],
            Some("their forget was refused or failed, and is tried again".to_owned())
        )]
    );
    alone.memory.0.lock().unwrap().forget_fails.clear();
    alone.worker.shared.sweep_left_over();
    assert_eq!(
        alone.kept(&id).len(),
        1,
        "not tried again while no region went"
    );
    let other = alone.made_over(&under, "mch_n.18ed0003");
    alone.worker.shared.remove_counted(&other.name).unwrap();
    alone.worker.shared.sweep_left_over();
    assert!(alone.kept(&id).is_empty(), "tried again once a region went");
    assert_eq!(alone.left_in_module(), (0, BTreeSet::new()));
}

/// The reason in the file is what holds the layer now; and a machine has
/// one entry for what is kept for it, however many attempts were let go.
#[tokio::test]
async fn the_reason_is_said_anew_and_a_machine_has_one_kept_entry() {
    let alone = Alone::start();
    let id = MachineId::from("mch_o");
    let (one, two) = (
        alone.brought("mch_o.18ed0001"),
        alone.brought("mch_o.18ed0002"),
    );
    alone.local.hold(Some("a test holds it up"));
    let first = alone.made_over(&one, "mch_o.18ed0003");
    alone.worker.shared.let_go_of(&id, &[first]).await;
    let second = alone.made_over(&two, "mch_o.18ed0004");
    alone.worker.shared.let_go_of(&id, &[second]).await;
    let kept = alone.kept(&id);
    assert_eq!(kept.len(), 1, "one entry: {kept:?}");
    assert_eq!(kept[0].0, vec![one.clone(), two.clone()]);
    assert_eq!(
        kept[0].1.as_deref(),
        Some("this worker does not follow the cluster yet")
    );
    alone.place(&id, Some("worker-0"), Phase::Running);
    alone.local.hold(None);
    alone.worker.shared.sweep_left_over();
    assert_eq!(
        alone.kept(&id)[0].1.as_deref(),
        Some("it is placed here and has not run here yet"),
        "the reason now"
    );
}

/// A region left over that is found gone already (removed by another path)
/// still gives up the layers it lay on.
#[tokio::test]
async fn a_left_over_region_found_gone_gives_up_what_it_lay_on() {
    let alone = Alone::start();
    let id = MachineId::from("mch_p");
    let under = alone.brought("mch_p.18ed0001");
    let region = alone.made_over(&under, "mch_p.18ed0002");
    alone
        .worker
        .shared
        .leave_over(&id, &region, durable::Keeping::Synced);
    alone.memory.remove(&region.name).unwrap();
    alone.worker.shared.sweep_left_over();
    assert_eq!(alone.left_in_module(), (0, BTreeSet::new()));
    assert!(alone.kept(&id).is_empty());
}

/// While a machine's regions left over are being removed, the file still
/// names them: another write of the file meanwhile never leaves them out.
#[tokio::test]
async fn regions_being_removed_stay_in_the_file_meanwhile() {
    let alone = Alone::start();
    let (id, other) = (MachineId::from("mch_q"), MachineId::from("mch_r"));
    let under = alone.brought("mch_q.18ed0001");
    let region = alone.made_over(&under, "mch_q.18ed0002");
    alone
        .worker
        .shared
        .leave_over(&id, &region, durable::Keeping::Synced);
    alone.memory.0.lock().unwrap().gives_up_takes = Some(Duration::from_millis(400));
    let shared = Arc::clone(&alone.worker.shared);
    let (removing, machine) = (
        std::thread::spawn(move || {
            shared.remove_left_over(&MachineId::from("mch_q"), durable::Keeping::Synced)
        }),
        id.clone(),
    );
    std::thread::sleep(Duration::from_millis(100));
    let other_region = alone.made_over(&under, "mch_r.18ed0001");
    alone
        .worker
        .shared
        .leave_over(&other, &other_region, durable::Keeping::Synced);
    let file = crate::work::left_over::load(&crate::work::left_over::path(
        &alone.directory.path().join("held.json"),
    ));
    assert!(
        file.get(&machine)
            .is_some_and(|entries| !entries.is_empty()),
        "the region being removed is still named: {file:?}"
    );
    removing.join().unwrap().unwrap();
}

/// Makes `layer` listed here and whole in the pool, as any layer brought
/// from the pool is, so that the periodic pass would take it.
fn listed_whole(alone: &Alone, layer: &MemoryLayerName) {
    alone
        .local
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
        })
        .unwrap();
}

/// A pass while an expected machine is being let go of (here: its receive
/// lock held, as a write in progress holds it) finds the layers brought for
/// it named, and leaves them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_while_an_expected_machine_is_let_go_of_leaves_what_was_brought_for_it() {
    let alone = Alone::start();
    let id = MachineId::from("mch_s");
    alone.place(&id, Some("worker-0"), Phase::Running);
    let brought = alone.brought("mch_s.18ed0001");
    listed_whole(&alone, &brought);
    lock(&alone.worker.shared.expecting).insert(
        id.clone(),
        Expected {
            from: NodeName::from("worker-1"),
            attempt: String::new(),
            built: None,
            nets: Vec::new(),
            tap_indexes: BTreeMap::new(),
            vmm: None,
            layers: BTreeSet::from([brought.clone()]),
            carried: None,
            shows: false,
        },
    );
    let receiving = alone.worker.shared.receive_lock(&id);
    let held_up = receiving.lock().await;
    let mut hand = alone.hand();
    let machine = id.clone();
    let forgetting = tokio::spawn(async move {
        hand.forget_coming(&machine, &NodeName::from("worker-1"))
            .await;
    });
    while lock(&alone.worker.shared.expecting).contains_key(&id) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let shared = Arc::clone(&alone.worker.shared);
    tokio::task::spawn_blocking(move || shared.give_up_unused())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        alone.left_in_module(),
        (0, BTreeSet::from([brought.clone()])),
        "the pass meanwhile left the layer brought for it"
    );
    drop(held_up);
    forgetting.await.unwrap();
    assert_eq!(alone.kept(&id).len(), 1, "kept for it afterwards");
}

/// A layer named for a machine while a slow forget of it goes on is either
/// still held and named, or gone and not named: never named and gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_added_during_a_slow_forget_never_outlives_the_layer() {
    let alone = Alone::start();
    let (going, other) = (MachineId::from("mch_t"), MachineId::from("mch_u"));
    let layer = alone.brought("mch_t.18ed0001");
    alone.add_kept_now(&going, &layer);
    alone.memory.0.lock().unwrap().gives_up_takes = Some(Duration::from_millis(600));
    let shared = Arc::clone(&alone.worker.shared);
    let sweeping = std::thread::spawn(move || shared.sweep_left_over());
    std::thread::sleep(Duration::from_millis(200));
    let shared = Arc::clone(&alone.worker.shared);
    let naming = {
        let (other, layer) = (other.clone(), layer.clone());
        std::thread::spawn(move || {
            shared.add_kept(&other, &BTreeSet::from([layer]), "a test names it")
        })
    };
    sweeping.join().unwrap();
    naming.join().unwrap();
    let held = alone.left_in_module().1.contains(&layer);
    let named = alone
        .kept(&other)
        .iter()
        .any(|(layers, _)| layers.contains(&layer));
    assert_eq!(named, held, "named only while held");
}

/// A region left over names the layers it lay on until it is swept, even
/// once the region is gone from the module: no forget takes them meanwhile.
#[tokio::test]
async fn a_left_over_region_s_entry_holds_its_layers_until_it_is_swept() {
    let alone = Alone::start();
    let id = MachineId::from("mch_v");
    let under = alone.brought("mch_v.18ed0001");
    let region = alone.made_over(&under, "mch_v.18ed0002");
    alone
        .worker
        .shared
        .leave_over(&id, &region, durable::Keeping::Synced);
    alone.memory.remove(&region.name).unwrap();
    assert!(matches!(
        alone
            .worker
            .shared
            .forget_unused(&under, &BTreeSet::new(), None),
        Ok(None)
    ));
    assert_eq!(alone.left_in_module(), (0, BTreeSet::from([under])));
}

/// What the module refuses to forget stays named, with why: after a region
/// left over is removed, and when layers brought for a machine are given up.
#[tokio::test]
async fn refused_forgets_after_a_removal_or_of_brought_layers_stay_named() {
    let refused = Some("their forget was refused or failed, and is tried again".to_owned());
    let alone = Alone::start();
    let id = MachineId::from("mch_w");
    let under = alone.brought("mch_w.18ed0001");
    let region = alone.made_over(&under, "mch_w.18ed0002");
    alone
        .worker
        .shared
        .leave_over(&id, &region, durable::Keeping::Synced);
    alone
        .memory
        .0
        .lock()
        .unwrap()
        .forget_fails
        .insert(under.clone());
    alone.worker.shared.sweep_left_over();
    assert_eq!(
        alone.kept(&id),
        vec![(vec![under.clone()], refused.clone())]
    );
    let brought_for = MachineId::from("mch_x");
    let brought = alone.brought("mch_x.18ed0001");
    alone
        .memory
        .0
        .lock()
        .unwrap()
        .forget_fails
        .insert(brought.clone());
    alone
        .worker
        .shared
        .give_up_or_keep_brought(&brought_for, &BTreeSet::from([brought.clone()]));
    assert_eq!(alone.kept(&brought_for), vec![(vec![brought], refused)]);
}

/// While a slow forget goes on, nothing else waits for it: a receive's look
/// at what is left over, a region left over recorded, a layer kept for a
/// machine, and a timer on the runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_waits_for_a_slow_forget() {
    let alone = Alone::start();
    let (going, other) = (MachineId::from("mch_y"), MachineId::from("mch_z"));
    let layer = alone.brought("mch_y.18ed0001");
    alone.add_kept_now(&going, &layer);
    let kept = alone.brought("mch_z.18ed0001");
    let region = alone.made_over(&kept, "mch_z.18ed0002");
    alone.memory.0.lock().unwrap().gives_up_takes = Some(Duration::from_millis(1500));
    let shared = Arc::clone(&alone.worker.shared);
    let sweeping = tokio::task::spawn_blocking(move || shared.sweep_left_over());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let timer = Instant::now();
    let ticked = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        timer.elapsed()
    });
    let began = Instant::now();
    alone
        .worker
        .shared
        .remove_left_over(&other, durable::Keeping::Synced)
        .unwrap();
    alone
        .worker
        .shared
        .leave_over(&other, &region, durable::Keeping::Synced);
    alone
        .worker
        .shared
        .add_kept(&other, &BTreeSet::from([kept]), "a test keeps it");
    let took = began.elapsed();
    let ticked = ticked.await.unwrap();
    assert!(
        took < Duration::from_millis(300),
        "a receive's work took {took:?}"
    );
    assert!(
        ticked < Duration::from_millis(300),
        "a 10 ms timer took {ticked:?}"
    );
    sweeping.await.unwrap();
}

/// A forget the module refused is tried again after a while even when no
/// region goes, for a failure that passes on a retry.
#[tokio::test]
async fn a_refused_forget_is_tried_again_after_a_while() {
    let alone = Alone::start();
    let id = MachineId::from("mch_aa");
    let layer = alone.brought("mch_aa.18ed0001");
    alone
        .memory
        .0
        .lock()
        .unwrap()
        .forget_fails
        .insert(layer.clone());
    alone
        .worker
        .shared
        .give_up_or_keep_brought(&id, &BTreeSet::from([layer.clone()]));
    assert_eq!(alone.kept(&id).len(), 1, "refused, kept");
    alone.memory.0.lock().unwrap().forget_fails.clear();
    alone.worker.shared.sweep_left_over();
    assert_eq!(alone.kept(&id).len(), 1, "not tried again at once");
    std::thread::sleep(Duration::from_millis(350));
    alone.worker.shared.sweep_left_over();
    assert!(alone.kept(&id).is_empty(), "tried again after a while");
    assert_eq!(alone.left_in_module(), (0, BTreeSet::new()));
}

/// While a region let go is being removed, the layers under it are named
/// in the file already.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_layers_under_a_region_let_go_are_named_while_it_is_removed() {
    let alone = Alone::start();
    let id = MachineId::from("mch_ab");
    alone.place(&id, Some("worker-0"), Phase::Running);
    let under = alone.brought("mch_ab.18ed0001");
    let region = alone.made_over(&under, "mch_ab.18ed0002");
    alone.memory.0.lock().unwrap().gives_up_takes = Some(Duration::from_millis(400));
    let shared = Arc::clone(&alone.worker.shared);
    let machine = id.clone();
    let letting_go = tokio::spawn(async move { shared.let_go_of(&machine, &[region]).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        alone.kept(&id),
        vec![(
            vec![under.clone()],
            Some("its region is being removed".to_owned())
        )]
    );
    letting_go.await.unwrap();
}

/// The pass leaves out the layers the file names: it never tries them.
#[tokio::test]
async fn the_pass_leaves_out_what_the_file_names() {
    let alone = Alone::start();
    let id = MachineId::from("mch_ac");
    let layer = alone.brought("mch_ac.18ed0001");
    listed_whole(&alone, &layer);
    alone.add_kept_now(&id, &layer);
    let (_, forgettable) = alone.worker.shared.unused_now();
    assert!(!forgettable.contains(&layer), "{forgettable:?}");
}

/// Two forgets of one layer at once: the one that ends first, finding it
/// missing, leaves the layer marked while the other still frees it.
#[test]
fn a_layer_two_forgets_race_on_stays_marked_until_the_last_ends() {
    let mut forgets = crate::work::left_over::Forgets::default();
    let layer = MemoryLayerName::from("mch_ad.18ed0001");
    forgets.mark(&layer);
    forgets.mark(&layer);
    forgets.ended(&layer, false);
    assert!(forgets.going(&layer, forgets.done), "still being forgotten");
    let before = forgets.done;
    forgets.ended(&layer, true);
    assert!(forgets.going(&layer, before), "forgotten since");
    assert!(
        !forgets.going(&layer, forgets.done),
        "and nothing under way now"
    );
}

/// A layer whose holding was read just before it was forgotten is not
/// named: what add_kept counts as gone runs from before its read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_layer_forgotten_while_its_holding_is_read_is_not_named() {
    let alone = Alone::start();
    let (going, other) = (MachineId::from("mch_ae"), MachineId::from("mch_af"));
    let layer = alone.brought("mch_ae.18ed0001");
    alone.add_kept_now(&going, &layer);
    alone.memory.0.lock().unwrap().held_takes = Some(Duration::from_millis(400));
    let shared = Arc::clone(&alone.worker.shared);
    let naming = {
        let (other, layer) = (other.clone(), layer.clone());
        std::thread::spawn(move || {
            shared.add_kept(&other, &BTreeSet::from([layer]), "a test names it")
        })
    };
    std::thread::sleep(Duration::from_millis(100));
    alone.memory.0.lock().unwrap().held_takes = None;
    alone.worker.shared.sweep_left_over();
    naming.join().unwrap();
    let held = alone.left_in_module().1.contains(&layer);
    let named = alone
        .kept(&other)
        .iter()
        .any(|(layers, _)| layers.contains(&layer));
    assert!(!held, "the layer was forgotten");
    assert_eq!(named, held, "named only while held");
}

/// A disk the storage server does not serve, gone from the view of a worker
/// that does not follow the cluster yet (one started again, whose view may
/// lack a volume agreed before its start), is not let go on that guess. Once
/// the worker follows, a volume still gone is let go as removed.
#[tokio::test]
async fn a_disk_not_served_gone_from_the_view_waits_for_the_worker_to_follow() {
    let alone = Alone::start();
    let heard = &alone.worker.shared.parts.link.heard;
    let volume = VolumeName::from("dsk-gone");
    crate::link::not_served_for_test(heard, volume.clone(), LayerName::from("dsk-gone-live"));
    let removal_ordered = || {
        !heard
            .unanswered(&|order| {
                matches!(order, Order::Drop { volume: of, removed: true } if *of == volume)
            })
            .is_empty()
    };
    alone
        .local
        .hold(Some("started again, not following the cluster yet"));
    alone.worker.drop_removed_not_served(&alone.local.state());
    assert!(
        !removal_ordered(),
        "nothing is let go on a view that may lack the volume"
    );
    alone.local.hold(None);
    alone.worker.drop_removed_not_served(&alone.local.state());
    assert!(
        removal_ordered(),
        "once it follows, the removed disk is let go"
    );
}
