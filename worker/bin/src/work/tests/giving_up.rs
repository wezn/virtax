//! Giving up layers and regions in the host module, which frees their pages
//! before it returns, while other work goes on.

use super::*;

/// A worker that is not running, and its shared part: what the give-ups use.
fn alone(
    directory: &tempfile::TempDir,
) -> (Arc<Local>, FakeMemory, Arc<Shared<Local, FakeProcesses>>) {
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let memory = FakeMemory::default();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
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
    .unwrap();
    (local, memory, worker.shared())
}

/// Layer `name` in the host module and listed here by the cluster, whole.
fn listed_here(local: &Local, memory: &FakeMemory, name: &str) -> MemoryLayerName {
    let layer = MemoryLayerName::from(name);
    memory.0.lock().unwrap().layers.insert(layer.clone());
    local
        .change(|state| {
            state.memory.insert(
                layer.clone(),
                crate::state::MemoryLayer {
                    size: 4096,
                    segments: Vec::new(),
                    whole: true,
                    here: ["worker-0".into()].into(),
                },
            );
        })
        .unwrap();
    layer
}

fn in_module(memory: &FakeMemory, layer: &MemoryLayerName) -> bool {
    memory.0.lock().unwrap().layers.contains(layer)
}

/// The pass that gives up unused layers reads what is used once, then
/// forgets layer by layer, each as slow as it is large: a task that marks a
/// layer it is about to use after that reading (a wake bringing it) keeps
/// it, since each forget checks again right before it.
#[tokio::test]
async fn a_layer_a_task_comes_to_use_after_the_pass_read_what_is_used_is_not_forgotten() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let layer = listed_here(&local, &memory, "m.wake");
    let (state, forgettable) = shared.unused_now();
    assert_eq!(
        forgettable,
        vec![layer.clone()],
        "unused when the pass reads"
    );
    *lock(&shared.using).marks.entry(layer.clone()).or_default() += 1;
    shared.give_up_now(&state, forgettable).unwrap();
    assert!(in_module(&memory, &layer), "a task uses it now: it is kept");
    assert!(
        !local
            .registered()
            .iter()
            .any(|change| matches!(change, Change::Gone { .. })),
        "and it is not said gone"
    );
    lock(&shared.using).marks.remove(&layer);
    let (state, forgettable) = shared.unused_now();
    shared.give_up_now(&state, forgettable).unwrap();
    assert!(!in_module(&memory, &layer), "unused again, it is given up");
}

/// A task that marks a layer while its forget is under way waits for that
/// forget to end, and then finds the layer gone, and brings it: it never
/// goes on with a layer that is leaving the module.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_that_comes_to_use_a_layer_being_forgotten_waits_for_the_forget_and_finds_it_gone() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let layer = listed_here(&local, &memory, "m.leaving");
    memory.0.lock().unwrap().gives_up_takes = Some(Duration::from_millis(400));
    let (state, forgettable) = shared.unused_now();
    let giving_up = {
        let shared = Arc::clone(&shared);
        std::thread::spawn(move || shared.give_up_now(&state, forgettable))
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    *lock(&shared.using).marks.entry(layer.clone()).or_default() += 1;
    let started = Instant::now();
    shared.forgotten(std::slice::from_ref(&layer)).await;
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "it waited for the forget under way: {:?}",
        started.elapsed()
    );
    assert!(
        !in_module(&memory, &layer),
        "and finds it gone, to be brought"
    );
    giving_up.join().unwrap().unwrap();
}

/// Sweeping regions left over removes them, which frees their pages, with
/// the left-overs' lock released: a task that keeps another left-over
/// meanwhile does not wait for the removal.
#[tokio::test(flavor = "multi_thread")]
async fn a_left_over_kept_while_others_are_swept_does_not_wait_for_their_removal() {
    let directory = tempfile::tempdir().unwrap();
    let (_local, memory, shared) = alone(&directory);
    let region = |name: &str| HeldRegion {
        name: RegionName::from(name),
        at: 0,
        size: 4096,
        under: Vec::new(),
        own: MemoryLayerName::from(format!("{name}.own").as_str()),
        unsure: false,
    };
    memory.0.lock().unwrap().regions.insert(
        RegionName::from("left-1"),
        (Vec::new(), MemoryLayerName::from("left-1.own")),
    );
    shared.leave_over(
        &MachineId::from("m-1"),
        &region("left-1"),
        durable::Keeping::Synced,
    );
    memory.0.lock().unwrap().gives_up_takes = Some(Duration::from_millis(400));
    let sweeping = {
        let shared = Arc::clone(&shared);
        std::thread::spawn(move || shared.sweep_left_over())
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    let started = Instant::now();
    shared.leave_over(
        &MachineId::from("m-2"),
        &region("left-2"),
        durable::Keeping::Synced,
    );
    let took = started.elapsed();
    sweeping.join().unwrap();
    assert!(
        took < Duration::from_millis(100),
        "keeping a left-over did not wait for the sweep's removal: {took:?}"
    );
    let left = lock(&shared.left_over);
    assert!(
        !left.contains_key(&MachineId::from("m-1")),
        "the swept one is gone"
    );
    assert!(
        left.contains_key(&MachineId::from("m-2")),
        "the one kept meanwhile stays"
    );
}

/// Regions made for a coming machine's pages are let go of on a blocking
/// thread: the runtime's own thread goes on with other work meanwhile, which
/// is what the removal waits for here.
#[tokio::test(flavor = "current_thread")]
async fn letting_go_of_a_coming_machines_regions_leaves_the_runtime_to_other_work() {
    let directory = tempfile::tempdir().unwrap();
    let (_local, memory, shared) = alone(&directory);
    memory.0.lock().unwrap().regions.insert(
        RegionName::from("coming-1"),
        (Vec::new(), MemoryLayerName::from("coming-1.own")),
    );
    let gate: Gate = Arc::default();
    memory.0.lock().unwrap().gives_up_gated = Some(Arc::clone(&gate));
    let opening = tokio::spawn(async move {
        let (open, opened) = &*gate;
        *open.lock().unwrap() = true;
        opened.notify_all();
    });
    shared
        .let_go_of(
            &MachineId::from("m"),
            &[HeldRegion {
                name: RegionName::from("coming-1"),
                at: 0,
                size: 4096,
                under: Vec::new(),
                own: MemoryLayerName::from("coming-1.own"),
                unsure: false,
            }],
        )
        .await;
    opening.await.unwrap();
    assert_eq!(
        memory.0.lock().unwrap().gives_up_found_open,
        Some(true),
        "the runtime's thread went on with other work while the region was removed"
    );
}

/// A task of this worker that has no machine of its own.
fn hand(shared: &Arc<Shared<Local, FakeProcesses>>) -> Hand<Local, FakeProcesses> {
    Hand {
        shared: Arc::clone(shared),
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

/// A forget that panics takes its mark with it: a task that comes to use the
/// layer afterwards does not wait for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_forget_that_panics_leaves_no_task_waiting_for_it() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let layer = listed_here(&local, &memory, "m.panics");
    memory.0.lock().unwrap().forget_panics = true;
    let forgetting = {
        let (shared, layer) = (Arc::clone(&shared), layer.clone());
        std::thread::spawn(move || shared.forget_unused(&layer, &BTreeSet::new(), None))
    };
    assert!(forgetting.join().is_err(), "the forget panicked");
    let started = Instant::now();
    tokio::time::timeout(
        Duration::from_secs(1),
        shared.forgotten(std::slice::from_ref(&layer)),
    )
    .await
    .expect("nothing waits for a forget that ended in a panic");
    assert!(started.elapsed() < Duration::from_millis(100));
}

/// Bringing a layer that is being forgotten waits for the forget and then
/// finds it gone: it says so to the cluster, and never takes the layer for
/// one the module still holds.
#[tokio::test(flavor = "multi_thread")]
async fn bringing_a_layer_being_forgotten_waits_and_finds_it_gone() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let layer = listed_here(&local, &memory, "m.wakes");
    memory.0.lock().unwrap().gives_up_takes = Some(Duration::from_millis(400));
    let (state, forgettable) = shared.unused_now();
    let giving_up = {
        let shared = Arc::clone(&shared);
        std::thread::spawn(move || shared.give_up_now(&state, forgettable))
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    let started = Instant::now();
    let mut hand = hand(&shared);
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        hand.bring_once(std::slice::from_ref(&layer)),
    )
    .await;
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "it waited for the forget under way: {:?}",
        started.elapsed()
    );
    assert!(
        !local
            .state()
            .memory
            .get(&layer)
            .is_some_and(|found| found.here.contains(&NodeName::from("worker-0"))),
        "it found the layer gone and told the cluster so, to bring it"
    );
    giving_up.join().unwrap().unwrap();
}

/// Giving up a machine returns once the layers only it had are given up
/// too: a hibernation or a stop that follows says so only then.
#[tokio::test(flavor = "multi_thread")]
async fn giving_up_a_machine_returns_once_its_layers_are_given_up() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let under = listed_here(&local, &memory, "m.under");
    let own = MemoryLayerName::from("m.own");
    let region = RegionName::from("m-region");
    memory
        .0
        .lock()
        .unwrap()
        .regions
        .insert(region.clone(), (vec![under.clone()], own.clone()));
    let id = MachineId::from("m-given-up");
    lock(&shared.held).0.insert(
        id.clone(),
        HeldMachine {
            regions: vec![HeldRegion {
                name: region.clone(),
                at: 0,
                size: 4096,
                under: vec![under.clone()],
                own,
                unsure: false,
            }],
            taps: Vec::new(),
            volumes: Vec::new(),
            left: Vec::new(),
            served: Default::default(),
        },
    );
    memory.0.lock().unwrap().gives_up_takes = Some(Duration::from_millis(300));
    let started = Instant::now();
    hand(&shared)
        .give_up_machine(&id, Leaving::Stays)
        .await
        .expect("given up");
    assert!(
        started.elapsed() >= Duration::from_millis(550),
        "it waited for the region's removal and the layer's forget: {:?}",
        started.elapsed()
    );
    assert!(
        !in_module(&memory, &under),
        "the layer only the machine had is gone once it returns"
    );
}

/// A coming machine's layer whose forget is under way is lacking, however
/// the cluster lists it: once the forget has taken it out of the module it
/// is lacking still, and is received again to be brought from the pool.
/// While the coming machine's regions are made, its layers are marked, and
/// no forget of them begins.
#[tokio::test(flavor = "multi_thread")]
async fn a_coming_machines_layer_being_forgotten_is_lacking_and_brought_again() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let layer = listed_here(&local, &memory, "m.coming");
    let id = MachineId::from("m-coming");
    let needed: BTreeSet<MemoryLayerName> = [layer.clone()].into();
    let mut confirmed = BTreeSet::new();
    let forgetting = Forgetting::marked(&shared.using, &layer).expect("no task uses it");
    assert!(
        shared.bring_lacking(&id, &needed, &mut confirmed).unwrap(),
        "a layer whose forget is under way is lacking, though the module still has it"
    );
    memory.0.lock().unwrap().layers.remove(&layer);
    drop(forgetting);
    assert!(
        shared.bring_lacking(&id, &needed, &mut confirmed).unwrap(),
        "listed here, but gone from the module: lacking"
    );
    assert!(
        in_module(&memory, &layer),
        "and received again, to be brought from the pool"
    );
    assert!(
        shared.bring_lacking(&id, &needed, &mut confirmed).unwrap(),
        "received again but not brought yet: lacking still, the cluster told it is gone"
    );
    assert!(
        !local
            .state()
            .memory
            .get(&layer)
            .is_some_and(|found| found.here.contains(&NodeName::from("worker-0"))),
        "the cluster no longer lists it here until the pool's bring says so"
    );
    let marked = Marked::new(&shared.using, needed.iter().cloned());
    assert!(
        shared
            .forget_unused(&layer, &BTreeSet::new(), None)
            .unwrap()
            .is_none(),
        "no forget begins while the coming machine's layers are marked"
    );
    drop(marked);
}

/// While a coming machine's regions are made, the layers it needs are
/// marked: a forget of one of them, tried while another is still being
/// brought, is refused, and goes through once the receive has let go.
#[tokio::test(flavor = "multi_thread")]
async fn a_layer_a_coming_machine_needs_is_not_forgotten_while_its_regions_are_made() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let needed = listed_here(&local, &memory, "m.needed");
    let coming = MemoryLayerName::from("m.coming");
    let id = MachineId::from("m-coming-marks");
    local
        .change(|state| {
            state.memory.insert(
                coming.clone(),
                crate::state::MemoryLayer {
                    size: 4096,
                    segments: Vec::new(),
                    whole: true,
                    here: BTreeSet::new(),
                },
            );
            state.machines.insert(
                id.clone(),
                Machine {
                    most: None,
                    shape: Shape {
                        cpus: 1,
                        memory: 4096,
                        boot: "root".into(),
                        nets: Vec::new(),
                    },
                    boot: Boot::Kernel {
                        kernel: "/kernel".into(),
                        command_line: String::new(),
                        assets: None,
                    },
                    disks: Vec::new(),
                    on: Some("worker-1".into()),
                    phase: Phase::Running,
                    wanted: Phase::Running,
                    from: None,
                    begin: None,
                    regions: vec![crate::state::Region {
                        at: 0,
                        size: 4096,
                        layers: vec![
                            needed.clone(),
                            coming.clone(),
                            MemoryLayerName::from("m.own"),
                        ],
                    }],
                    moving: None,
                    gently: None,
                    held_still_at_most: None,
                    arriving: None,
                },
            );
        })
        .unwrap();
    lock(&shared.expecting).insert(
        id.clone(),
        Expected {
            from: "worker-1".into(),
            attempt: String::new(),
            built: None,
            nets: Vec::new(),
            tap_indexes: BTreeMap::new(),
            vmm: None,
            layers: BTreeSet::new(),
            carried: None,
            shows: false,
        },
    );
    let receiving = {
        let (shared, id) = (Arc::clone(&shared), id.clone());
        tokio::spawn(async move {
            shared
                .receive(&id, &BTreeSet::new(), durable::Keeping::Synced)
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !receiving.is_finished(),
        "the receive waits for the layer the pool has"
    );
    assert!(
        shared
            .forget_unused(&needed, &BTreeSet::new(), None)
            .unwrap()
            .is_none(),
        "a forget of a layer the coming machine needs is refused while its regions are made"
    );
    assert!(in_module(&memory, &needed));
    receiving.abort();
    let _ = receiving.await;
    assert!(
        shared
            .forget_unused(&needed, &BTreeSet::new(), None)
            .unwrap()
            .is_some(),
        "once the receive has let go, the forget goes through"
    );
}

/// A give-up pass in which one listed layer cannot be forgotten goes on:
/// the layers after it are given up and told gone, and the failure is
/// answered at the end.
#[tokio::test(flavor = "multi_thread")]
async fn a_give_up_pass_goes_on_past_a_layer_it_cannot_forget() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let layers = ["m.first", "m.second", "m.third"].map(|name| listed_here(&local, &memory, name));
    memory
        .0
        .lock()
        .unwrap()
        .forget_fails
        .insert(layers[1].clone());
    assert!(
        shared.give_up_unused().is_err(),
        "the pass answers the failure"
    );
    for layer in [&layers[0], &layers[2]] {
        assert!(!in_module(&memory, layer), "{layer} is given up");
        assert!(!here(&local, layer), "and told gone");
    }
    assert!(
        in_module(&memory, &layers[1]) && here(&local, &layers[1]),
        "the one that failed stays"
    );
}

/// A layer the module will not forget (a region over it) and a layer a task
/// here uses are never told gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_layer_in_use_or_kept_is_never_told_gone() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let in_use = listed_here(&local, &memory, "m.in-use");
    let kept = listed_here(&local, &memory, "m.kept");
    memory.0.lock().unwrap().regions.insert(
        RegionName::from("m-region"),
        (vec![in_use.clone()], MemoryLayerName::from("m-region.own")),
    );
    *lock(&shared.using).marks.entry(kept.clone()).or_default() += 1;
    shared.give_up_unused().unwrap();
    for layer in [&in_use, &kept] {
        assert!(in_module(&memory, layer), "{layer} stays in the module");
        assert!(here(&local, layer), "and is not told gone");
    }
}

/// The layers a merge replaced are forgotten and each is reported as the
/// give-up pass reports: told gone, no longer being saved.
#[tokio::test(flavor = "multi_thread")]
async fn layers_a_merge_replaced_are_forgotten_and_told_gone() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let replaced = listed_here(&local, &memory, "m.merged-away");
    lock(&shared.saving).insert(replaced.clone());
    hand(&shared)
        .forget_merged_away(
            &MachineId::from("m-merging"),
            std::slice::from_ref(&replaced),
        )
        .await;
    assert!(!in_module(&memory, &replaced), "forgotten");
    assert!(!here(&local, &replaced), "told gone");
    assert!(
        !lock(&shared.saving).contains(&replaced),
        "and no longer being saved"
    );
}

/// A layer the pass forgot, brought back by a task here (in the module
/// again, marked, listed here) while the pass still forgets another, stays
/// listed here: the pass told it gone as it forgot it, before it came back.
#[tokio::test(flavor = "multi_thread")]
async fn a_layer_brought_back_while_the_pass_forgets_another_stays_listed_here() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let first = listed_here(&local, &memory, "m.first");
    let second = listed_here(&local, &memory, "m.second");
    memory.0.lock().unwrap().gives_up_takes = Some(Duration::from_millis(400));
    let (state, forgettable) = shared.unused_now();
    assert_eq!(forgettable, vec![first.clone(), second.clone()]);
    let giving_up = {
        let shared = Arc::clone(&shared);
        std::thread::spawn(move || shared.give_up_now(&state, forgettable))
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while in_module(&memory, &first) {
        assert!(Instant::now() < deadline, "the first is forgotten");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        in_module(&memory, &second),
        "the pass is still forgetting the second"
    );
    memory.0.lock().unwrap().layers.insert(first.clone());
    *lock(&shared.using).marks.entry(first.clone()).or_default() += 1;
    local
        .change(|state| {
            if let Some(found) = state.memory.get_mut(&first) {
                found.here.insert("worker-0".into());
            }
        })
        .unwrap();
    giving_up.join().unwrap().unwrap();
    assert!(
        in_module(&memory, &first) && here(&local, &first),
        "the layer brought back is in the module and listed here"
    );
    assert!(
        !in_module(&memory, &second) && !here(&local, &second),
        "the second is given up and told gone"
    );
}

/// A layer a merge replaced that the module will not forget (a region over
/// it), or that a task here uses, is never told gone.
#[tokio::test(flavor = "multi_thread")]
async fn layers_a_merge_replaced_that_are_in_use_or_kept_are_never_told_gone() {
    let directory = tempfile::tempdir().unwrap();
    let (local, memory, shared) = alone(&directory);
    let in_use = listed_here(&local, &memory, "m.merged-in-use");
    let kept = listed_here(&local, &memory, "m.merged-kept");
    memory.0.lock().unwrap().regions.insert(
        RegionName::from("m-region"),
        (vec![in_use.clone()], MemoryLayerName::from("m-region.own")),
    );
    *lock(&shared.using).marks.entry(kept.clone()).or_default() += 1;
    hand(&shared)
        .forget_merged_away(
            &MachineId::from("m-merging"),
            &[in_use.clone(), kept.clone()],
        )
        .await;
    for layer in [&in_use, &kept] {
        assert!(in_module(&memory, layer), "{layer} stays in the module");
        assert!(here(&local, layer), "and is not told gone");
    }
}

fn here(local: &Local, layer: &MemoryLayerName) -> bool {
    local
        .state()
        .memory
        .get(layer)
        .is_some_and(|found| found.here.contains(&NodeName::from("worker-0")))
}
