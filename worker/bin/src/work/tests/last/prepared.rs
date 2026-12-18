use super::*;

fn built() -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 * MIB,
        room_cpus: 1,
        room_memory: 64 * MIB,
        queues: 1,
        present: vec![0],
        ..Default::default()
    }
}

/// What each vmm of the worker holds: how it was built ahead and with what
/// memory, the state it was restored from, and the taps it held.
pub(super) type Vmms = Vec<(
    Option<(vmm::AsBuilt, Option<String>)>,
    Option<Vec<u8>>,
    Vec<String>,
)>;

pub(super) fn vmms(processes: &FakeProcesses) -> Vmms {
    processes
        .running
        .lock()
        .unwrap()
        .values()
        .map(|(_, vmm)| {
            let held = vmm.0.lock().unwrap();
            (
                held.prepared.clone(),
                held.restored.clone(),
                held.held_taps.clone(),
            )
        })
        .collect()
}

pub(super) async fn prepared(processes: &FakeProcesses) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !vmms(processes)
            .iter()
            .any(|(prepared, _, _)| prepared.is_some())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the vmm kept for the machine is built ahead");
}

impl Coming {
    async fn told_to_run(&mut self) {
        self.client
            .run(crate::proto::RunRequest {
                machine: "m".into(),
                at: 1,
                ..Default::default()
            })
            .await
            .expect("it runs");
    }

    /// The machine's memory here is what was sent, in the region made for
    /// its pages, and nothing of it came from the pool.
    fn memory_as_sent(&self) {
        let module = self.memory.0.lock().unwrap();
        assert_eq!(module.regions.len(), 1, "{:?}", module.regions);
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 0)),
            Some(&vec![0xab; 4096])
        );
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 4096)),
            Some(&vec![0xcd; 4096])
        );
        drop(module);
        let here = self.here.lock().unwrap();
        assert!(here.fetches.is_empty(), "{:?}", here.fetches);
        assert!(here.brings.is_empty(), "{:?}", here.brings);
    }
}

/// Told how the machine is built where it runs, the vmm kept for it is built
/// ahead during the rounds, as that says and with the machine's memory, and
/// the run only restores the state its last carried into it: it is not taken
/// and started.
#[tokio::test]
async fn a_machine_whose_vmm_was_built_ahead_is_restored_into_it_from_its_last_on_being_told_to_run()
 {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    let tap = crate::vmm::tap_name("vx", "m", "eth0");
    assert_eq!(
        vmms(&coming.processes),
        vec![(
            Some((built(), Some("virtax-m".to_owned()))),
            None,
            vec![tap.clone()]
        )],
        "the vmm that holds its taps is built ahead, before the move is agreed, and runs nothing"
    );
    coming.agreed(Phase::Running);
    coming.told_to_run().await;
    assert_eq!(
        coming.local.state().machines[&MachineId::from("m")].phase,
        Phase::Running
    );
    assert_eq!(
        vmms(&coming.processes),
        vec![(
            Some((built(), Some("virtax-m".to_owned()))),
            Some(vec![9, 9]),
            vec![tap]
        )],
        "the same vmm runs it, from the state its last carried"
    );
    assert!(coming.processes.taken_states().is_empty(), "no vmm took it");
    coming.memory_as_sent();
    coming.end().await;
}

/// A machine that was paused where it ran is restored paused.
#[tokio::test]
async fn a_paused_machine_whose_vmm_was_built_ahead_is_restored_paused() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    coming.agreed(Phase::Paused);
    coming.told_to_run().await;
    assert_eq!(
        coming.local.state().machines[&MachineId::from("m")].phase,
        Phase::Paused
    );
    let held = vmms(&coming.processes);
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].1, Some(vec![9, 9]));
    assert!(coming.processes.taken_states().is_empty());
    coming.end().await;
}

/// A vmm of a build that cannot be built ahead: the machine is taken and
/// started at its carry-on, as before.
#[tokio::test]
async fn a_machine_whose_vmm_cannot_be_built_ahead_is_taken_and_started_from_its_last() {
    let processes_old = |coming: &Coming| {
        coming
            .processes
            .starts
            .old
            .store(true, std::sync::atomic::Ordering::SeqCst);
    };
    let mut coming = coming_built(Some(built())).await;
    processes_old(&coming);
    coming.sent().await;
    coming.agreed(Phase::Running);
    coming.told_to_run().await;
    assert_eq!(
        coming.local.state().machines[&MachineId::from("m")].phase,
        Phase::Running
    );
    coming.ran_from_its_last();
    assert!(
        vmms(&coming.processes)
            .iter()
            .all(|(prepared, restored, _)| prepared.is_none() && restored.is_none())
    );
    coming.end().await;
}

/// Not told how the machine is built, nothing is built ahead.
#[tokio::test]
async fn a_machine_expected_without_how_it_is_built_is_not_built_ahead() {
    let mut coming = coming().await;
    coming.sent().await;
    coming.agreed(Phase::Running);
    coming.told_to_run().await;
    coming.ran_from_its_last();
    assert!(
        vmms(&coming.processes)
            .iter()
            .all(|(prepared, _, _)| prepared.is_none())
    );
    coming.end().await;
}

/// A vmm built ahead that refuses the state as one of a machine built
/// otherwise is ended, and another vmm takes and starts the machine from that
/// state, on the memory that was sent.
#[tokio::test]
async fn a_machine_whose_state_does_not_fit_the_vmm_built_ahead_is_taken_and_started_by_another() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .processes
        .starts
        .unfit
        .store(true, std::sync::atomic::Ordering::SeqCst);
    coming.sent().await;
    prepared(&coming.processes).await;
    coming.agreed(Phase::Running);
    coming.told_to_run().await;
    assert_eq!(
        coming.local.state().machines[&MachineId::from("m")].phase,
        Phase::Running
    );
    assert_eq!(
        coming.processes.taken_states(),
        vec![vec![9, 9]],
        "another vmm takes it from the state its last carried"
    );
    assert!(
        vmms(&coming.processes)
            .iter()
            .all(|(prepared, _, _)| prepared.is_none()),
        "the vmm built ahead is ended"
    );
    coming.memory_as_sent();
    coming.end().await;
}

/// A move called off after its vmm was built ahead ends that vmm and lets
/// go of the region made for its pages.
#[tokio::test]
async fn a_move_called_off_after_its_vmm_was_built_ahead_ends_that_vmm() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    coming
        .client
        .forget(crate::proto::ForgetRequest {
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
        })
        .await
        .expect("a move called off is forgotten");
    assert!(vmms(&coming.processes).is_empty(), "the vmm is ended");
    assert!(coming.memory.0.lock().unwrap().regions.is_empty());
    coming.end().await;
}

impl Coming {
    /// The switch is agreed: the machine is on this worker as it was where it
    /// ran, `wanted`, its volume open here, and carried on from no point.
    fn switched(&self, wanted: Phase) {
        self.local
            .change(|state| {
                if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                    m.on = Some("worker-1".into());
                    m.moving = None;
                    m.from = None;
                    m.phase = wanted;
                    m.wanted = wanted;
                }
                if let Some(volume) = state.volumes.get_mut(&VolumeName::from("m.root")) {
                    volume.open = Some("worker-1".into());
                    volume.held = Some("worker-1".into());
                }
            })
            .unwrap();
    }
}

/// A machine switched here with no point, whose state came with its last, is
/// restored into the vmm built ahead for it; the run is answered only once
/// it runs there, although the cluster has it running from the switch on.
#[tokio::test]
async fn a_machine_switched_here_with_no_point_is_restored_from_its_last_and_its_run_waits_for_it()
{
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    coming.switched(Phase::Running);
    coming.told_to_run().await;
    let tap = crate::vmm::tap_name("vx", "m", "eth0");
    assert_eq!(
        vmms(&coming.processes),
        vec![(
            Some((built(), Some("virtax-m".to_owned()))),
            Some(vec![9, 9]),
            vec![tap]
        )],
        "by the time the run is answered, the vmm built ahead runs it from the state its last carried"
    );
    assert!(coming.processes.taken_states().is_empty(), "no vmm took it");
    coming.memory_as_sent();
    coming.end().await;
}

/// A machine switched here whose disk the worker it left handed over is
/// opened from where it was let go: taken over, not warmed.
#[tokio::test]
async fn a_switched_machine_s_disk_handed_over_is_taken_over_and_not_warmed() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    coming
        .client
        .pushed(crate::proto::PushedRequest {
            machine: "m".into(),
            volume: "m.root".into(),
            through: 0,
            at: 0,
            left: Some(crate::proto::DiskLeft {
                live: "m.root.live".into(),
                sequence: 0,
                newest_slot: None,
                newest_at: None,
                ..Default::default()
            }),
            held: Vec::new(),
        })
        .await
        .expect("the disk is read up to where it was let go");
    let warmed_before = coming.here.lock().unwrap().warmed.len();
    coming.switched(Phase::Running);
    coming.told_to_run().await;
    {
        let here = coming.here.lock().unwrap();
        assert!(
            here.disks.contains(&("take over", String::from("m.root"))),
            "{:?}",
            here.disks
        );
        assert_eq!(
            here.warmed.len(),
            warmed_before,
            "the disk is not warmed: {:?}",
            here.warmed
        );
        let at = |what: &str| {
            here.disks
                .iter()
                .position(|(done, of)| *done == what && of == "m.root")
        };
        assert!(
            matches!((at("take over"), at("resume")), (Some(taken), Some(resumed)) if taken < resumed),
            "taken over held, and resumed once the machine runs here: {:?}",
            here.disks
        );
    }
    coming.end().await;
}

/// A machine expected here has its disks followed from then on, before any
/// of its memory comes.
#[tokio::test]
async fn a_machine_expected_here_has_its_disk_followed_at_once() {
    let coming = coming_built(Some(built())).await;
    let followed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if coming
                .here
                .lock()
                .unwrap()
                .disks
                .contains(&("follow", String::from("m.root")))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(followed.is_ok(), "{:?}", coming.here.lock().unwrap().disks);
    coming.end().await;
}

/// A disk handed over whose live layer this worker cannot read up to where
/// it was let go is refused, and the machine switched here then opens it
/// whole from the pool rather than from where it was followed.
#[tokio::test]
async fn a_disk_not_read_up_to_where_it_was_let_go_is_refused_and_warmed_whole_at_the_run() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    let refused = coming
        .client
        .pushed(crate::proto::PushedRequest {
            machine: "m".into(),
            volume: "m.root".into(),
            through: 4096,
            at: 0,
            left: Some(crate::proto::DiskLeft {
                live: "m.root.live".into(),
                sequence: 3,
                newest_slot: None,
                newest_at: None,
                ..Default::default()
            }),
            held: Vec::new(),
        })
        .await;
    assert!(
        refused.is_err(),
        "the storage server read up to batch 0, not 3: {refused:?}"
    );
    let warmed_before = coming.here.lock().unwrap().warmed.len();
    coming.switched(Phase::Running);
    coming.told_to_run().await;
    {
        let here = coming.here.lock().unwrap();
        assert!(
            !here.disks.contains(&("take over", String::from("m.root"))),
            "{:?}",
            here.disks
        );
        assert!(here.warmed.len() > warmed_before, "{:?}", here.warmed);
    }
    coming.end().await;
}

/// Where the worker a machine moves from let a disk go comes with the places
/// its log holds there, and the disk is read up to there with them: the
/// storage server here reads them before this worker's view has the grants.
#[tokio::test]
async fn a_disk_let_go_is_read_on_with_the_places_its_writer_named() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    coming
        .client
        .pushed(crate::proto::PushedRequest {
            machine: "m".into(),
            volume: "m.root".into(),
            through: 4096,
            at: 0,
            left: Some(crate::proto::DiskLeft {
                live: "m.root.live".into(),
                sequence: 0,
                held: vec![
                    crate::proto::HeldPlace {
                        pool: "storage-1".into(),
                        at: 64 << 20,
                    },
                    crate::proto::HeldPlace {
                        pool: "storage-2".into(),
                        at: 128 << 20,
                    },
                ],
                ..Default::default()
            }),
            held: Vec::new(),
        })
        .await
        .expect("the disk is read up to where it was let go");
    let followed_with = coming.here.lock().unwrap().followed_with.clone();
    assert_eq!(
        followed_with.last(),
        Some(&vec![
            ("storage-1".to_owned(), 64 << 20),
            ("storage-2".to_owned(), 128 << 20)
        ]),
        "read on with the places named: {followed_with:?}"
    );
    coming.end().await;
}

/// A machine switched here whose disk was taken over, and whose start then
/// fails, is brought back to the worker it came from: the disk this worker
/// took over is let go as it was taken (given up, as a released layer is),
/// never dropped, since a drop of a written live layer freezes it while the
/// worker it came from takes the same live layer back.
#[tokio::test]
async fn a_disk_taken_over_for_a_start_that_failed_is_given_up_and_never_dropped() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .processes
        .starts
        .unfit
        .store(true, std::sync::atomic::Ordering::SeqCst);
    coming
        .processes
        .starts
        .refusing
        .store(true, std::sync::atomic::Ordering::SeqCst);
    coming.sent().await;
    prepared(&coming.processes).await;
    coming
        .client
        .pushed(crate::proto::PushedRequest {
            machine: "m".into(),
            volume: "m.root".into(),
            through: 0,
            at: 0,
            left: Some(crate::proto::DiskLeft {
                live: "m.root.live".into(),
                sequence: 0,
                newest_slot: None,
                newest_at: None,
                ..Default::default()
            }),
            held: Vec::new(),
        })
        .await
        .expect("the disk is read up to where it was let go");
    coming.switched(Phase::Running);
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.arriving = Some("worker-0".into());
            }
        })
        .unwrap();
    let ran = coming
        .client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: 1,
            ..Default::default()
        })
        .await;
    assert!(ran.is_err(), "the start fails here: {ran:?}");
    let volume = String::from("m.root");
    assert!(
        coming
            .here
            .lock()
            .unwrap()
            .disks
            .contains(&("take over", volume.clone())),
        "the disk was taken over for the start"
    );
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-0".into());
                m.moving = None;
                m.arriving = None;
            }
            if let Some(disk) = state.volumes.get_mut(&VolumeName::from("m.root")) {
                disk.open = Some("worker-0".into());
                disk.held = Some("worker-0".into());
            }
        })
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !coming
        .here
        .lock()
        .unwrap()
        .disks
        .contains(&("give up", volume.clone()))
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    {
        let here = coming.here.lock().unwrap();
        assert!(
            !here.dropped.contains(&volume),
            "a disk taken over for a start that failed is never dropped: {:?} {:?}",
            here.dropped,
            here.disks
        );
        assert!(
            here.disks.contains(&("give up", volume.clone())),
            "it is given up as it was taken: {:?}",
            here.disks
        );
        assert!(
            !here.disks.contains(&("resume", volume.clone())),
            "it is never taken as this worker's to write: {:?}",
            here.disks
        );
    }
    coming.end().await;
}

/// The same, brought back late (after the worker it came from stopped telling
/// it to run, as #936 now has it bring the machine back): meanwhile the disk
/// is never dropped nor resumed here, however often its start is tried again
/// (a start tried again warms it held, as it can no longer be taken over),
/// and it is given up as it was taken.
#[tokio::test]
async fn a_disk_taken_over_for_a_start_that_failed_stays_as_it_was_taken_until_a_late_back() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .processes
        .starts
        .unfit
        .store(true, std::sync::atomic::Ordering::SeqCst);
    coming
        .processes
        .starts
        .refusing
        .store(true, std::sync::atomic::Ordering::SeqCst);
    coming.sent().await;
    prepared(&coming.processes).await;
    coming
        .client
        .pushed(crate::proto::PushedRequest {
            machine: "m".into(),
            volume: "m.root".into(),
            through: 0,
            at: 0,
            left: Some(crate::proto::DiskLeft {
                live: "m.root.live".into(),
                sequence: 0,
                newest_slot: None,
                newest_at: None,
                ..Default::default()
            }),
            held: Vec::new(),
        })
        .await
        .expect("the disk is read up to where it was let go");
    coming.switched(Phase::Running);
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.arriving = Some("worker-0".into());
            }
        })
        .unwrap();
    let ran = coming
        .client
        .run(crate::proto::RunRequest {
            machine: "m".into(),
            at: 1,
            ..Default::default()
        })
        .await;
    assert!(ran.is_err(), "the start fails here: {ran:?}");
    let volume = String::from("m.root");
    assert!(
        coming
            .here
            .lock()
            .unwrap()
            .disks
            .contains(&("take over", volume.clone())),
        "the disk was taken over for the start"
    );
    tokio::time::sleep(crate::work::MOVING_ON + Duration::from_secs(1)).await;
    {
        let here = coming.here.lock().unwrap();
        assert!(
            !here.dropped.contains(&volume)
                && !here
                    .disks
                    .iter()
                    .any(|(what, of)| *what == "resume" && *of == volume),
            "neither dropped nor taken as this worker's to write while the machine may still be brought back: {:?} {:?}",
            here.dropped,
            here.disks
        );
        assert!(
            here.warmed.contains(&volume),
            "its start was tried again meanwhile, and warmed the disk held: {:?}",
            here.warmed
        );
    }
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-0".into());
                m.moving = None;
                m.arriving = None;
            }
            if let Some(disk) = state.volumes.get_mut(&VolumeName::from("m.root")) {
                disk.open = Some("worker-0".into());
                disk.held = Some("worker-0".into());
            }
        })
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !coming
        .here
        .lock()
        .unwrap()
        .disks
        .contains(&("give up", volume.clone()))
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    {
        let here = coming.here.lock().unwrap();
        assert!(
            !here.dropped.contains(&volume),
            "a disk taken over for a start that failed is never dropped: {:?} {:?}",
            here.dropped,
            here.disks
        );
        assert!(
            here.disks.contains(&("give up", volume.clone())),
            "it is given up as it was taken: {:?}",
            here.disks
        );
        assert!(
            !here.disks.contains(&("resume", volume.clone())),
            "it is never taken as this worker's to write: {:?}",
            here.disks
        );
    }
    coming.end().await;
}

/// Whether a disk belongs to a machine that never ran here is this worker's
/// own record, not what the storage server last said: with nothing told held
/// (as after the storage server started again), a disk of a machine kept as
/// arriving here is given up as it was taken; once the machine is no longer
/// arriving here, it is dropped.
#[tokio::test]
async fn a_disk_of_a_machine_kept_as_arriving_is_given_up_whatever_the_storage_server_last_said() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    coming.switched(Phase::Running);
    let volume = VolumeName::from("m.root");
    lock(&coming.shared.held)
        .0
        .entry(MachineId::from("m"))
        .or_default()
        .volumes = vec![volume.clone()];
    assert!(
        !coming
            .shared
            .parts
            .link
            .heard
            .read(|heard| heard.held.contains(&volume)),
        "the storage server says nothing held of it"
    );
    assert!(
        matches!(coming.shared.letting_go(&volume, false), LettingGo::By(Order::GiveUp(given)) if given == volume),
        "kept as arriving here: given up as it was taken"
    );
    coming.shared.arriving(&MachineId::from("m"), false);
    assert!(
        matches!(coming.shared.letting_go(&volume, false), LettingGo::By(Order::Drop { volume: dropped, removed: false }) if dropped == volume),
        "no longer arriving here: dropped"
    );
    coming.end().await;
}

/// A machine stopped while arriving here, with nothing told held of its disk
/// (as after the storage server started again): the pass that stops it lets
/// its disk go by a GiveUp, as a disk of a machine that never ran here, never
/// by a Drop that could open it here and freeze it.
#[tokio::test]
async fn a_disk_of_a_machine_stopped_while_arriving_is_given_up_never_dropped() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    coming.switched(Phase::Running);
    let volume = VolumeName::from("m.root");
    lock(&coming.shared.held)
        .0
        .entry(MachineId::from("m"))
        .or_default()
        .volumes = vec![volume.clone()];
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Stopped;
                m.phase = Phase::Stopped;
            }
        })
        .unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            {
                let here = coming.here.lock().unwrap();
                if here.dropped.contains(&String::from("m.root")) {
                    return "a Drop";
                }
                if here.disks.contains(&("give up", String::from("m.root"))) {
                    return "a GiveUp";
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("its disk is let go");
    assert_eq!(
        outcome, "a GiveUp",
        "the stopped machine's disk is let go by {outcome}"
    );
    coming.end().await;
}

/// Beside a storage server of the build before (it says nothing of holding a
/// volume until resumed, takes a volume over writable and tells no `held`),
/// a disk of a machine that never ran here is let go by a Drop as before:
/// never a GiveUp that server would refuse at every pass.
#[tokio::test]
async fn beside_a_storage_server_of_the_build_before_a_disk_is_let_go_by_a_drop() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    coming.switched(Phase::Running);
    let volume = VolumeName::from("m.root");
    lock(&coming.shared.held)
        .0
        .entry(MachineId::from("m"))
        .or_default()
        .volumes = vec![volume.clone()];
    let heard = &coming.shared.parts.link.heard;
    let cluster = coming.local.as_ref();
    crate::link::heard_for_test(
        cluster,
        heard,
        wire::told::Told::Local(wire::TellLocal {
            layers: Vec::new(),
            holds_until_resumed: false,
        }),
    )
    .await;
    crate::link::heard_for_test(
        cluster,
        heard,
        wire::told::Told::Warm(wire::TellWarm {
            volume: volume.0.clone(),
            live: "m.root.live".into(),
            held: false,
        }),
    )
    .await;
    assert!(
        matches!(coming.shared.letting_go(&volume, false), LettingGo::By(Order::Drop { volume: dropped, removed: false }) if dropped == volume),
        "let go by a Drop, as the build before did"
    );
    crate::link::heard_for_test(
        cluster,
        heard,
        wire::told::Told::Local(wire::TellLocal {
            layers: Vec::new(),
            holds_until_resumed: true,
        }),
    )
    .await;
    assert!(
        matches!(coming.shared.letting_go(&volume, false), LettingGo::By(Order::GiveUp(given)) if given == volume),
        "a storage server that holds until resumed is asked to give it up"
    );
    coming.end().await;
}

/// In the instant after a new link, before the storage server has said
/// whether it holds a volume until it is resumed, a disk of a machine that
/// never ran here is not let go at all: neither a Drop that could open it
/// and freeze it, nor a GiveUp a server of the build before would refuse.
#[tokio::test]
async fn a_disk_of_a_machine_that_never_ran_here_waits_for_the_storage_servers_word_on_a_new_link()
{
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    coming.switched(Phase::Running);
    let volume = VolumeName::from("m.root");
    lock(&coming.shared.held)
        .0
        .entry(MachineId::from("m"))
        .or_default()
        .volumes = vec![volume.clone()];
    let heard = &coming.shared.parts.link.heard;
    crate::link::not_said_yet_for_test(heard);
    assert_eq!(
        coming.shared.letting_go(&volume, false),
        LettingGo::AwaitsWord,
        "not let go before the storage server says what it holds"
    );
    let cluster = coming.local.as_ref();
    crate::link::heard_for_test(
        cluster,
        heard,
        wire::told::Told::Local(wire::TellLocal {
            layers: Vec::new(),
            holds_until_resumed: true,
        }),
    )
    .await;
    assert!(
        matches!(coming.shared.letting_go(&volume, false), LettingGo::By(Order::GiveUp(given)) if given == volume),
        "given up once it says it holds"
    );
    crate::link::not_said_yet_for_test(heard);
    crate::link::heard_for_test(
        cluster,
        heard,
        wire::told::Told::Local(wire::TellLocal {
            layers: Vec::new(),
            holds_until_resumed: false,
        }),
    )
    .await;
    assert!(
        matches!(coming.shared.letting_go(&volume, false), LettingGo::By(Order::Drop { volume: dropped, removed: false }) if dropped == volume),
        "dropped, as before, beside a server of the build before"
    );
    coming.end().await;
}

/// Stopped while it arrives, in the instant after a new link: its disk is let
/// go only once the storage server has said that it holds a volume until it
/// is resumed, and then it is given up, never dropped.
#[tokio::test]
async fn a_disk_of_a_machine_stopped_while_arriving_waits_for_the_links_word_then_is_given_up() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    coming.switched(Phase::Running);
    let volume = VolumeName::from("m.root");
    lock(&coming.shared.held)
        .0
        .entry(MachineId::from("m"))
        .or_default()
        .volumes = vec![volume.clone()];
    crate::link::not_said_yet_for_test(&coming.shared.parts.link.heard);
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Stopped;
                m.phase = Phase::Stopped;
            }
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let let_go = |here: &Here| {
        here.dropped.contains(&String::from("m.root"))
            || here.disks.contains(&("give up", String::from("m.root")))
    };
    assert!(
        !let_go(&coming.here.lock().unwrap()),
        "nothing is let go before the storage server says what it holds"
    );
    crate::link::heard_for_test(
        coming.local.as_ref(),
        &coming.shared.parts.link.heard,
        wire::told::Told::Local(wire::TellLocal {
            layers: Vec::new(),
            holds_until_resumed: true,
        }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !let_go(&coming.here.lock().unwrap()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("let go once the storage server said it");
    {
        let here = coming.here.lock().unwrap();
        assert!(
            here.disks.contains(&("give up", String::from("m.root")))
                && !here.dropped.contains(&String::from("m.root")),
            "given up, never dropped: {:?} {:?}",
            here.disks,
            here.dropped
        );
    }
    coming.end().await;
}

/// A storage server that says nothing of what it holds on a new link for
/// longer than letting go waits: the disk of a machine that never ran here
/// is held back, neither dropped nor given up; the worker asks the storage
/// server again, and once it says it holds, the disk is given up.
#[tokio::test]
async fn a_disk_of_a_machine_stopped_while_arriving_is_held_back_while_the_link_says_nothing() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    coming.switched(Phase::Running);
    let volume = VolumeName::from("m.root");
    lock(&coming.shared.held)
        .0
        .entry(MachineId::from("m"))
        .or_default()
        .volumes = vec![volume.clone()];
    crate::link::not_said_yet_for_test(&coming.shared.parts.link.heard);
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Stopped;
                m.phase = Phase::Stopped;
            }
        })
        .unwrap();
    let let_go = |here: &Here| {
        here.dropped.contains(&String::from("m.root"))
            || here.disks.contains(&("give up", String::from("m.root")))
    };
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        !let_go(&coming.here.lock().unwrap()),
        "held back while the storage server says nothing"
    );
    tokio::time::timeout(Duration::from_secs(30), async {
        while !let_go(&coming.here.lock().unwrap()) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("let go once the storage server, asked again, said it holds");
    {
        let here = coming.here.lock().unwrap();
        assert!(
            here.disks.contains(&("give up", String::from("m.root")))
                && !here.dropped.contains(&String::from("m.root")),
            "given up, never dropped: {:?} {:?}",
            here.disks,
            here.dropped
        );
    }
    coming.end().await;
}

/// A machine that ran here, stopped right after a new link whose storage
/// server has not said yet what it holds and what it does not serve: the
/// worker asks at once, and lets its disk go by a Drop only once it has
/// heard, never before.
#[tokio::test]
async fn a_disk_of_a_machine_that_ran_here_is_dropped_once_the_new_link_said_what_it_holds() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    coming.switched(Phase::Running);
    let volume = VolumeName::from("m.root");
    lock(&coming.shared.held)
        .0
        .entry(MachineId::from("m"))
        .or_default()
        .volumes = vec![volume.clone()];
    coming.shared.arriving(&MachineId::from("m"), false);
    crate::link::not_said_yet_for_test(&coming.shared.parts.link.heard);
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Stopped;
                m.phase = Phase::Stopped;
            }
        })
        .unwrap();
    let dropped = |coming: &Coming| {
        coming
            .here
            .lock()
            .unwrap()
            .dropped
            .contains(&String::from("m.root"))
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !dropped(&coming),
        "nothing is let go before the new link says what it holds and does not serve"
    );
    crate::link::heard_for_test(
        coming.local.as_ref(),
        &coming.shared.parts.link.heard,
        wire::told::Told::Local(wire::TellLocal {
            layers: Vec::new(),
            holds_until_resumed: true,
        }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !dropped(&coming) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("dropped once the word came");
    coming.end().await;
}

/// The disk taken over for a machine switched here takes the machine's
/// writes before anything of its held-still window is synced here.
#[tokio::test]
async fn the_disk_taken_over_takes_the_machine_s_writes_before_its_window_is_synced() {
    let mut coming = coming_built(Some(built())).await;
    let here = coming.here.clone();
    coming.steps.watching(move || {
        let resumed = here
            .lock()
            .unwrap()
            .disks
            .contains(&("resume", String::from("m.root")));
        match resumed {
            true => String::from("resumed"),
            false => String::from("held"),
        }
    });
    coming.sent().await;
    prepared(&coming.processes).await;
    coming
        .client
        .pushed(crate::proto::PushedRequest {
            machine: "m".into(),
            volume: "m.root".into(),
            through: 0,
            at: 0,
            left: Some(crate::proto::DiskLeft {
                live: "m.root.live".into(),
                sequence: 0,
                newest_slot: None,
                newest_at: None,
                ..Default::default()
            }),
            held: Vec::new(),
        })
        .await
        .expect("the disk is read up to where it was let go");
    coming.switched(Phase::Running);
    coming.told_to_run().await;
    until_steps(&coming, "the window ends", |steps| {
        steps.contains(&durable::recording::Step::HeldStill(durable::Edge::Ends))
    })
    .await;
    coming.windows();
    assert!(
        coming
            .here
            .lock()
            .unwrap()
            .disks
            .contains(&("take over", String::from("m.root")))
    );
    assert_eq!(
        coming.steps.first_sync_after_the_window().as_deref(),
        Some("resumed"),
        "{:?}",
        coming.steps.watched()
    );
    coming.end().await;
}

/// What a test logs at info, kept to be read back.
#[derive(Clone, Default)]
struct Kept(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Kept {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Kept {
    type Writer = Kept;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// The line a machine whose last came straight writes as it runs here says
/// what taking its last waited for: the map of what is received, the vmm
/// built ahead's first word, the machine's receive lock and the map again.
#[tokio::test]
async fn a_machine_whose_last_came_straight_says_what_taking_its_last_waited_for() {
    let kept = Kept::default();
    let _logs = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(kept.clone())
            .finish(),
    );
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    coming.switched(Phase::Running);
    coming.told_to_run().await;
    coming.end().await;
    let logged = String::from_utf8(kept.0.lock().unwrap().clone()).unwrap();
    let line = logged
        .lines()
        .find(|line| line.contains("a machine whose last came straight runs here, step by step"))
        .unwrap_or_else(|| panic!("no step line in: {logged}"));
    for field in [
        "last_and_prepare_us=",
        "map_us=",
        "first_word_us=",
        "receive_lock_us=",
        "map_again_us=",
        "tap_us=",
        "keep_us=",
    ] {
        assert!(line.contains(field), "{field} in {line}");
    }
}

/// A machine switched here is given the taps made for it as it was
/// expected: none is made again while it is held still, so no network call
/// is made and no network lock taken for them in the switch.
#[tokio::test]
async fn a_machine_switched_here_makes_no_tap_while_it_is_held_still() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    let made = coming
        .processes
        .taps_made
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(made, 1, "its one tap is made as it is expected");
    coming.switched(Phase::Running);
    coming.told_to_run().await;
    assert_eq!(
        coming
            .processes
            .taps_made
            .load(std::sync::atomic::Ordering::Relaxed),
        made,
        "no tap is made in the switch"
    );
    let tap = crate::vmm::tap_name("vx", "m", "eth0");
    assert!(
        coming.processes.taps.lock().unwrap().contains(&tap),
        "its tap is there"
    );
    coming.end().await;
}

/// A machine switched here whose net says another address than its tap was
/// made for as it was expected has its tap made again, as any tap is.
#[tokio::test]
async fn a_machine_switched_here_whose_tap_was_made_for_another_address_has_it_made_again() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    {
        let mut expecting = lock(&coming.shared.expecting);
        let expected = expecting
            .get_mut(&MachineId::from("m"))
            .expect("the machine is expected here");
        assert!(
            !expected.nets.is_empty(),
            "its tap was made as it was expected"
        );
        for (_, address, _) in &mut expected.nets {
            *address = std::net::Ipv4Addr::new(192, 0, 2, 9);
        }
    }
    let made = coming
        .processes
        .taps_made
        .load(std::sync::atomic::Ordering::Relaxed);
    coming.switched(Phase::Running);
    coming.told_to_run().await;
    assert_eq!(
        coming
            .processes
            .taps_made
            .load(std::sync::atomic::Ordering::Relaxed),
        made + 1,
        "the tap is made again in the switch"
    );
    coming.end().await;
}

/// Runs a machine moving here on a real network in a namespace of its own:
/// expected, sent, its vmm built ahead, then `between` with its tap's name,
/// then switched and run. Answers what the worker and the network logged.
fn on_a_real_network(between: impl FnOnce(&str) + Send) -> String {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                // SAFETY: unshare touches no memory; CLONE_NEWNET moves only this thread, and the threads it starts, to a network namespace of their own.
                let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
                assert_eq!(unshared, 0, "unshare: {}", std::io::Error::last_os_error());
                run("ip", &["link", "set", "lo", "up"]);
                // A kernel with no dummy devices gets a pair in place of the
                // network's device, as the network's own tests make it.
                let dummies = std::process::Command::new("ip")
                    .args(["link", "add", "vx-probe", "type", "dummy"])
                    .status()
                    .is_ok_and(|status| status.success());
                match dummies {
                    true => run("ip", &["link", "del", "vx-probe"]),
                    false => {
                        run(
                            "ip",
                            &[
                                "link",
                                "add",
                                "virtax-net0",
                                "type",
                                "veth",
                                "peer",
                                "name",
                                "virtax-net0p",
                            ],
                        );
                        run("ip", &["link", "set", "virtax-net0", "arp", "off"]);
                    }
                }
                let bpf = std::fs::read_to_string("/proc/mounts")
                    .unwrap()
                    .lines()
                    .any(|line| {
                        line.split_whitespace().nth(1) == Some("/sys/fs/bpf")
                            && line.contains(" bpf ")
                    });
                if !bpf {
                    run("mount", &["-t", "bpf", "bpf", "/sys/fs/bpf"]);
                }
                let pins = std::path::PathBuf::from(format!(
                    "/sys/fs/bpf/virtax-worker-test-{}-{:?}",
                    std::process::id(),
                    std::thread::current().id()
                ));
                let network = virtax_network::Network::open(virtax_network::Settings {
                    addresses: "10.64.0.0/16".parse().expect("a block"),
                    gateway: std::net::Ipv4Addr::new(10, 64, 0, 1),
                    this: std::net::Ipv4Addr::new(10, 50, 0, 1),
                    mtu: 1450,
                    name_servers: vec![std::net::Ipv4Addr::new(1, 1, 1, 1)],
                    underlay: std::net::Ipv4Addr::new(10, 50, 0, 1),
                    pins: pins.clone(),
                    outside: None,
                    edges: Vec::new(),
                    answered_from: Vec::new(),
                    largest_segments: Vec::new(),
                    endpoint: None,
                    single_node: None,
                })
                .expect("the network opens");
                let network = Arc::new(Mutex::new(network));
                let kept = Kept::default();
                let logs = tracing::Dispatch::new(
                    tracing_subscriber::fmt()
                        .with_ansi(false)
                        .with_writer(kept.clone())
                        .finish(),
                );
                let runtime = {
                    let logs = logs.clone();
                    tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(2)
                        .on_thread_start(move || {
                            std::mem::forget(tracing::dispatcher::set_default(&logs));
                        })
                        .enable_all()
                        .build()
                        .unwrap()
                };
                let _logs = tracing::dispatcher::set_default(&logs);
                runtime.block_on(async {
                    let mut coming =
                        coming_networked(Some(built()), |_| {}, Some(Arc::clone(&network))).await;
                    coming.sent().await;
                    prepared(&coming.processes).await;
                    between(&crate::vmm::tap_name("vx", "m", "eth0"));
                    coming.switched(Phase::Running);
                    coming.told_to_run().await;
                    coming.end().await;
                });
                drop(runtime);
                drop(std::fs::remove_dir_all(&pins));
                String::from_utf8(kept.0.lock().unwrap().clone()).unwrap()
            })
            .join()
            .expect("the test's thread")
    })
}

fn run(command: &str, arguments: &[&str]) {
    let status = std::process::Command::new(command)
        .args(arguments)
        .status()
        .expect("the command runs");
    assert!(status.success(), "{command} {arguments:?}");
}

/// The lines the network logged as it set tap `tap` up whole: made or set
/// up, its program attached and its entry in the taps' map.
fn set_up(logged: &str, tap: &str) -> Vec<String> {
    logged
        .lines()
        .filter(|line| {
            line.contains(tap)
                && line.contains("the tap carries its net")
                && !line.contains("nothing is done again")
        })
        .map(str::to_owned)
        .collect()
}

/// On a real network, a machine switched here takes the tap made for it as
/// it was expected and asks the network for none in the switch: the
/// network says "nothing is done again" whenever a tap it set up is asked
/// for again, and it never says so here. The tap is the network's, made
/// once at the expect.
#[test]
#[ignore = "needs root: ./check runs it with sudo"]
fn as_root_a_machine_switched_here_asks_the_network_for_no_tap_in_the_switch() {
    let logged = on_a_real_network(|_| {});
    let tap = crate::vmm::tap_name("vx", "m", "eth0");
    assert_eq!(
        set_up(&logged, &tap).len(),
        1,
        "the tap is set up on the network once, as the machine is expected: {logged}"
    );
    assert!(
        !logged
            .lines()
            .any(|line| line.contains(&tap) && line.contains("nothing is done again")),
        "no tap is asked of the network in the switch: {logged}"
    );
}

/// On a real network, a machine switched here whose tap's device was
/// removed from outside after the expect (ip link del) has its tap set up
/// again in the switch, whole: made, its program attached and its entry in
/// the taps' map, on the device that is there now.
#[test]
#[ignore = "needs root: ./check runs it with sudo"]
fn as_root_a_tap_removed_from_outside_after_the_expect_is_set_up_again_in_the_switch() {
    let logged = on_a_real_network(|tap| run("ip", &["link", "del", tap]));
    let tap = crate::vmm::tap_name("vx", "m", "eth0");
    let set = set_up(&logged, &tap);
    assert_eq!(
        set.len(),
        2,
        "set up at the expect, and again in the switch: {logged}"
    );
    assert!(
        set[1].contains("made=true"),
        "the device is made again: {}",
        set[1]
    );
}
