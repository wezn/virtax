//! A move that slowed a machine lets it run freely again on every way out;
//! one that cannot leaves it marked, says so, and asks again at its next look;
//! and a worker counts on the rest of its switches after it starts again.

use super::*;

/// A worker on its own directory, with a fake vmm served holding `held`.
pub(super) async fn served(
    directory: &Path,
    held: &str,
) -> (Worker<Local, FakeProcesses>, Arc<FakeProcesses>, PathBuf) {
    let local = Arc::new(
        Local::open("worker-0".into(), directory.join("record.json"), || {
            State::new(64 * MIB, Vec::new())
        })
        .unwrap(),
    );
    let processes = Arc::new(FakeProcesses::default());
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.join("link.sock"), local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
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
    .unwrap();
    let socket = directory.join("vmm.sock");
    processes.spawn(&socket).unwrap();
    while !socket.exists() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    for (_, vmm) in processes.running.lock().unwrap().values() {
        vmm.0.lock().unwrap().holding = Some((
            machine::Machine {
                id: held.into(),
                ..Default::default()
            },
            machine::Phase::Running as i32,
        ));
    }
    (worker, processes, socket)
}

fn hand_over(worker: &Worker<Local, FakeProcesses>, socket: &Path) -> Hand<Local, FakeProcesses> {
    Hand {
        shared: Arc::clone(&worker.shared),
        running: Some(found_running(
            socket.to_owned(),
            crate::vmm::orders(socket),
            Phase::Running,
            Default::default(),
            0,
        )),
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

fn throttles(processes: &FakeProcesses) -> Vec<f64> {
    processes
        .running
        .lock()
        .unwrap()
        .values()
        .flat_map(|(_, vmm)| vmm.0.lock().unwrap().throttles.clone())
        .collect()
}

fn refuse_freeing(processes: &FakeProcesses, refuses: bool) {
    for (_, vmm) in processes.running.lock().unwrap().values() {
        vmm.0.lock().unwrap().refuses_freeing = refuses;
    }
}

#[tokio::test]
async fn a_slowed_machine_runs_freely_again_on_the_way_out() {
    let directory = tempfile::tempdir().unwrap();
    let (worker, processes, socket) = served(directory.path(), "slowed").await;
    let id = MachineId::from("slowed-out");
    let mut hand = hand_over(&worker, &socket);
    hand.slow(&id, 0.5).await.expect("slowed");
    hand.unslow(&id).await;
    assert_eq!(throttles(&processes), vec![0.5, 1.0]);
    assert!(!lock(&worker.shared.maybe_slowed).contains(&id));
    hand.unslow(&id).await;
    assert_eq!(
        throttles(&processes),
        vec![0.5, 1.0],
        "a machine that runs freely is not told again"
    );
}

#[tokio::test]
async fn a_vmm_that_does_not_let_the_machine_run_freely_leaves_it_marked_and_saying_so_until_its_next_look_succeeds()
 {
    let directory = tempfile::tempdir().unwrap();
    let (worker, processes, socket) = served(directory.path(), "slowed").await;
    let id = MachineId::from("slowed-refused");
    let mut hand = hand_over(&worker, &socket);
    hand.slow(&id, 0.3).await.expect("slowed");
    refuse_freeing(&processes, true);
    hand.unslow(&id).await;
    assert!(lock(&worker.shared.maybe_slowed).contains(&id));
    assert!(
        crate::waiting::reason(&id, crate::waiting::Source::Slowed)
            .is_some_and(|why| why.contains("its vmm has not let them run freely again")),
        "the machine says why it waits"
    );
    hand.free_if_slowed(&id).await;
    assert!(
        lock(&worker.shared.maybe_slowed).contains(&id),
        "still refused: still marked"
    );
    refuse_freeing(&processes, false);
    drop(hand);
    let mut next = hand_over(&worker, &socket);
    next.free_if_slowed(&id).await;
    assert!(!lock(&worker.shared.maybe_slowed).contains(&id));
    assert_eq!(
        crate::waiting::reason(&id, crate::waiting::Source::Slowed),
        None
    );
    assert_eq!(throttles(&processes), vec![0.3, 1.0, 1.0, 1.0]);
}

#[tokio::test]
async fn work_that_ends_with_its_machine_slowed_leaves_it_to_the_next_look() {
    let directory = tempfile::tempdir().unwrap();
    let (worker, processes, socket) = served(directory.path(), "slowed").await;
    let id = MachineId::from("slowed-cut");
    let mut hand = hand_over(&worker, &socket);
    hand.slow(&id, 0.5).await.expect("slowed");
    drop(hand);
    assert!(
        lock(&worker.shared.maybe_slowed).contains(&id),
        "a rounds job cut while the machine was slowed marks it"
    );
    let mut next = hand_over(&worker, &socket);
    next.free_if_slowed(&id).await;
    assert!(!lock(&worker.shared.maybe_slowed).contains(&id));
    assert_eq!(throttles(&processes), vec![0.5, 1.0]);
}

#[tokio::test]
async fn a_worker_counts_on_the_rest_of_its_switches_after_it_starts_again() {
    let directory = tempfile::tempdir().unwrap();
    {
        let (worker, _, _) = served(directory.path(), "slowed").await;
        assert_eq!(
            worker.shared.switch_rest(),
            super::super::straight::SWITCH_FIXED
        );
        worker.shared.switched(Duration::from_millis(62));
        worker.shared.switched(Duration::from_millis(58));
        worker.shared.switched(Duration::from_millis(70));
    }
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record-2.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let again = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
        memory: Arc::new(FakeMemory::default()),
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
    assert_eq!(
        again.shared.switch_rest(),
        Duration::from_millis(62),
        "the median of the rests it kept"
    );
}

#[tokio::test]
async fn a_worker_keeps_its_last_healthy_round_rates_into_each_worker() {
    let directory = tempfile::tempdir().unwrap();
    let (worker, _, _) = served(directory.path(), "slowed").await;
    let (one, other) = (NodeName::from("worker-1"), NodeName::from("worker-2"));
    assert_eq!(
        worker.shared.recent_rate(&one),
        None,
        "nothing until a round counts"
    );
    for rate in [100.0, 900e6, 880e6, 910e6] {
        worker.shared.count_rate(&one, rate);
    }
    worker.shared.count_rate(&other, 400e6);
    assert_eq!(worker.shared.recent_rate(&one), Some(880e6));
    assert_eq!(
        worker.shared.recent_rate(&other),
        Some(400e6),
        "kept per worker"
    );
    for _ in 0..super::super::straight::RECENT_RATES {
        worker.shared.count_rate(&one, 950e6);
    }
    assert_eq!(
        worker.shared.recent_rate(&one),
        Some(950e6),
        "only the last few count: the old slow one is gone"
    );
}

/// A fake vmm served for a machine named `slowed`, as a worker finds it again.
async fn found(worker: &Worker<Local, FakeProcesses>, socket: &Path) -> Option<Running> {
    let id = MachineId::from("slowed");
    worker.shared.sockets_insert(&id, socket);
    found_again(&worker.shared, &id).await
}

#[tokio::test]
async fn a_machine_found_again_whose_vmm_does_not_let_it_run_freely_is_marked() {
    let directory = tempfile::tempdir().unwrap();
    let (worker, processes, socket) = served(directory.path(), "slowed").await;
    refuse_freeing(&processes, true);
    let running = found(&worker, &socket).await;
    assert!(running.is_some(), "the machine is found again");
    let id = MachineId::from("slowed");
    assert!(
        lock(&worker.shared.maybe_slowed).contains(&id),
        "a worker that restarted mid-move and cannot free the machine marks it, for its next look"
    );
    assert!(crate::waiting::reason(&id, crate::waiting::Source::Slowed).is_some());
    refuse_freeing(&processes, false);
    let mut hand = hand_over(&worker, &socket);
    hand.free_if_slowed(&id).await;
    assert!(!lock(&worker.shared.maybe_slowed).contains(&id));
    assert_eq!(
        crate::waiting::reason(&id, crate::waiting::Source::Slowed),
        None
    );
}

#[tokio::test]
async fn a_machine_given_up_while_marked_takes_its_mark_and_reason_with_it() {
    let directory = tempfile::tempdir().unwrap();
    let (worker, processes, socket) = served(directory.path(), "slowed").await;
    let id = MachineId::from("slowed-given-up");
    let mut hand = hand_over(&worker, &socket);
    hand.slow(&id, 0.5).await.expect("slowed");
    refuse_freeing(&processes, true);
    hand.unslow(&id).await;
    assert!(lock(&worker.shared.maybe_slowed).contains(&id));
    hand.give_up_machine(&id, Leaving::Stays)
        .await
        .expect("given up");
    assert!(
        !lock(&worker.shared.maybe_slowed).contains(&id),
        "a machine stopped while marked does not keep saying its processors were slowed"
    );
    assert_eq!(
        crate::waiting::reason(&id, crate::waiting::Source::Slowed),
        None
    );
}

#[test]
fn kept_rests_that_cannot_be_read_are_ignored_and_those_out_of_range_dropped() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("switch-rests.json");
    std::fs::write(&path, b"not rests").unwrap();
    assert!(kept_rests(&path, Duration::from_secs(1)).is_empty());
    std::fs::write(&path, b"[0, 52000, 2000000, 61000, 18446744073709551615]").unwrap();
    assert_eq!(
        kept_rests(&path, Duration::from_secs(1)),
        [Duration::from_millis(52), Duration::from_millis(61)],
        "nothing, two seconds and the largest number are no rests a switch takes under a second"
    );
    assert!(kept_rests(&directory.path().join("none.json"), Duration::from_secs(1)).is_empty());
}
