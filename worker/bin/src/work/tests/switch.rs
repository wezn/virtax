use super::handover::{Handed, LATE_COPIES, hand_over_ending, hand_over_named, hand_over_shaped};
use super::*;

fn built() -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 * MIB,
        room_cpus: 1,
        room_memory: 64 * MIB,
        queues: 1,
        present: vec![0],
        reporting: true,
        blocks: vec![vmm::BlockQueues {
            name: "root".into(),
            queues: 1,
        }],
        ..Default::default()
    }
}

/// The program of the worker a machine leaves is stopped while the move holds
/// the machine still, its switch agreed and the other worker told to run it:
/// the stop waits, and once the other worker says the machine runs there the
/// move's last step ends the vmm here, though the stop has begun.
#[tokio::test]
async fn a_stop_during_a_moves_last_step_waits_for_it_and_the_move_ends_its_vmm_here() {
    let Handed { state, phases, .. } = hand_over_named("prepared-stopped", Some(built())).await;
    assert!(
        phases.is_empty(),
        "no vmm here holds the machine once it runs there: {phases:?}"
    );
    assert_eq!(
        state.machines[&MachineId::from("prepared-stopped")].on,
        Some("worker-1".into())
    );
}

/// The program of the worker a machine leaves is stopped while the move holds
/// the machine still and its switch is being decided, and the switch is then
/// refused: the stop waits, the move is called off, and the machine runs on
/// here in its vmm for the next worker to find.
#[tokio::test]
async fn a_move_called_off_while_the_stop_waits_leaves_the_machine_running_here() {
    let Handed { state, phases, .. } =
        hand_over_ending("prepared-stopped-refused", Some(built()), "worker-0").await;
    assert_eq!(
        phases,
        vec![i32::from(machine::Phase::Running)],
        "the machine runs on here in its vmm"
    );
    assert_eq!(
        state.machines[&MachineId::from("prepared-stopped-refused")].on,
        Some("worker-0".into())
    );
}

/// A move whose other worker has a vmm built ahead switches as one change:
/// the disk is let go as it is, not dropped; no point is taken; the cluster
/// has the machine and its volume on the other worker, the volume's live
/// layer the one it had.
#[tokio::test]
async fn a_move_to_a_worker_with_a_vmm_built_ahead_switches_as_one_change_with_no_point() {
    let Handed {
        comings,
        here,
        state,
        redirects,
        steps,
        held,
        ..
    } = hand_over_named("prepared-m", Some(built())).await;
    let windows = steps.windows_hold(&held, &allowed_in_a_window(&held));
    assert!(
        wrote_in_a_window(&windows, &held),
        "held.json is written in the window: {windows:?}"
    );
    disk_orders_come_to(&here, "prepared-m", &["give up"]).await;
    let here = here.lock().unwrap();
    assert_eq!(
        here.released,
        vec![String::from("prepared-m.root")],
        "the machine's disk is let go as it is, once"
    );
    assert!(
        here.dropped.is_empty(),
        "nothing of the disk is dropped: it is the other worker's now ({:?})",
        here.dropped
    );
    assert_eq!(
        here.freezes, 0,
        "no disk is frozen for the move: its rounds follow the disk instead"
    );
    assert!(
        here.disks
            .contains(&("give up", String::from("prepared-m.root"))),
        "the disk is given up here once the switch is agreed: {:?}",
        here.disks
    );
    assert!(
        !here.disks.iter().any(|(what, _)| *what == "resume"),
        "{:?}",
        here.disks
    );
    let machine = &state.machines[&MachineId::from("prepared-m")];
    assert_eq!(machine.on, Some("worker-1".into()));
    assert_eq!(machine.moving, None);
    assert_eq!(
        machine.from, None,
        "the machine is carried on from no point"
    );
    assert!(
        state
            .points
            .values()
            .all(|point| point.of != MachineId::from("prepared-m")),
        "no point of the machine is taken for its move"
    );
    let volume = &state.volumes[&VolumeName::from("prepared-m.root")];
    assert_eq!(volume.open, Some("worker-1".into()));
    assert!(
        comings.is_empty(),
        "nothing is handed over for the pool: the machine's connections went to worker-1 with its packets, when it was held still: {comings:?}"
    );
    assert_eq!(
        redirects.len(),
        1,
        "worker-1 takes the machine's packets and connections once"
    );
}

/// A move whose first round stalls on its connections, the other worker
/// taking no chunk, sends the round again once, under the next count of
/// times sent again, and goes on to its switch.
#[tokio::test]
async fn a_round_that_stalls_once_is_sent_again_and_the_move_switches() {
    let Handed { state, .. } = hand_over_named("prepared-stalls-once", Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from("prepared-stalls-once")].on,
        Some("worker-1".into()),
        "the move went on to its switch"
    );
    let agains: Vec<u32> = AGAINS
        .lock()
        .unwrap()
        .iter()
        .filter(|(machine, _)| machine == "prepared-stalls-once")
        .map(|(_, again)| *again)
        .collect();
    assert!(
        agains.contains(&0) && agains.contains(&1) && !agains.contains(&2),
        "the stalled round's calls named none, and every call after it named once: {agains:?}"
    );
}

/// A move whose rounds stall twice goes on fresh connections each time, as
/// many times as a move may, and switches on the last of them.
#[tokio::test]
async fn a_round_that_stalls_twice_goes_on_fresh_connections_each_time_and_the_move_switches() {
    let Handed { state, .. } = hand_over_named("prepared-stalls-twice", Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from("prepared-stalls-twice")].on,
        Some("worker-1".into()),
        "the move went on to its switch"
    );
    let agains: Vec<u32> = AGAINS
        .lock()
        .unwrap()
        .iter()
        .filter(|(machine, _)| machine == "prepared-stalls-twice")
        .map(|(_, again)| *again)
        .collect();
    assert!(
        agains.contains(&0)
            && agains.contains(&1)
            && agains.contains(&crate::work::straight::MOST_AGAIN)
            && agains
                .iter()
                .all(|again| *again <= crate::work::straight::MOST_AGAIN),
        "its calls named none, then once, then the most times a move may: {agains:?}"
    );
}

/// A machine whose switch is agreed and that the worker it moved to does not
/// run is kept on the worker it left, held still with all of it, past the
/// move's own asking, and says so; once that worker runs it, it is let go.
#[tokio::test]
async fn a_machine_the_other_worker_does_not_run_after_its_switch_is_kept_held_still_until_it_runs()
{
    let Handed { state, kept, .. } = hand_over_named("prepared-never-runs", Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from("prepared-never-runs")].on,
        Some("worker-1".into()),
        "the switch was agreed"
    );
    let kept = kept.expect("the bench looked at what worker-0 kept");
    assert_eq!(
        kept.held,
        vec![i32::from(machine::Phase::Paused)],
        "the machine is still held still here, its only running copy: {kept:?}"
    );
    assert!(
        kept.waiting
            .as_deref()
            .is_some_and(|why| why.contains("worker-1")),
        "and says what it waits for: {kept:?}"
    );
    assert!(kept.ended, "it is let go once worker-1 runs it");
}

/// A machine whose switch is agreed and whose worker-1 then says it lost
/// what was sent (it started again) is sent again, whole, under a fresh
/// attempt, and runs there; nothing is given up here before it does.
#[tokio::test]
async fn a_machine_the_other_worker_lost_after_its_switch_is_sent_again_and_runs_there() {
    let Handed {
        state,
        expected,
        phases,
        ..
    } = hand_over_named("prepared-forgot-once", Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from("prepared-forgot-once")].on,
        Some("worker-1".into())
    );
    assert_eq!(expected.len(), 2, "worker-1 was asked to expect it again");
    assert!(
        !state.machines[&MachineId::from("prepared-forgot-once")]
            .regions
            .is_empty(),
        "its regions, which the switch let go of, were told again before it was sent again"
    );
    assert_eq!(
        expected.last(),
        Some(&None),
        "the second time, with no vmm built ahead to fit"
    );
    let lasts = LASTS
        .lock()
        .unwrap()
        .iter()
        .filter(|(machine, part, _)| machine == "prepared-forgot-once" && *part == 0)
        .count();
    assert_eq!(lasts, 2, "its state went twice");
    assert!(
        phases.is_empty(),
        "nothing of it is held here once it runs there"
    );
    assert_eq!(
        crate::waiting::reason(
            &MachineId::from("prepared-forgot-once"),
            crate::waiting::Source::Moved
        ),
        None,
        "it waits for nothing any more"
    );
}

/// A machine wanted hibernated while its move still asks the worker it
/// moved to to run it, before its copy here was ever looked at as a still
/// copy, keeps that copy: its only memory is not given up in the gap.
#[tokio::test]
async fn a_machine_wanted_hibernated_before_its_copy_is_looked_at_keeps_it() {
    let Handed { kept, .. } =
        hand_over_named("prepared-never-runs-early-hibernated", Some(built())).await;
    let kept = kept.expect("the bench looked at what worker-0 kept");
    assert_eq!(
        kept.held,
        vec![i32::from(machine::Phase::Paused)],
        "its only copy is still held still here: {kept:?}"
    );
    assert!(kept.ended, "it is let go once worker-1 runs it");
}

/// A machine whose worker-1 lost what was sent of it, and then refuses to
/// take it again (the first attempt's regions are still mapped there), is
/// sent again only as many times as a move may, and stays held still here,
/// whole, never lost.
#[tokio::test]
async fn a_machine_sent_again_and_refused_each_time_stays_held_whole() {
    let Handed { kept, .. } =
        hand_over_named("prepared-never-runs-forgot-always", Some(built())).await;
    let kept = kept.expect("the bench looked at what worker-0 kept");
    assert_eq!(
        kept.held,
        vec![i32::from(machine::Phase::Paused)],
        "its only copy is still held still here: {kept:?}"
    );
    assert!(
        kept.waiting.is_some(),
        "and says what it waits for: {kept:?}"
    );
    assert!(kept.ended, "it is let go once worker-1 runs it");
}

/// A machine kept held still after its switch, because the worker it moved
/// to has not run it, keeps its only copy when someone wants it hibernated
/// meanwhile: nothing is given up until that worker runs it.
#[tokio::test]
async fn a_kept_copy_wanted_hibernated_meanwhile_is_not_given_up() {
    let Handed { kept, .. } =
        hand_over_named("prepared-never-runs-hibernated", Some(built())).await;
    let kept = kept.expect("the bench looked at what worker-0 kept");
    assert_eq!(
        kept.held_wanted_otherwise,
        Some(vec![i32::from(machine::Phase::Paused)]),
        "its only copy is still held still here: {kept:?}"
    );
    assert!(kept.ended, "it is let go once worker-1 runs it");
}

/// A switch refused for a reason that then stops holding, while an earlier
/// copy of the same switch is still on its way to the cluster: the move's
/// call-off is agreed before the machine runs on here, so the late copy is
/// refused, and the machine runs on here alone.
#[tokio::test]
async fn a_late_copy_of_a_refused_switch_is_refused_and_the_machine_runs_on_here_alone() {
    let Handed { state, phases, .. } =
        hand_over_ending("prepared-copy-late", Some(built()), "worker-0").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !LATE_COPIES
            .lock()
            .unwrap()
            .iter()
            .any(|(machine, _)| machine == "prepared-copy-late")
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the late copy reached the cluster");
    let late = LATE_COPIES
        .lock()
        .unwrap()
        .iter()
        .find(|(machine, _)| machine == "prepared-copy-late")
        .map(|(_, agreed)| *agreed);
    assert_eq!(late, Some(false), "the late copy of the switch is refused");
    assert_eq!(
        state.machines[&MachineId::from("prepared-copy-late")].on,
        Some("worker-0".into()),
        "the machine stays where it ran"
    );
    assert_eq!(
        phases,
        vec![i32::from(machine::Phase::Running)],
        "and runs on there"
    );
}

/// A switch whose control does not answer for three seconds holds the
/// machine still for as long, and ends as the cluster decided once it
/// answers.
#[tokio::test]
async fn a_switch_control_does_not_answer_for_a_while_holds_the_machine_as_long_and_ends_as_decided()
 {
    let Handed {
        state, took, here, ..
    } = hand_over_named("prepared-control-gone", Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from("prepared-control-gone")].on,
        Some("worker-1".into()),
        "the switch control agreed once it answered stands"
    );
    assert!(
        took >= Duration::from_secs(3),
        "the machine was held for as long as control did not answer: {took:?}"
    );
    assert!(
        !here
            .lock()
            .unwrap()
            .disks
            .iter()
            .any(|(what, _)| *what == "resume"),
        "nothing was taken back"
    );
}

/// A move whose other worker has no vmm built ahead switches as before,
/// through a point.
#[tokio::test]
async fn a_move_to_a_worker_without_a_vmm_built_ahead_switches_through_a_point() {
    let Handed { here, state, .. } = hand_over_named("m", Some(built())).await;
    let here = here.lock().unwrap();
    assert!(here.released.is_empty(), "no disk is let go as it is");
    assert_eq!(here.dropped, vec![String::from("m.root")]);
    assert!(
        state
            .points
            .values()
            .any(|point| point.of == MachineId::from("m")),
        "the machine's point is taken"
    );
}

/// A switch whose disk the storage server does not let go is called off
/// before any change: the machine runs on here, its disk taken back, and
/// nothing of it is the other worker's.
#[tokio::test]
async fn a_switch_whose_disk_is_not_let_go_is_called_off_and_the_machine_runs_on_here() {
    let Handed {
        here,
        state,
        phases,
        ..
    } = hand_over_ending("prepared-unreleased", Some(built()), "worker-0").await;
    let here = here.lock().unwrap();
    assert!(here.dropped.is_empty(), "{:?}", here.dropped);
    assert_eq!(
        here.warmed
            .iter()
            .filter(|volume| *volume == "prepared-unreleased.root")
            .count(),
        2,
        "its disk is warmed for its start and taken back after the call-off: {:?}",
        here.warmed
    );
    assert_eq!(
        phases,
        vec![machine::Phase::Running as i32],
        "the machine runs on here"
    );
    let machine = &state.machines[&MachineId::from("prepared-unreleased")];
    assert_eq!(machine.on, Some("worker-0".into()));
    assert_eq!(
        state.volumes[&VolumeName::from("prepared-unreleased.root")].open,
        Some("worker-0".into())
    );
}

/// A storage server older than the worker does not know a Release: the
/// switch is called off at once, not when the machine has been held still
/// as long as it may be, and the machine runs on here.
#[tokio::test]
async fn a_switch_whose_storage_server_does_not_know_release_is_called_off_at_once() {
    let started = std::time::Instant::now();
    let Handed { state, phases, .. } =
        hand_over_ending("prepared-unknown", Some(built()), "worker-0").await;
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "called off well within the ten seconds a machine may be held still: {:?}",
        started.elapsed()
    );
    assert_eq!(
        state.machines[&MachineId::from("prepared-unknown")].on,
        Some("worker-0".into())
    );
    assert_eq!(phases, vec![machine::Phase::Running as i32]);
}

/// A switch the cluster refuses after the disk was let go takes the disk
/// back as it was let go, and the machine runs on here.
#[tokio::test]
async fn a_refused_switch_takes_its_disk_back_and_the_machine_runs_on_here() {
    let Handed {
        here,
        state,
        phases,
        ..
    } = hand_over_ending("prepared-refused", Some(built()), "worker-0").await;
    let here = here.lock().unwrap();
    assert_eq!(here.released, vec![String::from("prepared-refused.root")]);
    assert!(
        here.disks
            .contains(&("resume", String::from("prepared-refused.root"))),
        "the disk let go is taken back: {:?}",
        here.disks
    );
    assert!(here.dropped.is_empty(), "{:?}", here.dropped);
    assert_eq!(
        state.machines[&MachineId::from("prepared-refused")].on,
        Some("worker-0".into())
    );
    assert_eq!(phases, vec![machine::Phase::Running as i32]);
}

/// A destination that builds its vmm ahead only after the rounds would have
/// ended still gets the switch with no point: the rounds go on, with the
/// machine running, until it says so.
#[tokio::test]
async fn a_vmm_built_ahead_late_is_waited_for_and_the_move_still_switches_with_no_point() {
    let Handed { here, state, .. } = hand_over_named("late-prepared-m", Some(built())).await;
    let here = here.lock().unwrap();
    assert_eq!(
        here.released,
        vec![String::from("late-prepared-m.root")],
        "the disk is let go as it is: the switch with no point"
    );
    assert!(
        state
            .points
            .values()
            .all(|point| point.of != MachineId::from("late-prepared-m")),
        "no point of the machine is taken"
    );
}

fn volume_of(machine: &str) -> String {
    format!("{machine}.root")
}

/// Waits until the disk orders of `machine` are `wanted`: those after the
/// switch is agreed may be given just after the state shows the machine on
/// the other worker.
async fn disk_orders_come_to(here: &Arc<Mutex<Here>>, machine: &str, wanted: &[&str]) {
    let came = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if disk_orders(&here.lock().unwrap(), machine) == wanted {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        came.is_ok(),
        "the disk orders of {machine} are {:?}, not {wanted:?}",
        disk_orders(&here.lock().unwrap(), machine)
    );
}

fn disk_orders(here: &Here, machine: &str) -> Vec<&'static str> {
    here.disks
        .iter()
        .filter(|(_, volume)| *volume == volume_of(machine))
        .map(|(what, _)| *what)
        .collect()
}

/// A straight move tells the other worker how far its disk is from round 0
/// on, and after the switch's release tells it, once, exactly where the disk
/// was let go: the end and the sequence of its live layer's log and its
/// newest checkpoint, as the storage server answered the release. The disk is
/// given up once the switch is agreed, never taken back.
#[tokio::test]
async fn a_moving_machines_disk_is_followed_from_round_0_and_handed_over_where_it_was_let_go() {
    let name = "prepared-told";
    let Handed { here, state, .. } = hand_over_named(name, Some(built())).await;
    let pushed = pushed_of(name);
    let (during, handed): (Vec<_>, Vec<_>) = pushed.iter().partition(|told| told.left.is_none());
    assert!(
        !during.is_empty(),
        "the other worker is told of the disk while the rounds run: {pushed:?}"
    );
    let [handed] = handed.as_slice() else {
        panic!("the disk is handed over once: {pushed:?}");
    };
    assert_eq!(
        pushed.last().map(|told| told.left.is_some()),
        Some(true),
        "nothing of the disk is told after where it was let go: {pushed:?}"
    );
    let live = state.volumes[&VolumeName::from(volume_of(name).as_str())]
        .live
        .clone()
        .expect("a live layer");
    assert_eq!(handed.volume, volume_of(name));
    assert_eq!(handed.through, 9 * 4096, "the end of the log as released");
    assert_eq!(
        handed.left,
        Some(crate::proto::DiskLeft {
            live: live.0.clone(),
            sequence: 7,
            newest_slot: Some(1),
            newest_at: Some(4096),
            held: Vec::new(),
        }),
        "the live layer, its next batch and its newest checkpoint, as released"
    );
    disk_orders_come_to(&here, name, &["give up"]).await;
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    let kept = here.lock().unwrap().kept_logs.clone();
    assert!(
        kept.iter()
            .any(|(volume, kept_live, from)| *volume == volume_of(name)
                && *kept_live == live.0
                && during.iter().any(|told| told.through == *from)),
        "while the rounds run, the storage server keeps the disk's log from where the other worker said it read: {kept:?}"
    );
}

/// The other worker answers the first telling of a disk with where it had
/// read before, its follow still on its way, and the guest writes nothing
/// to the disk after: the disk is asked of again, on its own timer, and is
/// ready within about a second of that first answer; the move ends. Asked
/// again only until an answer is at where it was told.
#[tokio::test]
async fn a_disk_the_other_worker_answered_late_is_asked_again_though_the_guest_writes_nothing() {
    let name = "prepared-pushed-still";
    let Handed { state, .. } = hand_over_named(name, Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    let pushed = pushed_of(name);
    let at = pushed_at_of(name);
    let during: Vec<_> = pushed.iter().filter(|told| told.left.is_none()).collect();
    let throughs: Vec<u64> = during.iter().map(|told| told.through).collect();
    assert_eq!(
        throughs,
        vec![PUSHED_FIRST, PUSHED_FIRST],
        "told once, answered short, asked once again and answered where told: {pushed:?}"
    );
    let handed = pushed
        .iter()
        .position(|told| told.left.is_some())
        .expect("the disk is handed over");
    let ready_after = at[handed].duration_since(at[0]);
    assert!(
        ready_after < Duration::from_millis(1500),
        "the switch comes about a second at most after the first answer: {ready_after:?}"
    );
}

/// As above with a guest that writes the disk steadily: each telling of a
/// new position is asked once, and the late answer once more; nothing is
/// asked twice of the same position once an answer reached it.
#[tokio::test]
async fn a_disk_the_other_worker_answered_late_is_asked_again_once_while_the_guest_writes() {
    let name = "prepared-pushed-steady";
    let Handed { state, .. } = hand_over_named(name, Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    let pushed = pushed_of(name);
    let at = pushed_at_of(name);
    let during: Vec<_> = pushed.iter().filter(|told| told.left.is_none()).collect();
    let first = during
        .iter()
        .position(|told| told.through > 0)
        .expect("the disk is told where it is");
    let again = during
        .windows(2)
        .filter(|pair| pair[0].through == pair[1].through)
        .count();
    assert!(
        again <= 1,
        "only the late answer is asked of again, at the same position: {:?}",
        during.iter().map(|told| told.through).collect::<Vec<_>>()
    );
    let handed = pushed
        .iter()
        .position(|told| told.left.is_some())
        .expect("the disk is handed over");
    let ready_after = at[handed].duration_since(at[first]);
    assert!(
        ready_after < Duration::from_millis(1500),
        "the switch comes about a second at most after the first answer: {ready_after:?}"
    );
}

/// A storage server of a build before KeepLog does not say it keeps logs,
/// and is told to keep none: it would refuse the order as one of no kind,
/// which the worker cannot tell from a release it does not know, and every
/// switch after would go the old way. The move switches straight as before.
#[tokio::test]
async fn a_storage_server_that_does_not_say_it_keeps_logs_is_told_to_keep_none() {
    let name = "prepared-old-storage";
    let Handed { here, state, .. } = hand_over_named(name, Some(built())).await;
    assert!(
        !pushed_of(name).is_empty(),
        "the other worker is told of the disk while the rounds run"
    );
    disk_orders_come_to(&here, name, &["give up"]).await;
    let here = here.lock().unwrap();
    assert_eq!(
        here.released,
        vec![volume_of(name)],
        "the disk is let go as it is: the switch with no point"
    );
    assert_eq!(here.kept_logs, Vec::new(), "no log is asked kept");
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
}

/// A switch whose disk the other worker does not read up to where it was let
/// go is called off before the change: the disk is taken back and the
/// machine runs on here.
#[tokio::test]
async fn a_switch_whose_disk_is_not_read_where_it_was_let_go_is_called_off_and_takes_it_back() {
    let name = "prepared-unhanded";
    let Handed {
        here,
        state,
        phases,
        ..
    } = hand_over_ending(name, Some(built()), "worker-0").await;
    let here = here.lock().unwrap();
    assert_eq!(here.released, vec![volume_of(name)]);
    assert_eq!(
        disk_orders(&here, name),
        vec!["resume"],
        "taken back, not given up"
    );
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-0".into())
    );
    assert_eq!(
        state.volumes[&VolumeName::from(volume_of(name).as_str())].open,
        Some("worker-0".into())
    );
    assert_eq!(phases, vec![machine::Phase::Running as i32]);
}

/// A switch that is never proposed, its earlier reports not decided in
/// time, takes the disk back and the machine runs on here.
#[tokio::test]
async fn a_switch_never_proposed_takes_its_disk_back_and_the_machine_runs_on_here() {
    let name = "prepared-unproposed";
    let Handed {
        here,
        state,
        phases,
        ..
    } = hand_over_ending(name, Some(built()), "worker-0").await;
    let here = here.lock().unwrap();
    assert_eq!(disk_orders(&here, name), vec!["resume"]);
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-0".into())
    );
    assert_eq!(phases, vec![machine::Phase::Running as i32]);
}

/// A switch whose outcome the worker did not hear, refused when proposed
/// again because the cluster already has the machine on the other worker, is
/// agreed: the disk is given up and never taken back, so that two workers
/// never write its live layer.
#[tokio::test]
async fn a_switch_agreed_unheard_and_refused_when_proposed_again_gives_its_disk_up() {
    let name = "prepared-reproposed";
    let Handed { here, state, .. } = hand_over_named(name, Some(built())).await;
    disk_orders_come_to(&here, name, &["give up"]).await;
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
}

/// A release the storage server answers only after the switch was called
/// off, the stillness spent, is taken back all the same: the disk is never
/// left let go while the machine runs on here.
#[tokio::test]
async fn a_disk_let_go_after_its_switch_was_called_off_is_taken_back() {
    let name = "prepared-late";
    let Handed {
        here,
        state,
        phases,
        ..
    } = hand_over_ending(name, Some(built()), "worker-0").await;
    let here = here.lock().unwrap();
    assert!(
        disk_orders(&here, name).contains(&"resume"),
        "a disk whose release was still under way is taken back: {:?}",
        here.disks
    );
    assert!(!disk_orders(&here, name).contains(&"give up"));
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-0".into())
    );
    assert_eq!(phases, vec![machine::Phase::Running as i32]);
}

/// A disk whose queues still run when the switch lets it go (a block whose
/// vmm could not stop it) is refused its release by the storage server: the
/// switch is called off before the change and the machine runs on here.
#[tokio::test]
async fn a_switch_whose_disk_still_takes_requests_is_called_off_before_the_change() {
    let name = "prepared-serving";
    let Handed {
        here,
        state,
        phases,
        ..
    } = hand_over_ending(name, Some(built()), "worker-0").await;
    let here = here.lock().unwrap();
    assert!(here.released.is_empty(), "{:?}", here.released);
    assert!(!disk_orders(&here, name).contains(&"give up"));
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-0".into())
    );
    assert!(
        pushed_of(name).iter().all(|told| told.left.is_none()),
        "nothing is handed over"
    );
    assert_eq!(phases, vec![machine::Phase::Running as i32]);
}

/// A block whose queues the vmm could not stop when it saved the machine
/// (lost to the storage server) calls the switch off before any disk is let
/// go: the machine runs on here.
#[tokio::test]
async fn a_switch_whose_block_is_lost_is_called_off_before_any_disk_is_let_go() {
    let name = "prepared-lost";
    let Handed { here, state, .. } = hand_over_ending(name, Some(built()), "worker-0").await;
    let here = here.lock().unwrap();
    assert!(
        here.released.is_empty(),
        "no disk is let go: {:?}",
        here.released
    );
    assert!(!disk_orders(&here, name).contains(&"give up"));
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-0".into())
    );
}

/// A round whose ask for what was written fails, as one whose copy to the
/// worker fails, calls the move off: the marks that ask took are gone, so
/// nothing is asked or read again for that move, and the machine runs on
/// here.
#[tokio::test]
async fn a_round_whose_ask_for_what_was_written_fails_calls_the_move_off() {
    let Handed {
        state,
        phases,
        asked,
        ..
    } = hand_over_shaped("m-efault", None, "worker-0", |module| {
        module.own_holds = vec![(0, 4096)];
        module.failing_ask = Some(1);
    })
    .await;
    let failed = asked
        .iter()
        .position(|seen| *seen == Seen::WrittenFailed)
        .expect("the ask after round 0 failed");
    assert!(
        asked[failed + 1..]
            .iter()
            .all(|seen| !matches!(seen, Seen::Written(_) | Seen::Read { .. })),
        "nothing is asked or read for the move after the failed ask: {asked:?}"
    );
    assert_eq!(
        state.machines[&MachineId::from("m-efault")].on,
        Some("worker-0".into())
    );
    assert_eq!(phases, vec![machine::Phase::Running as i32]);
}

/// A worker that does not say, expecting the machine, that it takes chunks
/// of several runs, as one older than this worker, is sent one run a chunk
/// all through the move, and its last on one call, as before.
#[tokio::test]
async fn a_worker_older_than_runs_is_sent_one_run_a_chunk() {
    let name = "older-m";
    let Handed { state, .. } = hand_over_named(name, Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    let chunks: Vec<usize> = super::CHUNKS
        .lock()
        .unwrap()
        .iter()
        .filter(|(machine, _)| machine == name)
        .map(|(_, runs)| *runs)
        .collect();
    assert!(!chunks.is_empty(), "the rounds sent it pages");
    assert!(
        chunks.iter().all(|runs| *runs == 0),
        "no chunk carries runs: {chunks:?}"
    );
    let lasts: Vec<(u32, u32)> = super::LASTS
        .lock()
        .unwrap()
        .iter()
        .filter(|(machine, ..)| machine == name)
        .map(|(_, part, parts)| (*part, *parts))
        .collect();
    assert_eq!(
        lasts,
        vec![(0, 0)],
        "and its last comes on one call naming no parts"
    );
}

/// A move keeps the client its rounds opened, and that client's connection
/// to the other worker, only while it lasts: not once the switch is agreed,
/// nor once it is called off.
#[tokio::test]
async fn a_move_keeps_no_client_of_the_other_worker_once_it_is_over() {
    for (name, ends_on) in [
        ("prepared-kept", "worker-1"),
        ("prepared-refused-kept", "worker-0"),
    ] {
        let Handed { state, .. } = hand_over_ending(name, Some(built()), ends_on).await;
        assert_eq!(
            state.machines[&MachineId::from(name)].on,
            Some(ends_on.into())
        );
        assert!(
            !super::MOVE_PEERS_KEPT.lock().unwrap().contains(name),
            "{name}: the move's client is let go once it is over"
        );
    }
}

/// A worker whose configuration gives each of a move's calls a connection
/// of its own moves a machine as one with them all on one: the switch with
/// no point.
#[tokio::test]
async fn a_move_with_a_connection_for_each_call_switches_with_no_point() {
    let name = "prepared-each";
    let Handed { here, state, .. } = hand_over_named(name, Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    assert_eq!(
        here.lock().unwrap().released,
        vec![format!("{name}.root")],
        "the disk is let go as it is: the switch with no point"
    );
}

/// A machine that runs here while the cluster has yet to hear so, as one just
/// carried on here by a move through a point, is reported running before it
/// moves again: a switch of a machine the cluster has neither running nor
/// paused is refused.
#[tokio::test]
async fn a_machine_the_cluster_does_not_have_running_yet_is_reported_before_it_moves() {
    let Handed { here, state, .. } = hand_over_named("prepared-lagging", Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from("prepared-lagging")].on,
        Some("worker-1".into()),
        "the switch was agreed"
    );
    assert_eq!(
        here.lock().unwrap().released,
        vec![String::from("prepared-lagging.root")],
        "and went with no point"
    );
}

/// A move's connections go to the other worker while the machine still runs,
/// ahead of its hold; at the hold its packets are only pointed there; and
/// once it runs there they are carried once more, so that those made in
/// between are not lost.
#[tokio::test]
async fn a_moves_connections_go_ahead_of_its_hold_and_are_caught_up_after_it_runs() {
    hand_over_named("prepared-carried", Some(built())).await;
    assert_eq!(
        super::carried::of("prepared-carried"),
        vec!["carried", "redirected", "carried"]
    );
}

/// A move whose machine has a disk its worker's view does not have open
/// there is not held still for a switch the cluster would refuse: the rounds
/// go on a while, and the move is called off with nothing released and no
/// packet sent elsewhere.
#[tokio::test]
async fn a_move_with_a_disk_not_open_here_in_the_view_is_called_off_without_the_machine_held_still()
{
    let name = "prepared-not-open";
    let Handed {
        here,
        redirects,
        stayed,
        ..
    } = hand_over_ending(name, Some(built()), "worker-0").await;
    assert!(
        stayed
            .iter()
            .any(|why| why.contains("not open on this worker")),
        "called off, saying why: {stayed:?}"
    );
    assert!(redirects.is_empty(), "never held still: {redirects:?}");
    let orders = disk_orders(&here.lock().unwrap(), name);
    assert!(
        !orders.contains(&"release"),
        "its disk was never let go: {orders:?}"
    );
}

/// The places worker-0 holds for the moving disk's live layer, as the state
/// has them once the move ended.
fn held_for_live(state: &State, name: &str) -> Vec<(String, u64)> {
    let live = state.volumes[&VolumeName::from(volume_of(name).as_str())]
        .live
        .clone()
        .expect("a live layer");
    state.layers[&live]
        .segments
        .iter()
        .filter(|placed| placed.by == NodeName::from("worker-0"))
        .map(|placed| (placed.on.0.clone(), placed.at))
        .collect()
}

/// A place the cluster holds by the worker a machine leaves for its disk's
/// live layer that the storage server, letting the disk go as it is, does not
/// name (a grant whose answer it never had, a give-back the cluster never
/// had, a place left unsure) is given back before the switch, which then
/// finds held only the places it names.
#[tokio::test]
async fn a_place_the_storage_server_does_not_name_at_a_release_is_given_back_before_the_switch() {
    let name = "prepared-places-one-unnamed";
    let Handed { state, .. } = hand_over_named(name, Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    let held = held_for_live(&state, name);
    assert_eq!(
        held.len(),
        1,
        "the place the storage server named is held, the other given back: {held:?}"
    );
}

/// Every place the storage server names at a release stays held: nothing is
/// given back.
#[tokio::test]
async fn a_place_the_storage_server_names_at_a_release_is_never_given_back() {
    let name = "prepared-places-all-named";
    let Handed { state, .. } = hand_over_named(name, Some(built())).await;
    assert_eq!(
        state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    let held = held_for_live(&state, name);
    assert_eq!(held.len(), 2, "both places named stay held: {held:?}");
}

/// A switch whose connections went ahead of its hold syncs what it wrote
/// in its window only once they are caught up where the machine runs.
#[tokio::test]
async fn a_switch_s_window_is_synced_after_its_connections_are_caught_up() {
    let name = "prepared-carried-window";
    let Handed { steps, held, .. } = hand_over_named(name, Some(built())).await;
    steps.windows_hold(&held, &allowed_in_a_window(&held));
    assert_eq!(
        super::carried::of(name),
        vec!["carried", "redirected", "carried"]
    );
    assert_eq!(
        steps.first_sync_after_the_window().as_deref(),
        Some("3"),
        "{:?}",
        steps.watched()
    );
}

/// A straight move reads its last through the reader its rounds read
/// through, and lets go of it only once the switch is over: no reader is
/// let go between the rounds' end and the pause, and none in the hold. The
/// host module is asked what the machine wrote once more before the pause
/// (the guard of the rounds' rule) and once for the last.
#[tokio::test]
async fn a_move_reads_its_last_through_its_rounds_reader_and_lets_go_of_it_after_the_hold() {
    let name = "prepared-one-reader";
    let handed = hand_over_named(name, Some(built())).await;
    assert_eq!(
        handed.state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    assert_eq!(handed.readers, 1, "one reader for the rounds and the last");
    let written: Vec<usize> = handed
        .asked
        .iter()
        .enumerate()
        .filter(|(_, seen)| matches!(seen, Seen::Written(_)))
        .map(|(at, _)| at)
        .collect();
    let last_written = *written.last().expect("the last is asked what was written");
    assert!(
        handed.let_go.iter().all(|at| *at > last_written),
        "the reader is let go of only after the last was read: let go at {:?}, written asked at {written:?}",
        handed.let_go
    );
    assert_eq!(handed.let_go.len(), 1, "it is let go of once");
}

/// What the machine writes while its switch is made ready is weighed by the
/// rounds' rule before the pause: here the round before sent nothing (no
/// rate to judge by), so a page written meanwhile takes one more round.
/// Once only: the page written again during that round goes with the last,
/// and no further round is taken for it.
#[tokio::test]
async fn what_is_written_while_the_switch_is_readied_takes_one_more_round_once() {
    let name = "prepared-written-meanwhile";
    let handed = hand_over_shaped(name, Some(built()), "worker-1", |module| {
        module.asks = [
            Vec::new(),
            Vec::new(),
            vec![(0, 4096)],
            vec![(0, 4096)],
            vec![(0, 4096)],
        ]
        .into();
    })
    .await;
    assert_eq!(
        handed.state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    let written: Vec<&Seen> = handed
        .asked
        .iter()
        .filter(|seen| matches!(seen, Seen::Written(_)))
        .collect();
    assert_eq!(
        written.len(),
        5,
        "asked before the rounds, after round 0, before the pause (the guard), after the one more round, and for the last: {written:?}"
    );
}

/// The bytes a page of a machine's memory read region by region holds.
fn paged_page(at: u64) -> Vec<u8> {
    let mut page = vec![0; 4096];
    super::paged(at, &mut page);
    page
}

/// On a worker that reads a moving machine region by region (one that puts
/// memory away), the rounds' reader is made for the machine's regions and
/// reads the last too while they are the same; it is let go of after the
/// last is read.
#[tokio::test]
async fn a_move_read_region_by_region_reads_its_last_through_its_rounds_reader() {
    let name = "prepared-by-region";
    let handed = hand_over_shaped(name, Some(built()), "worker-1", |module| {
        module.by_region = true;
    })
    .await;
    assert_eq!(
        handed.state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    assert_eq!(handed.readers, 1, "one reader, region by region");
    assert_eq!(handed.region_lists.len(), 1, "{:?}", handed.region_lists);
    assert!(
        !handed.region_lists[0].is_empty(),
        "made for the machine's regions"
    );
    let last_written = handed
        .asked
        .iter()
        .rposition(|seen| matches!(seen, Seen::Written(_)))
        .expect("the last is asked what was written");
    assert_eq!(handed.let_go.len(), 1);
    assert!(
        handed.let_go[0] > last_written,
        "let go of after the last was read"
    );
}

/// When the machine's regions at the hold are not those the rounds' reader
/// was made for (here its first region made again under another name
/// between the rounds' start and the hold), the last is read through a
/// reader of its own, made for the regions as they are then; the rounds'
/// reader is let go of.
#[tokio::test]
async fn a_move_whose_regions_changed_reads_its_last_through_a_reader_of_its_own() {
    let name = "prepared-by-region-regions-remade";
    let handed = hand_over_shaped(name, Some(built()), "worker-1", |module| {
        module.by_region = true;
    })
    .await;
    assert_eq!(
        handed.state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    assert_eq!(handed.readers, 2, "the rounds' reader and one for the last");
    let [rounds, last] = handed.region_lists.as_slice() else {
        panic!("two readers' regions: {:?}", handed.region_lists);
    };
    assert_ne!(
        rounds, last,
        "the last's reader is made for the regions as they are at the hold"
    );
    assert!(
        last.iter()
            .any(|(region, _, _)| region.0.ends_with("-remade")),
        "{last:?}"
    );
    assert_eq!(handed.let_go.len(), 2, "both are let go of");
}

/// A page the machine writes while its switch is made ready arrives whole at
/// the other worker, by its content, in the round the guard takes or in the
/// last.
#[tokio::test]
async fn a_page_written_while_the_switch_is_readied_arrives_whole() {
    let name = "prepared-by-region-written-meanwhile";
    let handed = hand_over_shaped(name, Some(built()), "worker-1", |module| {
        module.by_region = true;
        module.asks = [
            Vec::new(),
            Vec::new(),
            vec![(0, 4096)],
            Vec::new(),
            Vec::new(),
        ]
        .into();
    })
    .await;
    assert_eq!(
        handed.state.machines[&MachineId::from(name)].on,
        Some("worker-1".into())
    );
    let page = paged_page(0);
    let arrived = handed.chunks.iter().any(|chunk| {
        chunk.round != 0 && chunk.data.windows(page.len()).any(|window| window == page)
    });
    assert!(
        arrived,
        "the page at 0 arrives whole after round 0: chunks {:?}",
        handed
            .chunks
            .iter()
            .map(|chunk| (chunk.round, chunk.at, chunk.data.len(), chunk.zeros))
            .collect::<Vec<_>>()
    );
}
