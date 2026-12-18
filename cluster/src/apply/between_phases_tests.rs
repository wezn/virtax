use super::*;
use prost::Message;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done<M: Message + Default>(outcome: Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().unwrap(),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn report(state: &mut State, reported: Reported) -> Outcome {
    apply(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        })),
    )
}

fn transition(state: &mut State, machine: &str, to: Phase) {
    done::<proto::Placed>(report(
        state,
        Reported::Transition(proto::Transition {
            machine: String::from(machine),
            to: to as i32,
            on: String::from("w1"),
        }),
    ));
}

fn cluster() -> State {
    let mut state = State::default();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
    done::<model::Network>(apply(
        &mut state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: String::from("n1"),
            made: None,
            described: None,
            range: None,
        })),
    ));
    state
}

fn efi_machine(id: &str, disk: &str, address: &str) -> proto::Change {
    change(Change::CreateMachine(proto::CreateMachine {
        id: String::from(id),
        made: None,
        start: Some(model::Start {
            from: Some(model::start::From::Efi(model::FromEfi {
                disk: String::from(disk),
                size: Some(model::Size {
                    cpus: 2,
                    memory: 1 << 30,
                    most: None,
                }),
            })),
        }),
        described: None,
        devices: vec![proto::NewDevice {
            kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                name: String::from("eth0"),
                network: String::from("n1"),
                address: String::from(address),
                egress: None,
                names: Vec::new(),
                ..Default::default()
            })),
        }],
        on: String::from("w1"),
    }))
}

fn disk(state: &mut State, id: &str) {
    done::<model::Disk>(apply(
        state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from(id),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
        })),
    ));
    done::<model::Disk>(report(
        state,
        Reported::Ready(proto::ReadyDisk {
            disk: String::from(id),
            size: 0,
            says: None,
        }),
    ));
}

fn ask(state: &mut State, change_of: Change) -> Outcome {
    apply(state, change(change_of))
}

fn wrong_phase(outcome: Outcome) {
    match outcome {
        Outcome::Refused(refusal) => {
            assert_eq!(refusal.detail_type, "virtax.machine.WrongPhase");
        }
        Outcome::Done(answer) => panic!("allowed between phases: {answer:?}"),
    }
}

fn hibernate() -> Change {
    Change::HibernateMachine(proto::HibernateMachine {
        machine: String::from("m1"),
    })
}

fn wake() -> Change {
    Change::WakeMachine(proto::WakeMachine {
        machine: String::from("m1"),
        on: String::new(),
    })
}

fn moved() -> Change {
    Change::MoveMachine(proto::MoveMachine {
        machine: String::from("m1"),
        to: String::new(),
        held_still_at_most: None,
        draining: String::new(),
    })
}

fn made() -> State {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    state
}

#[test]
fn the_cli_run_create_hibernate_wake_move_is_refused_while_the_machine_is_between_phases() {
    let mut state = made();
    assert_eq!(
        held::machine(&state, 0).phase(),
        Phase::Stopped,
        "on its way to running"
    );
    match ask(&mut state, hibernate()) {
        Outcome::Refused(refusal) => {
            let said = refusal.decode::<model::WrongPhase>().unwrap();
            assert_eq!(
                (
                    said.phase(),
                    said.toward.map(|toward| Phase::try_from(toward).unwrap())
                ),
                (Phase::Stopped, Some(Phase::Running)),
                "it says the phase it is in and that it is on its way, so a caller can wait"
            );
        }
        Outcome::Done(answer) => panic!("allowed between phases: {answer:?}"),
    }
    wrong_phase(ask(&mut state, wake()));
    wrong_phase(ask(&mut state, moved()));
    assert_eq!(held::machine(&state, 0).moving, None);
    transition(&mut state, "m1", Phase::Running);
    done::<proto::Wanted>(ask(&mut state, hibernate()));
    wrong_phase(ask(&mut state, wake()));
    wrong_phase(ask(&mut state, moved()));
    transition(&mut state, "m1", Phase::Hibernated);
    done::<proto::Wanted>(ask(&mut state, wake()));
    wrong_phase(ask(&mut state, moved()));
    assert_eq!(
        held::machine(&state, 0).moving,
        None,
        "moving is never set for a machine that is not running"
    );
}

#[test]
fn a_late_report_of_a_hibernation_leaves_the_machine_on_its_worker_for_what_is_wanted_now() {
    let mut state = made();
    assert_eq!(
        held::machine(&state, 0).phase(),
        Phase::Stopped,
        "on its way to running, as in the cli run"
    );
    transition(&mut state, "m1", Phase::Hibernated);
    let machine = &held::machine(&state, 0);
    assert_eq!(
        (machine.phase(), machine.wanted()),
        (Phase::Hibernated, Phase::Running)
    );
    assert_eq!(
        machine.on.as_deref(),
        Some("w1"),
        "the worker that has it wakes it"
    );
}

#[test]
fn a_machine_left_wanted_running_on_no_worker_and_moving_is_placed_and_no_longer_moves() {
    let mut state = made();
    held::change(&mut state, 0, |machine| {
        machine.set_phase(Phase::Hibernated);
        machine.set_wanted(Phase::Running);
        machine.on = None;
        machine.moving = Some(String::from("w1"));
    });
    done::<proto::Noted>(apply(
        &mut state,
        change(Change::LeaderElected(Default::default())),
    ));
    let machine = &held::machine(&state, 0);
    assert_eq!(machine.moving, None);
    assert_eq!(
        machine.on.as_deref(),
        Some("w1"),
        "a worker carries the wish out"
    );
}

#[test]
fn a_machine_wanted_stopped_that_ends_up_hibernated_on_no_worker_is_stopped() {
    let mut state = made();
    transition(&mut state, "m1", Phase::Running);
    done::<proto::Wanted>(ask(&mut state, hibernate()));
    done::<proto::Wanted>(ask(
        &mut state,
        Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            force: true,
            grace: 0,
        }),
    ));
    transition(&mut state, "m1", Phase::Hibernated);
    let machine = &held::machine(&state, 0);
    assert_eq!(
        (machine.phase(), machine.wanted(), machine.on.as_deref()),
        (Phase::Stopped, Phase::Stopped, None)
    );
}

#[test]
fn a_paused_machine_on_a_worker_is_moved_and_one_between_phases_is_not() {
    let mut state = made();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w2"),
            at: String::from("10.0.0.2"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
    transition(&mut state, "m1", Phase::Running);
    done::<proto::Wanted>(ask(
        &mut state,
        Change::PauseMachine(proto::PauseMachine {
            machine: String::from("m1"),
        }),
    ));
    wrong_phase(ask(&mut state, moved()));
    transition(&mut state, "m1", Phase::Paused);
    let moving: proto::Placed = done(ask(&mut state, moved()));
    assert_eq!(
        moving.moving.as_deref(),
        Some("w2"),
        "a paused machine is moved"
    );
}

fn taken(state: &mut State, point: &str, layer: &str) {
    done::<proto::Noted>(report(
        state,
        Reported::Taken(proto::TakenHere {
            point: String::from(point),
            of: Some(proto::Taken {
                memory: vec![proto::MemoryRegion {
                    at: 0,
                    size: 1 << 20,
                    layers: vec![String::from(layer)],
                }],
                disks: Vec::new(),
            }),
            machine: String::from("m1"),
        }),
    ));
}

#[test]
fn a_paused_machine_that_is_moved_arrives_paused_and_is_at_rest_where_it_landed() {
    let mut state = made();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w2"),
            at: String::from("10.0.0.2"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
    transition(&mut state, "m1", Phase::Running);
    done::<proto::Wanted>(ask(
        &mut state,
        Change::PauseMachine(proto::PauseMachine {
            machine: String::from("m1"),
        }),
    ));
    transition(&mut state, "m1", Phase::Paused);
    let moving: proto::Placed = done(ask(&mut state, moved()));
    assert_eq!(moving.moving.as_deref(), Some("w2"));
    taken(&mut state, "m1.move.1", "m1.a");
    done::<proto::Placed>(report(
        &mut state,
        Reported::Moved(proto::reported::Moved {
            machine: String::from("m1"),
            to: String::from("w2"),
            from: String::from("m1.move.1"),
        }),
    ));
    assert_eq!(held::machine(&state, 0).from.as_deref(), Some("m1.move.1"));
    done::<proto::Placed>(report(
        &mut state,
        Reported::Transition(proto::Transition {
            machine: String::from("m1"),
            to: Phase::Paused as i32,
            on: String::from("w2"),
        }),
    ));
    let machine = &held::machine(&state, 0);
    assert_eq!(
        (
            machine.phase(),
            machine.wanted(),
            machine.on.as_deref(),
            machine.moving.as_deref(),
            machine.from.as_deref()
        ),
        (Phase::Paused, Phase::Paused, Some("w2"), None, None),
        "a paused machine has arrived once the worker it moved to says it is paused there, and carries no point on"
    );
    done::<proto::Wanted>(ask(&mut state, hibernate()));
    taken(&mut state, "m1.hibernate.1", "m1.b");
    assert_eq!(
        held::machine(&state, 0).from.as_deref(),
        Some("m1.hibernate.1"),
        "its next hibernation gets its point"
    );
    done::<proto::Placed>(report(
        &mut state,
        Reported::Transition(proto::Transition {
            machine: String::from("m1"),
            to: Phase::Hibernated as i32,
            on: String::from("w2"),
        }),
    ));
    assert_eq!(held::machine(&state, 0).phase(), Phase::Hibernated);
    done::<proto::Wanted>(ask(
        &mut state,
        Change::WakeMachine(proto::WakeMachine {
            machine: String::from("m1"),
            on: String::new(),
        }),
    ));
    assert_eq!(held::machine(&state, 0).wanted(), Phase::Running);
}
