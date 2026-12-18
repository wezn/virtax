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

fn join(state: &mut State, name: &str, at: &str) {
    done::<proto::Member>(apply(
        state,
        change(Change::Join(proto::JoinNode {
            name: String::from(name),
            at: String::from(at),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
}

fn dropped(state: &mut State, node: &str, volume: &str) {
    done::<proto::Noted>(report(
        state,
        Reported::Dropped(proto::reported::Dropped {
            node: String::from(node),
            volumes: vec![String::from(volume)],
        }),
    ));
}

fn start(state: &mut State, machine: &str, on: &str) {
    done::<proto::Wanted>(apply(
        state,
        change(Change::StartMachine(proto::StartMachine {
            machine: String::from(machine),
            on: String::from(on),
        })),
    ));
}

fn stop(state: &mut State, machine: &str) {
    done::<proto::Wanted>(apply(
        state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from(machine),
            ..Default::default()
        })),
    ));
}

fn held(state: &State, volume: &str) -> Option<String> {
    crate::apply::listed_volumes(state)
        .into_iter()
        .find(|known| known.name == volume)
        .and_then(|known| known.held.clone())
}

fn stopped_on_w1_with_w2_idle() -> State {
    let mut state = cluster();
    join(&mut state, "w2", "10.0.0.2");
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    assert_eq!(held(&state, "d1").as_deref(), Some("w1"));
    stop(&mut state, "m1");
    transition(&mut state, "m1", Phase::Stopped);
    assert_eq!(held::machine(&state, 0).on, None);
    assert_eq!(
        held(&state, "d1").as_deref(),
        Some("w1"),
        "a stop alone does not let the disk go"
    );
    state
}

#[test]
fn a_machine_started_before_its_disk_is_let_go_starts_on_the_worker_that_has_it() {
    let mut state = stopped_on_w1_with_w2_idle();
    start(&mut state, "m1", "");
    assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w1"));
    assert_eq!(held::machine(&state, 0).waiting, None);
}

#[test]
fn when_that_worker_cannot_take_it_the_start_waits_and_goes_on_elsewhere_once_the_disk_is_let_go() {
    let mut state = stopped_on_w1_with_w2_idle();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Exclude(proto::ExcludeNode {
            node: String::from("w1"),
        })),
    ));
    start(&mut state, "m1", "");
    let machine = &held::machine(&state, 0);
    assert_eq!(
        machine.on, None,
        "no other worker opens a disk that is not let go"
    );
    assert_eq!(machine.wanted(), Phase::Running);
    assert_eq!(
        machine.waiting.as_deref(),
        Some("it waits for its disk d1 to be let go by w1")
    );
    dropped(&mut state, "w2", "d1");
    assert_eq!(
        held::machine(&state, 0).on,
        None,
        "only the worker that has it lets it go"
    );
    dropped(&mut state, "w1", "d1");
    assert_eq!(held(&state, "d1"), None);
    assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w2"));
    assert_eq!(held::machine(&state, 0).waiting, None);
}

#[test]
fn a_start_that_names_another_worker_waits_and_then_goes_to_the_worker_named() {
    let mut state = stopped_on_w1_with_w2_idle();
    join(&mut state, "w3", "10.0.0.3");
    start(&mut state, "m1", "w3");
    assert_eq!(held::machine(&state, 0).on, None);
    assert_eq!(
        state
            .table::<AskedOn>()
            .get(&String::from("m1"))
            .map(|row| row.worker.as_str()),
        Some("w3")
    );
    dropped(&mut state, "w1", "d1");
    assert_eq!(
        held::machine(&state, 0).on.as_deref(),
        Some("w3"),
        "the worker the caller named, not the one placement would pick"
    );
    assert!(state.table::<AskedOn>().is_empty());
}

#[test]
fn a_disk_let_go_before_its_machine_says_it_stopped_leaves_the_next_start_free() {
    let mut state = cluster();
    join(&mut state, "w2", "10.0.0.2");
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    stop(&mut state, "m1");
    dropped(&mut state, "w1", "d1");
    transition(&mut state, "m1", Phase::Stopped);
    assert_eq!(
        held(&state, "d1"),
        None,
        "the order of the two reports does not matter"
    );
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Exclude(proto::ExcludeNode {
            node: String::from("w1"),
        })),
    ));
    start(&mut state, "m1", "");
    assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w2"));
}

#[test]
fn a_dead_worker_keeps_the_disks_it_has_and_a_worker_that_leaves_lets_them_go() {
    let mut state = stopped_on_w1_with_w2_idle();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Health(proto::FoundHealth {
            node: String::from("w1"),
            found: proto::Found::Dead as i32,
        })),
    ));
    start(&mut state, "m1", "");
    assert_eq!(
        held::machine(&state, 0).on,
        None,
        "a worker called dead may still be writing"
    );
    for change_of in [
        Change::Drain(proto::DrainNode {
            node: String::from("w1"),
        }),
        Change::Leave(proto::LeaveNode {
            node: String::from("w1"),
        }),
    ] {
        let outcome = apply(&mut state, change(change_of));
        assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    }
    assert_eq!(held(&state, "d1"), None);
    assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w2"));
}

#[test]
fn a_move_hands_the_disk_to_the_worker_it_moves_to_and_a_late_drop_by_the_old_one_changes_nothing()
{
    let mut state = cluster();
    join(&mut state, "w2", "10.0.0.2");
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    done::<proto::Placed>(apply(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            held_still_at_most: None,
            draining: String::new(),
        })),
    ));
    done::<proto::Noted>(report(
        &mut state,
        Reported::Taken(proto::TakenHere {
            point: String::from("m1.move.1"),
            of: Some(proto::Taken::default()),
            machine: String::from("m1"),
        }),
    ));
    done::<proto::Placed>(report(
        &mut state,
        Reported::Moved(proto::reported::Moved {
            machine: String::from("m1"),
            to: String::from("w2"),
            from: String::from("m1.move.1"),
        }),
    ));
    assert_eq!(held(&state, "d1").as_deref(), Some("w2"));
    dropped(&mut state, "w1", "d1");
    assert_eq!(held(&state, "d1").as_deref(), Some("w2"));
}
