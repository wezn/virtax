#![allow(deprecated, reason = "tests build and read agreed states whole")]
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

fn moving() -> State {
    let mut state = cluster();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w2"),
            at: String::from("10.0.0.2"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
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
    done::<proto::Noted>(report(
        &mut state,
        Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-a"),
                at: 0,
                r#use: None,
            }),
            to: Some(proto::StoredLayerName {
                name: Some(proto::stored_layer_name::Name::State(String::from(
                    "m1.move.1",
                ))),
            }),
            by: String::from("w1"),
            also: Vec::new(),
        }),
    ));
    state
}

fn called_off(state: &mut State) {
    done::<proto::Placed>(report(
        state,
        Reported::Stayed(proto::reported::Stayed {
            machine: String::from("m1"),
            why: String::from("the pool is slow"),
            doing: proto::Doing::Move.into(),
            at: None,
            point: String::from("m1.move.1"),
        }),
    ));
}

fn free_at(state: &State, at: u64) -> bool {
    state
        .segments()
        .iter()
        .find(|segment| segment.at == at)
        .is_none_or(|segment| matches!(segment.r#use, None | Some(proto::segment::Use::Free(_))))
}

#[test]
fn a_move_called_off_at_the_switch_gives_back_what_was_taken_for_it() {
    let mut state = moving();
    assert!(!free_at(&state, 0));
    called_off(&mut state);
    let machine = &held::machine(&state, 0);
    assert_eq!(machine.moving, None);
    assert_eq!(
        machine.on.as_deref(),
        Some("w1"),
        "the machine runs on where it was"
    );
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .all(|taken| taken.point != "m1.move.1"),
        "its taking is dropped"
    );
    assert!(free_at(&state, 0), "its state is given back to the pool");
}

#[test]
fn a_late_call_off_of_a_move_that_went_through_keeps_the_point_the_machine_carries_on_from() {
    let mut state = moving();
    done::<proto::Placed>(report(
        &mut state,
        Reported::Moved(proto::reported::Moved {
            machine: String::from("m1"),
            to: String::from("w2"),
            from: String::from("m1.move.1"),
        }),
    ));
    called_off(&mut state);
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .any(|taken| taken.point == "m1.move.1")
    );
    assert!(!free_at(&state, 0));
}
