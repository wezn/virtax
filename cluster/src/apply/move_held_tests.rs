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

fn grant(state: &mut State, at: u64, layer: &str, by: &str) {
    done::<proto::Noted>(report(
        state,
        Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-a"),
                at,
                r#use: None,
            }),
            to: Some(disk_layer(layer)),
            by: String::from(by),
            also: Vec::new(),
        }),
    ));
}

fn holder(state: &State, at: u64) -> Option<String> {
    state
        .segments()
        .iter()
        .find(|segment| segment.at == at)
        .and_then(|segment| match &segment.r#use {
            Some(proto::segment::Use::Held(held)) => Some(held.by.clone()),
            _ => None,
        })
}

#[test]
fn the_segments_the_old_worker_holds_for_a_moved_machines_disks_go_to_the_worker_it_moved_to() {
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
    disk(&mut state, "d2");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    grant(&mut state, 0, "d1-live", "w1");
    grant(&mut state, 1 << 26, "d2-live", "w1");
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
    assert_eq!(
        holder(&state, 0).as_deref(),
        Some("w2"),
        "the live layer's room goes with the machine"
    );
    assert_eq!(
        holder(&state, 1 << 26).as_deref(),
        Some("w1"),
        "what the old worker holds for another disk stays its"
    );
    done::<proto::Noted>(report(
        &mut state,
        Reported::GivenBack(proto::reported::GivenBack {
            runs: Vec::new(),
            layer: Some(disk_layer("d1-live")),
            segments: vec![proto::SegmentAt {
                on: String::from("pool-a"),
                at: 0,
            }],
            node: String::from("w2"),
        }),
    ));
    assert!(
        matches!(
            state
                .segments()
                .iter()
                .find(|segment| segment.at == 0)
                .and_then(|segment| segment.r#use.as_ref()),
            Some(proto::segment::Use::Free(_))
        ),
        "the new holder can give it back"
    );
}
