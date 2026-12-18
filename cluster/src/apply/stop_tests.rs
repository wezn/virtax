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
                pick_from: String::new(),
                kept: Vec::new(),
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

#[test]
fn a_stop_that_is_not_forced_carries_how_long_the_machine_is_given() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    let stop = |machine: &str, force: bool, grace: u64| {
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from(machine),
            force,
            grace,
        }))
    };
    let gentle: proto::Wanted = done(apply(&mut state, stop("m1", false, 30)));
    assert_eq!(gentle.gently, Some(30));
    assert_eq!(held::machine(&state, 0).gently, Some(30));
    transition(&mut state, "m1", Phase::Stopped);
    assert_eq!(held::machine(&state, 0).gently, None);
    done::<proto::Removed>(apply(
        &mut state,
        change(Change::RemoveMachine(proto::RemoveMachine {
            machine: String::from("m1"),
        })),
    ));
    done::<proto::Placed>(apply(&mut state, efi_machine("m2", "d1", "10.1.0.3")));
    transition(&mut state, "m2", Phase::Running);
    let forced: proto::Wanted = done(apply(&mut state, stop("m2", true, 30)));
    assert_eq!(forced.gently, None);
    done::<proto::Wanted>(apply(&mut state, stop("m2", false, 10)));
    assert_eq!(
        held::machine(&state, 0).gently,
        None,
        "a gentle stop never slows a forced one under way"
    );
}

#[test]
fn a_second_stop_is_taken_and_a_forced_one_ends_a_gentle_one_at_once() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    let stop = |force: bool, grace: u64| {
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            force,
            grace,
        }))
    };
    done::<proto::Wanted>(apply(&mut state, stop(false, 30)));
    done::<proto::Wanted>(apply(&mut state, stop(false, 60)));
    assert_eq!(
        held::machine(&state, 0).gently,
        Some(30),
        "the shorter grace stands"
    );
    done::<proto::Wanted>(apply(&mut state, stop(true, 0)));
    assert_eq!(held::machine(&state, 0).gently, None);
    transition(&mut state, "m1", Phase::Stopped);
    done::<proto::Wanted>(apply(&mut state, stop(false, 10)));
    assert_eq!(
        held::machine(&state, 0).wanted(),
        Phase::Stopped,
        "a stop of a stopped machine changes nothing"
    );
}
