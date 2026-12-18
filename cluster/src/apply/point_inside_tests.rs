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

fn capture(state: &mut State, point: &str) -> model::Point {
    done(apply(
        state,
        change(Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("m1"),
            point: String::from(point),
            made: None,
            described: None,
            disks: vec![proto::CapturedDisk {
                name: String::from("boot"),
                disk: format!("{point}-disk"),
                live: format!("{point}-live"),
            }],
        })),
    ))
}

fn from_point(id: &str, point: &str, disk: &str, address: &str) -> proto::Change {
    change(Change::CreateMachine(proto::CreateMachine {
        id: String::from(id),
        start: Some(model::Start {
            from: Some(model::start::From::Point(model::FromPoint {
                point: String::from(point),
                disk: String::from(disk),
            })),
        }),
        devices: vec![proto::NewDevice {
            kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                name: String::from("eth0"),
                network: String::from("n1"),
                address: String::from(address),
                ..Default::default()
            })),
        }],
        on: String::from("w1"),
        ..Default::default()
    }))
}

fn ran() -> model::Inside {
    model::Inside {
        run: Some(model::Run {
            command: vec![String::from("/usr/bin/setup-done")],
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn remove(state: &mut State, machine: &str) {
    done::<proto::Wanted>(apply(
        state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from(machine),
            force: true,
            grace: 0,
        })),
    ));
    transition(state, machine, Phase::Stopped);
    done::<proto::Removed>(apply(
        state,
        change(Change::RemoveMachine(proto::RemoveMachine {
            machine: String::from(machine),
        })),
    ));
}

fn template() -> State {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    held::change(&mut state, 0, |machine| machine.inside = Some(ran()));
    transition(&mut state, "m1", Phase::Running);
    let point = capture(&mut state, "p1");
    assert_eq!(
        point.inside,
        Some(ran()),
        "the point keeps what its machine ran"
    );
    done::<proto::Noted>(report(
        &mut state,
        Reported::Taken(proto::TakenHere {
            point: String::from("p1"),
            of: Some(proto::Taken::default()),
            machine: String::new(),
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
                name: Some(proto::stored_layer_name::Name::State(String::from("p1"))),
            }),
            by: String::from("w1"),
            also: Vec::new(),
        }),
    ));
    done::<proto::Noted>(report(&mut state, Reported::Kept(String::from("p1"))));
    disk(&mut state, "d2");
    disk(&mut state, "d3");
    state
}

#[test]
fn a_machine_from_a_point_whose_machine_is_gone_is_told_what_the_point_kept() {
    let mut state = template();
    remove(&mut state, "m1");
    let made: proto::Placed = done(apply_to(
        &mut state,
        from_point("m2", "p1", "d2", "10.1.0.3"),
    ));
    assert_eq!(made.inside, Some(ran()));
}

#[test]
fn a_machine_from_a_point_keeps_what_it_was_told_when_the_point_s_machine_goes_after() {
    let mut state = template();
    let made: proto::Placed = done(apply_to(
        &mut state,
        from_point("m2", "p1", "d2", "10.1.0.3"),
    ));
    assert_eq!(made.inside, Some(ran()));
    remove(&mut state, "m1");
    let kept = machine_of(&state, "m2").unwrap();
    assert_eq!(kept.inside, Some(ran()));
}

#[test]
fn a_machine_from_a_point_not_ready_yet_goes_on_the_worker_the_point_was_taken_on() {
    let mut state = template();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w2"),
            at: String::from("10.0.0.2"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Capacity(proto::Capacity {
            node: String::from("w2"),
            cpus: 64,
            memory_total: 1 << 40,
            ..Default::default()
        })),
    ));
    assert!(!state.table::<Points>().in_order().next().unwrap().ready);
    remove(&mut state, "m1");
    let mut elsewhere = efi_machine("m3", "d3", "10.1.0.4");
    if let Some(Change::CreateMachine(create)) = &mut elsewhere.change {
        create.on.clear();
    }
    let other: proto::Placed = done(apply(&mut state, elsewhere));
    assert_eq!(
        other.on.as_deref(),
        Some("w2"),
        "by room, a machine goes on w2"
    );
    let mut made = from_point("m2", "p1", "d2", "10.1.0.3");
    if let Some(Change::CreateMachine(create)) = &mut made.change {
        create.on.clear();
    }
    let placed: proto::Placed = done(apply(&mut state, made));
    assert_eq!(
        placed.on.as_deref(),
        Some("w1"),
        "where the point's state is"
    );
}
