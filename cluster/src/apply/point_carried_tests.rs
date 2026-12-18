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

/// The worker lets the machine's disk go after its hibernation, as it does
/// once it dropped the volume.
fn lets_go(state: &mut State, disk: &str) {
    done::<proto::Noted>(report(
        state,
        Reported::Dropped(proto::reported::Dropped {
            node: String::from("w1"),
            volumes: vec![String::from(disk)],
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

fn ask(state: &mut State, asked: Change) {
    match apply(state, change(asked)) {
        Outcome::Done(_) => {}
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn hibernated_again(state: &mut State, hidden: &str, at: u64) {
    ask(
        state,
        Change::HibernateMachine(proto::HibernateMachine {
            machine: String::from("m1"),
        }),
    );
    done::<proto::Noted>(report(
        state,
        Reported::Taken(proto::TakenHere {
            point: String::from(hidden),
            of: Some(proto::Taken::default()),
            machine: String::from("m1"),
        }),
    ));
    done::<proto::Noted>(report(
        state,
        Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-a"),
                at,
                r#use: None,
            }),
            to: Some(proto::StoredLayerName {
                name: Some(proto::stored_layer_name::Name::State(String::from(hidden))),
            }),
            by: String::from("w1"),
            also: Vec::new(),
        }),
    ));
    done::<proto::Noted>(report(state, Reported::Kept(String::from(hidden))));
    transition(state, "m1", Phase::Hibernated);
    lets_go(state, "d1");
}

fn woken(state: &mut State) {
    ask(
        state,
        Change::WakeMachine(proto::WakeMachine {
            machine: String::from("m1"),
            on: String::new(),
        }),
    );
    transition(state, "m1", Phase::Running);
}

fn state_at(state: &State, at: u64) -> &'static str {
    match state
        .segments()
        .iter()
        .find(|segment| segment.at == at)
        .and_then(|segment| segment.r#use.as_ref())
    {
        Some(proto::segment::Use::Sealed(_)) => "sealed",
        Some(proto::segment::Use::Held(_)) => "held",
        _ => "free",
    }
}

fn captured_while_hibernated() -> State {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    hibernated_again(&mut state, "m1.h1", 0);
    let disks = blocks(held::machine(&state, 0).shape.as_ref())
        .map(|block| proto::CapturedDisk {
            name: block.name.clone(),
            disk: String::from("p1-disk"),
            live: String::from("p1-live"),
        })
        .collect();
    ask(
        &mut state,
        Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("m1"),
            point: String::from("p1"),
            disks,
            ..Default::default()
        }),
    );
    assert!(
        state
            .table::<Points>()
            .in_order()
            .any(|point| point.id == "p1" && point.ready)
    );
    assert_eq!(
        state
            .table::<Carried>()
            .get(&String::from("p1"))
            .map(|row| row.hidden.as_str()),
        Some("m1.h1")
    );
    state
}

#[test]
fn a_point_carried_on_a_hibernation_keeps_all_it_needs_whatever_its_machine_does_after() {
    let mut state = captured_while_hibernated();
    woken(&mut state);
    hibernated_again(&mut state, "m1.h2", 1 << 26);
    woken(&mut state);
    ask(
        &mut state,
        Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            force: true,
            grace: 0,
        }),
    );
    transition(&mut state, "m1", Phase::Stopped);
    ask(
        &mut state,
        Change::RemoveMachine(proto::RemoveMachine {
            machine: String::from("m1"),
        }),
    );
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .any(|taken| taken.point == "m1.h1"),
        "the taking the point rides on is kept"
    );
    assert_eq!(
        state_at(&state, 0),
        "sealed",
        "the point's state is kept in the pool"
    );
    assert!(
        state
            .table::<Points>()
            .in_order()
            .any(|point| point.id == "p1" && point.ready)
    );
    disk(&mut state, "p1-copy");
    let made: proto::Placed = done(apply(
        &mut state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from("m2"),
            start: Some(model::Start {
                from: Some(model::start::From::Point(model::FromPoint {
                    point: String::from("p1"),
                    disk: String::from("p1-copy"),
                })),
            }),
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("n1"),
                    address: String::from("10.1.0.9"),
                    ..Default::default()
                })),
            }],
            ..Default::default()
        })),
    ));
    assert_eq!(made.from.as_deref(), Some("m1.h1"));
    assert_eq!(made.wanted(), Phase::Running);
    assert_eq!(made.waiting, None, "it can start from what the point kept");
}

#[test]
fn a_machine_waiting_to_start_from_a_point_that_is_gone_rests_stopped_and_says_why() {
    let mut state = captured_while_hibernated();
    disk(&mut state, "p1-copy");
    done::<proto::Placed>(apply(
        &mut state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from("m2"),
            start: Some(model::Start {
                from: Some(model::start::From::Point(model::FromPoint {
                    point: String::from("p1"),
                    disk: String::from("p1-copy"),
                })),
            }),
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("n1"),
                    address: String::from("10.1.0.9"),
                    ..Default::default()
                })),
            }],
            ..Default::default()
        })),
    ));
    let m2 = |state: &State| machine_of(state, "m2").cloned().unwrap();
    assert_eq!(m2(&state).wanted(), Phase::Running);
    let carried: Vec<String> = state
        .table::<Carried>()
        .in_order()
        .map(|row| row.point.clone())
        .collect();
    for point in carried {
        state.delete::<Carried>(&point);
    }
    state.delete::<Taken>(&String::from("m1.h1"));
    state.delete::<Machines>(&String::from("m1"));
    done::<proto::Noted>(apply(
        &mut state,
        change(Change::LeaderElected(proto::LeaderElected::default())),
    ));
    let resting = m2(&state);
    assert_eq!(resting.wanted(), Phase::Stopped);
    assert_eq!(resting.on, None);
    assert_eq!(
        resting.waiting, None,
        "a machine as wanted has no waiting reason"
    );
    let off = resting.called_off.expect("its start is called off");
    assert_eq!(off.doing(), proto::Doing::Start);
    assert_eq!(off.why, "the point it was to carry on from, m1.h1, is gone");
    assert_eq!(
        state
            .table::<CallsOff>()
            .get(&String::from("m2"))
            .expect("its row")
            .off()
            .times,
        1,
        "the events say so"
    );
}

#[test]
fn the_taking_a_removed_point_rode_on_is_given_back_once_nothing_else_needs_it() {
    let mut state = captured_while_hibernated();
    woken(&mut state);
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .any(|taken| taken.point == "m1.h1")
    );
    ask(
        &mut state,
        Change::RemovePoint(proto::RemovePoint {
            point: String::from("p1"),
        }),
    );
    assert!(state.table::<Carried>().is_empty());
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .all(|taken| taken.point != "m1.h1"),
        "no point rides on it and its machine runs on without it"
    );
    assert_eq!(state_at(&state, 0), "free", "its state is given back");
}

#[test]
fn the_taking_a_hibernated_machine_wakes_from_stays_when_a_point_on_it_is_removed() {
    let mut state = captured_while_hibernated();
    ask(
        &mut state,
        Change::RemovePoint(proto::RemovePoint {
            point: String::from("p1"),
        }),
    );
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .any(|taken| taken.point == "m1.h1"),
        "the machine still wakes from it"
    );
    assert_eq!(state_at(&state, 0), "sealed");
}
