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

fn capture(state: &mut State, machine: &str, point: &str) {
    let disks = blocks(held::machine(state, 0).shape.as_ref())
        .map(|block| proto::CapturedDisk {
            name: block.name.clone(),
            disk: format!("{point}-disk"),
            live: format!("{point}-live"),
        })
        .collect();
    done::<model::Point>(apply(
        state,
        change(Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from(machine),
            point: String::from(point),
            disks,
            ..Default::default()
        })),
    ));
}

fn taken(state: &mut State, point: &str, kept: bool) {
    done::<proto::Noted>(report(
        state,
        Reported::Taken(proto::TakenHere {
            point: String::from(point),
            of: Some(proto::Taken::default()),
            machine: String::new(),
        }),
    ));
    done::<proto::Noted>(report(
        state,
        Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-a"),
                at: 0,
                r#use: None,
            }),
            to: Some(proto::StoredLayerName {
                name: Some(proto::stored_layer_name::Name::State(String::from(point))),
            }),
            by: String::from("w1"),
            also: Vec::new(),
        }),
    ));
    if kept {
        done::<proto::Noted>(report(state, Reported::Kept(String::from(point))));
    }
}

fn stop(state: &mut State, machine: &str) {
    done::<proto::Wanted>(apply(
        state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from(machine),
            force: true,
            grace: 0,
        })),
    ));
    transition(state, machine, Phase::Stopped);
}

fn point<'a>(state: &'a State, id: &str) -> &'a model::Point {
    state
        .table::<Points>()
        .in_order()
        .find(|point| point.id == id)
        .unwrap()
}

fn running() -> State {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    state
}

#[test]
fn a_point_whose_machine_stops_before_its_state_is_kept_fails_says_why_and_starts_nothing() {
    let mut state = running();
    capture(&mut state, "m1", "p1");
    taken(&mut state, "p1", false);
    assert_eq!(point(&state, "p1").failed, None);
    stop(&mut state, "m1");
    let failed = point(&state, "p1");
    assert!(!failed.ready);
    assert_eq!(
        failed.failed.as_deref(),
        Some("its machine stopped before the point's state was kept")
    );
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .all(|taken| taken.point != "p1")
    );
    assert!(
        matches!(
            state
                .segments()
                .get(0)
                .and_then(|segment| segment.r#use.clone()),
            Some(proto::segment::Use::Free(_))
        ),
        "what was taken for it is given back"
    );
    disk(&mut state, "p1-copy");
    let refused = match apply(
        &mut state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from("m2"),
            start: Some(model::Start {
                from: Some(model::start::From::Point(model::FromPoint {
                    point: String::from("p1"),
                    disk: String::from("p1-copy"),
                })),
            }),
            ..Default::default()
        })),
    ) {
        Outcome::Refused(refusal) => refusal,
        Outcome::Done(answer) => panic!("done: {answer:?}"),
    };
    assert_eq!(refused.detail_type, "virtax.machine.PointFailed");
    let detail = model::PointFailed::decode(refused.detail.as_slice()).unwrap();
    assert_eq!(detail.point, "p1");
}

#[test]
fn a_point_kept_before_its_machine_stops_does_not_fail() {
    let mut state = running();
    capture(&mut state, "m1", "p1");
    taken(&mut state, "p1", true);
    stop(&mut state, "m1");
    assert_eq!(point(&state, "p1").failed, None);
}

#[test]
fn a_point_whose_machine_is_being_moved_does_not_fail_at_the_handover() {
    let mut state = running();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w2"),
            at: String::from("10.0.0.2"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
    capture(&mut state, "m1", "p1");
    held::change(&mut state, 0, |machine| {
        machine.moving = Some(String::from("w2"))
    });
    held::change(&mut state, 0, |machine| machine.set_phase(Phase::Stopped));
    done::<proto::Noted>(apply(
        &mut state,
        change(Change::LeaderElected(proto::LeaderElected::default())),
    ));
    assert_eq!(point(&state, "p1").failed, None);
}

#[test]
fn a_point_whose_worker_left_before_its_state_was_kept_fails() {
    let mut state = running();
    capture(&mut state, "m1", "p1");
    let _ = state.put::<PointsOn>(PointOn::new(String::from("p1"), String::from("w-gone")));
    done::<proto::Noted>(apply(
        &mut state,
        change(Change::LeaderElected(proto::LeaderElected::default())),
    ));
    assert_eq!(
        point(&state, "p1").failed.as_deref(),
        Some("the worker that had it left the cluster before the point's state was kept")
    );
}
