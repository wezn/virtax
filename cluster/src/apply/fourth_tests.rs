//! What changes under the fourth rules, each beside what the third rules do
//! with the same changes: a copy or a capture is refused at its own change
//! for a disk that is not let go or not whole there, and a failed point is
//! never taken nor marked ready. Each case has the change that crosses it
//! agreed between the door's look and the change itself.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done(outcome: Outcome) -> Answer {
    match outcome {
        Outcome::Done(answer) => answer,
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn refused(outcome: Outcome) -> Refusal {
    match outcome {
        Outcome::Refused(refusal) => refusal,
        Outcome::Done(answer) => panic!("done: {answer:?}"),
    }
}

fn reported(reported: Reported) -> proto::Change {
    change(Change::Reported(proto::Reported {
        reported: Some(reported),
        ..Default::default()
    }))
}

fn by(by: &str, sequence: u64, reported: Reported) -> proto::Change {
    change(Change::Reported(proto::Reported {
        reported: Some(reported),
        by: String::from(by),
        incarnation: 1,
        sequence,
        made_of: None,
    }))
}

fn at(rules: u32, state: &State) -> State {
    let mut state = state.clone();
    state.set_rules(rules);
    state
}

/// Applies `last` at the fifth rules to `state`, and answers what it came
/// to: it must refuse it as `door` would have refused it, had the door
/// looked at that state, and change nothing.
fn refused_at_five(
    state: &State,
    last: &proto::Change,
    door: impl Fn(&State) -> Option<Refusal>,
) -> Refusal {
    let mut fourth = at(5, state);
    let before = fourth.clone();
    let refusal = refused(apply(&mut fourth, last.clone()));
    assert_eq!(Some(&refusal), door(&before).as_ref(), "the door's refusal");
    assert!(fourth == before, "a refused change changes nothing");
    refusal
}

const LIVE: &str = "d1-live";

fn place(at: u64) -> proto::Segment {
    proto::Segment {
        on: String::from("pool"),
        at,
        r#use: None,
    }
}

/// A machine m1 running on w1 with its disk d1, two places granted to the
/// disk's live layer by w1, moving to w2.
fn moving() -> State {
    let mut state = State::default();
    for (name, at) in [("w1", "10.0.0.1"), ("w2", "10.0.0.2")] {
        done(apply(
            &mut state,
            change(Change::Join(proto::JoinNode {
                name: String::from(name),
                at: String::from(at),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
            })),
        ));
        done(apply(
            &mut state,
            change(Change::Health(proto::FoundHealth {
                node: String::from(name),
                found: proto::Found::Alive as i32,
            })),
        ));
    }
    done(apply(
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
    done(apply(
        &mut state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from("d1"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from(LIVE),
            base: String::from("d1-base"),
        })),
    ));
    done(apply(
        &mut state,
        reported(Reported::Ready(proto::ReadyDisk {
            disk: String::from("d1"),
            size: 0,
            says: None,
        })),
    ));
    done(apply(
        &mut state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from("m1"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk: String::from("d1"),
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
                    address: String::from("10.1.0.2"),
                    ..Default::default()
                })),
            }],
            on: String::from("w1"),
        })),
    ));
    done(apply(
        &mut state,
        reported(Reported::Transition(proto::Transition {
            machine: String::from("m1"),
            to: Phase::Running as i32,
            on: String::from("w1"),
        })),
    ));
    for (sequence, at) in [(1, 7), (2, 9)] {
        done(apply(
            &mut state,
            by(
                "w1",
                sequence,
                Reported::Granted(proto::reported::Granted {
                    runs: Vec::new(),
                    granted: Some(place(at)),
                    to: Some(disk_layer(LIVE)),
                    by: String::from("w1"),
                    also: Vec::new(),
                }),
            ),
        ));
    }
    done(apply(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            held_still_at_most: None,
            draining: String::new(),
        })),
    ));
    state.set_rules(3);
    state
}

fn switch() -> proto::Change {
    change(Change::Switch(proto::Switch {
        machine: String::from("m1"),
        from: String::from("w1"),
        to: String::from("w2"),
        volumes: vec![proto::switch::Volume {
            volume: String::from("d1"),
            live: String::from(LIVE),
            end: 4096,
            sequence: 12,
            held: vec![place(7), place(9)],
        }],
        incarnation: 1,
        sequence: 2,
    }))
}

fn copy(disk: &str) -> proto::Change {
    change(Change::CopyDisk(proto::CopyDisk {
        id: format!("{disk}-copy"),
        made: None,
        disk: String::from(disk),
        described: None,
        live: format!("{disk}-copy-live"),
        source_live: format!("{disk}-next-live"),
    }))
}

fn capture(state: &State, machine: &str, point: &str) -> proto::Change {
    let placed = machine_at(state, machine).expect("the machine");
    change(Change::CaptureMachine(proto::CaptureMachine {
        machine: String::from(machine),
        point: String::from(point),
        disks: blocks(placed.shape.as_ref())
            .map(|block| proto::CapturedDisk {
                name: block.name.clone(),
                disk: format!("{point}-{}", block.name),
                live: format!("{point}-{}-live", block.name),
            })
            .collect(),
        ..Default::default()
    }))
}

fn not_let_go_by(refusal: &Refusal, worker: &str) {
    assert_eq!(refusal.detail_type, "virtax.machine.DiskNotLetGo");
    assert_eq!(
        model::DiskNotLetGo::decode(refusal.detail.as_slice()).expect("its detail"),
        model::DiskNotLetGo {
            disk: String::from("d1"),
            worker: String::from(worker),
        }
    );
}

#[test]
fn a_copy_the_door_let_through_is_refused_under_the_fourth_rules_when_a_switch_lands_first() {
    let mut state = moving();
    assert_eq!(
        copy_refused(&state, "d1"),
        None,
        "the door lets the copy through"
    );
    done(apply(&mut state, switch()));
    let refusal = refused_at_five(&state, &copy("d1"), |state| copy_refused(state, "d1"));
    not_let_go_by(&refusal, "w1");
}

#[test]
fn under_the_fourth_rules_a_switched_machine_is_copied_and_captured_once_the_worker_it_moved_to_says_it_runs()
 {
    let mut state = at(5, &moving());
    done(apply(&mut state, switch()));
    let before = state.clone();
    not_let_go_by(&refused(apply(&mut state, copy("d1"))), "w1");
    let captured = capture(&state, "m1", "p1");
    not_let_go_by(&refused(apply(&mut state, captured.clone())), "w1");
    assert!(
        state == before,
        "refused at the change while it is arriving"
    );
    let runs = by(
        "w2",
        1,
        Reported::Transition(proto::Transition {
            machine: String::from("m1"),
            to: Phase::Running as i32,
            on: String::from("w2"),
        }),
    );
    assert!(
        crate::proposer::changes_nothing(&state, &runs).is_none(),
        "the leader proposes the phase the machine has while it is arriving"
    );
    done(apply(&mut state, runs));
    assert_eq!(held::machine(&state, 0).arriving, None);
    assert_eq!(copy_refused(&state, "d1"), None);
    assert_eq!(capture_refused(&state, "m1"), None);
    done(apply(&mut state, copy("d1")));
    let captured = capture(&state, "m1", "p1");
    done(apply(&mut state, captured));
}

#[test]
fn a_capture_the_door_let_through_is_refused_under_the_fourth_rules_when_a_switch_lands_first() {
    let mut state = moving();
    assert_eq!(
        capture_refused(&state, "m1"),
        None,
        "the door lets it through"
    );
    let captured = capture(&state, "m1", "p1");
    done(apply(&mut state, switch()));
    let refusal = refused_at_five(&state, &captured, |state| capture_refused(state, "m1"));
    not_let_go_by(&refusal, "w1");
}

fn held(by: &str, layer: &str, at: u64) -> proto::Segment {
    proto::Segment {
        on: String::from("pool"),
        at,
        r#use: Some(proto::segment::Use::Held(proto::segment::Held {
            by: String::from(by),
            layer: Some(disk_layer(layer)),
            ..Default::default()
        })),
    }
}

/// Disk d1 held by w1 and open nowhere: w1 froze its layer l0, whose places
/// it still holds, and stopped before l0 was told whole; its live layer l1
/// has nothing in the pool. Its machine, when it has one, is hibernated.
fn frozen_unfinished(machine: bool) -> State {
    let shape = model::Shape {
        devices: vec![model::Device {
            kind: Some(model::device::Kind::Block(model::BlockDevice {
                name: String::from(BOOT_BLOCK),
                disk: String::from("d1"),
                ..Default::default()
            })),
        }],
        ..Default::default()
    };
    let mut placed = proto::Placed {
        id: String::from("m1"),
        on: Some(String::from("w1")),
        shape: Some(shape),
        ..Default::default()
    };
    placed.set_phase(Phase::Hibernated);
    placed.set_wanted(Phase::Hibernated);
    let mut state = crate::apply::state_of(
        State::from_ordered(
            proto::State {
                rules: 3,
                ..Default::default()
            },
            vec![held("w1", "l0", 0), held("w1", "l0", 1)],
        ),
        vec![proto::Volume {
            name: String::from("d1"),
            size: 1 << 30,
            chain: vec![chain_layer("l0", Is::Frozen), chain_layer("l1", Is::Live)],
            open: None,
            held: Some(String::from("w1")),
            left: None,
        }],
        vec![
            proto::StoredLayer {
                layer: Some(disk_layer("l0")),
                ..Default::default()
            },
            proto::StoredLayer {
                layer: Some(disk_layer("l1")),
                ..Default::default()
            },
        ],
    );
    put_disk(
        &mut state,
        model::Disk {
            id: String::from("d1"),
            size: 1 << 30,
            ready: true,
            ..Default::default()
        },
    );
    if machine {
        held::put(&mut state, placed);
    }
    state
}

fn let_go_unwhole() -> proto::Change {
    by(
        "w1",
        1,
        Reported::Dropped(proto::reported::Dropped {
            node: String::from("w1"),
            volumes: vec![String::from("d1")],
        }),
    )
}

fn not_whole_by(refusal: &Refusal) {
    assert_eq!(refusal.detail_type, "virtax.machine.DiskNotWhole");
    assert_eq!(
        model::DiskNotWhole::decode(refusal.detail.as_slice()).expect("its detail"),
        model::DiskNotWhole {
            disk: String::from("d1"),
            worker: Some(String::from("w1")),
        }
    );
}

#[test]
fn a_copy_the_door_let_through_is_refused_under_the_fourth_rules_when_the_disk_is_let_go_unwhole_first()
 {
    let mut state = frozen_unfinished(false);
    assert_eq!(
        copy_refused(&state, "d1"),
        None,
        "w1 still holds it: whole to the door"
    );
    done(apply(&mut state, let_go_unwhole()));
    let refusal = refused_at_five(&state, &copy("d1"), |state| copy_refused(state, "d1"));
    not_whole_by(&refusal);
}

#[test]
fn a_capture_the_door_let_through_is_refused_under_the_fourth_rules_when_the_disk_is_let_go_unwhole_first()
 {
    let mut state = frozen_unfinished(true);
    assert_eq!(
        capture_refused(&state, "m1"),
        None,
        "the door lets it through"
    );
    let captured = capture(&state, "m1", "p1");
    done(apply(&mut state, let_go_unwhole()));
    let refusal = refused_at_five(&state, &captured, |state| capture_refused(state, "m1"));
    not_whole_by(&refusal);
}

#[test]
fn copy_and_capture_go_through_under_the_fourth_rules_where_nothing_crossed() {
    let mut state = at(5, &running());
    let captured = capture(&state, "m1", "p1");
    done(apply(&mut state, captured));
    let mut state = at(5, &moving());
    done(apply(&mut state, copy("d1")));
}

#[test]
fn the_door_and_the_change_answer_a_capture_of_an_arriving_machine_alike() {
    let mut state = moving();
    done(apply(&mut state, switch()));
    let refusal = capture_refused(&state, "m1").expect("refused");
    assert_eq!(
        (refusal.code, refusal.reason.as_str()),
        (
            tonic::Code::FailedPrecondition as i32,
            <model::DiskNotLetGo as Failure>::REASON
        )
    );
    assert_eq!(capture_refused(&state, "no-such-machine"), None);
}

fn running() -> State {
    let mut state = moving();
    held::change(&mut state, 0, |machine| machine.moving = None);
    state
}

fn point<'a>(state: &'a State, id: &str) -> &'a model::Point {
    state
        .table::<Points>()
        .in_order()
        .find(|point| point.id == id)
        .expect("the point")
}

fn taken(point: &str) -> proto::Change {
    reported(Reported::Taken(proto::TakenHere {
        point: String::from(point),
        of: Some(proto::Taken::default()),
        machine: String::new(),
    }))
}

fn stopped(state: &mut State) {
    done(apply(
        state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            force: true,
            grace: 0,
        })),
    ));
    done(apply(
        state,
        reported(Reported::Transition(proto::Transition {
            machine: String::from("m1"),
            to: Phase::Stopped as i32,
            on: String::from("w1"),
        })),
    ));
}

fn kept_state(state: &mut State, point: &str) {
    done(apply(
        state,
        reported(Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(place(100)),
            to: Some(proto::StoredLayerName {
                name: Some(proto::stored_layer_name::Name::State(String::from(point))),
            }),
            by: String::from("w1"),
            also: Vec::new(),
        })),
    ));
    done(apply(state, reported(Reported::Kept(String::from(point)))));
}

/// m1's point p1, captured while it ran, failed as m1 stopped before its
/// state was kept.
fn failed_point() -> State {
    let mut state = running();
    let captured = capture(&state, "m1", "p1");
    done(apply(&mut state, captured));
    assert_eq!(
        taken_of_failed(&state, "p1"),
        None,
        "the leader lets the word through"
    );
    stopped(&mut state);
    assert!(point(&state, "p1").failed.is_some());
    state
}

#[test]
fn a_taken_point_the_leader_let_through_is_refused_under_the_fourth_rules_when_it_failed_first() {
    let state = failed_point();
    let refusal = refused_at_five(&state, &taken("p1"), |state| taken_of_failed(state, "p1"));
    assert_eq!(refusal.detail_type, "virtax.machine.PointFailed");
}

#[test]
fn a_failed_point_without_a_taken_record_is_never_marked_ready_by_its_kept_state_under_the_fourth_rules()
 {
    let third = failed_point();
    let mut fourth = at(5, &third);
    kept_state(&mut fourth, "p1");
    assert!(!point(&fourth, "p1").ready);
}
