#![allow(deprecated, reason = "tests build and read agreed states whole")]
use super::*;
use prost::Message;
use proto::stored_layer_name::Name;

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

fn grant(state: &mut State, at: u64, name: proto::stored_layer_name::Name) {
    done::<proto::Noted>(report(
        state,
        Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-a"),
                at,
                r#use: None,
            }),
            to: Some(proto::StoredLayerName { name: Some(name) }),
            by: String::from("w1"),
            also: Vec::new(),
        }),
    ));
}

fn taken(state: &mut State, point: &str, machine: &str, memory: &str) {
    done::<proto::Noted>(report(
        state,
        Reported::Taken(proto::TakenHere {
            point: String::from(point),
            of: Some(proto::Taken {
                memory: vec![proto::MemoryRegion {
                    at: 0,
                    size: 1 << 20,
                    layers: vec![String::from(memory)],
                }],
                disks: Vec::new(),
            }),
            machine: String::from(machine),
        }),
    ));
}

fn hibernate(state: &mut State, machine: &str) {
    done::<proto::Wanted>(apply(
        state,
        change(Change::HibernateMachine(proto::HibernateMachine {
            machine: String::from(machine),
        })),
    ));
}

fn segment_of(state: &State, at: u64) -> Option<&proto::segment::Use> {
    state
        .segments()
        .iter()
        .find(|segment| segment.at == at)
        .and_then(|segment| segment.r#use.as_ref())
}

fn stayed(state: &mut State, machine: &str, point: &str, why: &str) {
    done::<proto::Placed>(report(
        state,
        Reported::Stayed(proto::reported::Stayed {
            machine: String::from(machine),
            why: String::from(why),
            doing: proto::Doing::Hibernation.into(),
            point: String::from(point),
            at: Some(prost_types::Timestamp {
                seconds: 1_000,
                nanos: 0,
            }),
        }),
    ));
}

#[test]
fn a_hibernation_called_off_leaves_no_point_behind_and_the_next_one_goes_through() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    done::<proto::Wanted>(apply(
        &mut state,
        change(Change::HibernateMachine(proto::HibernateMachine {
            machine: String::from("m1"),
        })),
    ));
    taken(&mut state, "m1.hibernate.1", "m1", "m1.a");
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .any(|known| known.point == "m1.hibernate.1")
    );
    stayed(
        &mut state,
        "m1",
        "m1.hibernate.1",
        "its state could not be saved",
    );
    assert_eq!(
        held::machine(&state, 0).wanted(),
        Phase::Running,
        "the wish is what the machine is again"
    );
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .all(|known| known.point != "m1.hibernate.1"),
        "the called-off hibernation's own point is gone"
    );
    hibernate(&mut state, "m1");
    taken(&mut state, "m1.hibernate.2", "m1", "m1.b");
    grant(&mut state, 0, Name::State(String::from("m1.hibernate.2")));
    done::<proto::Noted>(report(
        &mut state,
        Reported::Kept(String::from("m1.hibernate.2")),
    ));
    transition(&mut state, "m1", Phase::Hibernated);
    assert_eq!(held::machine(&state, 0).phase(), Phase::Hibernated);
    assert_eq!(
        state
            .table::<Taken>()
            .in_order()
            .map(|known| known.point.as_str())
            .collect::<Vec<_>>(),
        ["m1.hibernate.2"]
    );
}

#[test]
fn a_hibernation_called_off_after_its_point_was_kept_drops_the_point_and_its_room_and_can_be_asked_for_again_at_once()
 {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    hibernate(&mut state, "m1");
    taken(&mut state, "m1.hibernate.1", "m1", "m1.a");
    grant(&mut state, 0, Name::State(String::from("m1.hibernate.1")));
    done::<proto::Noted>(report(
        &mut state,
        Reported::Kept(String::from("m1.hibernate.1")),
    ));
    assert!(matches!(
        segment_of(&state, 0),
        Some(proto::segment::Use::Sealed(_))
    ));
    assert!(state.table::<Taken>().in_order().any(|known| known.kept));
    stayed(
        &mut state,
        "m1",
        "m1.hibernate.1",
        "its state could not be saved",
    );
    let machine = &held::machine(&state, 0);
    assert_eq!(machine.phase(), Phase::Running);
    assert_eq!(machine.wanted(), Phase::Running);
    assert_eq!(machine.from, None);
    assert!(
        state.table::<Taken>().is_empty(),
        "the kept point is dropped as well"
    );
    assert!(
        matches!(segment_of(&state, 0), Some(proto::segment::Use::Free(_))),
        "what was put away for it is gone from the pool"
    );
    hibernate(&mut state, "m1");
    assert_eq!(held::machine(&state, 0).wanted(), Phase::Hibernated);
    taken(&mut state, "m1.hibernate.2", "m1", "m1.b");
    grant(&mut state, 1, Name::State(String::from("m1.hibernate.2")));
    done::<proto::Noted>(report(
        &mut state,
        Reported::Kept(String::from("m1.hibernate.2")),
    ));
    transition(&mut state, "m1", Phase::Hibernated);
    assert_eq!(held::machine(&state, 0).phase(), Phase::Hibernated);
    assert_eq!(
        held::machine(&state, 0).from.as_deref(),
        Some("m1.hibernate.2")
    );
}

#[test]
fn a_paused_machine_whose_hibernation_is_called_off_stays_paused_and_is_wanted_paused() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    done::<proto::Wanted>(apply(
        &mut state,
        change(Change::PauseMachine(proto::PauseMachine {
            machine: String::from("m1"),
        })),
    ));
    transition(&mut state, "m1", Phase::Paused);
    hibernate(&mut state, "m1");
    taken(&mut state, "m1.hibernate.1", "m1", "m1.a");
    stayed(
        &mut state,
        "m1",
        "m1.hibernate.1",
        "its state could not be saved",
    );
    assert_eq!(held::machine(&state, 0).phase(), Phase::Paused);
    assert_eq!(held::machine(&state, 0).wanted(), Phase::Paused);
    assert!(state.table::<Taken>().is_empty());
    hibernate(&mut state, "m1");
    assert_eq!(held::machine(&state, 0).wanted(), Phase::Hibernated);
}

#[test]
fn a_worker_that_says_why_it_calls_a_hibernation_off_calls_it_off_and_each_call_off_is_kept() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    hibernate(&mut state, "m1");
    taken(&mut state, "m1.hibernate.1", "m1", "m1.a");
    grant(&mut state, 0, Name::State(String::from("m1.hibernate.1")));
    done::<proto::Noted>(report(
        &mut state,
        Reported::Kept(String::from("m1.hibernate.1")),
    ));
    stayed(
        &mut state,
        "m1",
        "m1.hibernate.1",
        "its state could not be saved",
    );
    assert_eq!(held::machine(&state, 0).wanted(), Phase::Running);
    assert!(state.table::<Taken>().is_empty());
    assert!(matches!(
        segment_of(&state, 0),
        Some(proto::segment::Use::Free(_))
    ));
    let off = &state
        .table::<CallsOff>()
        .get(&String::from("m1"))
        .expect("its row")
        .off();
    assert_eq!(off.doing(), proto::Doing::Hibernation);
    assert_eq!(off.why, "its state could not be saved");
    assert_eq!(off.times, 1);
    transition(&mut state, "m1", Phase::Running);
    assert_eq!(held::machine(&state, 0).wanted(), Phase::Running);
    assert_eq!(
        state
            .table::<CallsOff>()
            .get(&String::from("m1"))
            .expect("its row")
            .off()
            .times,
        1,
        "the phase told after it adds nothing"
    );

    hibernate(&mut state, "m1");
    taken(&mut state, "m1.hibernate.2", "m1", "m1.b");
    transition(&mut state, "m1", Phase::Running);
    assert_eq!(
        held::machine(&state, 0).wanted(),
        Phase::Hibernated,
        "a phase told alone calls nothing off"
    );
    stayed(&mut state, "m1", "m1.hibernate.2", "it ran on");
    assert_eq!(held::machine(&state, 0).wanted(), Phase::Running);
    assert_eq!(
        state
            .table::<CallsOff>()
            .get(&String::from("m1"))
            .expect("its row")
            .off()
            .times,
        2,
        "each call-off is told"
    );
    assert_eq!(
        state
            .table::<CallsOff>()
            .get(&String::from("m1"))
            .expect("its row")
            .off()
            .why,
        "it ran on"
    );

    hibernate(&mut state, "m1");
    taken(&mut state, "m1.hibernate.3", "m1", "m1.c");
    grant(&mut state, 1, Name::State(String::from("m1.hibernate.3")));
    done::<proto::Noted>(report(
        &mut state,
        Reported::Kept(String::from("m1.hibernate.3")),
    ));
    transition(&mut state, "m1", Phase::Hibernated);
    assert!(
        state.table::<CallsOff>().is_empty() && held::machine(&state, 0).called_off.is_none(),
        "a hibernation that goes through forgets the last call-off"
    );
    stayed(&mut state, "m1", "m1.hibernate.3", "late");
    assert_eq!(held::machine(&state, 0).phase(), Phase::Hibernated);
    assert!(
        state.table::<CallsOff>().is_empty(),
        "a call-off told after the machine was hibernated is not one"
    );
    assert_eq!(
        held::machine(&state, 0).from.as_deref(),
        Some("m1.hibernate.3")
    );

    done::<proto::Removed>(apply(
        &mut state,
        change(Change::RemoveMachine(proto::RemoveMachine {
            machine: String::from("m1"),
        })),
    ));
    assert!(
        state.table::<CallsOff>().is_empty(),
        "a machine that is gone leaves no record"
    );
}

#[test]
fn a_machine_shows_its_last_call_off_with_why_and_when_until_it_is_stopped() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    hibernate(&mut state, "m1");
    taken(&mut state, "m1.hibernate.1", "m1", "m1.a");
    stayed(
        &mut state,
        "m1",
        "m1.hibernate.1",
        "its state could not be saved",
    );
    let shown = held::machine(&state, 0)
        .called_off
        .clone()
        .expect("the machine shows it");
    assert_eq!(shown.doing(), proto::Doing::Hibernation);
    assert_eq!(shown.why, "its state could not be saved");
    assert_eq!(shown.at.map(|at| at.seconds), Some(1_000));
    transition(&mut state, "m1", Phase::Running);
    assert!(
        held::machine(&state, 0).called_off.is_some(),
        "the phase told with the call-off keeps it"
    );
    hibernate(&mut state, "m1");
    assert!(
        held::machine(&state, 0).called_off.is_none(),
        "a new hibernation asked for is never shown beside the old call-off"
    );
    taken(&mut state, "m1.hibernate.2", "m1", "m1.b");
    stayed(&mut state, "m1", "m1.hibernate.2", "it ran on");
    assert_eq!(
        held::machine(&state, 0)
            .called_off
            .as_ref()
            .map(|off| off.why.as_str()),
        Some("it ran on")
    );
    done::<proto::Wanted>(apply(
        &mut state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            ..Default::default()
        })),
    ));
    transition(&mut state, "m1", Phase::Stopped);
    assert!(
        held::machine(&state, 0).called_off.is_none(),
        "a stop forgets it"
    );
    assert!(state.table::<CallsOff>().is_empty());
}

#[test]
fn a_late_report_of_a_call_off_never_undoes_the_hibernation_asked_for_after_it() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    hibernate(&mut state, "m1");
    taken(&mut state, "m1.hibernate.1", "m1", "m1.a");
    stayed(
        &mut state,
        "m1",
        "m1.hibernate.1",
        "its state could not be saved",
    );
    assert_eq!(held::machine(&state, 0).wanted(), Phase::Running);

    hibernate(&mut state, "m1");
    transition(&mut state, "m1", Phase::Running);
    assert_eq!(
        held::machine(&state, 0).wanted(),
        Phase::Hibernated,
        "the call-off's late phase report leaves the new wish"
    );
    stayed(
        &mut state,
        "m1",
        "m1.hibernate.1",
        "its state could not be saved",
    );
    assert_eq!(
        held::machine(&state, 0).wanted(),
        Phase::Hibernated,
        "the same call-off told again leaves it"
    );
    stayed(&mut state, "m1", "", "a call-off that names no hibernation");
    assert_eq!(
        held::machine(&state, 0).wanted(),
        Phase::Hibernated,
        "nor does one that names none"
    );
    assert_eq!(
        state
            .table::<CallsOff>()
            .get(&String::from("m1"))
            .expect("its row")
            .off()
            .times,
        1
    );

    taken(&mut state, "m1.hibernate.2", "m1", "m1.b");
    stayed(&mut state, "m1", "m1.hibernate.1", "late again");
    assert_eq!(
        held::machine(&state, 0).from.as_deref(),
        Some("m1.hibernate.2"),
        "a call-off of the earlier hibernation leaves the one going on"
    );
    grant(&mut state, 0, Name::State(String::from("m1.hibernate.2")));
    done::<proto::Noted>(report(
        &mut state,
        Reported::Kept(String::from("m1.hibernate.2")),
    ));
    transition(&mut state, "m1", Phase::Hibernated);
    let machine = &held::machine(&state, 0);
    assert_eq!(
        (machine.phase(), machine.wanted()),
        (Phase::Hibernated, Phase::Hibernated)
    );
    assert_eq!(machine.from.as_deref(), Some("m1.hibernate.2"));
}

fn hibernated(state: &mut State, point: &str, layer: &str, at: u64) {
    hibernate(state, "m1");
    taken(state, point, "m1", layer);
    grant(state, at, Name::State(String::from(point)));
    done::<proto::Noted>(report(state, Reported::Kept(String::from(point))));
    transition(state, "m1", Phase::Hibernated);
    lets_go(state, "d1");
}

fn wake(state: &mut State) {
    done::<proto::Wanted>(apply(
        state,
        change(Change::WakeMachine(proto::WakeMachine {
            machine: String::from("m1"),
            on: String::new(),
        })),
    ));
    transition(state, "m1", Phase::Running);
}

#[test]
fn a_woken_machine_leaves_no_point_of_its_hibernation_behind_and_its_state_room_is_free() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    for (round, at) in [(1, 0), (2, 64 << 20)] {
        let point = format!("m1.hibernate.{round}");
        hibernated(&mut state, &point, &format!("m1.{round}"), at);
        assert!(matches!(
            segment_of(&state, at),
            Some(proto::segment::Use::Sealed(_))
        ));
        wake(&mut state);
        assert_eq!(held::machine(&state, 0).phase(), Phase::Running);
        assert_eq!(held::machine(&state, 0).from, None);
        assert!(
            state
                .table::<Taken>()
                .in_order()
                .all(|known| known.point != point),
            "round {round}: the point the machine woke from is gone"
        );
        assert!(
            !matches!(segment_of(&state, at), Some(proto::segment::Use::Sealed(_))),
            "round {round}: the room its state took is given back"
        );
    }
}

#[test]
fn a_point_captured_while_its_machine_was_hibernated_outlives_the_wake() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    hibernated(&mut state, "m1.hibernate.1", "m1.a", 0);
    let blocks: Vec<proto::CapturedDisk> = held::machine(&state, 0)
        .shape
        .iter()
        .flat_map(|shape| &shape.devices)
        .filter_map(|device| match &device.kind {
            Some(model::device::Kind::Block(block)) => Some(proto::CapturedDisk {
                name: block.name.clone(),
                disk: String::from("d1-copy"),
                live: String::from("d1-copy-live"),
            }),
            _ => None,
        })
        .collect();
    done::<model::Point>(apply(
        &mut state,
        change(Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("m1"),
            point: String::from("p1"),
            made: None,
            described: None,
            disks: blocks,
        })),
    ));
    assert_eq!(
        state
            .table::<Carried>()
            .get(&String::from("p1"))
            .map(|row| row.hidden.as_str()),
        Some("m1.hibernate.1")
    );
    wake(&mut state);
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .any(|known| known.point == "m1.hibernate.1"),
        "a point a caller captured from the hibernation keeps what it was made of"
    );
    assert!(matches!(
        segment_of(&state, 0),
        Some(proto::segment::Use::Sealed(_))
    ));
}
