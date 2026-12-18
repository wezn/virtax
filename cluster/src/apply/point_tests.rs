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

fn whole(state: &mut State, name: proto::stored_layer_name::Name) {
    done::<proto::Noted>(report(
        state,
        Reported::Whole(proto::StoredLayerName { name: Some(name) }),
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

fn point_machine(id: &str, point: &str, disk: &str) -> proto::Change {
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
                address: String::from("10.1.0.9"),
                ..Default::default()
            })),
        }],
        on: String::from("w1"),
        ..Default::default()
    }))
}

fn disk_of(state: &State, id: &str) -> model::Disk {
    disk_at(state, id).unwrap().clone()
}

use proto::stored_layer_name::Name;

#[test]
fn a_point_and_its_disks_are_ready_once_all_of_it_is_in_the_pool() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    grant(&mut state, 9, Name::Disk(String::from("d1-base")));
    whole(&mut state, Name::Disk(String::from("d1-base")));
    grant(&mut state, 0, Name::Disk(String::from("d1-live")));
    let point = capture(&mut state, "p1");
    assert!(!point.ready);
    assert!(
        !disk_of(&state, "p1-disk").ready,
        "a point's disk waits for the point"
    );
    taken(&mut state, "p1", "m1", "m1.a");
    grant(&mut state, 1, Name::State(String::from("p1")));
    grant(&mut state, 2, Name::Memory(String::from("m1.a")));
    whole(&mut state, Name::Memory(String::from("m1.a")));
    done::<proto::Noted>(report(&mut state, Reported::Kept(String::from("p1"))));
    assert!(
        !state.table::<Points>().in_order().next().unwrap().ready,
        "the frozen disk layer is not in the pool yet"
    );
    whole(&mut state, Name::Disk(String::from("d1-live")));
    assert!(state.table::<Points>().in_order().next().unwrap().ready);
    assert!(disk_of(&state, "p1-disk").ready);
}

#[test]
fn a_point_of_a_hibernated_machine_has_its_own_id_carries_what_the_hibernation_kept_and_is_ready_at_once()
 {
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
    grant(&mut state, 0, Name::State(String::from("m1.hibernate.1")));
    grant(&mut state, 1, Name::Memory(String::from("m1.a")));
    whole(&mut state, Name::Memory(String::from("m1.a")));
    done::<proto::Noted>(report(
        &mut state,
        Reported::Kept(String::from("m1.hibernate.1")),
    ));
    transition(&mut state, "m1", Phase::Hibernated);
    lets_go(&mut state, "d1");
    let point = capture(&mut state, "p9");
    assert_eq!(point.id, "p9", "a caller's point has an id of its own");
    assert!(point.ready, "and is ready at once");
    assert!(disk_of(&state, "p9-disk").ready);
    assert_eq!(
        held::machine(&state, 0).wanted(),
        Phase::Hibernated,
        "it is not woken for it"
    );
    let again = capture(&mut state, "p10");
    assert_eq!(again.id, "p10");
    assert_eq!(state.table::<Points>().len(), 2);
    assert!(
        state
            .table::<Points>()
            .in_order()
            .all(|point| point.id != "m1.hibernate.1"),
        "the machine keeps its own hidden point"
    );

    disk(&mut state, "d2");
    let carried = point_machine("m2", "p9", "d2");
    let placed: proto::Placed = done(apply(&mut state, carried));
    assert_eq!(
        placed.from.as_deref(),
        Some("m1.hibernate.1"),
        "a machine made from the point starts from what the hibernation kept"
    );
    done::<proto::Removed>(apply(
        &mut state,
        change(Change::RemovePoint(proto::RemovePoint {
            point: String::from("p10"),
        })),
    ));
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .any(|taken| taken.point == "m1.hibernate.1")
    );
}

#[test]
fn a_point_s_disk_is_ready_once_its_frozen_layer_is_whole_while_the_point_still_waits() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    grant(&mut state, 9, Name::Disk(String::from("d1-base")));
    whole(&mut state, Name::Disk(String::from("d1-base")));
    grant(&mut state, 0, Name::Disk(String::from("d1-live")));
    capture(&mut state, "p1");
    assert!(!disk_of(&state, "p1-disk").ready);
    whole(&mut state, Name::Disk(String::from("d1-live")));
    assert!(
        !state
            .table::<crate::state::Points>()
            .in_order()
            .next()
            .expect("the point")
            .ready,
        "the point's memory is not taken"
    );
    assert!(
        disk_of(&state, "p1-disk").ready,
        "the settle of copies makes a frozen disk ready by its layers alone"
    );
}
