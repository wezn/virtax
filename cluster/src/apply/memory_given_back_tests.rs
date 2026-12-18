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

fn grant(state: &mut State, at: u64, layer: &str) {
    done::<proto::Noted>(report(
        state,
        Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-a"),
                at,
                r#use: None,
            }),
            to: Some(memory_layer(layer)),
            by: String::from("w1"),
            also: Vec::new(),
        }),
    ));
}

fn whole(state: &mut State, layer: &str) {
    done::<proto::Noted>(report(state, Reported::Whole(memory_layer(layer))));
}

fn regions(state: &mut State, machine: &str, layers: &[&str]) {
    done::<proto::Noted>(report(
        state,
        Reported::Regions(proto::Regions {
            machine: String::from(machine),
            are: vec![proto::MemoryRegion {
                at: 0,
                size: 1 << 30,
                layers: layers.iter().map(|layer| String::from(*layer)).collect(),
            }],
            ..Default::default()
        }),
    ));
}

fn use_at(state: &State, at: u64) -> &'static str {
    match state
        .segments()
        .iter()
        .find(|segment| segment.at == at)
        .and_then(|segment| segment.r#use.as_ref())
    {
        Some(proto::segment::Use::Free(_)) | None => "free",
        Some(proto::segment::Use::Held(_)) => "held",
        Some(proto::segment::Use::Sealed(_)) => "sealed",
    }
}

const SEGMENT: u64 = 1 << 26;

fn running_with_layers(
    state: &mut State,
    machine: &str,
    disk_id: &str,
    address: &str,
    layers: &[(&str, u64)],
) {
    disk(state, disk_id);
    done::<proto::Placed>(apply(state, efi_machine(machine, disk_id, address)));
    transition(state, machine, Phase::Running);
    let names: Vec<&str> = layers.iter().map(|(layer, _)| *layer).collect();
    regions(state, machine, &names);
    for (layer, at) in layers {
        grant(state, *at, layer);
        whole(state, layer);
    }
}

#[test]
fn the_layers_a_merge_replaces_are_given_back_once_nothing_has_them() {
    let mut state = cluster();
    running_with_layers(
        &mut state,
        "m1",
        "d1",
        "10.1.0.2",
        &[("m1.a", 0), ("m1.b", SEGMENT), ("m1.c", 2 * SEGMENT)],
    );
    assert_eq!(use_at(&state, 0), "sealed");
    grant(&mut state, 3 * SEGMENT, "m1.merged");
    regions(&mut state, "m1", &["m1.a", "m1.b", "m1.c", "m1.merged"]);
    whole(&mut state, "m1.merged");
    assert_eq!(
        use_at(&state, 0),
        "sealed",
        "the old layers stay while they are named"
    );
    regions(&mut state, "m1", &["m1.merged"]);
    assert_eq!(
        use_at(&state, 0),
        "free",
        "a replaced layer nothing has is given back"
    );
    assert_eq!(use_at(&state, SEGMENT), "free");
    assert_eq!(use_at(&state, 2 * SEGMENT), "free");
    assert_eq!(
        use_at(&state, 3 * SEGMENT),
        "sealed",
        "the merged layer is kept"
    );
    assert!(
        crate::apply::listed_layers(&state)
            .into_iter()
            .all(|known| known.layer != Some(memory_layer("m1.a"))),
        "the cluster forgets a layer it gave back"
    );
}

#[test]
fn a_replaced_layer_a_point_or_another_machine_has_under_it_stays() {
    let mut state = cluster();
    running_with_layers(
        &mut state,
        "m1",
        "d1",
        "10.1.0.2",
        &[("m1.a", 0), ("m1.b", SEGMENT)],
    );
    let captured: Vec<proto::CapturedDisk> = blocks(held::machine(&state, 0).shape.as_ref())
        .map(|block| proto::CapturedDisk {
            name: block.name.clone(),
            disk: String::from("p1-disk"),
            live: String::from("p1-live"),
        })
        .collect();
    let _ = apply(
        &mut state,
        change(Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("m1"),
            point: String::from("p1"),
            disks: captured,
            ..Default::default()
        })),
    );
    assert!(
        state
            .table::<Points>()
            .in_order()
            .any(|point| point.id == "p1"),
        "the point is captured"
    );
    done::<proto::Noted>(report(
        &mut state,
        Reported::Taken(proto::TakenHere {
            point: String::from("p1"),
            of: Some(proto::Taken {
                memory: vec![proto::MemoryRegion {
                    at: 0,
                    size: 1 << 30,
                    layers: vec![String::from("m1.a")],
                }],
                disks: Vec::new(),
            }),
            machine: String::new(),
        }),
    ));
    disk(&mut state, "d2");
    done::<proto::Placed>(apply(&mut state, efi_machine("m2", "d2", "10.1.0.3")));
    transition(&mut state, "m2", Phase::Running);
    regions(&mut state, "m2", &["m1.b"]);
    grant(&mut state, 2 * SEGMENT, "m1.merged");
    regions(&mut state, "m1", &["m1.a", "m1.b", "m1.merged"]);
    whole(&mut state, "m1.merged");
    regions(&mut state, "m1", &["m1.merged"]);
    assert_eq!(use_at(&state, 0), "sealed", "a point has m1.a under it");
    assert_eq!(
        use_at(&state, SEGMENT),
        "sealed",
        "another machine runs on m1.b"
    );
    regions(&mut state, "m2", &[]);
    assert_eq!(
        use_at(&state, SEGMENT),
        "free",
        "once that machine lets m1.b go too"
    );
}

#[test]
fn a_replaced_layer_still_being_written_stays_with_its_worker_until_it_gives_it_back() {
    let mut state = cluster();
    running_with_layers(&mut state, "m1", "d1", "10.1.0.2", &[("m1.a", 0)]);
    regions(&mut state, "m1", &["m1.a", "m1.top"]);
    grant(&mut state, SEGMENT, "m1.top");
    grant(&mut state, 2 * SEGMENT, "m1.merged");
    regions(&mut state, "m1", &["m1.a", "m1.top", "m1.merged"]);
    whole(&mut state, "m1.merged");
    regions(&mut state, "m1", &["m1.merged"]);
    assert_eq!(use_at(&state, 0), "free");
    assert_eq!(
        use_at(&state, SEGMENT),
        "held",
        "the worker may still be writing it"
    );
    done::<proto::Noted>(report(
        &mut state,
        Reported::GivenBack(proto::reported::GivenBack {
            runs: Vec::new(),
            layer: Some(memory_layer("m1.top")),
            segments: vec![proto::SegmentAt {
                on: String::from("pool-a"),
                at: SEGMENT,
            }],
            node: String::from("w1"),
        }),
    ));
    assert_eq!(use_at(&state, SEGMENT), "free");
}

#[test]
fn a_layer_made_whole_before_any_region_or_point_names_it_is_given_back_at_once() {
    let mut state = cluster();
    running_with_layers(&mut state, "m1", "d1", "10.1.0.2", &[("m1.a", 0)]);
    grant(&mut state, SEGMENT, "m1.merged");
    whole(&mut state, "m1.merged");
    assert_eq!(
        use_at(&state, SEGMENT),
        "free",
        "a merge must name its layer in a region before the layer is made whole"
    );
}
