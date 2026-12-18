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

fn copy(state: &mut State, id: &str, of: &str) -> model::Disk {
    done(apply(
        state,
        change(Change::CopyDisk(proto::CopyDisk {
            id: String::from(id),
            made: None,
            disk: String::from(of),
            described: None,
            live: format!("{id}-live"),
            source_live: format!("{of}-live-after-{id}"),
        })),
    ))
}

fn granted(state: &mut State, at: u64, layer: &str) {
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
                name: Some(proto::stored_layer_name::Name::Disk(String::from(layer))),
            }),
            by: String::from("w1"),
            also: Vec::new(),
        }),
    ));
}

#[test]
fn a_copy_of_a_disk_a_running_machine_writes_is_ready_once_its_frozen_layer_is_whole() {
    let mut state = cluster();
    disk(&mut state, "d1");
    let idle = copy(&mut state, "d2", "d1");
    assert!(
        idle.ready,
        "a copy of a disk no worker has open is ready at once"
    );

    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    granted(&mut state, 1, "d1-live-after-d2");
    let busy = copy(&mut state, "d3", "d1");
    assert!(
        !busy.ready,
        "the source's last writes are not in the pool yet"
    );
    let frozen = String::from("d1-live-after-d2");
    done::<proto::Noted>(report(
        &mut state,
        Reported::Whole(proto::StoredLayerName {
            name: Some(proto::stored_layer_name::Name::Disk(frozen)),
        }),
    ));
    let ready = disk_at(&state, "d3").unwrap();
    assert!(
        ready.ready,
        "the copy is ready once its frozen layer is whole"
    );
}
