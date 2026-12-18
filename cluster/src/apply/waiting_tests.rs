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
fn a_worker_says_why_a_machine_is_not_where_it_is_wanted_until_it_is() {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    let why = |why: Option<&str>| {
        Reported::Waiting(proto::reported::Waiting {
            machine: String::from("m1"),
            why: why.map(String::from),
        })
    };
    let told: proto::Placed = done(report(&mut state, why(Some("its disk cannot be opened"))));
    assert_eq!(told.waiting.as_deref(), Some("its disk cannot be opened"));
    done::<proto::Placed>(report(&mut state, why(Some("the vmm did not start"))));
    assert_eq!(
        held::machine(&state, 0).waiting.as_deref(),
        Some("the vmm did not start")
    );
    transition(&mut state, "m1", Phase::Running);
    assert_eq!(
        held::machine(&state, 0).waiting,
        None,
        "it is where it was wanted"
    );

    let kept: proto::Placed = done(report(&mut state, why(Some("the disk is in use inside"))));
    assert_eq!(
        kept.waiting.as_deref(),
        Some("the disk is in use inside"),
        "a running machine can wait for a change it was given"
    );
    transition(&mut state, "m1", Phase::Running);
    assert_eq!(
        held::machine(&state, 0).waiting.as_deref(),
        Some("the disk is in use inside")
    );
    let over: proto::Placed = done(report(&mut state, why(None)));
    assert_eq!(
        over.waiting, None,
        "a report without a reason ends the last one"
    );
}
