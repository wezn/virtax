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

fn hibernating(state: &mut State, machines: &[(&str, &str)]) {
    for (machine, address) in machines {
        done::<model::Disk>(apply(
            state,
            change(Change::CreateDisk(proto::CreateDisk {
                id: format!("{machine}-disk"),
                made: None,
                size: 1 << 30,
                described: None,
                live: format!("{machine}-live"),
                base: format!("{machine}-base"),
            })),
        ));
        done::<model::Disk>(report(
            state,
            Reported::Ready(proto::ReadyDisk {
                disk: format!("{machine}-disk"),
                size: 0,
                says: None,
            }),
        ));
        done::<proto::Placed>(apply(
            state,
            efi_machine(machine, &format!("{machine}-disk"), address),
        ));
        transition(state, machine, Phase::Running);
        done::<proto::Wanted>(apply(
            state,
            change(Change::HibernateMachine(proto::HibernateMachine {
                machine: String::from(*machine),
            })),
        ));
    }
}

fn taken_of(state: &mut State, point: &str, machine: &str) {
    done::<proto::Noted>(report(
        state,
        Reported::Taken(proto::TakenHere {
            point: String::from(point),
            of: Some(proto::Taken::default()),
            machine: String::from(machine),
        }),
    ));
}

#[test]
fn a_hibernation_is_tied_to_the_machine_it_was_taken_of_in_every_order() {
    let machines = [("m1", "10.1.0.2"), ("m2", "10.1.0.3"), ("m3", "10.1.0.4")];
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for order in orders {
        for told in [true, false] {
            let mut state = cluster();
            hibernating(&mut state, &machines);
            for at in order {
                let machine = machines[at].0;
                let point = format!("{machine}.hibernate.{at}");
                taken_of(&mut state, &point, if told { machine } else { "" });
            }
            for (machine, _) in machines {
                let found = machine_at(&state, machine).unwrap();
                let from = found.from.clone().unwrap_or_default();
                assert!(
                    from.starts_with(&format!("{machine}.")),
                    "{machine} carries on from {from} (order {order:?}, told {told})"
                );
            }
        }
    }
    let mut state = cluster();
    hibernating(&mut state, &machines[..1]);
    taken_of(&mut state, "pnt_somewhere", "m9");
    assert_eq!(
        held::machine(&state, 0).from,
        None,
        "a hibernation of another machine is not this one's"
    );
    taken_of(&mut state, "pnt_somewhere-else", "m1");
    assert_eq!(
        held::machine(&state, 0).from.as_deref(),
        Some("pnt_somewhere-else")
    );
}
