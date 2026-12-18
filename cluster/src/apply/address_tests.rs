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

fn create(id: &str, disk: &str, network: &str) -> proto::Change {
    change(Change::CreateMachine(proto::CreateMachine {
        id: String::from(id),
        made: None,
        start: Some(model::Start {
            from: Some(model::start::From::Efi(model::FromEfi {
                disk: String::from(disk),
                size: Some(model::Size {
                    cpus: 1,
                    memory: 1 << 30,
                    most: None,
                }),
            })),
        }),
        described: None,
        devices: vec![proto::NewDevice {
            kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                name: String::from("eth0"),
                network: String::from(network),
                address: String::new(),
                egress: None,
                names: Vec::new(),
                pick_from: String::from("10.64.0.0/10"),
                kept: Vec::new(),
            })),
        }],
        on: String::from("w1"),
    }))
}

#[test]
fn creates_proposed_together_get_addresses_of_their_own() {
    let mut state = cluster();
    done::<model::Network>(apply(
        &mut state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: String::from("n2"),
            made: None,
            described: None,
            range: None,
        })),
    ));
    let creates: Vec<proto::Change> = (0..30)
        .map(|n| {
            disk(&mut state, &format!("d{n}"));
            create(
                &format!("m{n}"),
                &format!("d{n}"),
                if n % 2 == 0 { "n1" } else { "n2" },
            )
        })
        .collect();
    let mut seen = std::collections::HashSet::new();
    for create in creates {
        let placed: proto::Placed = done(apply(&mut state, create));
        let address = placed
            .shape
            .iter()
            .flat_map(|shape| &shape.devices)
            .find_map(|device| match &device.kind {
                Some(model::device::Kind::Net(net)) => net.address.clone(),
                _ => None,
            })
            .unwrap();
        assert!(address.starts_with("10.64."), "{address}");
        assert!(seen.insert(address.clone()), "{address} was given twice");
    }
    assert_eq!(seen.len(), 30);
    assert!(!seen.contains("10.64.0.1"), "the gateway is never given");
}

fn with_kept(create: proto::Change, address: &str, kept: &str) -> proto::Change {
    let mut create = create;
    if let Some(Change::CreateMachine(machine)) = &mut create.change
        && let Some(proto::new_device::Kind::Net(net)) = &mut machine.devices[0].kind
    {
        net.address = String::from(address);
        net.kept = vec![String::from(kept)];
    }
    create
}

#[test]
fn no_net_is_given_a_host_service_s_address() {
    let mut state = cluster();
    disk(&mut state, "d1");
    disk(&mut state, "d2");
    let placed: proto::Placed = done(apply(
        &mut state,
        with_kept(create("m1", "d1", "n1"), "", "10.64.0.2"),
    ));
    let address = nets(placed.shape.as_ref())
        .find_map(|net| net.address.clone())
        .unwrap();
    assert_eq!(address, "10.64.0.3");
    match apply(
        &mut state,
        with_kept(create("m2", "d2", "n1"), "10.64.0.2", "10.64.0.2"),
    ) {
        Outcome::Refused(refusal) => {
            assert_eq!(refusal.detail_type, "virtax.machine.AddressTaken");
        }
        Outcome::Done(answer) => panic!("a net took a host service's address: {answer:?}"),
    }
}
