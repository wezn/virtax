use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

const BLOCK: &str = "10.1.0.0/16";

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn network(state: &mut State, id: &str, range: Option<&str>) -> Outcome {
    apply(
        state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: String::from(id),
            made: None,
            described: None,
            range: range.map(String::from),
        })),
    )
}

/// A machine with one net on `network`, at `address` or at one picked.
fn machine(state: &mut State, id: &str, network: &str, address: &str) -> Outcome {
    let disk = format!("{id}-disk");
    let made = apply(
        state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        })),
    );
    assert!(matches!(made, Outcome::Done(_)), "{made:?}");
    let ready = apply(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: disk.clone(),
                size: 0,
                says: None,
            })),
            ..Default::default()
        })),
    );
    assert!(matches!(ready, Outcome::Done(_)), "{ready:?}");
    apply(
        state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from(id),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk,
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 28,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from(network),
                    address: String::from(address),
                    pick_from: String::from(BLOCK),
                    ..Default::default()
                })),
            }],
            on: String::new(),
        })),
    )
}

fn address_of(outcome: &Outcome) -> String {
    let Outcome::Done(answer) = outcome else {
        panic!("refused: {outcome:?}");
    };
    let placed: proto::Placed = answer.decode().unwrap();
    nets(placed.shape.as_ref())
        .find_map(|net| net.address.clone())
        .unwrap()
}

fn refused(outcome: &Outcome) -> String {
    match outcome {
        Outcome::Refused(refusal) => refusal.detail_type.clone(),
        Outcome::Done(_) => panic!("done: {outcome:?}"),
    }
}

fn cluster() -> State {
    let mut state = State::default();
    for done in [
        apply(
            &mut state,
            change(Change::Join(proto::JoinNode {
                name: String::from("w1"),
                at: String::from("10.0.0.1"),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
            })),
        ),
        network(&mut state, "n-open", None),
        network(&mut state, "n-range", Some("10.1.0.4/30")),
    ] {
        assert!(matches!(done, Outcome::Done(_)), "{done:?}");
    }
    state
}

#[test]
fn a_network_with_a_range_gives_its_nets_only_addresses_of_it_and_nobody_else_does() {
    let mut state = cluster();
    let picked: Vec<String> = (0..4)
        .map(|at| {
            address_of(&machine(
                &mut state,
                &format!("m-range-{at}"),
                "n-range",
                "",
            ))
        })
        .collect();
    assert_eq!(picked, ["10.1.0.4", "10.1.0.5", "10.1.0.6", "10.1.0.7"]);
    assert_eq!(
        refused(&machine(&mut state, "m-range-full", "n-range", "")),
        "virtax.cluster.NoAddressFree",
        "a full range is refused as when no address is free"
    );
    assert_eq!(
        address_of(&machine(&mut state, "m-open", "n-open", "")),
        "10.1.0.2",
        "a net elsewhere is picked an address outside every range"
    );
    assert_eq!(
        address_of(&machine(&mut state, "m-open-2", "n-open", "")),
        "10.1.0.3"
    );
    assert_eq!(
        address_of(&machine(&mut state, "m-open-3", "n-open", "")),
        "10.1.0.8",
        "the range's addresses are skipped"
    );
}

#[test]
fn an_address_asked_for_belongs_to_the_network_s_range_and_to_no_other_range() {
    let mut state = cluster();
    assert_eq!(
        refused(&machine(&mut state, "m-out", "n-range", "10.1.9.9")),
        "virtax.machine.NotOfTheNetwork"
    );
    assert_eq!(
        address_of(&machine(&mut state, "m-in", "n-range", "10.1.0.6")),
        "10.1.0.6"
    );
    assert_eq!(
        refused(&machine(&mut state, "m-elsewhere", "n-open", "10.1.0.5")),
        "virtax.machine.AddressTaken",
        "a net on another network is never given an address of a range"
    );
    assert_eq!(
        address_of(&machine(&mut state, "m-open", "n-open", "10.1.9.9")),
        "10.1.9.9"
    );
}

#[test]
fn a_range_shares_nothing_with_another_and_holds_no_address_a_net_has() {
    let mut state = cluster();
    assert_eq!(
        address_of(&machine(&mut state, "m-open", "n-open", "10.1.7.9")),
        "10.1.7.9"
    );
    let before = state.clone();
    assert_eq!(
        refused(&network(&mut state, "n-overlap", Some("10.1.0.0/29"))),
        "virtax.machine.RangeTaken"
    );
    assert_eq!(
        refused(&network(&mut state, "n-holding", Some("10.1.7.0/24"))),
        "virtax.machine.RangeTaken"
    );
    assert!(state == before, "a refused network changes nothing");
    assert!(matches!(
        network(&mut state, "n-beside", Some("10.1.0.8/30")),
        Outcome::Done(_)
    ));
    let made = state
        .table::<Networks>()
        .get(&String::from("n-beside"))
        .unwrap();
    assert_eq!(made.range.as_deref(), Some("10.1.0.8/30"));
}
