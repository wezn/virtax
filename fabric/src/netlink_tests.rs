use super::*;

fn neighbour(
    index: u32,
    address: &str,
    flags: NeighbourFlags,
    state: NeighbourState,
) -> NeighbourMessage {
    let mut message = NeighbourMessage::default();
    message.header.ifindex = index;
    message.header.flags = flags;
    message.header.state = state;
    message
        .attributes
        .push(NeighbourAttribute::Destination(NeighbourAddress::Inet6(
            address.parse().expect("an address"),
        )));
    message
}

#[test]
fn only_routers_on_the_link_are_taken() {
    let on_link = neighbour(
        7,
        "fe80::1",
        NeighbourFlags::Router,
        NeighbourState::Reachable,
    );
    let other_link = neighbour(
        8,
        "fe80::2",
        NeighbourFlags::Router,
        NeighbourState::Reachable,
    );
    let not_a_router = neighbour(
        7,
        "fe80::3",
        NeighbourFlags::empty(),
        NeighbourState::Reachable,
    );
    assert_eq!(
        router(&on_link, 7),
        Some(Router {
            address: "fe80::1".parse().expect("an address"),
            reachable: true
        })
    );
    assert_eq!(router(&other_link, 7), None);
    assert_eq!(router(&not_a_router, 7), None);
}

#[test]
fn the_switch_is_a_reachable_router_other_than_ourselves() {
    let own: Ipv6Addr = "fe80::141e:ffff:fe20:4f48".parse().expect("an address");
    let routers = [
        Router {
            address: own,
            reachable: false,
        },
        Router {
            address: "fe80::aa".parse().expect("an address"),
            reachable: false,
        },
        Router {
            address: "fe80::7890:f8ff:fe53:a990".parse().expect("an address"),
            reachable: true,
        },
        Router {
            address: "2001:db8::1".parse().expect("an address"),
            reachable: true,
        },
    ];
    assert_eq!(
        switch_among(&routers, own),
        Some("fe80::7890:f8ff:fe53:a990".parse().expect("an address"))
    );
    assert_eq!(
        switch_among(&routers[..2], own),
        Some("fe80::aa".parse().expect("an address"))
    );
    assert_eq!(
        switch_among(&routers[..1], own),
        None,
        "never our own address"
    );
}

#[test]
fn a_link_carries_only_while_it_is_up_with_its_carrier() {
    let mut link = LinkMessage::default();
    link.header.index = 4;
    link.header.flags = LinkFlags::Up | LinkFlags::LowerUp;
    assert_eq!(
        carrier_of(&link),
        Carrier {
            index: 4,
            name: None,
            up: true
        }
    );
    link.header.flags = LinkFlags::Up;
    assert_eq!(
        carrier_of(&link),
        Carrier {
            index: 4,
            name: None,
            up: false
        }
    );
}

#[test]
fn a_router_that_failed_or_was_never_found_is_not_taken() {
    for state in [NeighbourState::Failed, NeighbourState::Incomplete] {
        let gone = neighbour(7, "fe80::1", NeighbourFlags::Router, state);
        assert_eq!(router(&gone, 7), None, "{state:?}");
    }
    let stale = neighbour(7, "fe80::1", NeighbourFlags::Router, NeighbourState::Stale);
    assert!(router(&stale, 7).is_some());
}
