use super::*;
use crate::wire::Distinguisher;

fn own() -> EndpointAddress {
    EndpointAddress::new(Ipv4Addr::new(10, 255, 0, 12)).expect("an endpoint")
}

fn link(name: &str) -> Link {
    Link::new(name)
}

fn endpoint(block: &str, next_hop: &str, path_length: usize) -> Change {
    Change::Endpoint {
        block: block.parse().expect("a block"),
        way: Some(Way {
            next_hop: next_hop.parse().expect("an address"),
            path_length,
        }),
    }
}

fn prefix(block: &str, endpoint: [u8; 4], targets: &[&str]) -> Change {
    let block: Ipv4Net = block.parse().expect("a block");
    Change::Evpn {
        key: EvpnKey::Prefix {
            distinguisher: Distinguisher::Ipv4 {
                address: Ipv4Addr::from(endpoint),
                number: 1,
            },
            tag: 0,
            block,
        },
        reach: Some(Reach {
            block,
            vni: Vni::new(1001).expect("a VNI"),
            endpoint: Ipv4Addr::from(endpoint),
            router: RouterAddress::new([2, 0, 0, 0, 0, endpoint[3]]),
            targets: targets
                .iter()
                .map(|target| target.parse().expect("a target"))
                .collect(),
        }),
    }
}

fn network() -> Network {
    Network {
        vni: Vni::new(1001).expect("a VNI"),
        import: BTreeSet::from(["65100:1001".parse().expect("a target")]),
        range: "10.50.8.0/24".parse().expect("a block"),
    }
}

fn two_links() -> Rib {
    let mut rib = Rib::new(own(), [(link("up1"), 4, true), (link("up2"), 5, true)]);
    rib.session(&link("up1"), 4, up());
    rib.session(&link("up2"), 5, up());
    rib
}

const fn up() -> LinkSession {
    LinkSession::Up
}

#[test]
fn an_endpoint_is_reached_by_every_link_that_names_it_among_its_best() {
    let mut rib = two_links();
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![endpoint("10.255.0.1/32", "fe80::1", 2)]),
    );
    rib.heard(
        &link("up2"),
        5,
        Heard::Changes(vec![endpoint("10.255.0.1/32", "fe80::2", 2)]),
    );
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![endpoint("10.255.0.11/32", "fe80::1", 2)]),
    );
    rib.heard(
        &link("up2"),
        5,
        Heard::Changes(vec![endpoint("10.255.0.11/32", "fe80::2", 4)]),
    );
    let wanted = rib.wanted(&[]);
    let hops = |block: &str| wanted.endpoints[&block.parse::<Ipv4Net>().expect("a block")].clone();
    assert_eq!(hops("10.255.0.1/32").len(), 2, "both links, equally good");
    assert_eq!(
        hops("10.255.0.11/32"),
        Hops::from([(4, "fe80::1".parse().expect("an address"))]),
        "the shorter way only"
    );
}

#[test]
fn a_link_without_carrier_or_whose_check_failed_carries_nothing() {
    let mut rib = two_links();
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![endpoint("10.255.0.1/32", "fe80::1", 2)]),
    );
    rib.heard(
        &link("up2"),
        5,
        Heard::Changes(vec![endpoint("10.255.0.1/32", "fe80::2", 2)]),
    );
    rib.carrier(&link("up1"), 4, false);
    assert_eq!(
        rib.wanted(&[]).endpoints.values().next().map(BTreeSet::len),
        Some(1)
    );
    rib.checked(&link("up2"), 5, false);
    assert!(rib.wanted(&[]).endpoints.is_empty(), "no link carries");
    rib.carrier(&link("up1"), 4, true);
    assert_eq!(
        rib.wanted(&[]).endpoints.values().next().map(BTreeSet::len),
        Some(1),
        "back with its carrier"
    );
}

#[test]
fn a_session_that_ends_takes_what_it_told_with_it() {
    let mut rib = two_links();
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![endpoint("10.255.0.1/32", "fe80::1", 2)]),
    );
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![prefix(
            "10.60.1.0/24",
            [10, 255, 0, 1],
            &["65100:1001"],
        )]),
    );
    rib.session(&link("up1"), 4, LinkSession::Down);
    assert_eq!(
        rib.wanted(&[network()]),
        Wanted::default(),
        "with no session up, nothing is learned"
    );
}

#[test]
fn a_network_learns_what_it_imports_from_others_and_never_its_own() {
    let mut rib = two_links();
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![
            prefix("10.60.1.0/24", [10, 255, 0, 1], &["65100:1001"]),
            prefix("10.60.1.0/24", [10, 255, 0, 2], &["65100:1001"]),
            prefix("10.70.1.0/24", [10, 255, 0, 1], &["65100:1003"]),
            prefix("10.50.8.0/24", [10, 255, 0, 11], &["65100:1001"]),
            prefix("10.50.8.20/32", [10, 255, 0, 11], &["65100:1001"]),
            prefix("10.61.0.0/24", [10, 255, 0, 12], &["65100:1001"]),
        ]),
    );
    let learned = rib.wanted(&[network()]).learned;
    let vni = Vni::new(1001).expect("a VNI");
    assert_eq!(
        learned.keys().copied().collect::<Vec<_>>(),
        [(vni, "10.60.1.0/24".parse().expect("a block"))]
    );
    assert_eq!(
        learned.values().next().map(BTreeSet::len),
        Some(2),
        "two endpoints reach it"
    );
}

#[test]
fn every_switch_has_said_all_only_with_both_families_on_every_link() {
    let mut rib = two_links();
    let links = [link("up1"), link("up2")];
    rib.session(&links[0], 4, up());
    rib.session(&links[1], 5, up());
    rib.heard(&links[0], 4, Heard::EndOfRib(Family::Ipv4));
    rib.heard(&links[0], 4, Heard::EndOfRib(Family::Evpn));
    rib.heard(&links[1], 5, Heard::EndOfRib(Family::Ipv4));
    assert!(!rib.all_said());
    rib.heard(&links[1], 5, Heard::EndOfRib(Family::Evpn));
    assert!(rib.all_said());
    rib.session(&links[1], 5, LinkSession::Down);
    assert!(!rib.all_said(), "a session that ends has said nothing yet");
}

#[test]
fn only_another_endpoints_own_address_is_a_way_to_an_endpoint() {
    let mut rib = two_links();
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![
            endpoint("10.255.0.1/32", "fe80::1", 2),
            endpoint("192.168.10.0/24", "fe80::1", 2),
            endpoint("10.255.0.0/24", "fe80::1", 2),
            endpoint("10.255.0.12/32", "fe80::1", 2),
        ]),
    );
    assert_eq!(
        rib.wanted(&[])
            .endpoints
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        ["10.255.0.1/32".parse::<Ipv4Net>().expect("a block")],
        "a block, a summary holding us and our own address are passed over"
    );
}

#[test]
fn a_route_given_under_another_vni_is_not_learned() {
    let mut rib = two_links();
    let Change::Evpn {
        key,
        reach: Some(mut reach),
    } = prefix("10.60.1.0/24", [10, 255, 0, 1], &["65100:1001"])
    else {
        panic!("a prefix route")
    };
    reach.vni = Vni::new(1003).expect("a VNI");
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![Change::Evpn {
            key,
            reach: Some(reach),
        }]),
    );
    assert!(rib.wanted(&[network()]).learned.is_empty());
}

#[test]
fn before_any_session_no_switch_has_said_all_and_one_without_restart_support_is_waited_for_too() {
    let mut rib = Rib::new(own(), [(link("up1"), 4, true), (link("up2"), 5, true)]);
    assert!(!rib.all_said(), "configured links that have said nothing");
    assert!(!Rib::new(own(), []).all_said());
    rib.session(&link("up1"), 4, up());
    rib.session(&link("up2"), 5, up());
    rib.heard(&link("up1"), 4, Heard::EndOfRib(Family::Ipv4));
    rib.heard(&link("up1"), 4, Heard::EndOfRib(Family::Evpn));
    assert!(
        !rib.all_said(),
        "up2's switch, with or without restart support, has said nothing"
    );
    rib.heard(&link("up2"), 5, Heard::EndOfRib(Family::Ipv4));
    rib.heard(&link("up2"), 5, Heard::EndOfRib(Family::Evpn));
    assert!(rib.all_said());
}

#[test]
fn a_link_without_carrier_at_the_start_carries_nothing_until_it_has_it() {
    let mut rib = Rib::new(own(), [(link("up1"), 4, false)]);
    rib.session(&link("up1"), 4, up());
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![endpoint("10.255.0.1/32", "fe80::1", 2)]),
    );
    assert!(rib.wanted(&[]).endpoints.is_empty());
    rib.carrier(&link("up1"), 4, true);
    assert_eq!(rib.wanted(&[]).endpoints.len(), 1);
}

#[test]
fn blocks_that_are_no_endpoints_own_address_are_counted_for_the_link() {
    let mut rib = two_links();
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![
            endpoint("10.255.0.0/24", "fe80::1", 2),
            endpoint("192.168.10.0/24", "fe80::1", 2),
            endpoint("10.255.0.12/32", "fe80::1", 2),
        ]),
    );
    rib.heard(&link("up1"), 4, Heard::EndOfRib(Family::Ipv4));
    assert_eq!(
        rib.passed_over(&link("up1")),
        2,
        "our own address is not counted"
    );
    assert!(
        rib.wanted(&[]).endpoints.is_empty(),
        "no way to any endpoint"
    );
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![Change::Endpoint {
            block: "192.168.10.0/24".parse().expect("a block"),
            way: None,
        }]),
    );
    assert_eq!(rib.passed_over(&link("up1")), 1);
    rib.session(&link("up1"), 4, LinkSession::Down);
    assert_eq!(rib.passed_over(&link("up1")), 0);
}

#[test]
fn a_link_the_rib_was_not_given_carries_nothing() {
    let mut rib = Rib::new(own(), []);
    rib.session(&link("up9"), 9, up());
    rib.heard(
        &link("up9"),
        9,
        Heard::Changes(vec![endpoint("10.255.0.1/32", "fe80::1", 2)]),
    );
    assert!(rib.wanted(&[]).endpoints.is_empty());
    assert!(rib.carrying().is_empty());
}

#[test]
fn the_same_block_told_twice_is_counted_once() {
    let mut rib = two_links();
    for _ in 0..2 {
        rib.heard(
            &link("up1"),
            4,
            Heard::Changes(vec![endpoint("10.255.0.0/24", "fe80::1", 2)]),
        );
    }
    assert_eq!(rib.passed_over(&link("up1")), 1);
}

#[test]
fn a_route_under_a_distinguisher_of_our_endpoint_is_ours_and_not_learned() {
    let mut rib = Rib::new(own(), [(link("up1"), 4, true)]);
    rib.session(&link("up1"), 4, LinkSession::Up);
    let Change::Evpn { key, reach } = prefix("10.60.8.0/24", [10, 255, 0, 21], &["65100:1001"])
    else {
        panic!("a prefix route")
    };
    let EvpnKey::Prefix { tag, block, .. } = key else {
        panic!("a prefix key")
    };
    let ours = EvpnKey::Prefix {
        distinguisher: Distinguisher::Ipv4 {
            address: own().get(),
            number: 7,
        },
        tag,
        block,
    };
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![Change::Evpn { key: ours, reach }]),
    );
    assert!(
        rib.wanted(&[network()]).learned.is_empty(),
        "by another next hop, but marked as ours"
    );
}

#[test]
fn a_target_of_the_four_octet_type_meets_the_same_numbers_written() {
    let mut rib = Rib::new(own(), [(link("up1"), 4, true)]);
    rib.session(&link("up1"), 4, LinkSession::Up);
    let Change::Evpn { key, reach } = prefix("10.60.8.0/24", [10, 255, 0, 21], &[]) else {
        panic!("a prefix route")
    };
    let reach = reach.map(|mut reach| {
        reach.targets = BTreeSet::from([RouteTarget::FourOctetAs {
            asn: 65100,
            number: 1001,
        }]);
        reach
    });
    rib.heard(
        &link("up1"),
        4,
        Heard::Changes(vec![Change::Evpn { key, reach }]),
    );
    assert_eq!(
        rib.wanted(&[network()]).learned.len(),
        1,
        "imported by the written 65100:1001"
    );
}
