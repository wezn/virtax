use std::num::NonZeroU32;

use super::*;
use crate::codec::encoded;
use crate::codec::{Decoded, HostRoute, UpdateFault, decode};

fn own() -> Own {
    Own {
        as_number: AsNumber::new(NonZeroU32::new(65012).expect("not zero")),
        endpoint: EndpointAddress::new(Ipv4Addr::new(10, 255, 0, 12)).expect("an endpoint"),
        router: RouterAddress::new([0x76, 0x4d, 0xea, 0x24, 0x4d, 0x10]),
    }
}

fn bytes(message: Message) -> Vec<u8> {
    encoded(&message)
}

fn read(wire: &[u8]) -> Message {
    match decode(wire) {
        Ok(Decoded::Message(message)) => message,
        other => panic!("not read whole: {other:?}"),
    }
}

fn hex(text: &str) -> Vec<u8> {
    let text: String = text.split_whitespace().collect();
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
        .collect()
}

fn prefix(block: &str, vni: u32, mark: u16, targets: &[&str]) -> Prefix {
    Prefix {
        mark: Mark::new(mark),
        vni: Vni::new(vni).expect("a VNI"),
        block: block.parse().expect("a block"),
        targets: Targets::new(
            targets
                .iter()
                .map(|target| target.parse().expect("a target"))
                .collect(),
        )
        .expect("not too many"),
    }
}

#[test]
fn a_route_target_is_read_in_both_forms() {
    assert_eq!(
        "65000:10042".parse(),
        Ok(RouteTarget::TwoOctetAs {
            asn: 65000,
            number: 10042
        })
    );
    assert_eq!(
        "4200001021:7".parse(),
        Ok(RouteTarget::FourOctetAs {
            asn: 4_200_001_021,
            number: 7
        })
    );
    for wrong in ["65000", "4200001021:70000", "a:1", "1:2:3", ""] {
        assert!(wrong.parse::<RouteTarget>().is_err(), "{wrong}");
    }
}

#[test]
fn a_vni_is_never_zero_and_never_wider_than_24_bits() {
    assert!(Vni::new(0).is_err());
    assert!(Vni::new(0x0100_0000).is_err());
    assert_eq!(Vni::new(0x00FF_FFFF).map(Vni::get), Ok(0x00FF_FFFF));
}

fn update_of(message: Message) -> Update {
    match read(&bytes(message)) {
        Message::Update(update) => update,
        other => panic!("not an update: {other:?}"),
    }
}

fn leaf_route(route: EvpnRoute, path: Vec<u32>, targets: &[&str]) -> Message {
    let mut communities: Vec<Community> = targets
        .iter()
        .map(|target| Community::Target(target.parse().expect("a target")))
        .collect();
    communities.push(Community::RouterMac([0xa6, 0x51, 0x0a, 0xb2, 0x33, 0xe2]));
    Message::Update(Update {
        origin: Some(Origin::Igp),
        path: Some(vec![Segment {
            kind: SegmentKind::Sequence,
            numbers: path,
        }]),
        reach: Some(MpReach::Evpn {
            next_hop: IpAddr::V4(Ipv4Addr::new(10, 255, 0, 1)),
            routes: vec![route],
        }),
        communities,
        ..Update::default()
    })
}

fn host_route(label2: Option<u32>) -> EvpnRoute {
    EvpnRoute::Host(HostRoute {
        distinguisher: Distinguisher::Ipv4 {
            address: Ipv4Addr::new(10, 255, 0, 1),
            number: 3,
        },
        segment: [0; 10],
        tag: 0,
        mac: [0x02, 0xb5, 0x3a, 0xe7, 0xd1, 0xc7],
        address: Some(IpAddr::V4(Ipv4Addr::new(10, 60, 1, 10))),
        label: Vni::new(2001).expect("a VNI").label(),
        second: label2.map(|vni| Vni::new(vni).expect("a VNI").label()),
    })
}

#[test]
fn a_host_route_is_taken_by_its_second_number() {
    let heard = hear(
        &update_of(leaf_route(
            host_route(Some(1001)),
            vec![65201, 65100],
            &["65100:2001", "65100:1001"],
        )),
        leaf_number(),
    );
    let Heard::Changes(changes) = heard else {
        panic!("changes: {heard:?}")
    };
    let [
        Change::Evpn {
            reach: Some(reach), ..
        },
    ] = changes.as_slice()
    else {
        panic!("one route: {changes:?}")
    };
    assert_eq!(
        reach.block,
        "10.60.1.10/32".parse::<Ipv4Net>().expect("a block")
    );
    assert_eq!(reach.vni.get(), 1001);
    assert_eq!(reach.endpoint, Ipv4Addr::new(10, 255, 0, 1));
    assert_eq!(reach.router.to_string(), "a6:51:0a:b2:33:e2");
    assert!(
        reach
            .targets
            .contains(&"65100:1001".parse().expect("a target"))
    );
}

#[test]
fn a_host_route_with_one_number_is_passed_over() {
    let heard = hear(
        &update_of(leaf_route(host_route(None), vec![65100], &["65100:2001"])),
        leaf_number(),
    );
    assert_eq!(
        heard,
        Heard::Changes(vec![Change::Evpn {
            key: EvpnKey::Host {
                distinguisher: Distinguisher::Ipv4 {
                    address: Ipv4Addr::new(10, 255, 0, 1),
                    number: 3
                },
                tag: 0,
                router: RouterAddress([0x02, 0xb5, 0x3a, 0xe7, 0xd1, 0xc7]),
                address: Ipv4Addr::new(10, 60, 1, 10),
            },
            reach: None,
        }])
    );
}

#[test]
fn a_route_whose_path_holds_our_own_number_is_taken() {
    let route = prefix_route(Ipv4Addr::UNSPECIFIED, [0; 10]);
    let heard = hear(
        &update_of(leaf_route(
            route,
            vec![65201, 65012, 65100],
            &["65100:1001"],
        )),
        leaf_number(),
    );
    let Heard::Changes(changes) = heard else {
        panic!("changes: {heard:?}")
    };
    assert!(
        matches!(changes.as_slice(), [Change::Evpn { reach: Some(_), .. }]),
        "another host of the same number: {changes:?}"
    );
}

#[test]
fn an_endpoint_is_learned_with_its_link_local_next_hop() {
    let next_hop: Ipv6Addr = "fe80::44fb:faff:fe21:d50c".parse().expect("an address");
    let leaf = Own {
        as_number: AsNumber::new(NonZeroU32::new(65100).expect("not zero")),
        endpoint: EndpointAddress::new(Ipv4Addr::new(10, 255, 0, 1)).expect("an endpoint"),
        router: own().router,
    };
    let heard = hear(
        &update_of(announce_endpoint(leaf, next_hop)),
        leaf.as_number,
    );
    assert_eq!(
        heard,
        Heard::Changes(vec![Change::Endpoint {
            block: "10.255.0.1/32".parse().expect("a block"),
            way: Some(Way {
                next_hop,
                path_length: 1
            }),
        }])
    );
}

#[test]
fn end_of_rib_is_told_apart_for_each_family() {
    assert_eq!(
        hear(&update_of(end_of_rib(Family::Ipv4)), leaf_number()),
        Heard::EndOfRib(Family::Ipv4)
    );
    assert_eq!(
        hear(&update_of(end_of_rib(Family::Evpn)), leaf_number()),
        Heard::EndOfRib(Family::Evpn)
    );
}

#[test]
fn a_withdrawn_prefix_route_is_heard_as_gone() {
    let withdrawn = withdraw(
        own().endpoint,
        &[prefix("10.50.8.20/32", 1001, 1, &["65100:1001"])],
    );
    let [message] = <[Message; 1]>::try_from(withdrawn).expect("one update");
    let heard = hear(&update_of(message), leaf_number());
    assert_eq!(
        heard,
        Heard::Changes(vec![Change::Evpn {
            key: EvpnKey::Prefix {
                distinguisher: Distinguisher::Ipv4 {
                    address: Ipv4Addr::new(10, 255, 0, 12),
                    number: 1
                },
                tag: 0,
                block: "10.50.8.20/32".parse().expect("a block"),
            },
            reach: None,
        }])
    );
}

fn captured() -> Vec<Vec<u8>> {
    include_str!("captured/switch-updates.hex")
        .lines()
        .filter(|line| !line.starts_with('#'))
        .map(hex)
        .collect()
}

fn heard_from(wire: &[u8]) -> Heard {
    match decode(wire) {
        Ok(Decoded::Message(Message::Update(update))) => hear(&update, leaf_number()),
        Ok(Decoded::Withdrawn { update, .. }) => Heard::Changes(withdrawn(&update)),
        other => panic!("not an update: {other:?}"),
    }
}

fn changes_from(wire: &[u8]) -> Vec<Change> {
    match heard_from(wire) {
        Heard::Changes(changes) => changes,
        other => panic!("changes: {other:?}"),
    }
}

struct Laid {
    flags: u8,
    kind: u8,
    value: Vec<u8>,
}

fn attributes_in(wire: &[u8]) -> Vec<Laid> {
    let withdrawn = usize::from(u16::from_be_bytes([wire[19], wire[20]]));
    let at = 21 + withdrawn;
    let length = usize::from(u16::from_be_bytes([wire[at], wire[at + 1]]));
    let attributes = &wire[at + 2..at + 2 + length];
    let mut laid = Vec::new();
    let mut at = 0;
    while at < attributes.len() {
        let (flags, kind) = (attributes[at], attributes[at + 1]);
        let (length, start) = if flags & 0x10 == 0 {
            (usize::from(attributes[at + 2]), at + 3)
        } else {
            (
                usize::from(u16::from_be_bytes([attributes[at + 2], attributes[at + 3]])),
                at + 4,
            )
        };
        laid.push(Laid {
            flags,
            kind,
            value: attributes[start..start + length].to_vec(),
        });
        at = start + length;
    }
    assert_eq!(
        at,
        attributes.len(),
        "the attributes fill their length exactly"
    );
    laid
}

fn value_of(wire: &[u8], kind: u8) -> Vec<u8> {
    attributes_in(wire)
        .into_iter()
        .find(|laid| laid.kind == kind)
        .map(|laid| laid.value)
        .expect("the attribute")
}

const MP_REACH: u8 = 14;
const AS_PATH: u8 = 2;
const COMMUNITIES: u8 = 16;

fn leaf_number() -> AsNumber {
    AsNumber::new(NonZeroU32::new(65201).expect("not zero"))
}

fn switch_link() -> Ipv6Addr {
    "fe80::4a1:6cff:fef8:4f29".parse().expect("an address")
}

#[test]
fn the_endpoint_is_written_as_a_switch_writes_its_own() {
    let switch = &captured()[4];
    let ours = bytes(announce_endpoint(
        Own {
            as_number: leaf_number(),
            endpoint: EndpointAddress::new(Ipv4Addr::new(10, 255, 1, 1)).expect("an endpoint"),
            router: own().router,
        },
        switch_link(),
    ));
    assert_eq!(value_of(&ours, MP_REACH), value_of(switch, MP_REACH));
    assert_eq!(value_of(&ours, AS_PATH), value_of(switch, AS_PATH));
}

#[test]
fn a_prefix_route_is_written_as_a_switch_writes_its_own() {
    let switch = &captured()[18];
    let far = Own {
        as_number: leaf_number(),
        endpoint: EndpointAddress::new(Ipv4Addr::new(10, 255, 0, 1)).expect("an endpoint"),
        router: RouterAddress::new([0x1a, 0xce, 0x24, 0x09, 0xa8, 0x76]),
    };
    let [ours] = <[Message; 1]>::try_from(announce(
        far,
        &[prefix("10.60.1.0/24", 1001, 2, &["65100:1001"])],
    ))
    .expect("one update");
    let ours = bytes(ours);
    assert_eq!(value_of(&ours, MP_REACH), value_of(switch, MP_REACH));
    let communities = |wire: &[u8]| -> BTreeSet<Vec<u8>> {
        value_of(wire, COMMUNITIES)
            .chunks(8)
            .map(<[u8]>::to_vec)
            .collect()
    };
    assert_eq!(communities(&ours), communities(switch));
}

#[test]
fn every_update_a_switch_sent_is_read() {
    let captured = captured();
    for wire in &captured {
        let _ = heard_from(wire);
    }
    assert_eq!(
        changes_from(&captured[0]),
        [Change::Endpoint {
            block: "10.255.0.11/32".parse().expect("a block"),
            way: Some(Way {
                next_hop: switch_link(),
                path_length: 2
            }),
        }]
    );
    assert_eq!(heard_from(&captured[6]), Heard::EndOfRib(Family::Ipv4));
    assert_eq!(heard_from(&captured[8]), Heard::EndOfRib(Family::Evpn));
    let host = changes_from(&captured[16]);
    let [
        Change::Evpn {
            key: EvpnKey::Host { address, .. },
            reach: Some(reach),
        },
    ] = host.as_slice()
    else {
        panic!("a host route with two numbers")
    };
    assert_eq!(*address, Ipv4Addr::new(10, 60, 1, 10));
    assert_eq!(
        reach.vni.get(),
        1001,
        "the second number is the routed network's"
    );
    assert_eq!(reach.endpoint, Ipv4Addr::new(10, 255, 0, 1));
    let prefix_changes = changes_from(&captured[18]);
    let [
        Change::Evpn {
            reach: Some(reach), ..
        },
    ] = prefix_changes.as_slice()
    else {
        panic!("a prefix route")
    };
    assert_eq!(
        reach.block,
        "10.60.1.0/24".parse::<Ipv4Net>().expect("a block")
    );
}

#[test]
fn what_a_switch_sends_back_of_our_own_is_heard_but_never_learned() {
    use crate::config::Link;
    use crate::rib::{LinkSession, Network, Rib};
    let captured = captured();
    let link = Link::new("up1");
    let mut rib = Rib::new(own().endpoint, [(link.clone(), 4, true)]);
    rib.session(&link, 4, LinkSession::Up);
    let endpoint = changes_from(&captured[2]);
    assert!(
        matches!(endpoint.as_slice(), [Change::Endpoint { way: Some(_), .. }]),
        "our own number is in its path, and it is heard: {endpoint:?}"
    );
    let evpn = changes_from(&captured[5]);
    assert_eq!(evpn.len(), 2);
    rib.heard(&link, 4, Heard::Changes(endpoint));
    rib.heard(&link, 4, Heard::Changes(evpn));
    let network = Network {
        vni: Vni::new(1001).expect("a VNI"),
        import: BTreeSet::from(["65100:1001".parse().expect("a target")]),
        range: "10.50.8.0/24".parse().expect("a block"),
    };
    let wanted = rib.wanted(&[network]);
    assert!(
        wanted.endpoints.is_empty(),
        "the way to our own endpoint is never learned: {:?}",
        wanted.endpoints
    );
    assert!(
        wanted.learned.is_empty(),
        "nor our own networks' routes: {:?}",
        wanted.learned
    );
}

fn without(wire: &[u8], kind: u8) -> Vec<u8> {
    let withdrawn = usize::from(u16::from_be_bytes([wire[19], wire[20]]));
    let at = 21 + withdrawn;
    let kept: Vec<u8> = attributes_in(wire)
        .into_iter()
        .filter(|laid| laid.kind != kind)
        .flat_map(|laid| {
            let mut out = vec![laid.flags | 0x10, laid.kind];
            out.extend_from_slice(
                &u16::try_from(laid.value.len())
                    .expect("short")
                    .to_be_bytes(),
            );
            out.extend_from_slice(&laid.value);
            out
        })
        .collect();
    let mut out = wire[..at].to_vec();
    out.extend_from_slice(&u16::try_from(kept.len()).expect("short").to_be_bytes());
    out.extend_from_slice(&kept);
    let length = u16::try_from(out.len()).expect("short");
    out[16..18].copy_from_slice(&length.to_be_bytes());
    out
}

#[test]
fn a_route_without_its_path_or_origin_is_taken_as_withdrawn() {
    let captured = captured();
    for kind in [1, AS_PATH] {
        assert_eq!(
            changes_from(&without(&captured[0], kind)),
            [Change::Endpoint {
                block: "10.255.0.11/32".parse().expect("a block"),
                way: None,
            }],
            "without attribute {kind}"
        );
        assert!(matches!(
            changes_from(&without(&captured[18], kind)).as_slice(),
            [Change::Evpn { reach: None, .. }]
        ));
    }
}

#[test]
fn a_malformed_path_withdraws_every_route_of_its_update() {
    let mut wire = captured()[18].clone();
    let withdrawn_length = usize::from(u16::from_be_bytes([wire[19], wire[20]]));
    let mut at = 23 + withdrawn_length;
    loop {
        let (flags, kind) = (wire[at], wire[at + 1]);
        let start = if flags & 0x10 == 0 { at + 3 } else { at + 4 };
        if kind == AS_PATH {
            wire[start] = 9;
            break;
        }
        let length = if flags & 0x10 == 0 {
            usize::from(wire[at + 2])
        } else {
            usize::from(u16::from_be_bytes([wire[at + 2], wire[at + 3]]))
        };
        at = start + length;
    }
    let Ok(Decoded::Withdrawn { update, why }) = decode(&wire) else {
        panic!("taken as withdrawn")
    };
    assert_eq!(why, UpdateFault::MalformedAsPath);
    assert!(matches!(
        withdrawn(&update).as_slice(),
        [Change::Evpn { reach: None, .. }]
    ));
}

#[test]
fn a_classic_withdrawal_takes_an_endpoint_back() {
    let mut wire = hex("ffffffffffffffffffffffffffffffff 001c 02 0005 200aff000b 0000");
    let length = u16::try_from(wire.len()).expect("short");
    wire[16..18].copy_from_slice(&length.to_be_bytes());
    assert_eq!(
        changes_from(&wire),
        [Change::Endpoint {
            block: "10.255.0.11/32".parse().expect("a block"),
            way: None,
        }]
    );
}

fn reaching(reach: MpReach) -> Message {
    Message::Update(Update {
        origin: Some(Origin::Igp),
        path: Some(vec![Segment {
            kind: SegmentKind::Sequence,
            numbers: vec![65201],
        }]),
        reach: Some(reach),
        ..Update::default()
    })
}

fn prefix_route(gateway: Ipv4Addr, segment: [u8; 10]) -> EvpnRoute {
    EvpnRoute::Prefix(PrefixRoute {
        distinguisher: Distinguisher::Ipv4 {
            address: Ipv4Addr::new(10, 255, 0, 1),
            number: 2,
        },
        segment,
        tag: 0,
        block: "10.60.1.0/24".parse().expect("a block"),
        gateway,
        label: Vni::new(1001).expect("a VNI").label(),
    })
}

#[test]
fn a_route_whose_next_hop_cannot_be_used_replaces_the_one_before_as_withdrawn() {
    let ipv4_by_ipv4 = reaching(MpReach::Ipv4 {
        next_hop: Ipv4NextHop::V4(Ipv4Addr::new(192, 0, 2, 1)),
        routes: vec!["10.255.0.11/32".parse().expect("a block")],
    });
    assert_eq!(
        changes_from(&bytes(ipv4_by_ipv4)),
        [Change::Endpoint {
            block: "10.255.0.11/32".parse().expect("a block"),
            way: None
        }]
    );
    let evpn_by_ipv6 = reaching(MpReach::Evpn {
        next_hop: IpAddr::V6(switch_link()),
        routes: vec![prefix_route(Ipv4Addr::UNSPECIFIED, [0; 10])],
    });
    assert!(matches!(
        changes_from(&bytes(evpn_by_ipv6)).as_slice(),
        [Change::Evpn { reach: None, .. }]
    ));
}

#[test]
fn a_prefix_route_through_a_gateway_or_a_segment_is_passed_over() {
    for route in [
        prefix_route(Ipv4Addr::new(10, 60, 1, 1), [0; 10]),
        prefix_route(Ipv4Addr::UNSPECIFIED, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
    ] {
        let message = reaching(MpReach::Evpn {
            next_hop: IpAddr::V4(Ipv4Addr::new(10, 255, 0, 1)),
            routes: vec![route],
        });
        assert!(matches!(
            changes_from(&bytes(message)).as_slice(),
            [Change::Evpn { reach: None, .. }]
        ));
    }
}

#[test]
fn an_empty_withdrawal_beside_routes_is_no_end_of_rib() {
    let Message::Update(reach) = reaching(MpReach::Evpn {
        next_hop: IpAddr::V4(Ipv4Addr::new(10, 255, 0, 1)),
        routes: vec![prefix_route(Ipv4Addr::UNSPECIFIED, [0; 10])],
    }) else {
        panic!("an update")
    };
    let both = Update {
        unreach: Some(MpUnreach::Evpn(vec![])),
        ..reach
    };
    assert_eq!(changes_from(&bytes(Message::Update(both))).len(), 1);
}

#[test]
fn a_set_in_the_path_counts_one() {
    let message = Message::Update(Update {
        origin: Some(Origin::Igp),
        path: Some(vec![
            Segment {
                kind: SegmentKind::Sequence,
                numbers: vec![65201, 65100],
            },
            Segment {
                kind: SegmentKind::Set,
                numbers: vec![65300, 65301, 65302],
            },
        ]),
        reach: Some(MpReach::Ipv4 {
            next_hop: Ipv4NextHop::V6 {
                global: switch_link(),
                link_local: Some(switch_link()),
            },
            routes: vec!["10.255.0.11/32".parse().expect("a block")],
        }),
        ..Update::default()
    });
    let ways = changes_from(&bytes(message));
    let [Change::Endpoint { way: Some(way), .. }] = ways.as_slice() else {
        panic!("one way")
    };
    assert_eq!(way.path_length, 3);
}

fn many(count: u32, vni: u32, targets: usize) -> Vec<Prefix> {
    let target_texts: Vec<String> = (0..targets)
        .map(|n| format!("65100:{}", 1000 + n))
        .collect();
    let target_refs: Vec<&str> = target_texts.iter().map(String::as_str).collect();
    (0..count)
        .map(|n| {
            let [_, _, high, low] = n.to_be_bytes();
            prefix(&format!("10.50.{high}.{low}/32"), vni, 1, &target_refs)
        })
        .collect()
}

fn round_trip(written: Vec<Message>) -> usize {
    let mut routes = 0;
    for message in written {
        let wire = bytes(message.clone());
        assert!(wire.len() <= LONGEST, "{} bytes", wire.len());
        for laid in attributes_in(&wire) {
            assert_eq!(
                laid.flags & 0x10 != 0,
                laid.value.len() > 255,
                "the extended length bit is set exactly when the value passes 255 bytes"
            );
        }
        assert_eq!(read(&wire), message, "read back as written");
        if let Heard::Changes(changes) = heard_from(&wire) {
            routes += changes.len();
        }
    }
    routes
}

#[test]
fn every_message_written_reads_back_as_written() {
    let own = own();
    assert_eq!(round_trip(vec![announce_endpoint(own, switch_link())]), 1);
    assert_eq!(
        round_trip(vec![end_of_rib(Family::Ipv4), end_of_rib(Family::Evpn)]),
        0
    );
    for (count, targets) in [
        (1, 1),
        (7, 1),
        (8, 1),
        (100, 1),
        (250, 1),
        (7, 30),
        (100, 54),
        (250, TARGETS_A_MESSAGE_FITS),
        (1, TARGETS_A_MESSAGE_FITS),
    ] {
        let prefixes = many(count, 1001, targets);
        assert_eq!(
            round_trip(announce(own, &prefixes)),
            prefixes.len(),
            "{count} routes, {targets} targets"
        );
        assert_eq!(
            round_trip(withdraw(own.endpoint, &prefixes)),
            prefixes.len(),
            "{count} withdrawn"
        );
    }
}

#[test]
fn updates_are_packed_by_their_bytes() {
    let mut prefixes = many(250, 1001, 1);
    prefixes.extend(many(3, 1002, 2));
    let written = announce(own(), &prefixes);
    let sizes: Vec<usize> = written
        .iter()
        .map(|message| encoded(message).len())
        .collect();
    assert_eq!(written.len(), 4, "{sizes:?}");
    assert!(
        sizes[..2].iter().all(|size| *size > LONGEST - 40),
        "{sizes:?}"
    );
}

#[test]
fn a_network_has_at_most_four_hundred_targets() {
    let targets = |count: u32| -> BTreeSet<RouteTarget> {
        (0..count)
            .map(|n| RouteTarget::TwoOctetAs {
                asn: 65100,
                number: n,
            })
            .collect()
    };
    assert!(Targets::new(targets(400)).is_ok());
    assert_eq!(Targets::new(targets(401)), Err(TooManyTargets));
}

#[test]
fn a_route_whose_path_does_not_begin_with_the_peer_is_taken_as_withdrawn() {
    let captured = captured();
    let somebody_else = AsNumber::new(NonZeroU32::new(65202).expect("not zero"));
    let Message::Update(update) = read(&captured[0]) else {
        panic!("an update")
    };
    assert_eq!(
        hear(&update, somebody_else),
        Heard::Changes(vec![Change::Endpoint {
            block: "10.255.0.11/32".parse().expect("a block"),
            way: None,
        }])
    );
    let Message::Update(update) = read(&captured[18]) else {
        panic!("an update")
    };
    let Heard::Changes(changes) = hear(&update, somebody_else) else {
        panic!("changes")
    };
    assert!(matches!(
        changes.as_slice(),
        [Change::Evpn { reach: None, .. }]
    ));
}

#[test]
fn two_prefix_routes_that_differ_only_in_their_tag_are_two_routes() {
    let tagged = |tag: u32| {
        let EvpnRoute::Prefix(route) = prefix_route(Ipv4Addr::UNSPECIFIED, [0; 10]) else {
            unreachable!("a prefix route")
        };
        EvpnRoute::Prefix(PrefixRoute { tag, ..route })
    };
    let message = reaching(MpReach::Evpn {
        next_hop: IpAddr::V4(Ipv4Addr::new(10, 255, 0, 1)),
        routes: vec![tagged(0), tagged(7)],
    });
    let keys: BTreeSet<EvpnKey> = changes_from(&bytes(message))
        .into_iter()
        .filter_map(|change| match change {
            Change::Evpn { key, .. } => Some(key),
            Change::Endpoint { .. } => None,
        })
        .collect();
    assert_eq!(keys.len(), 2);
}

/// What `own` announces, as a leaf of number `leaf` passes it on: its number put
/// before the path and nothing else changed, as a leaf that does not rewrite a
/// host's number does.
fn passed_on_by(leaf: u32, messages: Vec<Message>) -> Vec<Update> {
    messages
        .into_iter()
        .map(|message| {
            let mut update = update_of(message);
            if let Some(path) = update.path.as_mut() {
                match path.first_mut() {
                    Some(first) if first.kind == SegmentKind::Sequence => {
                        first.numbers.insert(0, leaf)
                    }
                    _ => path.insert(
                        0,
                        Segment {
                            kind: SegmentKind::Sequence,
                            numbers: vec![leaf],
                        },
                    ),
                }
            }
            update
        })
        .collect()
}

fn host_of_one_number(last: u8) -> Own {
    Own {
        as_number: AsNumber::new(NonZeroU32::new(65010).expect("not zero")),
        endpoint: EndpointAddress::new(Ipv4Addr::new(10, 255, 0, last)).expect("an endpoint"),
        router: RouterAddress::new([2, 0, 0, 0, 0, last]),
    }
}

fn learned_by(own: Own, link: &str, updates: &[Update], leaf: u32) -> crate::rib::Wanted {
    use crate::config::Link;
    use crate::rib::{LinkSession, Network, Rib};
    let link = Link::new(link);
    let mut rib = Rib::new(own.endpoint, [(link.clone(), 4, true)]);
    rib.session(&link, 4, LinkSession::Up);
    let peer = AsNumber::new(NonZeroU32::new(leaf).expect("not zero"));
    for update in updates {
        rib.heard(&link, 4, hear(update, peer));
    }
    rib.wanted(&[Network {
        vni: Vni::new(1001).expect("a VNI"),
        import: BTreeSet::from(["65100:1001".parse().expect("a target")]),
        range: "10.60.8.0/24".parse().expect("a block"),
    }])
}

#[test]
fn two_hosts_of_one_number_behind_a_leaf_that_keeps_it_learn_each_other() {
    let (a, b) = (host_of_one_number(11), host_of_one_number(12));
    let next_hop: Ipv6Addr = "fe80::a".parse().expect("an address");
    let mut messages = vec![announce_endpoint(a, next_hop)];
    messages.extend(announce(
        a,
        &[prefix("10.50.8.0/24", 1001, 1, &["65100:1001"])],
    ));
    let updates = passed_on_by(65201, messages);
    assert!(
        updates.iter().all(|update| update
            .path
            .iter()
            .flatten()
            .any(|segment| segment.numbers.contains(&65010))),
        "B's own number is in every path it hears"
    );
    let wanted = learned_by(b, "up1", &updates, 65201);
    assert!(
        wanted
            .endpoints
            .contains_key(&"10.255.0.11/32".parse().expect("a block")),
        "B learns A's endpoint: {:?}",
        wanted.endpoints
    );
    assert!(
        wanted.learned.contains_key(&(
            Vni::new(1001).expect("a VNI"),
            "10.50.8.0/24".parse().expect("a block")
        )),
        "and A's network's route: {:?}",
        wanted.learned
    );
}

#[test]
fn our_own_routes_coming_back_from_a_second_leaf_are_not_learned() {
    let a = host_of_one_number(11);
    let next_hop: Ipv6Addr = "fe80::a".parse().expect("an address");
    let mut messages = vec![announce_endpoint(a, next_hop)];
    messages.extend(announce(
        a,
        &[prefix("10.50.8.0/24", 1001, 1, &["65100:1001"])],
    ));
    let back = passed_on_by(
        65202,
        passed_on_by(65201, messages)
            .into_iter()
            .map(Message::Update)
            .collect(),
    );
    let wanted = learned_by(a, "up2", &back, 65202);
    assert!(wanted.endpoints.is_empty(), "{:?}", wanted.endpoints);
    assert!(wanted.learned.is_empty(), "{:?}", wanted.learned);
}

#[test]
fn every_message_announce_makes_is_one_the_wire_takes() {
    let own = own();
    for count in [1, 2, 50, 250] {
        let mut prefixes = many(count, 1001, TARGETS_A_MESSAGE_FITS);
        prefixes.push(prefix("10.50.8.20/32", 1001, 1, &["65100:1001"]));
        for message in announce(own, &prefixes) {
            assert!(
                written(&message).is_ok_and(|bytes| bytes.len() <= LONGEST),
                "{count} routes under {TARGETS_A_MESSAGE_FITS} targets: a message the session would not send"
            );
        }
    }
    let most = many(1, 1001, TARGETS_A_MESSAGE_FITS);
    assert!(
        withdraw(own.endpoint, &most)
            .iter()
            .all(|message| written(message).is_ok())
    );
}
