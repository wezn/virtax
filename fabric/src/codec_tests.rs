use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use super::*;
use crate::config::AsNumber;
use crate::wire::{Heard, hear, withdrawn};

fn hex(text: &str) -> Vec<u8> {
    let text: String = text.split_whitespace().collect();
    (0..text.len())
        .step_by(2)
        .filter_map(|at| text.get(at..at + 2))
        .map(|pair| u8::from_str_radix(pair, 16).expect("hex"))
        .collect()
}

fn lines(text: &str) -> Vec<Vec<u8>> {
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .map(hex)
        .collect()
}

pub(crate) fn updates() -> Vec<Vec<u8>> {
    lines(include_str!("captured/switch-updates.hex"))
}

pub(crate) fn others() -> Vec<Vec<u8>> {
    lines(include_str!("captured/switch-others.hex"))
}

fn message(wire: &[u8]) -> Message {
    match decode(wire) {
        Ok(Decoded::Message(message)) => message,
        other => panic!("not read whole: {other:?}"),
    }
}

#[test]
fn a_switchs_route_refresh_notification_and_open_are_read() {
    let others = others();
    let refresh = &others[0];
    assert_eq!(
        message(refresh),
        Message::RouteRefresh(RouteRefresh {
            family: AfiSafi::EVPN,
            subtype: 0
        })
    );
    assert_eq!(
        &encoded(&message(refresh)),
        refresh,
        "written back the same"
    );
    let notification = &others[1];
    assert_eq!(
        message(notification),
        Message::Notification(Notification::of(Fault::Cease(Cease::AdministrativeReset)))
    );
    assert_eq!(&encoded(&message(notification)), notification);
    let Message::Open(open) = message(&others[2]) else {
        panic!("an OPEN")
    };
    assert_eq!(open.my_as, 65201);
    assert_eq!(open.id, Ipv4Addr::new(10, 255, 1, 1));
    for wanted in [
        Capability::Multiprotocol(AfiSafi::IPV4_UNICAST),
        Capability::Multiprotocol(AfiSafi::EVPN),
        Capability::FourOctetAs(65201),
        Capability::RouteRefresh,
    ] {
        assert!(open.capabilities.contains(&wanted), "{wanted:?}");
    }
    assert!(open.capabilities.iter().any(|capability| matches!(
        capability,
        Capability::ExtendedNextHop(encodings) if encodings.contains(&NextHopEncoding::IPV4_OVER_IPV6)
    )));
    assert!(
        open.capabilities
            .iter()
            .any(|capability| matches!(capability, Capability::GracefulRestart(_)))
    );
    assert!(
        open.capabilities
            .iter()
            .any(|capability| matches!(capability, Capability::Other { .. })),
        "capabilities of no use to us are kept as they came"
    );
    let again = Message::Open(open);
    assert_eq!(message(&encoded(&again)), again);
}

#[test]
fn every_update_a_switch_sent_reads_back_as_it_was_read() {
    for wire in updates() {
        let read = message(&wire);
        assert_eq!(message(&encoded(&read)), read);
    }
}

fn attribute(flags: u8, kind: u8, value: &[u8]) -> Vec<u8> {
    let mut out = vec![flags, kind];
    if flags & EXTENDED_LENGTH == 0 {
        out.push(u8::try_from(value.len()).expect("short"));
    } else {
        out.extend_from_slice(&u16::try_from(value.len()).expect("short").to_be_bytes());
    }
    out.extend_from_slice(value);
    out
}

fn update_of(withdrawn: &[u8], attributes: &[Vec<u8>], nlri: &[u8]) -> Vec<u8> {
    let attributes: Vec<u8> = attributes.concat();
    let mut body = Vec::new();
    body.extend_from_slice(&u16::try_from(withdrawn.len()).expect("short").to_be_bytes());
    body.extend_from_slice(withdrawn);
    body.extend_from_slice(
        &u16::try_from(attributes.len())
            .expect("short")
            .to_be_bytes(),
    );
    body.extend_from_slice(&attributes);
    body.extend_from_slice(nlri);
    let mut out = vec![0xff; 16];
    out.extend_from_slice(&u16::try_from(19 + body.len()).expect("short").to_be_bytes());
    out.push(2);
    out.extend_from_slice(&body);
    out
}

const LINK_LOCAL: &str = "fe800000000000000000000000000001";

fn origin() -> Vec<u8> {
    attribute(0x40, 1, &[0])
}

fn path() -> Vec<u8> {
    attribute(0x40, 2, &hex("02 01 0000feb1"))
}

fn reach_ipv4() -> Vec<u8> {
    attribute(
        0x80,
        14,
        &hex(&format!(
            "0001 01 20 {LINK_LOCAL} {LINK_LOCAL} 00 20 0aff000b"
        )),
    )
}

fn sound() -> Vec<Vec<u8>> {
    vec![origin(), path(), reach_ipv4()]
}

fn with(extra: Vec<u8>) -> Vec<u8> {
    let mut attributes = sound();
    attributes.push(extra);
    update_of(&[], &attributes, &[])
}

fn withdrawn_for(wire: &[u8]) -> UpdateFault {
    match decode(wire) {
        Ok(Decoded::Withdrawn { update, why }) => {
            assert!(
                update.reach.is_some(),
                "the routes it names are still known"
            );
            why
        }
        other => panic!("not taken as withdrawn: {other:?}"),
    }
}

fn reset_for(wire: &[u8]) -> Fault {
    match decode(wire) {
        Err(notification) => notification.fault,
        other => panic!("not a reset: {other:?}"),
    }
}

fn taken(wire: &[u8]) -> Update {
    match decode(wire) {
        Ok(Decoded::Message(Message::Update(update))) => update,
        other => panic!("not taken: {other:?}"),
    }
}

#[test]
fn a_sound_update_is_taken() {
    let update = taken(&update_of(&[], &sound(), &[]));
    assert_eq!(update.origin, Some(Origin::Igp));
    assert!(matches!(
        update.reach,
        Some(MpReach::Ipv4 { ref routes, .. }) if routes.len() == 1
    ));
}

#[test]
fn a_malformed_origin_or_path_withdraws_the_routes_of_its_update() {
    let wire = update_of(&[], &[attribute(0x40, 1, &[7]), path(), reach_ipv4()], &[]);
    assert_eq!(withdrawn_for(&wire), UpdateFault::InvalidOrigin);
    let wire = update_of(&[], &[attribute(0xc0, 1, &[0]), path(), reach_ipv4()], &[]);
    assert_eq!(withdrawn_for(&wire), UpdateFault::AttributeFlags);
    let wire = update_of(
        &[],
        &[attribute(0x40, 1, &[0, 0]), path(), reach_ipv4()],
        &[],
    );
    assert_eq!(withdrawn_for(&wire), UpdateFault::AttributeLength);
    let confederation = attribute(0x40, 2, &hex("03 01 0000feb1"));
    let wire = update_of(&[], &[origin(), confederation, reach_ipv4()], &[]);
    assert_eq!(withdrawn_for(&wire), UpdateFault::MalformedAsPath);
    let short = attribute(0x40, 2, &hex("02 02 0000feb1"));
    let wire = update_of(&[], &[origin(), short, reach_ipv4()], &[]);
    assert_eq!(withdrawn_for(&wire), UpdateFault::MalformedAsPath);
}

#[test]
fn each_attribute_is_judged_by_its_own_row_of_rfc_7606() {
    for (extra, why) in [
        (attribute(0x40, 3, &[1, 2, 3]), UpdateFault::InvalidNextHop),
        (
            attribute(0x80, 4, &[1, 2, 3]),
            UpdateFault::OptionalAttribute,
        ),
        (
            attribute(0xc0, 8, &[1, 2, 3, 4, 5]),
            UpdateFault::OptionalAttribute,
        ),
        (attribute(0xc0, 16, &[0; 9]), UpdateFault::OptionalAttribute),
        (
            attribute(0xc0, 32, &[0; 13]),
            UpdateFault::OptionalAttribute,
        ),
    ] {
        assert_eq!(withdrawn_for(&with(extra)), why);
    }
    for discarded in [
        attribute(0x40, 5, &[0, 0, 0, 100]),
        attribute(0x40, 6, &[1]),
        attribute(0xc0, 7, &[1, 2, 3]),
        attribute(0x80, 9, &[1]),
        attribute(0x80, 10, &[1]),
        attribute(0xc0, 17, &[9]),
        attribute(0xc0, 18, &[9]),
        attribute(0xc0, 99, &[1, 2, 3]),
    ] {
        assert!(taken(&with(discarded)).reach.is_some());
    }
}

#[test]
fn what_hides_the_routes_or_repeats_a_reach_ends_the_session() {
    assert_eq!(
        reset_for(&with(attribute(0x40, 99, &[1]))),
        Fault::Update(UpdateFault::UnrecognizedWellKnown)
    );
    assert_eq!(
        reset_for(&with(reach_ipv4())),
        Fault::Update(UpdateFault::MalformedAttributeList)
    );
    let mut overrun = update_of(&[], &sound(), &[]);
    let at = 23 + origin().len() + 2;
    if let Some(length) = overrun.get_mut(at) {
        *length = 200;
    }
    assert_eq!(
        reset_for(&overrun),
        Fault::Update(UpdateFault::AttributeLength)
    );
    let bad_route = attribute(
        0x80,
        14,
        &hex(&format!("0001 01 10 {LINK_LOCAL} 00 21 0aff000b00")),
    );
    assert_eq!(
        reset_for(&update_of(&[], &[origin(), path(), bad_route], &[])),
        Fault::Update(UpdateFault::InvalidNetwork)
    );
    assert_eq!(
        reset_for(&update_of(&[], &sound(), &hex("28 0aff000b00"))),
        Fault::Update(UpdateFault::InvalidNetwork)
    );
    assert_eq!(
        reset_for(&update_of(
            &[],
            &[origin(), path(), attribute(0x80, 14, &[0, 1])],
            &[]
        )),
        Fault::Update(UpdateFault::OptionalAttribute)
    );
}

#[test]
fn a_repeated_attribute_other_than_a_reach_is_passed_over() {
    let wire = update_of(
        &[],
        &[origin(), attribute(0x40, 1, &[2]), path(), reach_ipv4()],
        &[],
    );
    assert_eq!(taken(&wire).origin, Some(Origin::Igp));
}

#[test]
fn a_next_hop_of_no_known_length_withdraws_what_it_names() {
    let odd = attribute(0x80, 14, &hex("0001 01 07 00000000000000 00 20 0aff000b"));
    let wire = update_of(&[], &[origin(), path(), odd], &[]);
    assert_eq!(withdrawn_for(&wire), UpdateFault::InvalidNextHop);
}

#[test]
fn another_family_and_other_route_types_are_kept_by_their_length_and_passed_over() {
    let ipv6 = attribute(
        0x80,
        14,
        &hex(&format!("0002 01 10 {LINK_LOCAL} 00 40 20010db800000000")),
    );
    assert_eq!(
        taken(&update_of(&[], &[origin(), path(), ipv6], &[])).reach,
        None
    );
    let mut evpn = hex("0019 46 04 0aff0001 00");
    evpn.extend_from_slice(&hex("09 03 010203"));
    evpn.push(5);
    evpn.push(58);
    evpn.extend_from_slice(&[0; 58]);
    let wire = update_of(&[], &[origin(), path(), attribute(0x90, 14, &evpn)], &[]);
    assert_eq!(
        taken(&wire).reach,
        Some(MpReach::Evpn {
            next_hop: IpAddr::V4(Ipv4Addr::new(10, 255, 0, 1)),
            routes: vec![
                EvpnRoute::Other {
                    kind: 9,
                    value: vec![1, 2, 3],
                },
                EvpnRoute::Other {
                    kind: PREFIX_ROUTE,
                    value: vec![0; 58],
                },
            ],
        })
    );
}

fn host_value(second: bool) -> Vec<u8> {
    let mut value =
        hex("0001 0aff0001 0003 00000000000000000000 00000000 30 02b53ae7d1c7 20 0a3c010a 0007d1");
    if second {
        value.extend_from_slice(&hex("0003e9"));
    }
    value
}

#[test]
fn a_host_route_is_read_with_one_label_or_two() {
    for second in [false, true] {
        let value = host_value(second);
        let mut evpn = hex("0019 46 04 0aff0001 00 02");
        evpn.push(u8::try_from(value.len()).expect("short"));
        evpn.extend_from_slice(&value);
        let wire = update_of(&[], &[origin(), path(), attribute(0x80, 14, &evpn)], &[]);
        let Some(MpReach::Evpn { routes, .. }) = taken(&wire).reach else {
            panic!("an EVPN reach")
        };
        let [EvpnRoute::Host(host)] = routes.as_slice() else {
            panic!("one host route")
        };
        assert_eq!(host.second.is_some(), second);
        assert_eq!(host.address, Some(IpAddr::V4(Ipv4Addr::new(10, 60, 1, 10))));
    }
    let mut value = host_value(true);
    if let Some(mac_length) = value.get_mut(22) {
        *mac_length = 47;
    }
    let mut evpn = hex("0019 46 04 0aff0001 00 02");
    evpn.push(u8::try_from(value.len()).expect("short"));
    evpn.extend_from_slice(&value);
    assert_eq!(
        reset_for(&update_of(
            &[],
            &[origin(), path(), attribute(0x80, 14, &evpn)],
            &[]
        )),
        Fault::Update(UpdateFault::InvalidNetwork)
    );
}

#[test]
fn a_header_that_is_not_one_is_said_for_what_is_wrong() {
    let keepalive = encoded(&Message::KeepAlive);
    let mut marker = keepalive.clone();
    marker[3] = 0;
    assert_eq!(
        reset_for(&marker),
        Fault::Header(HeaderFault::NotSynchronized)
    );
    assert_eq!(
        frame_length(&marker).map_err(|notification| notification.fault),
        Err(Fault::Header(HeaderFault::NotSynchronized))
    );
    for length in [18u16, 4097] {
        let mut wrong = keepalive.clone();
        wrong[16..18].copy_from_slice(&length.to_be_bytes());
        assert_eq!(
            frame_length(&wrong),
            Err(Notification {
                fault: Fault::Header(HeaderFault::BadLength),
                data: length.to_be_bytes().to_vec(),
            })
        );
    }
    let mut kind = keepalive.clone();
    kind[18] = 9;
    assert_eq!(reset_for(&kind), Fault::Header(HeaderFault::BadType));
    let mut long = keepalive;
    long.push(0);
    long[17] = 20;
    assert_eq!(reset_for(&long), Fault::Header(HeaderFault::BadLength));
    assert_eq!(frame_length(&[0xff; 10]), Ok(None), "not all there yet");
}

#[test]
fn an_open_of_another_version_or_with_other_parameters_is_refused() {
    let Message::Open(open) = message(&others()[2]) else {
        panic!("an OPEN")
    };
    let mut wire = encoded(&Message::Open(open));
    wire[19] = 3;
    assert_eq!(
        decode(&wire),
        Err(Notification {
            fault: Fault::Open(OpenFault::UnsupportedVersion),
            data: vec![0, 4],
        })
    );
    let mut other = encoded(&Message::Open(Open {
        my_as: 65201,
        hold: 9,
        id: Ipv4Addr::new(10, 255, 1, 1),
        capabilities: vec![Capability::RouteRefresh],
    }));
    other[29] = 1;
    assert_eq!(
        reset_for(&other),
        Fault::Open(OpenFault::UnsupportedParameter)
    );
}

pub(crate) struct Seeded(pub(crate) u64);

impl Seeded {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    pub(crate) fn below(&mut self, most: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(most.max(1)).unwrap_or(1)).unwrap_or(0)
    }
}

pub(crate) fn mutated(seeded: &mut Seeded, source: &[u8]) -> Vec<u8> {
    let mut wire = source.to_vec();
    for _ in 0..=seeded.below(4) {
        match seeded.below(5) {
            0 | 1 => {
                let at = seeded.below(wire.len());
                if let Some(byte) = wire.get_mut(at) {
                    *byte = u8::try_from(seeded.below(256)).unwrap_or(0);
                }
            }
            2 => wire.truncate(seeded.below(wire.len() + 1)),
            3 => {
                let at = seeded.below(wire.len());
                let piece: Vec<u8> = wire
                    .iter()
                    .skip(at)
                    .take(seeded.below(40))
                    .copied()
                    .collect();
                let into = seeded.below(wire.len());
                wire.splice(into..into, piece);
            }
            _ => {
                let at = 19 + seeded.below(wire.len().saturating_sub(19));
                if let Some(byte) = wire.get_mut(at) {
                    *byte ^= 1 << seeded.below(8);
                }
            }
        }
    }
    if seeded.below(4) != 0
        && let Ok(length) = u16::try_from(wire.len())
        && let Some(field) = wire.get_mut(16..18)
    {
        field.copy_from_slice(&length.to_be_bytes());
    }
    wire
}

#[test]
fn a_bounded_run_of_mutated_messages_never_panics() {
    let peer = AsNumber::new(NonZeroU32::new(65201).expect("not zero"));
    let mut sources = updates();
    sources.extend(others());
    let mut seeded = Seeded(0x05ee_d0ff_ab1c);
    let began = Instant::now();
    let mut runs = 0u32;
    let (mut read, mut withdrew, mut refused) = (0u32, 0u32, 0u32);
    while began.elapsed() < Duration::from_secs(2) && runs < 400_000 {
        let source = &sources[seeded.below(sources.len())];
        let wire = mutated(&mut seeded, source);
        let _ = frame_length(&wire);
        match decode(&wire) {
            Ok(Decoded::Message(Message::Update(update))) => {
                read += 1;
                if let Heard::Changes(changes) = hear(&update, peer) {
                    let _ = changes.len();
                }
                let _ = encoded(&Message::Update(update));
            }
            Ok(Decoded::Message(other)) => {
                read += 1;
                let _ = encoded(&other);
            }
            Ok(Decoded::Withdrawn { update, .. }) => {
                withdrew += 1;
                let _ = withdrawn(&update);
            }
            Err(_) => refused += 1,
        }
        runs += 1;
    }
    assert!(runs >= 10_000, "only {runs} runs in the time given");
    assert!(
        read > 0 && withdrew > 0 && refused > 0,
        "every outcome reached: {read} read, {withdrew} withdrawn, {refused} refused"
    );
}

fn hand_open(parameters: &str) -> Vec<u8> {
    let body = hex(&format!("04 fde9 005a 0a000001 {parameters}"));
    let mut wire = vec![0xff; 16];
    wire.extend(u16::try_from(19 + body.len()).expect("short").to_be_bytes());
    wire.push(1);
    wire.extend(body);
    wire
}

#[test]
fn an_open_with_rfc_9072_extended_parameters_is_read_as_the_same_open() {
    let wanted = Message::Open(Open {
        my_as: 65001,
        hold: 90,
        id: Ipv4Addr::new(10, 0, 0, 1),
        capabilities: vec![Capability::FourOctetAs(65001), Capability::RouteRefresh],
    });
    let classic = hand_open("0a 02 08 41 04 0000fde9 02 00");
    assert_eq!(message(&classic), wanted);
    let extended = hand_open("ff ff 000b 02 0008 41 04 0000fde9 02 00");
    assert_eq!(message(&extended), wanted, "RFC 9072's form");
    let two = hand_open("ff ff 000e 02 0006 41 04 0000fde9 02 0002 02 00");
    assert_eq!(
        message(&two),
        wanted,
        "two parameters, each of a two-byte length"
    );
    let past = hand_open("ff ff 000c 02 0008 41 04 0000fde9 02 00");
    assert_eq!(
        reset_for(&past),
        Fault::Open(OpenFault::Unspecific),
        "a length past the message"
    );
    let overlong = hand_open("ff ff 000b 02 0009 41 04 0000fde9 02 00");
    assert_eq!(reset_for(&overlong), Fault::Open(OpenFault::Unspecific));
    let other = hand_open("ff ff 0003 07 0000");
    assert_eq!(
        reset_for(&other),
        Fault::Open(OpenFault::UnsupportedParameter)
    );
    let short = hand_open("ff ff 00");
    assert_eq!(reset_for(&short), Fault::Open(OpenFault::Unspecific));
}

#[test]
fn a_classic_parameter_of_255_bytes_is_not_taken_for_rfc_9072s_form() {
    let mut capabilities = String::from("02 fd");
    for _ in 0..125 {
        capabilities.push_str(" 02 00");
    }
    capabilities.push_str(" 47 01 00");
    let Ok(Decoded::Message(Message::Open(open))) =
        decode(&hand_open(&format!("ff {capabilities}")))
    else {
        panic!("read")
    };
    assert_eq!(open.capabilities.len(), 126);
}

#[test]
fn a_route_of_another_type_or_a_prefix_route_of_another_length_is_kept_as_it_came() {
    let routes = vec![
        EvpnRoute::Other {
            kind: PREFIX_ROUTE,
            value: vec![7; 40],
        },
        EvpnRoute::Other {
            kind: PREFIX_ROUTE,
            value: vec![7; 58],
        },
        EvpnRoute::Other {
            kind: 3,
            value: vec![7; 17],
        },
    ];
    let update = Message::Update(Update {
        withdrawn: Vec::new(),
        origin: None,
        path: None,
        reach: None,
        unreach: Some(MpUnreach::Evpn(routes.clone())),
        communities: Vec::new(),
        announced: Vec::new(),
    });
    assert_eq!(
        message(&encoded(&update)),
        update,
        "read back as it was written"
    );
    let misshapen: Vec<bool> = routes.iter().map(EvpnRoute::is_misshapen_prefix).collect();
    assert_eq!(
        misshapen,
        [true, false, false],
        "58 bytes is an IPv6 prefix route"
    );
}

#[test]
fn a_length_too_great_for_its_field_is_refused_never_cut_short() {
    let long = Message::Open(Open {
        my_as: 65201,
        hold: 9,
        id: Ipv4Addr::new(10, 255, 1, 1),
        capabilities: vec![Capability::Other {
            code: 200,
            value: vec![0; 300],
        }],
    });
    assert_eq!(
        written(&long),
        Err(TooLong(300)),
        "a capability's length is one byte"
    );
    let many = Message::Update(Update {
        withdrawn: Vec::new(),
        origin: None,
        path: None,
        reach: None,
        unreach: Some(MpUnreach::Evpn(
            (0..40)
                .map(|_| EvpnRoute::Other {
                    kind: 3,
                    value: vec![0; 200],
                })
                .collect(),
        )),
        communities: Vec::new(),
        announced: Vec::new(),
    });
    assert!(
        matches!(written(&many), Err(TooLong(length)) if length > LONGEST),
        "nor longer than a message may be"
    );
}

#[test]
fn a_reach_or_unreach_with_flags_other_than_optional_ends_the_session() {
    let reach = reach_ipv4();
    for flags in [0xc0, 0x40, 0xe0] {
        let mut flagged = reach.clone();
        flagged[0] = flags;
        assert_eq!(
            reset_for(&update_of(&[], &[origin(), path(), flagged], &[])),
            Fault::Update(UpdateFault::AttributeFlags),
            "MP_REACH with flags {flags:#04x}"
        );
    }
    for flags in [0xc0, 0x40] {
        assert_eq!(
            reset_for(&update_of(
                &[],
                &[origin(), path(), attribute(flags, 15, &hex("0001 01"))],
                &[]
            )),
            Fault::Update(UpdateFault::AttributeFlags),
            "MP_UNREACH with flags {flags:#04x}"
        );
    }
}

#[test]
fn a_repeated_unreach_ends_the_session() {
    let unreach = attribute(0x80, 15, &hex("0001 01"));
    assert_eq!(
        reset_for(&update_of(&[], &[unreach.clone(), unreach], &[])),
        Fault::Update(UpdateFault::MalformedAttributeList)
    );
}
