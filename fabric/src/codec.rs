use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use ipnet::Ipv4Net;

use crate::wire::{Distinguisher, RouteTarget};

mod read;

pub use read::{Decoded, decode, frame_length};

pub const HEADER: usize = 19;
pub const LONGEST: usize = 4096;
const MARKER: [u8; 16] = [0xff; 16];
const VERSION: u8 = 4;

// RFC 4271 4.1 and RFC 2918: the message types.
const OPEN: u8 = 1;
const UPDATE: u8 = 2;
const NOTIFICATION: u8 = 3;
const KEEPALIVE: u8 = 4;
const ROUTE_REFRESH: u8 = 5;

// RFC 5492: the capabilities optional parameter.
const CAPABILITIES: u8 = 2;

// IANA capability codes: RFC 4760, 2918, 8950, 4724, 6793.
const MULTIPROTOCOL: u8 = 1;
const REFRESH: u8 = 2;
const EXTENDED_NEXT_HOP: u8 = 5;
const GRACEFUL_RESTART: u8 = 64;
const FOUR_OCTET_AS: u8 = 65;

// IANA path attribute types: RFC 4271, 1997, 4360, 4456, 4760, 6793, 8092.
const ORIGIN: u8 = 1;
const AS_PATH: u8 = 2;
const NEXT_HOP: u8 = 3;
const MULTI_EXIT: u8 = 4;
const LOCAL_PREFERENCE: u8 = 5;
const ATOMIC_AGGREGATE: u8 = 6;
const AGGREGATOR: u8 = 7;
const COMMUNITIES: u8 = 8;
const ORIGINATOR: u8 = 9;
const CLUSTER_LIST: u8 = 10;
const MP_REACH: u8 = 14;
const MP_UNREACH: u8 = 15;
const EXTENDED_COMMUNITIES: u8 = 16;
const AS4_PATH: u8 = 17;
const AS4_AGGREGATOR: u8 = 18;
const LARGE_COMMUNITIES: u8 = 32;

// RFC 4271 4.3: the attribute flags.
const OPTIONAL: u8 = 0x80;
const TRANSITIVE: u8 = 0x40;
const EXTENDED_LENGTH: u8 = 0x10;

// RFC 7432 7 and RFC 9136 3: EVPN route types.
const HOST_ROUTE: u8 = 2;
const PREFIX_ROUTE: u8 = 5;

// RFC 4360, 9012 and 9135: extended community types and subtypes.
const TWO_OCTET_TARGET: [u8; 2] = [0x00, 0x02];
const FOUR_OCTET_TARGET: [u8; 2] = [0x02, 0x02];
const ENCAPSULATION: [u8; 2] = [0x03, 0x0c];
const ROUTER_MAC: [u8; 2] = [0x06, 0x03];

const AFI_IPV6: u16 = 2;

macro_rules! numbered {
    ($name:ident { $($variant:ident = $value:literal),* $(,)? }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum $name {
            $($variant,)*
            Other(u8),
        }

        impl $name {
            #[must_use]
            pub const fn number(self) -> u8 {
                match self {
                    $(Self::$variant => $value,)*
                    Self::Other(number) => number,
                }
            }

            #[must_use]
            pub const fn from_number(number: u8) -> Self {
                match number {
                    $($value => Self::$variant,)*
                    number => Self::Other(number),
                }
            }
        }
    };
}

// RFC 4271 6.1.
numbered!(HeaderFault {
    NotSynchronized = 1,
    BadLength = 2,
    BadType = 3,
});

// RFC 4271 6.2 and RFC 5492.
numbered!(OpenFault {
    Unspecific = 0,
    UnsupportedVersion = 1,
    BadPeerAs = 2,
    BadIdentifier = 3,
    UnsupportedParameter = 4,
    UnacceptableHold = 6,
    UnsupportedCapability = 7,
});

// RFC 4271 6.3.
numbered!(UpdateFault {
    MalformedAttributeList = 1,
    UnrecognizedWellKnown = 2,
    MissingWellKnown = 3,
    AttributeFlags = 4,
    AttributeLength = 5,
    InvalidOrigin = 6,
    InvalidNextHop = 8,
    OptionalAttribute = 9,
    InvalidNetwork = 10,
    MalformedAsPath = 11,
});

// RFC 6608.
numbered!(StateFault {
    Unspecified = 0,
    InOpenSent = 1,
    InOpenConfirm = 2,
    InEstablished = 3,
});

// RFC 4486, 8203 and 9384.
numbered!(Cease {
    MaximumPrefixes = 1,
    AdministrativeShutdown = 2,
    PeerDeconfigured = 3,
    AdministrativeReset = 4,
    ConnectionRejected = 5,
    OtherConfigurationChange = 6,
    CollisionResolution = 7,
    OutOfResources = 8,
    HardReset = 9,
    BfdDown = 10,
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Header(HeaderFault),
    Open(OpenFault),
    Update(UpdateFault),
    HoldTimerExpired,
    State(StateFault),
    Cease(Cease),
    Other { code: u8, subcode: u8 },
}

impl Fault {
    const fn numbers(self) -> (u8, u8) {
        match self {
            Self::Header(fault) => (1, fault.number()),
            Self::Open(fault) => (2, fault.number()),
            Self::Update(fault) => (3, fault.number()),
            Self::HoldTimerExpired => (4, 0),
            Self::State(fault) => (5, fault.number()),
            Self::Cease(cease) => (6, cease.number()),
            Self::Other { code, subcode } => (code, subcode),
        }
    }

    const fn from_numbers(code: u8, subcode: u8) -> Self {
        match code {
            1 => Self::Header(HeaderFault::from_number(subcode)),
            2 => Self::Open(OpenFault::from_number(subcode)),
            3 => Self::Update(UpdateFault::from_number(subcode)),
            4 => Self::HoldTimerExpired,
            5 => Self::State(StateFault::from_number(subcode)),
            6 => Self::Cease(Cease::from_number(subcode)),
            code => Self::Other { code, subcode },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    pub fault: Fault,
    pub data: Vec<u8>,
}

impl Notification {
    #[must_use]
    pub const fn of(fault: Fault) -> Self {
        Self {
            fault,
            data: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AfiSafi {
    pub afi: u16,
    pub safi: u8,
}

impl AfiSafi {
    pub const IPV4_UNICAST: Self = Self { afi: 1, safi: 1 };
    pub const EVPN: Self = Self { afi: 25, safi: 70 };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NextHopEncoding {
    pub family: AfiSafi,
    pub next_hop_afi: u16,
}

impl NextHopEncoding {
    pub const IPV4_OVER_IPV6: Self = Self {
        family: AfiSafi::IPV4_UNICAST,
        next_hop_afi: AFI_IPV6,
    };
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GracefulRestart {
    pub restarted: bool,
    pub time: u16,
    pub families: Vec<(AfiSafi, bool)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Capability {
    Multiprotocol(AfiSafi),
    RouteRefresh,
    ExtendedNextHop(Vec<NextHopEncoding>),
    GracefulRestart(GracefulRestart),
    FourOctetAs(u32),
    Other { code: u8, value: Vec<u8> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Open {
    pub my_as: u16,
    pub hold: u16,
    pub id: Ipv4Addr,
    pub capabilities: Vec<Capability>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RouteRefresh {
    pub family: AfiSafi,
    pub subtype: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Igp,
    Egp,
    Incomplete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentKind {
    Set,
    Sequence,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Segment {
    pub kind: SegmentKind,
    pub numbers: Vec<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Label(pub [u8; 3]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PrefixRoute {
    pub distinguisher: Distinguisher,
    pub segment: [u8; 10],
    pub tag: u32,
    pub block: Ipv4Net,
    pub gateway: Ipv4Addr,
    pub label: Label,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostRoute {
    pub distinguisher: Distinguisher,
    pub segment: [u8; 10],
    pub tag: u32,
    pub mac: [u8; 6],
    pub address: Option<IpAddr>,
    pub label: Label,
    pub second: Option<Label>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EvpnRoute {
    Prefix(PrefixRoute),
    Host(HostRoute),
    /// A route of another type, or a prefix route of another length than an
    /// IPv4 one's, kept as it came: passed over, and sent back unchanged.
    Other {
        kind: u8,
        value: Vec<u8>,
    },
}

// RFC 9136 3.1: a prefix route is 34 bytes for an IPv4 prefix and 58 for an IPv6 one.
pub(crate) const PREFIX_ROUTE_V4: usize = 34;
const PREFIX_ROUTE_V6: usize = 58;

impl EvpnRoute {
    /// A prefix route of neither length RFC 9136 gives it.
    #[must_use]
    pub fn is_misshapen_prefix(&self) -> bool {
        matches!(self, Self::Other { kind: PREFIX_ROUTE, value }
            if value.len() != PREFIX_ROUTE_V4 && value.len() != PREFIX_ROUTE_V6)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ipv4NextHop {
    V4(Ipv4Addr),
    V6 {
        global: Ipv6Addr,
        link_local: Option<Ipv6Addr>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MpReach {
    Ipv4 {
        next_hop: Ipv4NextHop,
        routes: Vec<Ipv4Net>,
    },
    Evpn {
        next_hop: IpAddr,
        routes: Vec<EvpnRoute>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MpUnreach {
    Ipv4(Vec<Ipv4Net>),
    Evpn(Vec<EvpnRoute>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Community {
    Target(RouteTarget),
    Encapsulation(u16),
    RouterMac([u8; 6]),
    Other([u8; 8]),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Update {
    pub withdrawn: Vec<Ipv4Net>,
    pub origin: Option<Origin>,
    pub path: Option<Vec<Segment>>,
    pub reach: Option<MpReach>,
    pub unreach: Option<MpUnreach>,
    pub communities: Vec<Community>,
    pub announced: Vec<Ipv4Net>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    Open(Open),
    Update(Update),
    Notification(Notification),
    KeepAlive,
    RouteRefresh(RouteRefresh),
}

fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

/// A length too great for the field that carries it: what would hold it is not
/// written, never written with its length cut short.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a length of {0} does not fit the field that carries it")]
pub struct TooLong(pub usize);

fn short(length: usize) -> Result<u8, TooLong> {
    u8::try_from(length).map_err(|_| TooLong(length))
}

fn wide(length: usize) -> Result<u16, TooLong> {
    u16::try_from(length).map_err(|_| TooLong(length))
}

fn put_prefix(out: &mut Vec<u8>, block: Ipv4Net) {
    let length = block.prefix_len();
    out.push(length);
    let octets = block.network().octets();
    out.extend_from_slice(
        octets
            .get(..usize::from(length.div_ceil(8)))
            .unwrap_or(&octets),
    );
}

fn put_distinguisher(out: &mut Vec<u8>, distinguisher: Distinguisher) {
    match distinguisher {
        Distinguisher::TwoOctetAs { asn, number } => {
            put_u16(out, 0);
            put_u16(out, asn);
            put_u32(out, number);
        }
        Distinguisher::Ipv4 { address, number } => {
            put_u16(out, 1);
            out.extend_from_slice(&address.octets());
            put_u16(out, number);
        }
        Distinguisher::FourOctetAs { asn, number } => {
            put_u16(out, 2);
            put_u32(out, asn);
            put_u16(out, number);
        }
        Distinguisher::Other(bytes) => out.extend_from_slice(&bytes),
    }
}

fn put_evpn(out: &mut Vec<u8>, route: &EvpnRoute) -> Result<(), TooLong> {
    let mut value = Vec::new();
    let kind = match route {
        EvpnRoute::Prefix(prefix) => {
            put_distinguisher(&mut value, prefix.distinguisher);
            value.extend_from_slice(&prefix.segment);
            put_u32(&mut value, prefix.tag);
            value.push(prefix.block.prefix_len());
            value.extend_from_slice(&prefix.block.network().octets());
            value.extend_from_slice(&prefix.gateway.octets());
            value.extend_from_slice(&prefix.label.0);
            PREFIX_ROUTE
        }
        EvpnRoute::Other { kind, value: raw } => {
            value.extend_from_slice(raw);
            *kind
        }
        EvpnRoute::Host(host) => {
            put_distinguisher(&mut value, host.distinguisher);
            value.extend_from_slice(&host.segment);
            put_u32(&mut value, host.tag);
            value.push(48);
            value.extend_from_slice(&host.mac);
            match host.address {
                None => value.push(0),
                Some(IpAddr::V4(address)) => {
                    value.push(32);
                    value.extend_from_slice(&address.octets());
                }
                Some(IpAddr::V6(address)) => {
                    value.push(128);
                    value.extend_from_slice(&address.octets());
                }
            }
            value.extend_from_slice(&host.label.0);
            if let Some(second) = host.second {
                value.extend_from_slice(&second.0);
            }
            HOST_ROUTE
        }
    };
    out.push(kind);
    out.push(short(value.len())?);
    out.extend_from_slice(&value);
    Ok(())
}

fn put_family(out: &mut Vec<u8>, family: AfiSafi) {
    put_u16(out, family.afi);
    out.push(family.safi);
}

fn put_ip(out: &mut Vec<u8>, address: IpAddr) {
    match address {
        IpAddr::V4(address) => out.extend_from_slice(&address.octets()),
        IpAddr::V6(address) => out.extend_from_slice(&address.octets()),
    }
}

fn reach_value(reach: &MpReach) -> Result<Vec<u8>, TooLong> {
    let mut value = Vec::new();
    match reach {
        MpReach::Ipv4 { next_hop, routes } => {
            put_family(&mut value, AfiSafi::IPV4_UNICAST);
            match next_hop {
                Ipv4NextHop::V4(address) => {
                    value.push(4);
                    value.extend_from_slice(&address.octets());
                }
                Ipv4NextHop::V6 {
                    global,
                    link_local: None,
                } => {
                    value.push(16);
                    value.extend_from_slice(&global.octets());
                }
                Ipv4NextHop::V6 {
                    global,
                    link_local: Some(link_local),
                } => {
                    value.push(32);
                    value.extend_from_slice(&global.octets());
                    value.extend_from_slice(&link_local.octets());
                }
            }
            value.push(0);
            for route in routes {
                put_prefix(&mut value, *route);
            }
        }
        MpReach::Evpn { next_hop, routes } => {
            put_family(&mut value, AfiSafi::EVPN);
            value.push(match next_hop {
                IpAddr::V4(_) => 4,
                IpAddr::V6(_) => 16,
            });
            put_ip(&mut value, *next_hop);
            value.push(0);
            for route in routes {
                put_evpn(&mut value, route)?;
            }
        }
    }
    Ok(value)
}

fn unreach_value(unreach: &MpUnreach) -> Result<Vec<u8>, TooLong> {
    let mut value = Vec::new();
    match unreach {
        MpUnreach::Ipv4(routes) => {
            put_family(&mut value, AfiSafi::IPV4_UNICAST);
            for route in routes {
                put_prefix(&mut value, *route);
            }
        }
        MpUnreach::Evpn(routes) => {
            put_family(&mut value, AfiSafi::EVPN);
            for route in routes {
                put_evpn(&mut value, route)?;
            }
        }
    }
    Ok(value)
}

fn community_bytes(community: Community) -> [u8; 8] {
    let mut bytes = [0u8; 8];
    let mut value = Vec::with_capacity(8);
    match community {
        Community::Target(RouteTarget::TwoOctetAs { asn, number }) => {
            value.extend_from_slice(&TWO_OCTET_TARGET);
            put_u16(&mut value, asn);
            put_u32(&mut value, number);
        }
        Community::Target(RouteTarget::FourOctetAs { asn, number }) => {
            value.extend_from_slice(&FOUR_OCTET_TARGET);
            put_u32(&mut value, asn);
            put_u16(&mut value, number);
        }
        Community::Encapsulation(tunnel) => {
            value.extend_from_slice(&ENCAPSULATION);
            put_u32(&mut value, 0);
            put_u16(&mut value, tunnel);
        }
        Community::RouterMac(mac) => {
            value.extend_from_slice(&ROUTER_MAC);
            value.extend_from_slice(&mac);
        }
        Community::Other(other) => value.extend_from_slice(&other),
    }
    for (slot, byte) in bytes.iter_mut().zip(value) {
        *slot = byte;
    }
    bytes
}

fn put_attribute(out: &mut Vec<u8>, flags: u8, kind: u8, value: &[u8]) -> Result<(), TooLong> {
    match u8::try_from(value.len()) {
        Ok(length) => {
            out.push(flags);
            out.push(kind);
            out.push(length);
        }
        Err(_) => {
            out.push(flags | EXTENDED_LENGTH);
            out.push(kind);
            put_u16(out, wide(value.len())?);
        }
    }
    out.extend_from_slice(value);
    Ok(())
}

fn update_body(update: &Update, out: &mut Vec<u8>) -> Result<(), TooLong> {
    let mut withdrawn = Vec::new();
    for route in &update.withdrawn {
        put_prefix(&mut withdrawn, *route);
    }
    put_u16(out, wide(withdrawn.len())?);
    out.extend_from_slice(&withdrawn);
    let mut attributes = Vec::new();
    if let Some(origin) = update.origin {
        let value = match origin {
            Origin::Igp => 0,
            Origin::Egp => 1,
            Origin::Incomplete => 2,
        };
        put_attribute(&mut attributes, TRANSITIVE, ORIGIN, &[value])?;
    }
    if let Some(path) = &update.path {
        let mut value = Vec::new();
        for segment in path {
            for numbers in segment.numbers.chunks(usize::from(u8::MAX)) {
                value.push(match segment.kind {
                    SegmentKind::Set => 1,
                    SegmentKind::Sequence => 2,
                });
                value.push(short(numbers.len())?);
                for number in numbers {
                    put_u32(&mut value, *number);
                }
            }
        }
        put_attribute(&mut attributes, TRANSITIVE, AS_PATH, &value)?;
    }
    if let Some(reach) = &update.reach {
        put_attribute(&mut attributes, OPTIONAL, MP_REACH, &reach_value(reach)?)?;
    }
    if let Some(unreach) = &update.unreach {
        put_attribute(
            &mut attributes,
            OPTIONAL,
            MP_UNREACH,
            &unreach_value(unreach)?,
        )?;
    }
    if !update.communities.is_empty() {
        let value: Vec<u8> = update
            .communities
            .iter()
            .flat_map(|community| community_bytes(*community))
            .collect();
        put_attribute(
            &mut attributes,
            OPTIONAL | TRANSITIVE,
            EXTENDED_COMMUNITIES,
            &value,
        )?;
    }
    put_u16(out, wide(attributes.len())?);
    out.extend_from_slice(&attributes);
    for route in &update.announced {
        put_prefix(out, *route);
    }
    Ok(())
}

fn capability_value(capability: &Capability) -> (u8, Vec<u8>) {
    let mut value = Vec::new();
    let code = match capability {
        Capability::Multiprotocol(family) => {
            put_u16(&mut value, family.afi);
            value.push(0);
            value.push(family.safi);
            MULTIPROTOCOL
        }
        Capability::RouteRefresh => REFRESH,
        Capability::ExtendedNextHop(encodings) => {
            for encoding in encodings {
                put_u16(&mut value, encoding.family.afi);
                put_u16(&mut value, u16::from(encoding.family.safi));
                put_u16(&mut value, encoding.next_hop_afi);
            }
            EXTENDED_NEXT_HOP
        }
        Capability::GracefulRestart(restart) => {
            let flags = if restart.restarted { 0x8000 } else { 0 };
            put_u16(&mut value, flags | (restart.time & 0x0fff));
            for (family, forwarding) in &restart.families {
                put_family(&mut value, *family);
                value.push(if *forwarding { 0x80 } else { 0 });
            }
            GRACEFUL_RESTART
        }
        Capability::FourOctetAs(number) => {
            put_u32(&mut value, *number);
            FOUR_OCTET_AS
        }
        Capability::Other { code, value: other } => {
            value.extend_from_slice(other);
            *code
        }
    };
    (code, value)
}

/// The capability as it is written in an OPEN: its code, length and value.
///
/// # Errors
///
/// When its value is longer than a capability's length can say.
pub fn capability_bytes(capability: &Capability) -> Result<Vec<u8>, TooLong> {
    let (code, value) = capability_value(capability);
    let mut out = vec![code, short(value.len())?];
    out.extend_from_slice(&value);
    Ok(out)
}

fn body(message: &Message, out: &mut Vec<u8>) -> Result<u8, TooLong> {
    Ok(match message {
        Message::Open(open) => {
            out.push(VERSION);
            put_u16(out, open.my_as);
            put_u16(out, open.hold);
            out.extend_from_slice(&open.id.octets());
            let mut capabilities = Vec::new();
            for capability in &open.capabilities {
                capabilities.extend(capability_bytes(capability)?);
            }
            if capabilities.is_empty() {
                out.push(0);
            } else {
                out.push(short(capabilities.len() + 2)?);
                out.push(CAPABILITIES);
                out.push(short(capabilities.len())?);
                out.extend_from_slice(&capabilities);
            }
            OPEN
        }
        Message::Update(update) => {
            update_body(update, out)?;
            UPDATE
        }
        Message::Notification(notification) => {
            let (code, subcode) = notification.fault.numbers();
            out.push(code);
            out.push(subcode);
            out.extend_from_slice(&notification.data);
            NOTIFICATION
        }
        Message::KeepAlive => KEEPALIVE,
        Message::RouteRefresh(refresh) => {
            put_u16(out, refresh.family.afi);
            out.push(refresh.subtype);
            out.push(refresh.family.safi);
            ROUTE_REFRESH
        }
    })
}

/// The message as it goes on the wire.
///
/// # Errors
///
/// When a length in it does not fit its field, or the whole is longer than a
/// message may be: nothing is written then, never a message cut short.
pub fn written(message: &Message) -> Result<Vec<u8>, TooLong> {
    let mut body_bytes = Vec::new();
    let kind = body(message, &mut body_bytes)?;
    let length = HEADER + body_bytes.len();
    if length > LONGEST {
        return Err(TooLong(length));
    }
    let mut out = Vec::with_capacity(length);
    out.extend_from_slice(&MARKER);
    put_u16(&mut out, wide(length)?);
    out.push(kind);
    out.extend_from_slice(&body_bytes);
    Ok(out)
}

/// The message as it goes on the wire, for tests, which only write what fits.
#[cfg(test)]
#[must_use]
pub fn encoded(message: &Message) -> Vec<u8> {
    written(message).expect("a message that fits")
}

#[cfg(test)]
#[path = "codec_tests.rs"]
pub(crate) mod tests;
