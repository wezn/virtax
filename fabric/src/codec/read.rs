use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use ipnet::Ipv4Net;

use super::{
    AGGREGATOR, AS_PATH, AS4_AGGREGATOR, AS4_PATH, ATOMIC_AGGREGATE, AfiSafi, CAPABILITIES,
    CLUSTER_LIST, COMMUNITIES, Capability, Community, ENCAPSULATION, EXTENDED_COMMUNITIES,
    EXTENDED_LENGTH, EXTENDED_NEXT_HOP, EvpnRoute, FOUR_OCTET_AS, FOUR_OCTET_TARGET, Fault,
    GRACEFUL_RESTART, GracefulRestart, HEADER, HOST_ROUTE, HeaderFault, HostRoute, Ipv4NextHop,
    KEEPALIVE, LARGE_COMMUNITIES, LOCAL_PREFERENCE, LONGEST, Label, MARKER, MP_REACH, MP_UNREACH,
    MULTI_EXIT, MULTIPROTOCOL, Message, MpReach, MpUnreach, NEXT_HOP, NOTIFICATION,
    NextHopEncoding, Notification, OPEN, OPTIONAL, ORIGIN, ORIGINATOR, Open, OpenFault, Origin,
    PREFIX_ROUTE, PREFIX_ROUTE_V4, PrefixRoute, REFRESH, ROUTE_REFRESH, ROUTER_MAC, RouteRefresh,
    Segment, SegmentKind, TRANSITIVE, TWO_OCTET_TARGET, UPDATE, Update, UpdateFault, VERSION,
};
use crate::wire::{Distinguisher, RouteTarget};

// RFC 4271 4: the least length of each message.
const LEAST_OPEN: usize = 29;
const LEAST_UPDATE: usize = 23;
const LEAST_NOTIFICATION: usize = 21;
const ROUTE_REFRESH_LENGTH: usize = 23;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decoded {
    Message(Message),
    Withdrawn { update: Update, why: UpdateFault },
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, count: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(count)?;
        self.0 = rest;
        Some(head)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn u8(&mut self) -> Option<u8> {
        self.array::<1>().map(|[byte]| byte)
    }

    fn u16(&mut self) -> Option<u16> {
        self.array().map(u16::from_be_bytes)
    }

    fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_be_bytes)
    }

    fn rest(&mut self) -> &'a [u8] {
        std::mem::take(&mut self.0)
    }

    const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

fn with(fault: Fault, data: &[u8]) -> Notification {
    Notification {
        fault,
        data: data.to_vec(),
    }
}

fn bad_length(length: u16) -> Notification {
    with(Fault::Header(HeaderFault::BadLength), &length.to_be_bytes())
}

/// The length of the message at the front of `buffer`, once all of it is there.
///
/// # Errors
///
/// When the header is not one: its marker or its length.
pub fn frame_length(buffer: &[u8]) -> Result<Option<usize>, Notification> {
    let mut reader = Reader(buffer);
    let (Some(marker), Some(length)) = (reader.array::<16>(), reader.u16()) else {
        return Ok(None);
    };
    if marker != MARKER {
        return Err(Notification::of(Fault::Header(
            HeaderFault::NotSynchronized,
        )));
    }
    let whole = usize::from(length);
    if !(HEADER..=LONGEST).contains(&whole) {
        return Err(bad_length(length));
    }
    Ok((buffer.len() >= whole).then_some(whole))
}

/// One whole message: what it says, or what an UPDATE says that must be taken as
/// withdrawn (RFC 7606), or the NOTIFICATION it calls for.
///
/// # Errors
///
/// The NOTIFICATION to send when the message ends the session.
pub fn decode(frame: &[u8]) -> Result<Decoded, Notification> {
    let mut reader = Reader(frame);
    let (Some(marker), Some(length), Some(kind)) =
        (reader.array::<16>(), reader.u16(), reader.u8())
    else {
        return Err(bad_length(0));
    };
    if marker != MARKER {
        return Err(Notification::of(Fault::Header(
            HeaderFault::NotSynchronized,
        )));
    }
    if usize::from(length) != frame.len() {
        return Err(bad_length(length));
    }
    let body = reader.rest();
    let whole = frame.len();
    let message = match kind {
        OPEN if whole >= LEAST_OPEN => Message::Open(open(body)?),
        UPDATE if whole >= LEAST_UPDATE => return update(body),
        NOTIFICATION if whole >= LEAST_NOTIFICATION => notification(body),
        KEEPALIVE if whole == HEADER => Message::KeepAlive,
        ROUTE_REFRESH if whole == ROUTE_REFRESH_LENGTH => {
            refresh(body).ok_or(bad_length(length))?
        }
        OPEN | UPDATE | NOTIFICATION | KEEPALIVE | ROUTE_REFRESH => {
            return Err(bad_length(length));
        }
        kind => return Err(with(Fault::Header(HeaderFault::BadType), &[kind])),
    };
    Ok(Decoded::Message(message))
}

const EXTENDED_PARAMETERS: u8 = 255;

fn open(body: &[u8]) -> Result<Open, Notification> {
    let unspecific = || Notification::of(Fault::Open(OpenFault::Unspecific));
    let mut reader = Reader(body);
    let version = reader.u8().ok_or_else(unspecific)?;
    if version != VERSION {
        return Err(with(
            Fault::Open(OpenFault::UnsupportedVersion),
            &u16::from(VERSION).to_be_bytes(),
        ));
    }
    let (Some(my_as), Some(hold), Some(id), Some(length)) =
        (reader.u16(), reader.u16(), reader.array::<4>(), reader.u8())
    else {
        return Err(unspecific());
    };
    // RFC 9072: a length of 255 then a parameter type of 255 says the parameters'
    // length is in the next two bytes, and each parameter's length in two.
    let extended = length == EXTENDED_PARAMETERS && reader.0.first() == Some(&EXTENDED_PARAMETERS);
    let length = if extended {
        reader.u8();
        reader.u16().ok_or_else(unspecific)?
    } else {
        u16::from(length)
    };
    let mut parameters = Reader(reader.take(usize::from(length)).ok_or_else(unspecific)?);
    if !reader.is_empty() {
        return Err(unspecific());
    }
    let mut capabilities = Vec::new();
    while !parameters.is_empty() {
        let kind = parameters.u8().ok_or_else(unspecific)?;
        let length = if extended {
            parameters.u16()
        } else {
            parameters.u8().map(u16::from)
        }
        .ok_or_else(unspecific)?;
        let value = parameters
            .take(usize::from(length))
            .ok_or_else(unspecific)?;
        if kind != CAPABILITIES {
            return Err(with(Fault::Open(OpenFault::UnsupportedParameter), &[kind]));
        }
        let mut listed = Reader(value);
        while !listed.is_empty() {
            let (Some(code), Some(length)) = (listed.u8(), listed.u8()) else {
                return Err(unspecific());
            };
            let value = listed.take(usize::from(length)).ok_or_else(unspecific)?;
            capabilities.push(capability(code, value));
        }
    }
    Ok(Open {
        my_as,
        hold,
        id: Ipv4Addr::from(id),
        capabilities,
    })
}

fn multiprotocol(reader: &mut Reader) -> Option<Capability> {
    let afi = reader.u16()?;
    reader.u8()?;
    let safi = reader.u8()?;
    reader
        .is_empty()
        .then_some(Capability::Multiprotocol(AfiSafi { afi, safi }))
}

fn extended_next_hop(reader: &mut Reader) -> Option<Capability> {
    let mut encodings = Vec::new();
    while !reader.is_empty() {
        let afi = reader.u16()?;
        let safi = u8::try_from(reader.u16()?).ok()?;
        let next_hop_afi = reader.u16()?;
        encodings.push(NextHopEncoding {
            family: AfiSafi { afi, safi },
            next_hop_afi,
        });
    }
    Some(Capability::ExtendedNextHop(encodings))
}

fn graceful_restart(reader: &mut Reader) -> Option<Capability> {
    let flags_and_time = reader.u16()?;
    let mut families = Vec::new();
    while !reader.is_empty() {
        let afi = reader.u16()?;
        let safi = reader.u8()?;
        let flags = reader.u8()?;
        families.push((AfiSafi { afi, safi }, flags & 0x80 != 0));
    }
    Some(Capability::GracefulRestart(GracefulRestart {
        restarted: flags_and_time & 0x8000 != 0,
        time: flags_and_time & 0x0fff,
        families,
    }))
}

fn four_octet(reader: &mut Reader) -> Option<Capability> {
    let number = reader.u32()?;
    reader.is_empty().then_some(Capability::FourOctetAs(number))
}

fn capability(code: u8, value: &[u8]) -> Capability {
    let mut reader = Reader(value);
    let read = match code {
        MULTIPROTOCOL => multiprotocol(&mut reader),
        REFRESH => value.is_empty().then_some(Capability::RouteRefresh),
        EXTENDED_NEXT_HOP => extended_next_hop(&mut reader),
        GRACEFUL_RESTART => graceful_restart(&mut reader),
        FOUR_OCTET_AS => four_octet(&mut reader),
        _ => None,
    };
    read.unwrap_or_else(|| Capability::Other {
        code,
        value: value.to_vec(),
    })
}

fn notification(body: &[u8]) -> Message {
    let mut reader = Reader(body);
    let code = reader.u8().unwrap_or(0);
    let subcode = reader.u8().unwrap_or(0);
    Message::Notification(Notification {
        fault: Fault::from_numbers(code, subcode),
        data: reader.rest().to_vec(),
    })
}

fn refresh(body: &[u8]) -> Option<Message> {
    let mut reader = Reader(body);
    let afi = reader.u16()?;
    let subtype = reader.u8()?;
    let safi = reader.u8()?;
    Some(Message::RouteRefresh(RouteRefresh {
        family: AfiSafi { afi, safi },
        subtype,
    }))
}

fn prefixes(bytes: &[u8]) -> Option<Vec<Ipv4Net>> {
    let mut reader = Reader(bytes);
    let mut blocks = Vec::new();
    while !reader.is_empty() {
        let length = reader.u8()?;
        if length > 32 {
            return None;
        }
        let mut octets = [0u8; 4];
        let given = reader.take(usize::from(length.div_ceil(8)))?;
        for (slot, byte) in octets.iter_mut().zip(given) {
            *slot = *byte;
        }
        blocks.push(Ipv4Net::new(Ipv4Addr::from(octets), length).ok()?.trunc());
    }
    Some(blocks)
}

fn distinguisher(reader: &mut Reader) -> Option<Distinguisher> {
    let bytes: [u8; 8] = reader.array()?;
    let mut inner = Reader(&bytes);
    let kind = inner.u16()?;
    Some(match kind {
        0 => Distinguisher::TwoOctetAs {
            asn: inner.u16()?,
            number: inner.u32()?,
        },
        1 => Distinguisher::Ipv4 {
            address: Ipv4Addr::from(inner.array::<4>()?),
            number: inner.u16()?,
        },
        2 => Distinguisher::FourOctetAs {
            asn: inner.u32()?,
            number: inner.u16()?,
        },
        _ => Distinguisher::Other(bytes),
    })
}

fn prefix_route(value: &[u8]) -> Option<PrefixRoute> {
    let mut reader = Reader(value);
    let distinguisher = distinguisher(&mut reader)?;
    let segment = reader.array()?;
    let tag = reader.u32()?;
    let length = reader.u8()?;
    let address = Ipv4Addr::from(reader.array::<4>()?);
    let gateway = Ipv4Addr::from(reader.array::<4>()?);
    let label = Label(reader.array()?);
    let block = Ipv4Net::new(address, length).ok()?.trunc();
    reader.is_empty().then_some(PrefixRoute {
        distinguisher,
        segment,
        tag,
        block,
        gateway,
        label,
    })
}

fn host_route(value: &[u8]) -> Option<HostRoute> {
    let mut reader = Reader(value);
    let distinguisher = distinguisher(&mut reader)?;
    let segment = reader.array()?;
    let tag = reader.u32()?;
    if reader.u8()? != 48 {
        return None;
    }
    let mac = reader.array()?;
    let address = match reader.u8()? {
        0 => None,
        32 => Some(IpAddr::V4(Ipv4Addr::from(reader.array::<4>()?))),
        128 => Some(IpAddr::V6(Ipv6Addr::from(reader.array::<16>()?))),
        _ => return None,
    };
    let label = Label(reader.array()?);
    let second = match reader.rest() {
        [] => None,
        [a, b, c] => Some(Label([*a, *b, *c])),
        _ => return None,
    };
    Some(HostRoute {
        distinguisher,
        segment,
        tag,
        mac,
        address,
        label,
        second,
    })
}

fn evpn_routes(bytes: &[u8]) -> Option<Vec<EvpnRoute>> {
    let mut reader = Reader(bytes);
    let mut routes = Vec::new();
    while !reader.is_empty() {
        let kind = reader.u8()?;
        let length = reader.u8()?;
        let value = reader.take(usize::from(length))?;
        match kind {
            PREFIX_ROUTE if value.len() == PREFIX_ROUTE_V4 => {
                routes.push(EvpnRoute::Prefix(prefix_route(value)?));
            }
            HOST_ROUTE => routes.push(EvpnRoute::Host(host_route(value)?)),
            kind => routes.push(EvpnRoute::Other {
                kind,
                value: value.to_vec(),
            }),
        }
    }
    Some(routes)
}

fn segments(value: &[u8]) -> Option<Vec<Segment>> {
    let mut reader = Reader(value);
    let mut path = Vec::new();
    while !reader.is_empty() {
        let kind = match reader.u8()? {
            1 => SegmentKind::Set,
            2 => SegmentKind::Sequence,
            _ => return None,
        };
        let count = reader.u8()?;
        if count == 0 {
            return None;
        }
        let numbers = reader
            .take(usize::from(count) * 4)?
            .as_chunks::<4>()
            .0
            .iter()
            .map(|four| u32::from_be_bytes(*four))
            .collect();
        path.push(Segment { kind, numbers });
    }
    Some(path)
}

fn community(bytes: [u8; 8]) -> Community {
    let mut reader = Reader(&bytes);
    let kind: Option<[u8; 2]> = reader.array();
    let read = match kind {
        Some(TWO_OCTET_TARGET) => reader
            .u16()
            .zip(reader.u32())
            .map(|(asn, number)| Community::Target(RouteTarget::TwoOctetAs { asn, number })),
        Some(FOUR_OCTET_TARGET) => reader
            .u32()
            .zip(reader.u16())
            .map(|(asn, number)| Community::Target(RouteTarget::FourOctetAs { asn, number })),
        Some(ENCAPSULATION) => reader
            .u32()
            .and_then(|_| reader.u16())
            .map(Community::Encapsulation),
        Some(ROUTER_MAC) => reader.array().map(Community::RouterMac),
        _ => None,
    };
    read.unwrap_or(Community::Other(bytes))
}

enum Judged {
    Taken,
    Withdraw(UpdateFault),
    Reset(Notification),
}

fn reset(fault: UpdateFault, attribute: &[u8]) -> Judged {
    Judged::Reset(with(Fault::Update(fault), attribute))
}

fn next_hop_v6(bytes: &[u8]) -> Option<(Ipv6Addr, Option<Ipv6Addr>)> {
    match bytes.len() {
        16 => Some((Ipv6Addr::from(<[u8; 16]>::try_from(bytes).ok()?), None)),
        32 => {
            let (global, local) = bytes.split_at_checked(16)?;
            Some((
                Ipv6Addr::from(<[u8; 16]>::try_from(global).ok()?),
                Some(Ipv6Addr::from(<[u8; 16]>::try_from(local).ok()?)),
            ))
        }
        _ => None,
    }
}

fn reach(update: &mut Update, value: &[u8], whole: &[u8]) -> Judged {
    let mut reader = Reader(value);
    let (Some(afi), Some(safi), Some(length)) = (reader.u16(), reader.u8(), reader.u8()) else {
        return reset(UpdateFault::OptionalAttribute, whole);
    };
    let (Some(next_hop), Some(_reserved)) = (reader.take(usize::from(length)), reader.u8()) else {
        return reset(UpdateFault::OptionalAttribute, whole);
    };
    let nlri = reader.rest();
    match (AfiSafi { afi, safi }) {
        AfiSafi::IPV4_UNICAST => {
            let Some(routes) = prefixes(nlri) else {
                return reset(UpdateFault::InvalidNetwork, whole);
            };
            let read = match next_hop.len() {
                4 => <[u8; 4]>::try_from(next_hop)
                    .ok()
                    .map(|four| Ipv4NextHop::V4(Ipv4Addr::from(four))),
                _ => next_hop_v6(next_hop)
                    .map(|(global, link_local)| Ipv4NextHop::V6 { global, link_local }),
            };
            update.reach = Some(MpReach::Ipv4 {
                next_hop: read.unwrap_or(Ipv4NextHop::V4(Ipv4Addr::UNSPECIFIED)),
                routes,
            });
            match read {
                Some(_) => Judged::Taken,
                None => Judged::Withdraw(UpdateFault::InvalidNextHop),
            }
        }
        AfiSafi::EVPN => {
            let Some(routes) = evpn_routes(nlri) else {
                return reset(UpdateFault::InvalidNetwork, whole);
            };
            let read = match next_hop.len() {
                4 => <[u8; 4]>::try_from(next_hop)
                    .ok()
                    .map(|four| IpAddr::V4(Ipv4Addr::from(four))),
                _ => next_hop_v6(next_hop).map(|(global, _)| IpAddr::V6(global)),
            };
            update.reach = Some(MpReach::Evpn {
                next_hop: read.unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
                routes,
            });
            match read {
                Some(_) => Judged::Taken,
                None => Judged::Withdraw(UpdateFault::InvalidNextHop),
            }
        }
        _ => Judged::Taken,
    }
}

fn unreach(update: &mut Update, value: &[u8], whole: &[u8]) -> Judged {
    let mut reader = Reader(value);
    let (Some(afi), Some(safi)) = (reader.u16(), reader.u8()) else {
        return reset(UpdateFault::OptionalAttribute, whole);
    };
    let nlri = reader.rest();
    let read = match (AfiSafi { afi, safi }) {
        AfiSafi::IPV4_UNICAST => prefixes(nlri).map(MpUnreach::Ipv4),
        AfiSafi::EVPN => evpn_routes(nlri).map(MpUnreach::Evpn),
        _ => return Judged::Taken,
    };
    match read {
        Some(unreach) => {
            update.unreach = Some(unreach);
            Judged::Taken
        }
        None => reset(UpdateFault::InvalidNetwork, whole),
    }
}

fn length_is(value: &[u8], fits: impl Fn(usize) -> bool) -> bool {
    fits(value.len())
}

// RFC 7606 7: each attribute's own action when it is malformed. Attributes this
// speaker has no use for are checked only as far as that action needs.
fn judge(update: &mut Update, flags: u8, kind: u8, value: &[u8], whole: &[u8]) -> Judged {
    let class = flags & (OPTIONAL | TRANSITIVE);
    let well_known = class == TRANSITIVE;
    let withdraw = Judged::Withdraw;
    match kind {
        ORIGIN => match (well_known, value) {
            (false, _) => withdraw(UpdateFault::AttributeFlags),
            (true, [0]) => {
                update.origin = Some(Origin::Igp);
                Judged::Taken
            }
            (true, [1]) => {
                update.origin = Some(Origin::Egp);
                Judged::Taken
            }
            (true, [2]) => {
                update.origin = Some(Origin::Incomplete);
                Judged::Taken
            }
            (true, [_]) => withdraw(UpdateFault::InvalidOrigin),
            (true, _) => withdraw(UpdateFault::AttributeLength),
        },
        AS_PATH => match (well_known, segments(value)) {
            (false, _) => withdraw(UpdateFault::AttributeFlags),
            (true, Some(path)) => {
                update.path = Some(path);
                Judged::Taken
            }
            (true, None) => withdraw(UpdateFault::MalformedAsPath),
        },
        NEXT_HOP if !well_known || value.len() != 4 => withdraw(UpdateFault::InvalidNextHop),
        MULTI_EXIT if class != OPTIONAL || value.len() != 4 => {
            withdraw(UpdateFault::OptionalAttribute)
        }
        COMMUNITIES if !length_is(value, |length| length.is_multiple_of(4)) => {
            withdraw(UpdateFault::OptionalAttribute)
        }
        LARGE_COMMUNITIES if !length_is(value, |length| length.is_multiple_of(12)) => {
            withdraw(UpdateFault::OptionalAttribute)
        }
        EXTENDED_COMMUNITIES => {
            if flags & OPTIONAL == 0 || !value.len().is_multiple_of(8) {
                return withdraw(UpdateFault::OptionalAttribute);
            }
            update.communities = value
                .as_chunks::<8>()
                .0
                .iter()
                .map(|eight| community(*eight))
                .collect();
            Judged::Taken
        }
        MP_REACH if class != OPTIONAL => reset(UpdateFault::AttributeFlags, whole),
        MP_REACH => reach(update, value, whole),
        MP_UNREACH if class != OPTIONAL => reset(UpdateFault::AttributeFlags, whole),
        MP_UNREACH => unreach(update, value, whole),
        NEXT_HOP | MULTI_EXIT | COMMUNITIES | LARGE_COMMUNITIES | LOCAL_PREFERENCE
        | ATOMIC_AGGREGATE | AGGREGATOR | ORIGINATOR | CLUSTER_LIST | AS4_PATH | AS4_AGGREGATOR => {
            Judged::Taken
        }
        _ if flags & OPTIONAL == 0 => reset(UpdateFault::UnrecognizedWellKnown, whole),
        _ => Judged::Taken,
    }
}

fn update(body: &[u8]) -> Result<Decoded, Notification> {
    let list = || Notification::of(Fault::Update(UpdateFault::MalformedAttributeList));
    let mut reader = Reader(body);
    let withdrawn_length = reader.u16().ok_or_else(list)?;
    let withdrawn = reader
        .take(usize::from(withdrawn_length))
        .ok_or_else(list)?;
    let attributes_length = reader.u16().ok_or_else(list)?;
    let attributes = reader
        .take(usize::from(attributes_length))
        .ok_or_else(list)?;
    let nlri = reader.rest();
    let invalid = || Notification::of(Fault::Update(UpdateFault::InvalidNetwork));
    let mut update = Update {
        withdrawn: prefixes(withdrawn).ok_or_else(invalid)?,
        announced: prefixes(nlri).ok_or_else(invalid)?,
        ..Update::default()
    };
    let mut seen = BTreeSet::new();
    let mut withdraw = None;
    let mut reader = Reader(attributes);
    while !reader.is_empty() {
        let start = reader.0;
        let (Some(flags), Some(kind)) = (reader.u8(), reader.u8()) else {
            return Err(list());
        };
        let length = if flags & EXTENDED_LENGTH == 0 {
            reader.u8().map(usize::from)
        } else {
            reader.u16().map(usize::from)
        };
        let Some(value) = length.and_then(|length| reader.take(length)) else {
            return Err(with(Fault::Update(UpdateFault::AttributeLength), start));
        };
        let whole = start.get(..start.len() - reader.0.len()).unwrap_or(start);
        if !seen.insert(kind) {
            if matches!(kind, MP_REACH | MP_UNREACH) {
                return Err(with(
                    Fault::Update(UpdateFault::MalformedAttributeList),
                    whole,
                ));
            }
            continue;
        }
        match judge(&mut update, flags, kind, value, whole) {
            Judged::Taken => {}
            Judged::Withdraw(why) => {
                withdraw.get_or_insert(why);
            }
            Judged::Reset(notification) => return Err(notification),
        }
    }
    Ok(match withdraw {
        Some(why) => Decoded::Withdrawn { update, why },
        None => Decoded::Message(Message::Update(update)),
    })
}
