use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use ipnet::Ipv4Net;

use crate::codec::{
    Community, EvpnRoute, Ipv4NextHop, LONGEST, Label, Message, MpReach, MpUnreach, Origin,
    PrefixRoute, Segment, SegmentKind, Update, written,
};
use crate::config::{AsNumber, EndpointAddress};

/// The most export targets one UPDATE can carry beside a prefix route: what a
/// message of 4096 bytes fits. Not what a network may name, which is the names'
/// MOST_TARGETS (16).
pub const TARGETS_A_MESSAGE_FITS: usize = 400;
// RFC 9012 and IANA: the BGP tunnel encapsulation type of VXLAN.
const VXLAN: u16 = 8;

pub use virtax_fabric_names::{NotARouteTarget, NotAVni, RouteTarget, Vni};

/// A routed network's number as the label of a route.
pub trait Labelled: Sized {
    fn label(self) -> Label;
    fn from_label(label: Label) -> Option<Self>;
}

impl Labelled for Vni {
    fn label(self) -> Label {
        Label(self.octets())
    }

    fn from_label(Label(octets): Label) -> Option<Self> {
        Self::from_octets(octets)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Targets(BTreeSet<RouteTarget>);

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a network has at most 400 route targets, so that one of its routes fits in one message")]
pub struct TooManyTargets;

impl Targets {
    /// # Errors
    ///
    /// When there are more than [`TARGETS_A_MESSAGE_FITS`].
    pub fn new(targets: BTreeSet<RouteTarget>) -> Result<Self, TooManyTargets> {
        if targets.len() > TARGETS_A_MESSAGE_FITS {
            return Err(TooManyTargets);
        }
        Ok(Self(targets))
    }

    #[must_use]
    pub const fn get(&self) -> &BTreeSet<RouteTarget> {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RouterAddress([u8; 6]);

impl RouterAddress {
    #[must_use]
    pub const fn new(octets: [u8; 6]) -> Self {
        Self(octets)
    }

    #[must_use]
    pub const fn octets(self) -> [u8; 6] {
        self.0
    }
}

impl fmt::Display for RouterAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [a, b, c, d, e, g] = self.0;
        write!(f, "{a:02x}:{b:02x}:{c:02x}:{d:02x}:{e:02x}:{g:02x}")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Mark(u16);

impl Mark {
    #[must_use]
    pub const fn new(number: u16) -> Self {
        Self(number)
    }

    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Own {
    pub as_number: AsNumber,
    pub endpoint: EndpointAddress,
    pub router: RouterAddress,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Prefix {
    pub mark: Mark,
    pub vni: Vni,
    pub block: Ipv4Net,
    pub targets: Targets,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Family {
    Ipv4,
    Evpn,
}

fn packed<T>(items: &[T], build: impl Fn(&[T]) -> Update) -> Vec<Message> {
    let length =
        |update: Update| written(&Message::Update(update)).map_or(usize::MAX, |bytes| bytes.len());
    let mut messages = Vec::new();
    let mut rest = items;
    while let Some(first) = rest.get(..1) {
        let one = length(build(first));
        let each = rest
            .get(..2)
            .map_or(1, |two| length(build(two)).saturating_sub(one).max(1));
        let mut count = (LONGEST.saturating_sub(one) / each + 1).clamp(1, rest.len());
        let mut update = build(rest.get(..count).unwrap_or(first));
        while count > 1 && length(update.clone()) > LONGEST {
            count -= 1;
            update = build(rest.get(..count).unwrap_or(first));
        }
        messages.push(Message::Update(update));
        rest = rest.get(count..).unwrap_or_default();
    }
    messages
}

fn ours(as_number: AsNumber) -> Update {
    Update {
        origin: Some(Origin::Igp),
        path: Some(vec![Segment {
            kind: SegmentKind::Sequence,
            numbers: vec![as_number.get()],
        }]),
        ..Update::default()
    }
}

fn distinguisher(endpoint: EndpointAddress, mark: Mark) -> Distinguisher {
    Distinguisher::Ipv4 {
        address: endpoint.get(),
        number: mark.get(),
    }
}

fn prefix_route(endpoint: EndpointAddress, prefix: &Prefix) -> EvpnRoute {
    EvpnRoute::Prefix(PrefixRoute {
        distinguisher: distinguisher(endpoint, prefix.mark),
        segment: [0; 10],
        tag: 0,
        block: prefix.block,
        gateway: Ipv4Addr::UNSPECIFIED,
        label: prefix.vni.label(),
    })
}

/// Our endpoint, reached by the link's own address, written as the switches
/// write theirs: the 32-byte next hop with the link-local address in both
/// halves. The 16-byte form would be read as a global address (RFC 8950) holding
/// a link-local one, the very thing to avoid; FRR takes both.
#[must_use]
pub fn announce_endpoint(own: Own, next_hop: Ipv6Addr) -> Message {
    Message::Update(Update {
        reach: Some(MpReach::Ipv4 {
            next_hop: Ipv4NextHop::V6 {
                global: next_hop,
                link_local: Some(next_hop),
            },
            routes: vec![Ipv4Net::from(own.endpoint.get())],
        }),
        ..ours(own.as_number)
    })
}

fn announcing(own: Own, targets: &Targets, chunk: &[&Prefix]) -> Update {
    let mut communities: Vec<Community> = targets
        .get()
        .iter()
        .map(|target| Community::Target(*target))
        .collect();
    communities.push(Community::Encapsulation(VXLAN));
    communities.push(Community::RouterMac(own.router.octets()));
    Update {
        reach: Some(MpReach::Evpn {
            next_hop: IpAddr::V4(own.endpoint.get()),
            routes: chunk
                .iter()
                .map(|prefix| prefix_route(own.endpoint, prefix))
                .collect(),
        }),
        communities,
        ..ours(own.as_number)
    }
}

#[must_use]
pub fn announce(own: Own, prefixes: &[Prefix]) -> Vec<Message> {
    let mut by_targets: BTreeMap<&Targets, Vec<&Prefix>> = BTreeMap::new();
    for prefix in prefixes {
        by_targets.entry(&prefix.targets).or_default().push(prefix);
    }
    by_targets
        .into_iter()
        .flat_map(|(targets, prefixes)| packed(&prefixes, |chunk| announcing(own, targets, chunk)))
        .collect()
}

#[must_use]
pub fn withdraw(endpoint: EndpointAddress, prefixes: &[Prefix]) -> Vec<Message> {
    packed(prefixes, |chunk| Update {
        unreach: Some(MpUnreach::Evpn(
            chunk
                .iter()
                .map(|prefix| prefix_route(endpoint, prefix))
                .collect(),
        )),
        ..Update::default()
    })
}

#[must_use]
pub fn end_of_rib(family: Family) -> Message {
    Message::Update(match family {
        Family::Ipv4 => Update::default(),
        Family::Evpn => Update {
            unreach: Some(MpUnreach::Evpn(vec![])),
            ..Update::default()
        },
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Distinguisher {
    TwoOctetAs { asn: u16, number: u32 },
    Ipv4 { address: Ipv4Addr, number: u16 },
    FourOctetAs { asn: u32, number: u16 },
    Other([u8; 8]),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum EvpnKey {
    Prefix {
        distinguisher: Distinguisher,
        tag: u32,
        block: Ipv4Net,
    },
    Host {
        distinguisher: Distinguisher,
        tag: u32,
        router: RouterAddress,
        address: Ipv4Addr,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Way {
    pub next_hop: Ipv6Addr,
    pub path_length: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reach {
    pub block: Ipv4Net,
    pub vni: Vni,
    pub endpoint: Ipv4Addr,
    pub router: RouterAddress,
    pub targets: BTreeSet<RouteTarget>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Endpoint { block: Ipv4Net, way: Option<Way> },
    Evpn { key: EvpnKey, reach: Option<Reach> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Heard {
    EndOfRib(Family),
    Changes(Vec<Change>),
}

struct Attributes {
    path_length: usize,
    usable: bool,
    targets: BTreeSet<RouteTarget>,
    router: Option<RouterAddress>,
}

fn segment_length(segment: &Segment) -> usize {
    match segment.kind {
        SegmentKind::Sequence => segment.numbers.len(),
        SegmentKind::Set => usize::from(!segment.numbers.is_empty()),
    }
}

// AS4_PATH is never read: a peer must offer four-octet numbers (the session refuses
// one that does not), so its AS_PATH carries every number whole. Our own number in
// the path refuses nothing: a cluster may give every host one number, no loop forms
// through a host that passes nothing on, and what is our own is told by our endpoint
// (rib.rs), never by the number.
fn attributes_of(update: &Update, peer: AsNumber) -> Attributes {
    let path = update.path.as_deref().unwrap_or_default();
    let from_peer = path.first().is_some_and(|first| {
        first.kind == SegmentKind::Sequence && first.numbers.first() == Some(&peer.get())
    });
    let mut targets = BTreeSet::new();
    let mut router = None;
    for community in &update.communities {
        match community {
            Community::Target(target) => {
                targets.insert(*target);
            }
            Community::RouterMac(mac) => router = Some(RouterAddress(*mac)),
            Community::Encapsulation(_) | Community::Other(_) => {}
        }
    }
    Attributes {
        path_length: path.iter().map(segment_length).sum(),
        usable: update.origin.is_some() && update.path.is_some() && from_peer,
        targets,
        router,
    }
}

fn evpn_key(route: &EvpnRoute) -> Option<(EvpnKey, Option<(Ipv4Net, Vni)>)> {
    match route {
        EvpnRoute::Prefix(prefix) => {
            let interfaceless = prefix.gateway.is_unspecified() && prefix.segment == [0; 10];
            Some((
                EvpnKey::Prefix {
                    distinguisher: prefix.distinguisher,
                    tag: prefix.tag,
                    block: prefix.block,
                },
                Vni::from_label(prefix.label)
                    .filter(|_| interfaceless)
                    .map(|vni| (prefix.block, vni)),
            ))
        }
        EvpnRoute::Host(host) => match host.address {
            Some(IpAddr::V4(address)) => Some((
                EvpnKey::Host {
                    distinguisher: host.distinguisher,
                    tag: host.tag,
                    router: RouterAddress(host.mac),
                    address,
                },
                host.second
                    .and_then(Vni::from_label)
                    .map(|vni| (Ipv4Net::from(address), vni)),
            )),
            Some(IpAddr::V6(_)) | None => None,
        },
        EvpnRoute::Other { .. } => None,
    }
}

fn is_end_of_rib(update: &Update) -> Option<Family> {
    let bare = update.withdrawn.is_empty()
        && update.announced.is_empty()
        && update.origin.is_none()
        && update.path.is_none()
        && update.reach.is_none()
        && update.communities.is_empty();
    match &update.unreach {
        None if bare => Some(Family::Ipv4),
        Some(MpUnreach::Evpn(routes)) if bare && routes.is_empty() => Some(Family::Evpn),
        _ => None,
    }
}

fn withdrawn_evpn(routes: &[EvpnRoute]) -> impl Iterator<Item = Change> + '_ {
    routes
        .iter()
        .filter_map(evpn_key)
        .map(|(key, _)| Change::Evpn { key, reach: None })
}

/// What an UPDATE from the peer of number `peer` says. A route without ORIGIN, or
/// whose AS_PATH does not begin with the peer's number (RFC 4271 6.3), is taken as
/// withdrawn (RFC 7606 3(d), 7.2). Our own number in the path refuses nothing.
#[must_use]
pub fn hear(update: &Update, peer: AsNumber) -> Heard {
    if let Some(family) = is_end_of_rib(update) {
        return Heard::EndOfRib(family);
    }
    let read = attributes_of(update, peer);
    let endpoint = |block: &Ipv4Net, way: Option<Way>| Change::Endpoint { block: *block, way };
    let mut changes: Vec<Change> = update
        .withdrawn
        .iter()
        .chain(&update.announced)
        .map(|block| endpoint(block, None))
        .collect();
    match &update.unreach {
        Some(MpUnreach::Ipv4(routes)) => {
            changes.extend(routes.iter().map(|block| endpoint(block, None)));
        }
        Some(MpUnreach::Evpn(routes)) => changes.extend(withdrawn_evpn(routes)),
        None => {}
    }
    match &update.reach {
        Some(MpReach::Ipv4 { next_hop, routes }) => {
            let hop = match next_hop {
                Ipv4NextHop::V6 {
                    link_local: Some(local),
                    ..
                } => Some(*local),
                Ipv4NextHop::V6 { global, .. } => Some(*global),
                Ipv4NextHop::V4(_) => None,
            };
            for block in routes {
                let way = hop.filter(|_| read.usable).map(|next_hop| Way {
                    next_hop,
                    path_length: read.path_length,
                });
                changes.push(endpoint(block, way));
            }
        }
        Some(MpReach::Evpn { next_hop, routes }) => {
            let from = match next_hop {
                IpAddr::V4(endpoint) => Some(*endpoint),
                IpAddr::V6(_) => None,
            };
            for route in routes {
                let Some((key, reached)) = evpn_key(route) else {
                    continue;
                };
                let reach = match (reached, read.router, from) {
                    (Some((block, vni)), Some(router), Some(endpoint)) if read.usable => {
                        Some(Reach {
                            block,
                            vni,
                            endpoint,
                            router,
                            targets: read.targets.clone(),
                        })
                    }
                    _ => None,
                };
                changes.push(Change::Evpn { key, reach });
            }
        }
        None => {}
    }
    Heard::Changes(changes)
}

/// Every route an UPDATE names, as withdrawn: what RFC 7606 asks of an UPDATE
/// with an attribute that cannot be taken.
#[must_use]
pub fn withdrawn(update: &Update) -> Vec<Change> {
    let endpoint = |block: &Ipv4Net| Change::Endpoint {
        block: *block,
        way: None,
    };
    let mut changes: Vec<Change> = update
        .withdrawn
        .iter()
        .chain(&update.announced)
        .map(endpoint)
        .collect();
    match &update.unreach {
        Some(MpUnreach::Ipv4(routes)) => changes.extend(routes.iter().map(endpoint)),
        Some(MpUnreach::Evpn(routes)) => changes.extend(withdrawn_evpn(routes)),
        None => {}
    }
    match &update.reach {
        Some(MpReach::Ipv4 { routes, .. }) => changes.extend(routes.iter().map(endpoint)),
        Some(MpReach::Evpn { routes, .. }) => changes.extend(withdrawn_evpn(routes)),
        None => {}
    }
    changes
}

#[cfg(test)]
#[path = "wire_tests.rs"]
mod tests;
