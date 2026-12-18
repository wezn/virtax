use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::net::Ipv4Addr;
use std::path::Path;

use aya::maps::lpm_trie::{Key, LpmTrie};
use aya::maps::{HashMap, MapData, MapError};
use ipnet::Ipv4Net;
use netlink_packet_core::{NLM_F_ACK, NLM_F_CREATE, NLM_F_DUMP, NLM_F_REPLACE};
use netlink_packet_route::address::{AddressAttribute, AddressMessage};
use netlink_packet_route::link::{InfoKind, LinkAttribute, LinkFlags, LinkInfo, LinkMessage};
use netlink_packet_route::route::{
    RouteAddress, RouteAttribute, RouteMessage, RouteNextHop, RouteProtocol, RouteScope, RouteType,
    RouteVia,
};
use netlink_packet_route::{AddressFamily, RouteNetlinkMessage};
use virtax_fabric_maps::{
    ENDPOINTS, ENDPOINTS_SHAPE, LEARNED, LEARNED_SHAPE, MOST_WAYS, Reached, Shape, Way, Ways,
};

use crate::config::{Card, Cards, EndpointAddress, Link, Master};
use crate::netlink::Netlink;
use crate::reconcile::{FarEndpoints, Learned, Table};
use crate::rib::{Hops, Reaching};
use crate::wire::{RouterAddress, Vni};

pub const PROTOCOL: u8 = 158;
// A replace matches destination, TOS and metric but not protocol: a metric of our
// own keeps an operator's route to the same block from being overwritten.
pub const METRIC: u32 = 1580;
const MAIN: u8 = 254;

pub struct KernelTable {
    netlink: Netlink,
    source: EndpointAddress,
}

impl KernelTable {
    /// # Errors
    ///
    /// When the kernel refuses a routing netlink socket.
    pub fn open(source: EndpointAddress) -> io::Result<Self> {
        Ok(Self {
            netlink: Netlink::open()?,
            source,
        })
    }

    fn message(block: Ipv4Net) -> RouteMessage {
        let mut message = RouteMessage::default();
        message.header.address_family = AddressFamily::Inet;
        message.header.destination_prefix_length = block.prefix_len();
        message.header.table = MAIN;
        message.header.protocol = RouteProtocol::Other(PROTOCOL);
        message.header.scope = RouteScope::Universe;
        message.header.kind = RouteType::Unicast;
        message
            .attributes
            .push(RouteAttribute::Destination(RouteAddress::Inet(
                block.network(),
            )));
        message.attributes.push(RouteAttribute::Priority(METRIC));
        message
    }
}

fn is_ours(route: &RouteMessage) -> bool {
    route.header.protocol == RouteProtocol::Other(PROTOCOL)
        && route.header.table == MAIN
        && route
            .attributes
            .iter()
            .any(|attribute| matches!(attribute, RouteAttribute::Priority(METRIC)))
}

fn hops_of(route: &RouteMessage) -> Hops {
    let mut hops = Hops::new();
    let mut index = None;
    let mut via = None;
    for attribute in &route.attributes {
        match attribute {
            RouteAttribute::Oif(oif) => index = Some(*oif),
            RouteAttribute::Via(RouteVia::Inet6(address)) => via = Some(*address),
            RouteAttribute::MultiPath(next_hops) => {
                for next_hop in next_hops {
                    let address =
                        next_hop
                            .attributes
                            .iter()
                            .find_map(|attribute| match attribute {
                                RouteAttribute::Via(RouteVia::Inet6(address)) => Some(*address),
                                _ => None,
                            });
                    if let Some(address) = address {
                        hops.insert((next_hop.interface_index, address));
                    }
                }
            }
            _ => {}
        }
    }
    if let (Some(index), Some(via)) = (index, via) {
        hops.insert((index, via));
    }
    hops
}

fn destination(route: &RouteMessage) -> Option<Ipv4Net> {
    let address = route
        .attributes
        .iter()
        .find_map(|attribute| match attribute {
            RouteAttribute::Destination(RouteAddress::Inet(address)) => Some(*address),
            _ => None,
        })?;
    Ipv4Net::new(address, route.header.destination_prefix_length).ok()
}

impl Table for KernelTable {
    fn read(&mut self) -> io::Result<BTreeMap<Ipv4Net, Hops>> {
        let mut request = RouteMessage::default();
        request.header.address_family = AddressFamily::Inet;
        let answers = self
            .netlink
            .call(RouteNetlinkMessage::GetRoute(request), NLM_F_DUMP)?;
        Ok(answers
            .into_iter()
            .filter_map(|answer| match answer {
                RouteNetlinkMessage::NewRoute(route) if is_ours(&route) => {
                    Some((destination(&route)?, hops_of(&route)))
                }
                _ => None,
            })
            .collect())
    }

    fn put(&mut self, block: Ipv4Net, hops: &Hops) -> io::Result<()> {
        let mut message = Self::message(block);
        message
            .attributes
            .push(RouteAttribute::PrefSource(RouteAddress::Inet(
                self.source.get(),
            )));
        message.attributes.push(RouteAttribute::MultiPath(
            hops.iter()
                .map(|(index, address)| {
                    let mut next_hop = RouteNextHop::default();
                    next_hop.interface_index = *index;
                    next_hop
                        .attributes
                        .push(RouteAttribute::Via(RouteVia::Inet6(*address)));
                    next_hop
                })
                .collect(),
        ));
        self.netlink
            .call(
                RouteNetlinkMessage::NewRoute(message),
                NLM_F_ACK | NLM_F_CREATE | NLM_F_REPLACE,
            )
            .map(drop)
    }

    fn take(&mut self, block: Ipv4Net) -> io::Result<()> {
        match self.netlink.call(
            RouteNetlinkMessage::DelRoute(Self::message(block)),
            NLM_F_ACK,
        ) {
            Err(error) if error.raw_os_error() == Some(libc::ESRCH) => Ok(()),
            other => other.map(drop),
        }
    }
}

pub struct LearnedMap {
    map: LpmTrie<MapData, Reached, Ways>,
    id: u32,
}

fn not_open(error: MapError) -> io::Error {
    io::Error::other(error)
}

/// A map the worker's loader makes and pins, and the speaker makes in the same
/// shape when the loader has not.
pub trait PinnedMap: Sized {
    const NAME: &'static str;

    /// # Errors
    ///
    /// When the data is not a map of this shape.
    fn of(data: MapData) -> io::Result<Self>;

    fn id(&self) -> u32;

    /// # Errors
    ///
    /// When the kernel refuses the map or its pin.
    fn make(pins: &Path) -> io::Result<Self>;

    /// # Errors
    ///
    /// When the map is not pinned there yet, or is not of its shape.
    fn open(pins: &Path) -> io::Result<Self> {
        Self::of(MapData::from_pin(pins.join(Self::NAME)).map_err(not_open)?)
    }
}

fn made(pins: &Path, shape: Shape) -> io::Result<MapData> {
    let made = aya_obj::Map::new_from_params(
        shape.kind,
        shape.key,
        shape.value,
        shape.entries,
        shape.flags,
    );
    let data = MapData::create(made, shape.name, None).map_err(not_open)?;
    data.pin(pins.join(shape.name)).map_err(io::Error::other)?;
    Ok(data)
}

/// The id of `data` once it is a map of `shape`, judged as the worker's
/// loader judges it.
fn judged(data: &MapData, shape: Shape) -> io::Result<u32> {
    let info = data.info().map_err(not_open)?;
    shape.judge_map(&info).map_err(|unlike| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "the pinned map {} is of another shape: its {} is {}, not {}",
                shape.name, unlike.property, unlike.actual, unlike.expected
            ),
        )
    })?;
    Ok(info.id())
}

impl PinnedMap for LearnedMap {
    const NAME: &'static str = LEARNED;

    fn of(data: MapData) -> io::Result<Self> {
        let id = judged(&data, LEARNED_SHAPE)?;
        let map = LpmTrie::try_from(aya::maps::Map::LpmTrie(data)).map_err(not_open)?;
        Ok(Self { map, id })
    }

    fn id(&self) -> u32 {
        self.id
    }

    fn make(pins: &Path) -> io::Result<Self> {
        Self::of(made(pins, LEARNED_SHAPE)?)
    }
}

pub struct EndpointsMap {
    map: HashMap<MapData, [u8; 4], u8>,
    id: u32,
}

impl PinnedMap for EndpointsMap {
    const NAME: &'static str = ENDPOINTS;

    fn of(data: MapData) -> io::Result<Self> {
        let id = judged(&data, ENDPOINTS_SHAPE)?;
        let map = HashMap::try_from(aya::maps::Map::HashMap(data)).map_err(not_open)?;
        Ok(Self { map, id })
    }

    fn id(&self) -> u32 {
        self.id
    }

    fn make(pins: &Path) -> io::Result<Self> {
        Self::of(made(pins, ENDPOINTS_SHAPE)?)
    }
}

// A full hash map refuses a new key with E2BIG, a full LPM trie with ENOSPC.
fn refused(error: MapError, most: u32) -> io::Error {
    if let MapError::SyscallError(aya::sys::SyscallError { io_error, .. }) = &error
        && matches!(io_error.raw_os_error(), Some(libc::E2BIG | libc::ENOSPC))
    {
        return io::Error::new(
            io::ErrorKind::StorageFull,
            format!("the map is full, at {most} entries"),
        );
    }
    not_open(error)
}

impl FarEndpoints for EndpointsMap {
    fn read(&mut self) -> io::Result<BTreeSet<Ipv4Addr>> {
        self.map
            .keys()
            .map(|key| key.map(Ipv4Addr::from).map_err(not_open))
            .collect()
    }

    fn put(&mut self, endpoint: Ipv4Addr) -> io::Result<()> {
        self.map
            .insert(&endpoint.octets(), &1, 0)
            .map_err(|error| refused(error, ENDPOINTS_SHAPE.entries))
    }

    fn take(&mut self, endpoint: Ipv4Addr) -> io::Result<()> {
        match self.map.remove(&endpoint.octets()) {
            Err(MapError::KeyNotFound) | Ok(()) => Ok(()),
            Err(error) => Err(not_open(error)),
        }
    }

    fn renewed(&mut self) -> io::Result<bool> {
        Ok(false)
    }
}

fn key(vni: Vni, block: Ipv4Net) -> Key<Reached> {
    Key::new(
        32 + u32::from(block.prefix_len()),
        Reached {
            vni: vni.get(),
            address: block.network().octets(),
        },
    )
}

fn ways_of(reaching: &BTreeSet<Reaching>) -> Ways {
    let mut ways = Ways::default();
    for (slot, reaching) in ways.ways.iter_mut().zip(reaching.iter().take(MOST_WAYS)) {
        *slot = Way {
            endpoint: reaching.endpoint.octets(),
            router: reaching.router.octets(),
            _pad: [0; 2],
        };
    }
    ways.count = u32::try_from(reaching.len().min(MOST_WAYS)).unwrap_or(0);
    ways
}

impl Learned for LearnedMap {
    fn read(&mut self) -> io::Result<BTreeMap<(Vni, Ipv4Net), BTreeSet<Reaching>>> {
        let mut read = BTreeMap::new();
        for entry in self.map.iter() {
            let (key, ways) = entry.map_err(not_open)?;
            let data = key.data();
            let (Ok(vni), Ok(block)) = (
                Vni::new(data.vni),
                Ipv4Net::new(
                    Ipv4Addr::from(data.address),
                    u8::try_from(key.prefix_len().saturating_sub(32)).unwrap_or(32),
                ),
            ) else {
                continue;
            };
            let count = usize::try_from(ways.count).unwrap_or(0).min(MOST_WAYS);
            let reaching = ways.ways[..count]
                .iter()
                .map(|way| Reaching {
                    endpoint: Ipv4Addr::from(way.endpoint),
                    router: RouterAddress::new(way.router),
                })
                .collect();
            read.insert((vni, block), reaching);
        }
        Ok(read)
    }

    fn put(
        &mut self,
        (vni, block): (Vni, Ipv4Net),
        reaching: &BTreeSet<Reaching>,
    ) -> io::Result<()> {
        self.map
            .insert(&key(vni, block), &ways_of(reaching), 0)
            .map_err(|error| refused(error, LEARNED_SHAPE.entries))
    }

    fn take(&mut self, (vni, block): (Vni, Ipv4Net)) -> io::Result<()> {
        match self.map.remove(&key(vni, block)) {
            Err(MapError::KeyNotFound) | Ok(()) => Ok(()),
            Err(error) => Err(not_open(error)),
        }
    }
    fn renewed(&mut self) -> io::Result<bool> {
        Ok(false)
    }
}

#[derive(Clone, Debug)]
struct HostCard {
    name: String,
    master: Option<u32>,
    kind: Option<Master>,
    up: bool,
}

#[derive(Clone, Debug, Default)]
pub struct HostCards {
    cards: BTreeMap<u32, HostCard>,
    addresses: BTreeMap<u32, Vec<Ipv4Addr>>,
}

fn kind_of(link: &LinkMessage) -> Option<Master> {
    link.attributes
        .iter()
        .find_map(|attribute| match attribute {
            LinkAttribute::LinkInfo(infos) => infos.iter().find_map(|info| match info {
                LinkInfo::Kind(InfoKind::Bond) => Some(Master::Bond),
                LinkInfo::Kind(InfoKind::Bridge) => Some(Master::Bridge),
                LinkInfo::Kind(_) => Some(Master::Other),
                _ => None,
            }),
            _ => None,
        })
}

impl HostCards {
    /// # Errors
    ///
    /// When the host's cards or addresses cannot be read.
    pub fn read() -> io::Result<Self> {
        let mut netlink = Netlink::open()?;
        let links = netlink.call(
            RouteNetlinkMessage::GetLink(LinkMessage::default()),
            NLM_F_DUMP,
        )?;
        let cards = links
            .into_iter()
            .filter_map(|answer| match answer {
                RouteNetlinkMessage::NewLink(link) => {
                    let name = link
                        .attributes
                        .iter()
                        .find_map(|attribute| match attribute {
                            LinkAttribute::IfName(name) => Some(name.clone()),
                            _ => None,
                        })?;
                    let master = link
                        .attributes
                        .iter()
                        .find_map(|attribute| match attribute {
                            LinkAttribute::Controller(index) => Some(*index),
                            _ => None,
                        });
                    let card = HostCard {
                        name,
                        master,
                        kind: kind_of(&link),
                        up: link.header.flags.contains(LinkFlags::Up),
                    };
                    Some((link.header.index, card))
                }
                _ => None,
            })
            .collect();
        let mut request = AddressMessage::default();
        request.header.family = AddressFamily::Inet;
        let mut addresses: BTreeMap<u32, Vec<Ipv4Addr>> = BTreeMap::new();
        for answer in netlink.call(RouteNetlinkMessage::GetAddress(request), NLM_F_DUMP)? {
            if let RouteNetlinkMessage::NewAddress(address) = answer {
                for attribute in &address.attributes {
                    if let AddressAttribute::Local(std::net::IpAddr::V4(local)) = attribute {
                        addresses
                            .entry(address.header.index)
                            .or_default()
                            .push(*local);
                    }
                }
            }
        }
        Ok(Self { cards, addresses })
    }

    fn find(&self, link: &Link) -> Option<(u32, &HostCard)> {
        self.cards
            .iter()
            .find(|(_, card)| card.name == link.as_str())
            .map(|(index, card)| (*index, card))
    }

    #[must_use]
    pub fn holds(&self, address: Ipv4Addr) -> bool {
        self.addresses
            .values()
            .any(|addresses| addresses.contains(&address))
    }

    #[must_use]
    pub fn is_up(&self, link: &Link) -> bool {
        self.find(link).is_some_and(|(_, card)| card.up)
    }
}

impl Cards for HostCards {
    fn card(&self, link: &Link) -> Option<Card> {
        let (index, card) = self.find(link)?;
        let master = card.master.map(|master| {
            self.cards
                .get(&master)
                .and_then(|master| master.kind)
                .unwrap_or(Master::Other)
        });
        Some(Card {
            master,
            addresses: self.addresses.get(&index).cloned().unwrap_or_default(),
        })
    }
}

/// A pinned map opened when first needed, and again when its pin changes.
pub struct Lazy<M> {
    pins: std::path::PathBuf,
    map: Option<M>,
}

pub type LazyLearned = Lazy<LearnedMap>;
pub type LazyEndpoints = Lazy<EndpointsMap>;

impl<M: PinnedMap> Lazy<M> {
    #[must_use]
    pub const fn new(pins: std::path::PathBuf) -> Self {
        Self { pins, map: None }
    }

    fn map(&mut self) -> io::Result<&mut M> {
        if self.map.is_none() {
            self.map = Some(M::open(&self.pins)?);
        }
        self.map
            .as_mut()
            .ok_or_else(|| io::Error::other(format!("{} is not there", M::NAME)))
    }

    fn renew(&mut self) -> io::Result<bool> {
        let pin = self.pins.join(M::NAME);
        let pinned = match MapData::from_pin(&pin) {
            Ok(data) => data,
            Err(_) if !pin.exists() && self.pins.exists() => {
                self.map = Some(M::make(&self.pins)?);
                tracing::warn!(pin = %pin.display(), "the map was not pinned: the speaker made it");
                return Ok(true);
            }
            Err(error) => {
                self.map = None;
                return Err(not_open(error));
            }
        };
        let id = pinned.info().map_err(not_open)?.id();
        if self.map.as_ref().is_some_and(|map| map.id() == id) {
            return Ok(false);
        }
        match M::of(pinned) {
            Ok(map) => {
                self.map = Some(map);
                Ok(true)
            }
            Err(error) => {
                self.map = None;
                Err(io::Error::other(format!(
                    "the map pinned at {} is not of this build's shape: {error}",
                    pin.display()
                )))
            }
        }
    }
}

impl Learned for Lazy<LearnedMap> {
    fn read(&mut self) -> io::Result<BTreeMap<(Vni, Ipv4Net), BTreeSet<Reaching>>> {
        match self.map() {
            Ok(map) => map.read(),
            Err(_) => Ok(BTreeMap::new()),
        }
    }

    fn put(&mut self, key: (Vni, Ipv4Net), ways: &BTreeSet<Reaching>) -> io::Result<()> {
        self.map()?.put(key, ways)
    }

    fn take(&mut self, key: (Vni, Ipv4Net)) -> io::Result<()> {
        self.map()?.take(key)
    }

    fn renewed(&mut self) -> io::Result<bool> {
        self.renew()
    }
}

impl FarEndpoints for Lazy<EndpointsMap> {
    fn read(&mut self) -> io::Result<BTreeSet<Ipv4Addr>> {
        match self.map() {
            Ok(map) => map.read(),
            Err(_) => Ok(BTreeSet::new()),
        }
    }

    fn put(&mut self, endpoint: Ipv4Addr) -> io::Result<()> {
        self.map()?.put(endpoint)
    }

    fn take(&mut self, endpoint: Ipv4Addr) -> io::Result<()> {
        self.map()?.take(endpoint)
    }

    fn renewed(&mut self) -> io::Result<bool> {
        self.renew()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Advertised {
    DefaultRoute,
    Address,
    OnLinkRoutes,
    Routes,
    Mtu,
    HopLimit,
}

impl fmt::Display for Advertised {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::DefaultRoute => "a default route (accept_ra_defrtr)",
            Self::Address => "an address (autoconf)",
            Self::OnLinkRoutes => "routes to its prefixes (accept_ra_pinfo)",
            Self::Routes => "routes it names (accept_ra_rt_info_max_plen)",
            Self::Mtu => "its IPv6 MTU (accept_ra_mtu)",
            Self::HopLimit => "its hop limit (accept_ra_min_hop_limit)",
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Advertisements {
    pub accept: u8,
    pub forwarding: bool,
    pub default_router: bool,
    pub prefixes: bool,
    pub autoconf: bool,
    pub route_length: u8,
    pub mtu: bool,
    pub least_hop_limit: u16,
}

impl Advertisements {
    /// # Errors
    ///
    /// When the link's IPv6 settings cannot be read.
    pub fn of(link: &Link) -> io::Result<Self> {
        let directory = Path::new("/proc/sys/net/ipv6/conf").join(link.as_str());
        let read = |name: &str| -> io::Result<i64> {
            let path = directory.join(name);
            let text = std::fs::read_to_string(&path)?;
            text.trim().parse().map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: {error}", path.display()),
                )
            })
        };
        let route_length = match read("accept_ra_rt_info_max_plen") {
            Ok(length) => u8::try_from(length).unwrap_or(u8::MAX),
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error),
        };
        Ok(Self {
            accept: u8::try_from(read("accept_ra")?).unwrap_or(0),
            forwarding: read("forwarding")? != 0,
            default_router: read("accept_ra_defrtr")? != 0,
            prefixes: read("accept_ra_pinfo")? != 0,
            autoconf: read("autoconf")? != 0,
            route_length,
            mtu: read("accept_ra_mtu")? != 0,
            least_hop_limit: u16::try_from(read("accept_ra_min_hop_limit")?.max(0))
                .unwrap_or(u16::MAX),
        })
    }

    // As the kernel's ipv6_accept_ra: a forwarding link reads RAs only at accept_ra 2. As its
    // ndisc_router_discovery: the hop limit is taken only with a default route, and from 256 never.
    #[must_use]
    pub fn taken(&self) -> BTreeSet<Advertised> {
        let read = if self.forwarding {
            self.accept == 2
        } else {
            self.accept != 0
        };
        let mut taken = BTreeSet::new();
        if !read {
            return taken;
        }
        if self.default_router {
            taken.insert(Advertised::DefaultRoute);
        }
        if self.prefixes {
            taken.insert(Advertised::OnLinkRoutes);
            if self.autoconf {
                taken.insert(Advertised::Address);
            }
        }
        if self.route_length > 0 {
            taken.insert(Advertised::Routes);
        }
        if self.mtu {
            taken.insert(Advertised::Mtu);
        }
        if self.default_router && self.least_hop_limit < 256 {
            taken.insert(Advertised::HopLimit);
        }
        taken
    }
}

#[cfg(test)]
#[path = "host_tests.rs"]
mod tests;
