use std::fmt;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use crate::Error;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    pub addresses: Block,
    pub gateway: Ipv4Addr,
    pub this: Ipv4Addr,
    pub mtu: u16,
    pub name_servers: Vec<Ipv4Addr>,
    pub underlay: Ipv4Addr,
    pub pins: PathBuf,
    pub outside: Option<Outside>,
    pub edges: Vec<Edge>,
    /// The blocks of this node's own ranges whose answers leave from the
    /// worker: a worker sends answers out under no other public address, and
    /// an ingress node asks it to only for public ports in them.
    pub answered_from: Vec<Block>,
    /// This host's endpoint in a fabric, when it is one: what makes the
    /// worker send what machines of connected networks send beyond their
    /// network into the fabric, and take what the fabric sends.
    pub endpoint: Option<Endpoint>,
    /// Each block of this node's ranges for ports, with the largest TCP
    /// segment a caller may offer a machine through its public ports.
    pub largest_segments: Vec<(Block, u16)>,
    /// A single node's pins, as `single-node up` pinned them: the worker's
    /// machines send what is for a port the ingress node has on the host's
    /// public address into that node's namespace, as a caller from outside.
    pub single_node: Option<std::path::PathBuf>,
}

/// This host as one of a fabric's tunnel endpoints: the address the fabric
/// carries for it, the hardware address written as the sender inside what it
/// wraps for the fabric, and the cards cabled to the fabric's switches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endpoint {
    pub address: Ipv4Addr,
    pub router: [u8; 6],
    pub links: Vec<CardName>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outside {
    pub card: CardName,
    /// The ports what leaves by the card may take as its source, when the
    /// card's address is also a range that gives ports out: kept off them,
    /// so that an answer to a machine never arrives on a port the range has.
    pub source_ports: Option<std::ops::RangeInclusive<u16>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edge {
    pub card: CardName,
}

fn is_device_name(name: &str) -> bool {
    const MOST: usize = 15;
    !name.is_empty()
        && name.len() <= MOST
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && !matches!(byte, b'/' | b':' | b'"' | b'\\'))
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CardName(String);

impl CardName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for CardName {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self, Error> {
        is_device_name(name)
            .then(|| Self(name.to_owned()))
            .ok_or_else(|| Error::DeviceName(name.to_owned()))
    }
}

impl fmt::Display for CardName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TapName(String);

impl TapName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for TapName {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self, Error> {
        is_device_name(name)
            .then(|| Self(name.to_owned()))
            .ok_or_else(|| Error::DeviceName(name.to_owned()))
    }
}

impl fmt::Display for TapName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct NetworkId(String);

impl NetworkId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for NetworkId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Position(pub u64);

/// The number a fabric knows one of its routed networks by: 1 to 16777215.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Vni(u32);

impl Vni {
    pub fn new(number: u32) -> Result<Self, Error> {
        match number {
            1..=virtax_network_maps::scope::MOST => Ok(Self(number)),
            _ => Err(Error::NotAVni(number)),
        }
    }

    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for Vni {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// The addresses a net has its address in: the cluster's own, or those of
/// the routed network its network is connected to. Two nets of two scopes
/// may have one address, and nothing of the one reaches the other.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub enum Scope {
    #[default]
    Cluster,
    Evpn(Vni),
}

/// Every route the packet programs keep, as the cluster's state has them.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Routes {
    pub nets: Vec<NetRoute>,
    pub hosts: Vec<HostRoute>,
    pub services: Vec<Ipv4Addr>,
    /// The addresses of the cluster's nodes in the network between the
    /// hosts, besides the hosts': a machine opens nothing to them.
    pub nodes: Vec<Ipv4Addr>,
    pub replies: Vec<ReplyRoute>,
    pub public: Vec<PublicRoute>,
    /// Every connected network of the cluster, whether or not a net of it
    /// is here.
    pub connected: Vec<ConnectedRoute>,
}

impl Routes {
    /// Whether `other` is these routes but for the positions of the state
    /// each net was read at: every agreed change of the state moves them all,
    /// and nothing of the routes changed with it.
    #[must_use]
    pub fn same_but_positions(&self, other: &Self) -> bool {
        self.nets.len() == other.nets.len()
            && self.nets.iter().zip(&other.nets).all(|(one, two)| {
                NetRoute {
                    at: two.at,
                    ..one.clone()
                } == *two
            })
            && self.hosts == other.hosts
            && self.services == other.services
            && self.nodes == other.nodes
            && self.replies == other.replies
            && self.public == other.public
            && self.connected == other.connected
    }
}

/// A network connected to a routed network of a fabric: what of the fabric
/// arrives under that number is taken, and what a net of the network sends
/// within its range is never sought in the fabric.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectedRoute {
    pub vni: Vni,
    pub network: NetworkId,
    pub range: Block,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NetRoute {
    pub scope: Scope,
    pub address: Ipv4Addr,
    pub network: NetworkId,
    pub place: Place,
    pub egress: Egress,
    pub at: Position,
    /// The machine whose net it is; empty when the routes do not say. An
    /// address whose owner changes, or that leaves the routes, has every
    /// connection this worker keeps for it forgotten: a machine never
    /// inherits the connections of one that had its address before.
    pub owner: String,
    /// The net's name in its machine; empty when the routes do not say.
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    Here { tap: TapName },
    On { worker: Ipv4Addr },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Egress {
    Everything,
    Nothing,
    Rules(Vec<Rule>),
    /// Rules of which the one at `rule`, counted from 0, cannot be read:
    /// the net lets nothing out rather than carry out a part of them.
    Unread {
        rule: usize,
        why: String,
    },
    /// An egress that says nothing, which an older build could store: the
    /// net lets nothing out, and is said to.
    Unsaid,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rule {
    pub action: Action,
    pub to: Block,
    pub protocol: Option<Protocol>,
    pub ports: Vec<Ports>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Allow,
    Deny,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Block {
    address: Ipv4Addr,
    prefix: u8,
}

impl Block {
    const MOST: u8 = 32;

    pub fn new(address: Ipv4Addr, prefix: u8) -> Result<Self, Error> {
        (prefix <= Self::MOST)
            .then_some(Self { address, prefix })
            .ok_or(Error::Prefix(prefix))
    }

    pub fn address(self) -> Ipv4Addr {
        self.address
    }

    pub fn prefix(self) -> u8 {
        self.prefix
    }

    pub fn mask(self) -> Ipv4Addr {
        Ipv4Addr::from_bits(
            u32::MAX
                .checked_shl(u32::from(Self::MOST - self.prefix))
                .unwrap_or(0),
        )
    }

    pub fn contains(self, address: Ipv4Addr) -> bool {
        address & self.mask() == self.address & self.mask()
    }

    pub fn holds_host(self, address: Ipv4Addr) -> bool {
        const MOST_FOR_HOSTS: u8 = 30;
        let first = self.address & self.mask();
        let last = first | !self.mask();
        self.prefix <= MOST_FOR_HOSTS
            && self.contains(address)
            && address != first
            && address != last
    }
}

impl Block {
    /// The IPv4 block `block` writes, or none for an IPv6 one, which the
    /// packet programs do not carry.
    pub fn v4(block: &str) -> Result<Option<Self>, Error> {
        let unreadable = || Error::Block(block.to_owned());
        let (address, _) = block.split_once('/').ok_or_else(unreadable)?;
        match address
            .parse::<std::net::IpAddr>()
            .map_err(|_| unreadable())?
        {
            std::net::IpAddr::V4(_) => block.parse().map(Some),
            std::net::IpAddr::V6(_) => Ok(None),
        }
    }
}

impl FromStr for Block {
    type Err = Error;

    fn from_str(block: &str) -> Result<Self, Error> {
        let unreadable = || Error::Block(block.to_owned());
        let (address, prefix) = block.split_once('/').ok_or_else(unreadable)?;
        Self::new(
            address.parse().map_err(|_| unreadable())?,
            prefix.parse().map_err(|_| unreadable())?,
        )
    }
}

impl fmt::Display for Block {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.address, self.prefix)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Tcp,
    Udp,
    Icmp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ports {
    from: u16,
    to: u16,
}

impl Ports {
    pub fn new(from: u16, to: u16) -> Result<Self, Error> {
        (from != 0 && from <= to)
            .then_some(Self { from, to })
            .ok_or(Error::Ports { from, to })
    }

    pub fn one(port: u16) -> Result<Self, Error> {
        Self::new(port, port)
    }

    pub fn from(self) -> u16 {
        self.from
    }

    pub fn to(self) -> u16 {
        self.to
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostRoute {
    pub address: Ipv4Addr,
    pub underlay: Ipv4Addr,
    pub kind: HostKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostKind {
    Worker,
    Ingress,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplyRoute {
    pub address: Ipv4Addr,
    pub protocol: Transport,
    pub port: u16,
    pub ingress: Ipv4Addr,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Transport {
    Tcp,
    Udp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicRoute {
    pub address: Ipv4Addr,
    pub port: u16,
    pub protocol: Transport,
    pub to: Target,
    pub from: Option<Vec<Block>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Target {
    pub address: Ipv4Addr,
    pub port: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Flow {
    pub machine: Ipv4Addr,
    pub machine_port: u16,
    pub other: Ipv4Addr,
    pub other_port: u16,
    pub transport: Transport,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublicFlow {
    pub flow: Flow,
    pub ingress: Ipv4Addr,
    /// The public port the flow's answers leave under from the worker; none
    /// when they go back through the ingress node.
    pub answers: Option<SocketAddrV4>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutsideFlow {
    pub flow: Flow,
    pub card_of: Ipv4Addr,
    pub idle: Duration,
    pub left: Option<Duration>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Connections {
    pub public: Vec<PublicFlow>,
    pub outside: Vec<OutsideFlow>,
}
