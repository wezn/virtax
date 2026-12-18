//! A host's endpoint in an EVPN fabric as a configuration gives it, and the
//! one rule for every way it can be wrong that the configuration alone
//! tells: a worker reading its file and the speaker beside it judge it by
//! [`endpoint`], so they never disagree about a file.

use std::collections::BTreeSet;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr};

/// The number a fabric knows one of its routing peers by: 1 to 4294967294,
/// but 23456 and 65535, which no peer may have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AsNumber(u32);

impl AsNumber {
    pub fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for AsNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// One of a host's network cards, as the host names it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Link(String);

impl Link {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A block of IPv4 addresses: its first address and its prefix length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Block {
    first: u32,
    prefix: u8,
}

impl Block {
    /// A block written as an address and a prefix length, such as
    /// 10.64.0.0/10; a single address is a block of one.
    pub fn parse(text: &str) -> Option<Self> {
        let (address, prefix) = text.split_once('/').unwrap_or((text, "32"));
        let address: Ipv4Addr = address.parse().ok()?;
        let prefix: u8 = prefix.parse().ok().filter(|prefix| *prefix <= 32)?;
        let mask = u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0);
        Some(Self {
            first: u32::from(address) & mask,
            prefix,
        })
    }

    pub fn contains(self, address: Ipv4Addr) -> bool {
        let mask = u32::MAX
            .checked_shl(32 - u32::from(self.prefix))
            .unwrap_or(0);
        u32::from(address) & mask == self.first
    }
}

/// What a configuration says of the endpoint, each setting as it was read:
/// a setting written in a form that cannot be read at all is the
/// configuration not being readable, and never comes this far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Said<'a> {
    pub number: Option<Number>,
    pub endpoint: Option<&'a str>,
    pub links: &'a [String],
}

/// An AS number as it was written: a whole number, or a number that is not
/// whole, which is never one a peer may have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Number {
    Whole(i64),
    NotWhole,
}

/// Where the endpoint is judged: the address the node itself is reached at,
/// and the block of addresses the cluster gives machines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Judged {
    pub node: IpAddr,
    pub machines: Block,
}

/// A host's endpoint in an EVPN fabric.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub number: AsNumber,
    pub address: Ipv4Addr,
    pub links: Vec<Link>,
}

/// Why a configuration does not describe an endpoint in a fabric. The last
/// two are told only on the host itself, by what reads the host's cards.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NotAnEndpoint {
    #[error("no AS number is given")]
    AsMissing,
    #[error(
        "the AS number is not one a peer may have: not a whole number from 1 to 4294967294, or one of 23456 and 65535"
    )]
    AsNotANumber,
    #[error("no endpoint address is given")]
    EndpointMissing,
    #[error(
        "the endpoint is not one IPv4 address a host can have as its own: a name, a block or an IPv6 address is none, and neither is an address that means no host, every host, this host itself or a group of hosts, nor one that is only good on one link or is kept back from use"
    )]
    EndpointNotAnAddress,
    #[error(
        "the endpoint is the address the node itself is reached at, which is on a card and cannot also be the host's own in the fabric"
    )]
    EndpointIsTheNode,
    #[error("the endpoint lies within the addresses the cluster gives machines")]
    EndpointInAddresses,
    #[error("no link is given")]
    LinksMissing,
    #[error("a link is named twice")]
    LinkTwice(Link),
    #[error("the host has no card of that name")]
    LinkNotThere(Link),
    #[error(
        "the card is a member of a bond or of a bridge, or carries the address the node is reached at: it cannot be a link of its own to the fabric"
    )]
    LinkInUse(Link),
}

impl NotAnEndpoint {
    /// The reason's name, as the spec spells it.
    pub fn why(&self) -> &'static str {
        match self {
            Self::AsMissing => "as-missing",
            Self::AsNotANumber => "as-not-a-number",
            Self::EndpointMissing => "endpoint-missing",
            Self::EndpointNotAnAddress => "endpoint-not-an-address",
            Self::EndpointIsTheNode => "endpoint-is-the-node",
            Self::EndpointInAddresses => "endpoint-in-addresses",
            Self::LinksMissing => "links-missing",
            Self::LinkTwice(_) => "link-twice",
            Self::LinkNotThere(_) => "link-not-there",
            Self::LinkInUse(_) => "link-in-use",
        }
    }

    /// The link, when the fault is one link's.
    pub fn link(&self) -> Option<&Link> {
        match self {
            Self::LinkTwice(link) | Self::LinkNotThere(link) | Self::LinkInUse(link) => Some(link),
            Self::AsMissing
            | Self::AsNotANumber
            | Self::EndpointMissing
            | Self::EndpointNotAnAddress
            | Self::EndpointIsTheNode
            | Self::EndpointInAddresses
            | Self::LinksMissing => None,
        }
    }
}

const NO_PEER: [u32; 2] = [23_456, 65_535];

fn number(said: Option<Number>) -> Result<AsNumber, NotAnEndpoint> {
    let said = match said.ok_or(NotAnEndpoint::AsMissing)? {
        Number::Whole(said) => said,
        Number::NotWhole => return Err(NotAnEndpoint::AsNotANumber),
    };
    u32::try_from(said)
        .ok()
        .filter(|number| (1..=u32::MAX - 1).contains(number) && !NO_PEER.contains(number))
        .map(AsNumber)
        .ok_or(NotAnEndpoint::AsNotANumber)
}

/// The block of addresses the cluster gives machines when its configuration
/// names none: the one default for the cluster and the speaker alike.
pub const MACHINES: &str = "10.64.0.0/10";

/// Whether a host can have `address` as its own: not the address of no
/// host or of this network, not this host itself, not one good on one link
/// only, not a group's, not every host's, and not one kept back from use.
pub fn a_host_may_have(address: Ipv4Addr) -> bool {
    !(address.octets()[0] == 0
        || address.is_loopback()
        || address.is_link_local()
        || address.is_multicast()
        || address.is_broadcast()
        || address.octets()[0] >= 240)
}

/// The endpoint `said` describes, judged by everything the configuration
/// alone tells, or the first of its faults in the order the spec names
/// them, whichever link it is of.
pub fn endpoint(said: Said<'_>, judged: Judged) -> Result<Endpoint, NotAnEndpoint> {
    let number = number(said.number)?;
    let address: Ipv4Addr = said
        .endpoint
        .ok_or(NotAnEndpoint::EndpointMissing)?
        .parse()
        .ok()
        .filter(|address| a_host_may_have(*address))
        .ok_or(NotAnEndpoint::EndpointNotAnAddress)?;
    if judged.node == IpAddr::V4(address) {
        return Err(NotAnEndpoint::EndpointIsTheNode);
    }
    if judged.machines.contains(address) {
        return Err(NotAnEndpoint::EndpointInAddresses);
    }
    if said.links.is_empty() {
        return Err(NotAnEndpoint::LinksMissing);
    }
    let mut named = BTreeSet::new();
    let links = said
        .links
        .iter()
        .map(|link| match named.insert(link.as_str()) {
            true => Ok(Link(link.clone())),
            false => Err(NotAnEndpoint::LinkTwice(Link(link.clone()))),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Endpoint {
        number,
        address,
        links,
    })
}

#[cfg(test)]
mod tests;
