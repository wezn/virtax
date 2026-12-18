use std::fmt;
use std::net::{IpAddr, Ipv4Addr};
use std::num::NonZeroU32;

use serde::Deserialize;
use virtax_fabric_endpoint::{Block, Judged, Number, Said};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AsNumber(NonZeroU32);

impl AsNumber {
    #[must_use]
    pub const fn new(number: NonZeroU32) -> Self {
        Self(number)
    }

    #[must_use]
    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

impl fmt::Display for AsNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EndpointAddress(Ipv4Addr);

impl EndpointAddress {
    #[must_use]
    pub fn new(address: Ipv4Addr) -> Option<Self> {
        virtax_fabric_endpoint::a_host_may_have(address).then_some(Self(address))
    }

    #[must_use]
    pub const fn get(self) -> Ipv4Addr {
        self.0
    }
}

impl fmt::Display for EndpointAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Link(String);

impl Link {
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvpnConfig {
    as_number: AsNumber,
    endpoint: EndpointAddress,
    links: Vec<Link>,
}

impl EvpnConfig {
    #[must_use]
    pub const fn as_number(&self) -> AsNumber {
        self.as_number
    }

    #[must_use]
    pub const fn endpoint(&self) -> EndpointAddress {
        self.endpoint
    }

    #[must_use]
    pub fn links(&self) -> &[Link] {
        &self.links
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct Written {
    #[serde(rename = "as", default)]
    pub as_number: Option<Value>,
    #[serde(default)]
    pub endpoint: Option<Value>,
    #[serde(default)]
    pub links: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum Value {
    Number(i64),
    Text(String),
    Other(serde::de::IgnoredAny),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Node {
    /// The address the node is reached at. The configuration may give a host name
    /// instead; read alone it then has none, and endpoint-is-the-node and the
    /// address half of link-in-use are not checked. On the host the speaker
    /// resolves the name and always gives one.
    pub address: Option<Ipv4Addr>,
    pub machines: Block,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Master {
    Bond,
    Bridge,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Card {
    pub master: Option<Master>,
    pub addresses: Vec<Ipv4Addr>,
}

pub trait Cards {
    fn card(&self, link: &Link) -> Option<Card>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Why {
    AsMissing,
    AsNotANumber,
    EndpointMissing,
    EndpointNotAnAddress,
    EndpointIsTheNode,
    EndpointInAddresses,
    LinksMissing,
    LinkTwice(Link),
    LinkNotThere(Link),
    LinkInUse(Link),
}

impl Why {
    #[must_use]
    pub const fn name(&self) -> &'static str {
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

    #[must_use]
    pub const fn link(&self) -> Option<&Link> {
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

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the configuration does not describe an endpoint in a fabric: {}{}", why.name(), why.link().map(|link| format!(" ({link})")).unwrap_or_default())]
pub struct NotAnEndpoint {
    pub why: Why,
}

impl From<Why> for NotAnEndpoint {
    fn from(why: Why) -> Self {
        Self { why }
    }
}

impl Written {
    /// # Errors
    ///
    /// The first way, in the order the spec names them, that the configuration
    /// alone shows it cannot describe an endpoint.
    pub fn read(&self, node: Node) -> Result<EvpnConfig, NotAnEndpoint> {
        let number = match &self.as_number {
            None => None,
            Some(Value::Number(number)) => Some(Number::Whole(*number)),
            Some(Value::Text(_) | Value::Other(_)) => Some(Number::NotWhole),
        };
        // An endpoint written as anything but text is no address: "" is judged as one.
        let endpoint = match &self.endpoint {
            None => None,
            Some(Value::Text(text)) => Some(text.as_str()),
            Some(Value::Number(_) | Value::Other(_)) => Some(""),
        };
        // A node known by a name alone: 0.0.0.0 is never an endpoint, so it is never "the node".
        let node_address = node.address.unwrap_or(Ipv4Addr::UNSPECIFIED);
        let judged = virtax_fabric_endpoint::endpoint(
            Said {
                number,
                endpoint,
                links: &self.links,
            },
            Judged {
                node: IpAddr::V4(node_address),
                machines: node.machines,
            },
        )
        .map_err(Why::from)?;
        Ok(EvpnConfig {
            as_number: NonZeroU32::new(judged.number.get())
                .map(AsNumber)
                .ok_or(Why::AsNotANumber)?,
            endpoint: EndpointAddress(judged.address),
            links: judged
                .links
                .iter()
                .map(|link| Link::new(link.as_str()))
                .collect(),
        })
    }
}

impl From<virtax_fabric_endpoint::NotAnEndpoint> for Why {
    fn from(not: virtax_fabric_endpoint::NotAnEndpoint) -> Self {
        use virtax_fabric_endpoint::NotAnEndpoint as Not;
        let link = |link: &virtax_fabric_endpoint::Link| Link::new(link.as_str());
        match &not {
            Not::AsMissing => Self::AsMissing,
            Not::AsNotANumber => Self::AsNotANumber,
            Not::EndpointMissing => Self::EndpointMissing,
            Not::EndpointNotAnAddress => Self::EndpointNotAnAddress,
            Not::EndpointIsTheNode => Self::EndpointIsTheNode,
            Not::EndpointInAddresses => Self::EndpointInAddresses,
            Not::LinksMissing => Self::LinksMissing,
            Not::LinkTwice(named) => Self::LinkTwice(link(named)),
            Not::LinkNotThere(named) => Self::LinkNotThere(link(named)),
            Not::LinkInUse(named) => Self::LinkInUse(link(named)),
        }
    }
}

/// # Errors
///
/// The first way the configuration, and then the host's cards, show that the
/// host cannot have this endpoint.
pub fn fits(
    written: &Written,
    node: Node,
    cards: &impl Cards,
) -> Result<EvpnConfig, NotAnEndpoint> {
    let config = written.read(node)?;
    let found: Vec<(&Link, Card)> = config
        .links
        .iter()
        .map(|link| {
            cards
                .card(link)
                .map(|card| (link, card))
                .ok_or_else(|| Why::LinkNotThere(link.clone()))
        })
        .collect::<Result<_, _>>()?;
    for (link, card) in found {
        let in_use = matches!(card.master, Some(Master::Bond | Master::Bridge))
            || node
                .address
                .is_some_and(|address| card.addresses.contains(&address));
        if in_use {
            return Err(Why::LinkInUse(link.clone()).into());
        }
    }
    Ok(config)
}

#[cfg(test)]
#[path = "config_tests.rs"]
mod tests;
