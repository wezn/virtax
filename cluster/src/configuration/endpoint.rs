//! A worker's endpoint in an EVPN fabric, as its own configuration gives it
//! under `[own.evpn]`: read here, each setting in its form, and judged by
//! the one rule of `virtax_fabric_endpoint`, which the speaker uses too.

use std::net::IpAddr;

use serde::Deserialize;
pub use virtax_fabric_endpoint::{AsNumber, Endpoint, Link, NotAnEndpoint};
use virtax_fabric_endpoint::{Block, Judged, Number, Said};

/// What `[own.evpn]` says. A setting in a form that cannot be read, such as
/// the links as one word, leaves the whole configuration unreadable.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvpnSaid {
    #[serde(rename = "as", default, deserialize_with = "number")]
    number: Option<Number>,
    endpoint: Option<String>,
    #[serde(default)]
    links: Vec<String>,
}

/// Why `[own.evpn]` cannot be used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EvpnUnusable {
    #[error(transparent)]
    NotAnEndpoint(#[from] NotAnEndpoint),
    #[error(
        "the node's own address {0} is not an IP address, so an endpoint in a fabric cannot be told apart from it"
    )]
    NodeNotAnAddress(String),
    #[error(
        "the addresses the cluster gives machines, {0}, are not an IPv4 block, so an endpoint in a fabric cannot be told apart from them"
    )]
    AddressesNotABlock(String),
}

/// An AS number as the file writes it: a whole number, or a number that
/// is not whole, which the rule refuses; anything else leaves the file
/// unreadable.
fn number<'de, D: serde::Deserializer<'de>>(into: D) -> Result<Option<Number>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Written {
        Whole(i64),
        NotWhole(
            #[expect(
                dead_code,
                reason = "read only to tell a number that is not whole from no number"
            )]
            f64,
        ),
    }
    Ok(Some(match Written::deserialize(into)? {
        Written::Whole(number) => Number::Whole(number),
        Written::NotWhole(_) => Number::NotWhole,
    }))
}

impl EvpnSaid {
    /// The endpoint this says, judged against the address the node is
    /// reached at and the block of addresses the cluster gives machines.
    pub fn endpoint(&self, node: &str, machines: &str) -> Result<Endpoint, EvpnUnusable> {
        let node: IpAddr = node
            .parse()
            .map_err(|_| EvpnUnusable::NodeNotAnAddress(String::from(node)))?;
        let machines = Block::parse(machines)
            .ok_or_else(|| EvpnUnusable::AddressesNotABlock(String::from(machines)))?;
        let said = Said {
            number: self.number,
            endpoint: self.endpoint.as_deref(),
            links: &self.links,
        };
        Ok(virtax_fabric_endpoint::endpoint(
            said,
            Judged { node, machines },
        )?)
    }
}

#[cfg(test)]
mod tests;
