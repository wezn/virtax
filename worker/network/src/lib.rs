mod edge;
mod entries;
mod error;
mod here;
mod model;
mod netlink;
mod network;
mod outside;
mod programs;
mod shut;
mod system;
#[cfg(test)]
mod tests;

pub use edge::edge_programs;
pub use entries::egress_entries;
pub use error::Error;
pub use model::{
    Action, Block, CardName, Connections, Edge, Egress, Flow, HostKind, HostRoute, NetRoute,
    NetworkId, Outside, OutsideFlow, Place, Ports, Position, Protocol, PublicFlow, PublicRoute,
    ReplyRoute, Routes, Rule, Settings, TapName, Target, Transport,
};
pub use network::{Carried, Counted, DEVICE, Network, TUNNEL};
pub use programs::programs;
pub use virtax_network_maps::{MOST_RULES, MTU, PIN_DIRECTORY};

/// Whether the host has the worker's outside table as it was last written
/// (the rule for `card`, and the set of exactly `nets`): read from nft, by a
/// caller that holds no lock of the network's.
///
/// # Errors
///
/// When nft cannot be run.
pub fn outside_holds(
    card: &CardName,
    nets: &std::collections::BTreeSet<std::net::Ipv4Addr>,
) -> Result<bool, Error> {
    outside::holds(card, nets)
}
