mod boundary;
mod edge;
mod entries;
mod error;
mod here;
mod model;
mod naming;
mod netlink;
mod network;
mod outside;
mod programs;
mod shut;
mod single_node;
mod system;
#[cfg(test)]
mod tests;

pub use edge::edge_programs;
pub use entries::egress_entries;
pub use error::Error;
pub use model::{
    Action, Block, CardName, ConnectedRoute, Connections, Edge, Egress, Endpoint, Flow, HostKind,
    HostRoute, NetRoute, NetworkId, Outside, OutsideFlow, Place, Ports, Position, Protocol,
    PublicFlow, PublicRoute, ReplyRoute, Routes, Rule, Scope, Settings, TapName, Target, Transport,
    Vni,
};
pub use naming::{
    all_ready as names_devices_ready, device as names_device, ready as names_device_ready,
};
pub use network::{
    Carried, Counted, DEVICE, FABRIC_TUNNEL, FoundTap, Marks, Network, TUNNEL, connections_of,
};
pub use programs::programs;
pub use single_node::{
    SERVED_HERE, SingleNodePorts, SingleNodeSide, hand_across, masquerade_span, port_span,
    reserved_by_up, single_node_programs, take_back, widest_outside,
};
pub use virtax_network_maps::{MOST_RULES, MTU, PIN_DIRECTORY, SINGLE_NODE_PIN_DIRECTORY};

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
