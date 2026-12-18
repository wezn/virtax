//! The networks, and what the cluster's public side holds: the address
//! ranges the ingress nodes hold, the public ports and gateways taken from
//! them, and the nodes that answer DNS.

use virtax_machine::proto as model;

use super::kinds::Feeds;
use super::table::{Field, Kind, NoIndexes};
use crate::proto;

/// The networks machines' nets are on, by id: a create puts its network
/// last, an update writes it in place and a remove takes it out
/// (`apply::create_network`, `apply::remove_network`).
pub struct Networks;

impl Field for Networks {
    const FIELD: &'static str = "networks";
    type Key = String;
    type Row = proto::KeptNetwork;
}

impl Kind for Networks {
    type Indexes = NoIndexes;

    fn key(row: &proto::KeptNetwork) -> String {
        row.id.clone()
    }
}

/// A network as it is answered, from the network the state keeps: a
/// connected one with no route and no session counted yet, and no time it
/// was said, which only a control node's answer fills. The two messages hold the same fields under the same numbers.
pub fn answered(kept: &proto::KeptNetwork) -> model::Network {
    model::Network {
        id: kept.id.clone(),
        name: kept.name.clone(),
        labels: kept.labels.clone(),
        tags: kept.tags.clone(),
        made: kept.made,
        range: kept.range.clone(),
        extern_: kept.extern_.as_ref().map(|extern_| model::ExternSeen {
            kind: extern_.kind.as_ref().map(|kind| match kind {
                model::extern_::Kind::Evpn(evpn) => {
                    model::extern_seen::Kind::Evpn(model::EvpnSeen {
                        vni: evpn.vni,
                        import: evpn.import.clone(),
                        export: evpn.export.clone(),
                        routes: Some(model::Routes::default()),
                        sessions: Some(model::Sessions::default()),
                        said: None,
                    })
                }
            }),
        }),
    }
}

/// The address ranges, by name, as the ingress nodes hold them: never taken
/// out. A hold writes a known range in place and puts a new one last, and
/// the addresses a range lists as held stay in the order they were held
/// (`apply::hold_addresses`).
pub struct Ranges;

crate::index!(
    /// A range by each address it lists as held.
    pub RangeByAddress on Ranges: String = |range: &proto::Range| range
        .held
        .iter()
        .map(|held| held.address.clone())
);
crate::index!(
    /// A range by each node it lists as holding an address of it.
    pub RangeByHolder on Ranges: String = |range: &proto::Range| range
        .held
        .iter()
        .map(|held| held.by.clone())
);
crate::index!(
    /// A range by what its addresses are used for.
    pub RangeByUse on Ranges: i32 = |range: &proto::Range| Some(range.r#use)
);
crate::indexes!(pub RangeIndexes for Ranges { RangeByAddress, RangeByHolder, RangeByUse });

impl Field for Ranges {
    const FIELD: &'static str = "ranges";
    type Key = String;
    type Row = proto::Range;
}

impl Kind for Ranges {
    type Indexes = RangeIndexes;

    fn key(row: &proto::Range) -> String {
        row.name.clone()
    }
}

/// The public ports, by id: an allocation puts its port last, the changes of
/// a port write it in place, and a release takes it out
/// (`apply::public`).
pub struct Ports;

crate::index!(
    /// A port by the machine it sends to.
    pub PortByMachine on Ports: String = |port: &proto::PublicPort| port
        .to
        .as_ref()
        .map(|to| to.machine.clone())
);
crate::index!(
    /// A port by its address, its number and its protocol: what an
    /// allocation may not give again.
    pub PortByAddress on Ports: (std::net::IpAddr, u32, i32) = |port: &proto::PublicPort| port
        .address
        .parse()
        .ok()
        .map(|address| (address, port.port, port.protocol))
);
crate::index!(
    /// A port by the range it was taken from.
    pub PortByRange on Ports: String = |port: &proto::PublicPort| Some(port.range.clone())
);
crate::indexes!(pub PortIndexes for Ports { PortByMachine, PortByAddress, PortByRange });

impl Field for Ports {
    const FIELD: &'static str = "ports";
    type Key = String;
    type Row = proto::PublicPort;
}

impl Kind for Ports {
    type Indexes = PortIndexes;

    fn key(row: &proto::PublicPort) -> String {
        row.id.clone()
    }
}

/// The SSH gateways, by the id of their gateway, with the sealed private
/// half of their host key: a create puts its gateway last, the changes of a
/// gateway and of its keys write it in place, and a remove takes it out
/// (`apply::public`). A row without its gateway has no key.
pub struct Gateways;

crate::index!(
    /// A gateway by the machine it lands on.
    pub GatewayByMachine on Gateways: String = |kept: &proto::KeptGateway| kept
        .gateway
        .as_ref()
        .and_then(|gateway| gateway.to.clone())
);
crate::index!(
    /// A gateway by the id of each SSH key it lets in.
    pub GatewayByKey on Gateways: String = |kept: &proto::KeptGateway| kept
        .gateway
        .iter()
        .flat_map(|gateway| gateway.keys.iter())
        .map(|key| key.id.clone())
);
crate::index!(
    /// A gateway by its address and its port, which it takes over TCP.
    pub GatewayByAddress on Gateways: (std::net::IpAddr, u32) = |kept: &proto::KeptGateway| kept
        .gateway
        .as_ref()
        .and_then(|gateway| Some((gateway.address.parse().ok()?, gateway.port)))
);
crate::index!(
    /// A gateway by the range it was taken from.
    pub GatewayByRange on Gateways: String = |kept: &proto::KeptGateway| kept
        .gateway
        .as_ref()
        .map(|gateway| gateway.range.clone())
);
crate::indexes!(pub GatewayIndexes for Gateways {
    GatewayByMachine,
    GatewayByKey,
    GatewayByAddress,
    GatewayByRange,
});

impl Field for Gateways {
    const FIELD: &'static str = "gateways";
    type Key = String;
    type Row = proto::KeptGateway;
}

impl Kind for Gateways {
    type Indexes = GatewayIndexes;

    fn key(row: &proto::KeptGateway) -> String {
        row.gateway
            .as_ref()
            .map(|gateway| gateway.id.clone())
            .unwrap_or_default()
    }

    fn keyed(row: &proto::KeptGateway) -> bool {
        row.gateway.is_some()
    }
}

/// The nodes that answer DNS, by node, each with the name and address it
/// answers on: a hold takes a node's row out and puts it last when it
/// answers, and a node that leaves takes its row out
/// (`apply::hold_addresses`, `apply::leave`).
pub struct Listeners;

impl Field for Listeners {
    const FIELD: &'static str = "listeners";
    type Key = String;
    type Row = proto::Listener;
}

crate::index!(
    /// A node that answers DNS by the name it answers as, as a name is
    /// compared: without its last dot, in lower case.
    pub ListenerByName on Listeners: String = |listener: &proto::Listener| listener
        .dns
        .as_ref()
        .map(|dns| crate::apply::public::dns_name(&dns.name))
);
crate::index!(
    /// A node that answers DNS by the address it answers on.
    pub ListenerByAddress on Listeners: std::net::IpAddr = |listener: &proto::Listener| listener
        .dns
        .as_ref()
        .and_then(|dns| dns.address.parse().ok())
);
crate::indexes!(pub ListenerIndexes for Listeners { ListenerByName, ListenerByAddress });

impl Kind for Listeners {
    type Indexes = ListenerIndexes;

    fn key(row: &proto::Listener) -> String {
        row.node.clone()
    }
}

crate::ordered!(Networks => "networks_taken");

impl Feeds for Ranges {}

crate::ordered!(Ports => "ports_taken");

crate::ordered!(Gateways => "gateways_taken");

impl Feeds for Listeners {}
