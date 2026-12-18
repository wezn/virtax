use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;

use tokio_util::sync::CancellationToken;
use virtax_cluster::NodeName;
use virtax_network::{
    Block, CardName, Edge, Egress, HostKind, HostRoute, NetRoute, NetworkId, Place, Position,
    PublicRoute, Routes, Scope, Settings, Target, Transport,
};

use crate::state::{Learned, Protocol, RangeUse, View, Worker};

const GATEWAY: Ipv4Addr = Ipv4Addr::new(10, 64, 0, 1);
const MTU: u16 = virtax_network::MTU;
const HTTP: u16 = 80;
const HTTPS: u16 = 443;
const DNS: u16 = 53;

/// What this node serves itself on its own addresses: a public port may never
/// take it, whatever was given out.
fn own(view: &View, node: &NodeName, dns: Option<IpAddr>) -> Vec<(IpAddr, u16, Protocol)> {
    let hosts = view
        .held_by(node)
        .filter(|(_, range_use)| matches!(range_use, RangeUse::Hosts))
        .flat_map(|(address, _)| {
            [
                (address, HTTP, Protocol::Tcp),
                (address, HTTPS, Protocol::Tcp),
            ]
        });
    let listener = dns
        .into_iter()
        .flat_map(|address| [(address, DNS, Protocol::Tcp), (address, DNS, Protocol::Udp)]);
    let gateways = view
        .gateways
        .iter()
        .map(|gateway| (gateway.address, gateway.port, Protocol::Tcp));
    hosts.chain(listener).chain(gateways).collect()
}

/// The ports a single node's host hands across into this node's namespace:
/// every public port the routes carry, and what this node serves itself on
/// the addresses it holds (80 and 443 where they carry hosts, the DNS
/// listener, its gateways). Every other port of the address is the host's.
pub fn handed(
    view: &View,
    node: &NodeName,
    dns: Option<IpAddr>,
    routes: &Routes,
) -> Vec<(Transport, u16)> {
    let held: std::collections::BTreeSet<IpAddr> =
        view.held_by(node).map(|(address, _)| address).collect();
    let mut handed: Vec<(Transport, u16)> = routes
        .public
        .iter()
        .map(|port| (port.protocol, port.port))
        .chain(
            own(view, node, dns)
                .into_iter()
                .filter(|(address, _, _)| held.contains(address) || Some(*address) == dns)
                .map(|(_, port, protocol)| {
                    let transport = match protocol {
                        Protocol::Tcp => Transport::Tcp,
                        Protocol::Udp => Transport::Udp,
                    };
                    (transport, port)
                }),
        )
        .collect();
    handed.sort_unstable_by_key(|(transport, port)| (matches!(transport, Transport::Udp), *port));
    handed.dedup();
    handed
}

/// The set of a single node's host, kept from this node's own namespace:
/// opened when the host has made it, and opened again after a failure.
struct SingleNodeSet {
    pins: PathBuf,
    ports: Option<virtax_network::SingleNodePorts>,
}

#[derive(Clone, Copy)]
enum Change {
    /// Before the packet programs stop carrying them: what is no longer
    /// handed across is taken out first, so that no caller meets a reset.
    TakeOut,
    /// Once the packet programs carry them: what is new is put in.
    PutIn,
}

impl SingleNodeSet {
    fn change(&mut self, change: Change, handed: &[(Transport, u16)]) {
        if self.ports.is_none() {
            match virtax_network::SingleNodePorts::open(&self.pins) {
                Ok(ports) => self.ports = Some(ports),
                Err(error) => {
                    tracing::warn!(%error, pins = %self.pins.display(), "the single node's set of ports is not there yet: what arrives for a port is the host's until it is");
                    return;
                }
            }
        }
        let Some(ports) = self.ports.as_mut() else {
            return;
        };
        let changed = match change {
            Change::TakeOut => ports.take_out(handed),
            Change::PutIn => ports.put_in(handed),
        };
        match changed {
            Ok(0) => {}
            Ok(count) => tracing::info!(
                count,
                taken_out = matches!(change, Change::TakeOut),
                ports = handed.len(),
                "the single node's set of ports follows the ports this node has"
            ),
            Err(error) => {
                tracing::warn!(%error, "the single node's set of ports is not kept: it is opened again at the next change");
                self.ports = None;
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Unopened {
    #[error("this node's address {0} is not an IPv4 address")]
    NotV4(String),
    #[error(transparent)]
    Network(#[from] virtax_network::Error),
}

/// The public ports said once to point at a net this node does not see:
/// each is said again only when the program starts again.
type Unseen = (IpAddr, u16, virtax_machine::MachineId, String);

static UNSEEN_SAID: std::sync::LazyLock<std::sync::Mutex<std::collections::BTreeSet<Unseen>>> =
    std::sync::LazyLock::new(std::sync::Mutex::default);

fn v4(address: IpAddr) -> Option<Ipv4Addr> {
    match address.to_canonical() {
        IpAddr::V4(address) => Some(address),
        IpAddr::V6(_) => None,
    }
}

fn at(node: &Worker) -> Option<Ipv4Addr> {
    node.at.as_str().parse().ok().and_then(v4)
}

pub fn settings(
    this: &str,
    addresses: &str,
    cards: Vec<CardName>,
    pins: PathBuf,
    answered_from: &[String],
    largest_segments: &[(String, u16)],
) -> Result<Settings, Unopened> {
    let this: Ipv4Addr = this.parse().map_err(|_| Unopened::NotV4(this.to_owned()))?;
    let mut v4 = Vec::with_capacity(answered_from.len());
    for block in answered_from {
        v4.extend(virtax_network::Block::v4(block)?);
    }
    let mut segments = Vec::with_capacity(largest_segments.len());
    for (block, bytes) in largest_segments {
        if let Some(block) = virtax_network::Block::v4(block)? {
            segments.push((block, *bytes));
        }
    }
    Ok(Settings {
        addresses: addresses.parse()?,
        gateway: GATEWAY,
        this,
        mtu: MTU,
        name_servers: Vec::new(),
        underlay: this,
        pins,
        outside: None,
        edges: cards.into_iter().map(|card| Edge { card }).collect(),
        answered_from: v4,
        largest_segments: segments,
        endpoint: None,
        single_node: None,
    })
}

pub fn routes(view: &View, node: &NodeName, dns: Option<IpAddr>) -> Routes {
    let position = Position(view.at);
    let nets = view
        .machines
        .iter()
        .filter_map(|machine| {
            let worker = at(view.worker(machine.on.as_ref()?)?)?;
            Some(machine.nets.iter().filter_map(move |net| {
                Some(NetRoute {
                    scope: Scope::Cluster,
                    owner: String::new(),
                    name: String::new(),
                    address: v4(net.address?)?,
                    network: NetworkId::new(net.network.clone()),
                    place: Place::On { worker },
                    egress: Egress::Everything,
                    at: position,
                })
            }))
        })
        .flatten()
        .collect();
    let hosts = view
        .workers
        .iter()
        .map(|worker| (worker, HostKind::Worker))
        .chain(
            view.ingresses
                .iter()
                .map(|ingress| (ingress, HostKind::Ingress)),
        )
        .filter_map(|(node, kind)| {
            let address = at(node)?;
            Some(HostRoute {
                address,
                underlay: address,
                kind,
            })
        })
        .collect();
    let held: Vec<IpAddr> = view
        .held_by(node)
        .filter(|(_, range_use)| matches!(range_use, RangeUse::Ports))
        .map(|(address, _)| address)
        .collect();
    let own = own(view, node, dns);
    let given_out = |address: IpAddr, port: u16| {
        view.ranges
            .iter()
            .filter(|range| matches!(range.range_use, RangeUse::Ports))
            .filter(|range| range.blocks.iter().any(|block| block.contains(address)))
            .any(|range| range.only.is_empty() || range.only.iter().any(|span| span.contains(port)))
    };
    let public = view
        .ports
        .iter()
        .filter(|port| held.contains(&port.address))
        .filter(|port| {
            let taken = own.contains(&(port.address, port.port, port.protocol));
            if taken {
                tracing::warn!(address = %port.address, port = port.port, protocol = ?port.protocol, "a public port would take what this node serves there; it is not carried");
            }
            let outside = !given_out(port.address, port.port);
            if outside {
                tracing::warn!(address = %port.address, port = port.port, protocol = ?port.protocol, "a public port is outside the ports its range gives out; it is not carried");
            }
            !taken && !outside
        })
        .filter_map(|port| {
            let to = port.to.as_ref()?;
            let machine = view.machine(&to.machine)?;
            let Some(net) = machine.nets.iter().find(|net| net.name == to.net) else {
                let unseen = (port.address, port.port, to.machine.clone(), to.net.clone());
                if UNSEEN_SAID
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(unseen)
                {
                    tracing::warn!(address = %port.address, port = port.port, machine = %to.machine, net = %to.net, "a public port points at a net this node does not see, one of a connected network or none of that name; it is not carried");
                }
                return None;
            };
            let from = port.from.as_ref().map(|blocks| {
                blocks
                    .iter()
                    .filter_map(|block| Block::new(v4(block.network())?, block.prefix()).ok())
                    .collect()
            });
            Some(PublicRoute {
                address: v4(port.address)?,
                port: port.port,
                protocol: match port.protocol {
                    Protocol::Tcp => Transport::Tcp,
                    Protocol::Udp => Transport::Udp,
                },
                to: Target {
                    address: v4(net.address?)?,
                    port: to.port,
                },
                from,
            })
        })
        .collect();
    Routes {
        nets,
        hosts,
        services: Vec::new(),
        nodes: Vec::new(),
        replies: Vec::new(),
        public,
        connected: Vec::new(),
    }
}

/// How often the node says what its packet programs dropped, when they did.
const DROPS_EVERY: std::time::Duration = std::time::Duration::from_secs(10);

pub fn serve(
    settings: Settings,
    node: NodeName,
    dns: Option<IpAddr>,
    single_node: Option<PathBuf>,
    mut learned: Learned,
    stop: CancellationToken,
) -> Result<std::thread::JoinHandle<()>, Unopened> {
    let mut network = virtax_network::Network::open(settings)?;
    let mut single_node = single_node.map(|pins| SingleNodeSet { pins, ports: None });
    let runtime = tokio::runtime::Handle::current();
    Ok(std::thread::spawn(move || {
        loop {
            let view = learned.borrow_and_update().clone();
            let routes = routes(&view, &node, dns);
            // Until this node has heard the cluster at all its view is empty:
            // the set the host keeps from an earlier run is left as it is,
            // not emptied and filled again.
            let mut set = single_node.as_mut().filter(|_| view.at > 0);
            let given = set.is_some().then(|| handed(&view, &node, dns, &routes));
            if let (Some(set), Some(given)) = (set.as_mut(), given.as_deref()) {
                set.change(Change::TakeOut, given);
            }
            let applied = match network.apply(&routes) {
                Ok(()) => {
                    tracing::info!(
                        public = routes.public.len(),
                        nets = routes.nets.len(),
                        hosts = routes.hosts.len(),
                        "the packet programs carry the public ports"
                    );
                    true
                }
                Err(error) => {
                    tracing::warn!(%error, "the packet programs keep what they had");
                    false
                }
            };
            if let (true, Some(set), Some(given)) = (applied, set, given.as_deref()) {
                set.change(Change::PutIn, given);
            }
            let next = loop {
                let woken = runtime.block_on(async {
                    tokio::select! {
                        () = stop.cancelled() => Some(false),
                        changed = learned.changed() => Some(changed.is_ok()),
                        () = tokio::time::sleep(DROPS_EVERY) => None,
                    }
                });
                let drops = network.drops_since().dropped;
                if !drops.is_empty() {
                    let said: Vec<String> = drops
                        .iter()
                        .map(|(reason, count)| format!("{reason}={count}"))
                        .collect();
                    tracing::info!(drops = %said.join(" "), "the packet programs dropped packets since the last look");
                }
                if let Some(next) = woken {
                    break next;
                }
            };
            if !next {
                return;
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The packet programs pin under the directory given: an ingress node
    /// beside a worker on one host keeps its maps and links apart.
    #[test]
    fn the_network_pins_where_it_is_told() {
        let pins = PathBuf::from("/sys/fs/bpf/virtax-ingress");
        let settings = settings(
            "10.255.255.250",
            "10.64.0.0/10",
            vec!["vx-ing0".parse().unwrap()],
            pins.clone(),
            &[],
            &[],
        )
        .unwrap();
        assert_eq!(settings.pins, pins);
    }

    const ONE_NODE: &str = r#"
        at = 3

        [[ranges]]
        name = "single"
        use = "ports"
        blocks = ["203.0.113.10/32"]
        held = [{ address = "203.0.113.10", by = "ingress-0" }]

        [[ranges]]
        name = "web"
        use = "hosts"
        blocks = ["203.0.113.10/32"]
        held = [{ address = "203.0.113.10", by = "ingress-0" }]

        [[ranges]]
        name = "elsewhere"
        use = "ports"
        blocks = ["198.51.100.7/32"]
        held = [{ address = "198.51.100.7", by = "ingress-1" }]

        [[workers]]
        name = "worker-0"
        at = "10.255.255.249"

        [[machines]]
        id = "mch_1"
        on = "worker-0"
        phase = "running"
        nets = [{ name = "eth0", network = "net_1", address = "10.64.0.2" }]

        [[ports]]
        address = "203.0.113.10"
        port = 30000
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 80 }

        [[ports]]
        address = "203.0.113.10"
        port = 30001
        protocol = "udp"
        to = { machine = "mch_1", net = "eth0", port = 53 }

        [[ports]]
        address = "198.51.100.7"
        port = 31000
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 81 }
    "#;

    /// A single node's host hands across the node's public ports, 80 and
    /// 443 where its address carries hosts, and its DNS listener's port;
    /// a port held by another node is not this host's to hand.
    #[test]
    fn the_host_hands_across_what_this_node_has_on_its_addresses() {
        let view: View = toml::from_str(ONE_NODE).unwrap();
        let node = NodeName::from("ingress-0".to_owned());
        let dns = Some("203.0.113.10".parse().unwrap());
        let routes = routes(&view, &node, dns);
        assert_eq!(
            handed(&view, &node, dns, &routes),
            vec![
                (Transport::Tcp, 53),
                (Transport::Tcp, 80),
                (Transport::Tcp, 443),
                (Transport::Tcp, 30_000),
                (Transport::Udp, 53),
                (Transport::Udp, 30_001),
            ]
        );
        assert!(
            handed(&view, &node, None, &routes)
                .iter()
                .all(|(_, port)| *port != 53),
            "no DNS listener, no 53"
        );
    }

    const VIEW: &str = r#"
        at = 12

        [[ranges]]
        name = "ports"
        use = "ports"
        blocks = ["10.20.63.100/32", "10.20.63.102/32"]
        held = [{ address = "10.20.63.100", by = "ingress-0" }, { address = "10.20.63.102", by = "ingress-1" }]

        [[workers]]
        name = "worker-1"
        at = "10.20.63.21"

        [[ingresses]]
        name = "ingress-0"
        at = "10.20.63.11"

        [[machines]]
        id = "mch_1"
        on = "worker-1"
        phase = "running"
        nets = [{ name = "eth0", network = "net_1", address = "10.0.0.2" }]

        [[ports]]
        address = "10.20.63.100"
        port = 8080
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 80 }
        from = ["192.0.2.0/24"]

        [[ports]]
        address = "10.20.63.100"
        port = 8081
        protocol = "udp"

        [[ports]]
        address = "10.20.63.102"
        port = 8080
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 81 }
    "#;

    #[test]
    fn carries_the_public_ports_of_the_addresses_this_node_holds() {
        let view: View = toml::from_str(VIEW).unwrap();
        let routes = routes(&view, &NodeName::from("ingress-0".to_owned()), None);
        assert_eq!(
            routes.public,
            vec![PublicRoute {
                address: Ipv4Addr::new(10, 20, 63, 100),
                port: 8080,
                protocol: Transport::Tcp,
                to: Target {
                    address: Ipv4Addr::new(10, 0, 0, 2),
                    port: 80
                },
                from: Some(vec![Block::new(Ipv4Addr::new(192, 0, 2, 0), 24).unwrap()]),
            }]
        );
        assert_eq!(
            routes.nets,
            vec![NetRoute {
                scope: Scope::Cluster,
                owner: String::new(),
                name: String::new(),
                address: Ipv4Addr::new(10, 0, 0, 2),
                network: NetworkId::new("net_1"),
                place: Place::On {
                    worker: Ipv4Addr::new(10, 20, 63, 21)
                },
                egress: Egress::Everything,
                at: Position(12),
            }]
        );
        assert_eq!(routes.hosts.len(), 2);
    }

    const SHARED: &str = r#"
        at = 3

        [[ranges]]
        name = "hosts"
        use = "hosts"
        blocks = ["203.0.113.7/32", "10.20.63.101/32"]
        held = [{ address = "203.0.113.7", by = "ingress-0" }, { address = "10.20.63.101", by = "ingress-0" }]

        [[ranges]]
        name = "public"
        use = "ports"
        blocks = ["203.0.113.7/32"]
        only = [{ from = 20000, to = 20099 }, { from = 61000, to = 65535 }]
        held = [{ address = "203.0.113.7", by = "ingress-0" }]

        [[workers]]
        name = "worker-1"
        at = "10.20.63.21"

        [[machines]]
        id = "mch_1"
        on = "worker-1"
        phase = "running"
        nets = [{ name = "eth0", network = "net_1", address = "10.0.0.2" }]

        [[gateways]]
        id = "gtw_1"
        address = "203.0.113.7"
        port = 20022
        to = "mch_1"
        host-key = "key"

        [[ports]]
        address = "203.0.113.7"
        port = 80
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 80 }

        [[ports]]
        address = "203.0.113.7"
        port = 443
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 443 }

        [[ports]]
        address = "203.0.113.7"
        port = 53
        protocol = "udp"
        to = { machine = "mch_1", net = "eth0", port = 53 }

        [[ports]]
        address = "203.0.113.7"
        port = 53
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 53 }

        [[ports]]
        address = "203.0.113.7"
        port = 20022
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 22 }

        [[ports]]
        address = "203.0.113.7"
        port = 20001
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 8080 }

        [[ports]]
        address = "203.0.113.7"
        port = 61001
        protocol = "udp"
        to = { machine = "mch_1", net = "eth0", port = 8080 }

        [[ports]]
        address = "203.0.113.7"
        port = 22
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 22 }

        [[ports]]
        address = "203.0.113.7"
        port = 40000
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 8080 }

        [[ports]]
        address = "10.20.63.101"
        port = 20002
        protocol = "tcp"
        to = { machine = "mch_1", net = "eth0", port = 8080 }
    "#;

    #[test]
    fn a_shared_address_carries_no_public_port_that_would_take_what_the_node_serves_there_or_outside_its_spans()
     {
        let view: View = toml::from_str(SHARED).unwrap();
        let routes = routes(
            &view,
            &NodeName::from("ingress-0".to_owned()),
            Some("203.0.113.7".parse().unwrap()),
        );
        let carried: Vec<(u16, Transport)> = routes
            .public
            .iter()
            .map(|route| (route.port, route.protocol))
            .collect();
        assert_eq!(carried, [(20001, Transport::Tcp), (61001, Transport::Udp)]);
    }

    #[test]
    fn every_card_given_carries_the_public_ports() {
        let cards: Vec<CardName> = ["eno2.2063", "eno1"]
            .iter()
            .map(|card| card.parse().unwrap())
            .collect();
        let settings = settings(
            "10.20.63.11",
            "10.64.0.0/10",
            cards.clone(),
            PathBuf::from(virtax_network::PIN_DIRECTORY),
            &[],
            &[],
        )
        .unwrap();
        assert_eq!(
            settings
                .edges
                .iter()
                .map(|edge| edge.card.clone())
                .collect::<Vec<_>>(),
            cards
        );
    }
}
