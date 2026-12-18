use std::net::{IpAddr, Ipv4Addr};

use virtax_cluster::proto as cluster;
use virtax_machine::proto as model;
use virtax_network::{
    Action, Block, ConnectedRoute, Egress, HostKind, HostRoute, NetRoute, NetworkId, Place, Ports,
    Position, Protocol, ReplyRoute, Routes, Rule, Scope, Transport, Vni,
};

use crate::names::NodeName;
use crate::resolved::{At, Resolved};

pub const MTU: u16 = virtax_network::MTU;

const _: () = assert!(
    virtax_machine::MOST_RULES == virtax_network::MOST_RULES,
    "the API lets in no more rules than a worker carries out"
);

pub fn gateway(addresses: Block) -> Ipv4Addr {
    Ipv4Addr::from_bits(
        (addresses.address() & addresses.mask())
            .to_bits()
            .wrapping_add(1),
    )
}

pub fn name_servers(given: &[String]) -> Vec<Ipv4Addr> {
    given
        .iter()
        .filter_map(|server| server.parse().ok())
        .take(4)
        .collect()
}

fn address(text: &str) -> Option<Ipv4Addr> {
    text.parse().ok()
}

fn block(text: &str) -> Option<Block> {
    let (address, prefix) = match text.split_once('/') {
        Some((address, prefix)) => (address, prefix.parse().ok()?),
        None => (text, 32),
    };
    Block::new(address.parse().ok()?, prefix).ok()
}

fn ports(ports: &model::PortOrRange) -> Result<Ports, String> {
    let port = |port: u32| u16::try_from(port).map_err(|_| format!("{port} is not a port"));
    match ports.port_or_range.as_ref() {
        Some(model::port_or_range::PortOrRange::Port(one)) => {
            Ports::one(port(*one)?).map_err(|error| error.to_string())
        }
        Some(model::port_or_range::PortOrRange::Ports(range)) => {
            Ports::new(port(range.from)?, port(range.to)?).map_err(|error| error.to_string())
        }
        None => Err("a port that is neither a port nor a span".to_owned()),
    }
}

/// A rule as written, or why it cannot be read; `None` for a rule about
/// IPv6 addresses, which match nothing a machine can send.
fn rule(rule: &model::Rule) -> Result<Option<Rule>, String> {
    let action = match model::rule::Action::try_from(rule.action) {
        Ok(model::rule::Action::Allow) => Action::Allow,
        Ok(model::rule::Action::Deny) => Action::Deny,
        Err(_) => return Err(format!("{} is not an action", rule.action)),
    };
    let protocol = match rule.protocol.map(model::rule::Protocol::try_from) {
        None => None,
        Some(Ok(model::rule::Protocol::Tcp)) => Some(Protocol::Tcp),
        Some(Ok(model::rule::Protocol::Udp)) => Some(Protocol::Udp),
        Some(Ok(model::rule::Protocol::Icmp)) => Some(Protocol::Icmp),
        Some(Err(_)) => return Err(format!("{:?} is not a protocol", rule.protocol)),
    };
    let ports = rule.ports.iter().map(ports).collect::<Result<_, _>>()?;
    let to = match block(&rule.to) {
        Some(to) => to,
        None if ipv6_block(&rule.to) => return Ok(None),
        None => return Err(format!("{:?} is not a block of addresses", rule.to)),
    };
    Ok(Some(Rule {
        action,
        to,
        protocol,
        ports,
    }))
}

fn ipv6_block(text: &str) -> bool {
    let (address, prefix) = match text.split_once('/') {
        Some((address, prefix)) => (address, Some(prefix)),
        None => (text, None),
    };
    address.parse::<std::net::Ipv6Addr>().is_ok()
        && prefix.is_none_or(|prefix| prefix.parse::<u8>().is_ok_and(|length| length <= 128))
}

/// What a net may send out, as the state says it. A net whose egress says
/// nothing lets nothing out, and the worker says so: an older build stored
/// one when an Egress call gave none or an empty one, or a create or a plug
/// gave an empty one (a net made without one gets everything).
fn egress(egress: Option<&model::Egress>) -> Egress {
    match egress.and_then(|egress| egress.egress.as_ref()) {
        Some(model::egress::Egress::Everything(true)) => Egress::Everything,
        Some(model::egress::Egress::Everything(false)) => Egress::Nothing,
        None => Egress::Unsaid,
        Some(model::egress::Egress::Rules(rules)) => {
            let mut read = Vec::with_capacity(rules.rules.len());
            for (at, written) in rules.rules.iter().enumerate() {
                match rule(written) {
                    Ok(Some(rule)) => read.push(rule),
                    Ok(None) => {}
                    Err(why) => return Egress::Unread { rule: at, why },
                }
            }
            Egress::Rules(read)
        }
    }
}

fn members(
    state: &virtax_cluster::state::State,
) -> impl Iterator<Item = (&str, Ipv4Addr, HostKind)> {
    state
        .table::<virtax_cluster::state::Members>()
        .in_order()
        .filter_map(|member| match member.node.as_ref()?.kind.as_ref()? {
            cluster::learner::Kind::Worker(worker) => {
                Some((worker.name.as_str(), address(&worker.at)?, HostKind::Worker))
            }
            cluster::learner::Kind::Ingress(ingress) => Some((
                ingress.name.as_str(),
                address(&ingress.at)?,
                HostKind::Ingress,
            )),
        })
}

/// The addresses of the cluster's nodes besides its members' IPv4 ones
/// (which [`routes`] gives): the controls' given as IPv4 addresses, and, for
/// every member and control whose address is a host name, the IPv4
/// addresses `resolved` last had for it.
pub fn other_nodes<'a>(
    state: &'a virtax_cluster::state::State,
    controls: impl IntoIterator<Item = &'a str>,
    resolved: &Resolved,
) -> Vec<Ipv4Addr> {
    let members = state
        .table::<virtax_cluster::state::Members>()
        .in_order()
        .filter_map(|member| match member.node.as_ref()?.kind.as_ref()? {
            cluster::learner::Kind::Worker(worker) => Some(worker.at.as_str()),
            cluster::learner::Kind::Ingress(ingress) => Some(ingress.at.as_str()),
        });
    let mut names = Vec::new();
    let mut nodes = Vec::new();
    for (at, member) in controls
        .into_iter()
        .map(|at| (at, false))
        .chain(members.map(|at| (at, true)))
    {
        match At::of(at) {
            At::Name(name) => names.push(name),
            At::Address(IpAddr::V4(address)) if !member => nodes.push(address),
            At::Address(_) => {}
        }
    }
    nodes.extend(resolved.addresses(names));
    nodes
}

/// The workers whose build applies the seventh rules, under which a net has
/// a scope other than the cluster's own, as each last said:
/// the only ones a net of a connected network is ever placed on. One that
/// falls behind, by saying less, is no longer among them at once.
fn knowing_connected(state: &virtax_cluster::state::State) -> Vec<&str> {
    state
        .table::<virtax_cluster::state::Members>()
        .in_order()
        .filter(|member| virtax_cluster::rules::can(member.applies, virtax_cluster::rules::SEVENTH))
        .filter_map(|member| match member.node.as_ref()?.kind.as_ref()? {
            cluster::learner::Kind::Worker(worker) => Some(worker.name.as_str()),
            cluster::learner::Kind::Ingress(_) => None,
        })
        .collect()
}

/// The scope of `net`, when it can be read: the cluster's own, or the
/// routed network it names.
pub(crate) fn scope_of(net: &model::NetDevice) -> Option<Scope> {
    match net.scope {
        None => Some(Scope::Cluster),
        Some(number) => match Vni::new(number) {
            Ok(vni) => Some(Scope::Evpn(vni)),
            Err(error) => {
                tracing::warn!(net = %net.name, %error, "a net whose scope cannot be read is not routed");
                None
            }
        },
    }
}

/// The scope a net of this worker's view of the cluster is in: the cluster's
/// own when it names none, or none at all when the number it names is no
/// routed network's.
pub fn scope_of_net(net: &crate::state::Net) -> Option<Scope> {
    match net.scope {
        None => Some(Scope::Cluster),
        Some(number) => Vni::new(number).ok().map(Scope::Evpn),
    }
}

/// Every network of the cluster that is connected to a routed network, with
/// its range.
fn connected(state: &virtax_cluster::state::State) -> Vec<ConnectedRoute> {
    state
        .table::<virtax_cluster::state::Networks>()
        .in_order()
        .filter_map(|network| {
            let model::extern_::Kind::Evpn(evpn) = network.extern_.as_ref()?.kind.as_ref()?;
            let vni = Vni::new(evpn.vni).ok()?;
            let range = Block::v4(network.range.as_deref()?).ok().flatten()?;
            Some(ConnectedRoute {
                vni,
                network: NetworkId::new(network.id.as_str()),
                range,
            })
        })
        .collect()
}

/// Every network of the cluster connected to a routed network, as the
/// host's speaker is told of it: its routed network, the targets it imports
/// and exports, and its range; no nets yet.
pub fn told(state: &virtax_cluster::state::State) -> crate::speaker::Told {
    state
        .table::<virtax_cluster::state::Networks>()
        .in_order()
        .filter_map(|network| {
            let model::extern_::Kind::Evpn(evpn) = network.extern_.as_ref()?.kind.as_ref()?;
            Some((
                network.id.clone(),
                crate::speaker::Network {
                    evpn: crate::speaker::Evpn {
                        vni: evpn.vni,
                        import: evpn.import.clone(),
                        export: evpn.export.clone(),
                    },
                    range: network.range.clone().unwrap_or_default(),
                    nets: std::collections::BTreeSet::new(),
                },
            ))
        })
        .collect()
}

pub fn routes(
    state: &virtax_cluster::state::State,
    at: u64,
    this: &NodeName,
    tap: &dyn Fn(&str, &str) -> String,
) -> Routes {
    let workers: Vec<(&str, Ipv4Addr, HostKind)> = members(state).collect();
    let knowing = knowing_connected(state);
    let nets = state
        .taken_order::<virtax_cluster::state::Machines>()
        .filter_map(|machine| Some((machine, machine.on.as_deref()?)))
        .flat_map(|(machine, on)| {
            let devices = machine
                .shape
                .as_ref()
                .map(|shape| shape.devices.as_slice())
                .unwrap_or_default();
            let here = on == this.0.as_str();
            let place = match here {
                true => None,
                false => workers
                    .iter()
                    .find(|(name, _, _)| *name == on)
                    .map(|(_, underlay, _)| Place::On { worker: *underlay }),
            };
            let on_a_knowing_worker = here || knowing.contains(&on);
            devices.iter().filter_map(move |device| {
                let Some(model::device::Kind::Net(net)) = &device.kind else {
                    return None;
                };
                let scope = scope_of(net)?;
                if matches!(scope, Scope::Evpn(_)) && !on_a_knowing_worker {
                    tracing::debug!(machine = %machine.id, net = %net.name, worker = on, "a net of a connected network on a worker whose build cannot apply its rules is not routed");
                    return None;
                }
                let place = match &place {
                    Some(place) => place.clone(),
                    None => Place::Here {
                        tap: tap(&machine.id, &net.name).parse().ok()?,
                    },
                };
                Some(NetRoute {
                    scope,
                    owner: machine.id.clone(),
                    name: net.name.clone(),
                    address: address(net.address.as_deref()?)?,
                    network: NetworkId::new(net.network.as_str()),
                    place,
                    egress: egress(net.egress.as_ref()),
                    at: Position(at),
                })
            })
        })
        .collect();
    Routes {
        nets,
        hosts: workers
            .iter()
            .filter(|(name, _, _)| *name != this.0.as_str())
            .map(|(_, underlay, kind)| HostRoute {
                address: *underlay,
                underlay: *underlay,
                kind: *kind,
            })
            .collect(),
        services: Vec::new(),
        nodes: workers.iter().map(|(_, at, _)| *at).collect(),
        replies: replies(state, &workers),
        public: Vec::new(),
        connected: connected(state),
    }
}

fn net_address(state: &virtax_cluster::state::State, machine: &str, net: &str) -> Option<Ipv4Addr> {
    state
        .table::<virtax_cluster::state::Machines>()
        .get(&String::from(machine))?
        .shape
        .as_ref()?
        .devices
        .iter()
        .find_map(|device| match &device.kind {
            Some(model::device::Kind::Net(found)) if found.name == net => {
                address(found.address.as_deref()?)
            }
            _ => None,
        })
}

fn replies(
    state: &virtax_cluster::state::State,
    hosts: &[(&str, Ipv4Addr, HostKind)],
) -> Vec<ReplyRoute> {
    state
        .table::<virtax_cluster::state::Ports>()
        .in_order()
        .filter_map(|public| {
            let to = public.to.as_ref()?;
            let holder = state
                .table::<virtax_cluster::state::Ranges>()
                .by_in_order::<virtax_cluster::state::RangeByAddress>(
                    &public.address..=&public.address,
                )
                .flat_map(|range| &range.held)
                .find(|held| held.address == public.address)?;
            let ingress = hosts
                .iter()
                .find(|(name, _, _)| *name == holder.by)
                .map(|(_, underlay, _)| *underlay)?;
            Some(ReplyRoute {
                address: net_address(state, &to.machine, &to.net)?,
                protocol: match public.protocol() {
                    cluster::Protocol::Tcp => Transport::Tcp,
                    cluster::Protocol::Udp => Transport::Udp,
                },
                port: u16::try_from(to.port).ok()?,
                ingress,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A state of `rest` with `members` put in their order.
    fn with_members(
        mut state: virtax_cluster::state::State,
        members: impl IntoIterator<Item = cluster::Member>,
    ) -> virtax_cluster::state::State {
        for member in members {
            let Ok(_) = state.put::<virtax_cluster::state::Members>(member);
        }
        state
    }

    #[test]
    fn a_node_by_name_is_kept_from_the_machines_as_one_by_address() {
        let control = Ipv4Addr::new(192, 168, 0, 30);
        let learner = Ipv4Addr::new(192, 168, 0, 40);
        let state = with_members(
            cluster::State::default().into(),
            vec![
                worker("worker-0", "10.1.0.1"),
                worker("worker-1", "worker-1.example"),
            ],
        );
        let by_address = other_nodes(&state, ["192.168.0.30"], &Resolved::default());
        assert_eq!(by_address, [control]);
        let resolved = Resolved::knowing("ctl-0.example", &[control]);
        let by_name = other_nodes(&state, ["ctl-0.example"], &resolved);
        assert_eq!(by_name, [control]);
        let resolved = Resolved::knowing("worker-1.example", &[learner]);
        assert_eq!(
            other_nodes(&state, ["192.168.0.30"], &resolved),
            [control, learner]
        );
        let routes = routes(&state, 1, &"worker-0".into(), &|_, _| "tap".into());
        assert_eq!(routes.nodes, [Ipv4Addr::new(10, 1, 0, 1)]);
    }

    #[test]
    fn a_name_not_resolved_yet_keeps_nothing_and_an_ip_address_is_never_resolved() {
        let state = with_members(
            cluster::State::default().into(),
            vec![worker("worker-0", "10.1.0.1")],
        );
        assert!(other_nodes(&state, ["ctl-0.example", "fd00::1"], &Resolved::default()).is_empty());
    }

    fn worker(name: &str, at: &str) -> cluster::Member {
        cluster::Member {
            node: Some(cluster::Learner {
                kind: Some(cluster::learner::Kind::Worker(cluster::Worker {
                    name: name.into(),
                    at: at.into(),
                })),
            }),
            ..Default::default()
        }
    }

    fn machine(id: &str, on: &str, address: &str) -> cluster::Placed {
        cluster::Placed {
            id: id.into(),
            on: Some(on.into()),
            shape: Some(model::Shape {
                devices: vec![model::Device {
                    kind: Some(model::device::Kind::Net(model::NetDevice {
                        scope: None,
                        name: "eth0".into(),
                        network: "net_a".into(),
                        address: Some(address.into()),
                        egress: Some(model::Egress {
                            egress: Some(model::egress::Egress::Everything(false)),
                        }),
                        names: Vec::new(),
                    })),
                }],
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn with_rules(mut placed: cluster::Placed, rules: Vec<model::Rule>) -> cluster::Placed {
        if let Some(model::device::Kind::Net(net)) = placed
            .shape
            .as_mut()
            .and_then(|shape| shape.devices.first_mut())
            .and_then(|device| device.kind.as_mut())
        {
            net.egress = Some(model::Egress {
                egress: Some(model::egress::Egress::Rules(model::Rules { rules })),
            });
        }
        placed
    }

    fn written(
        action: model::rule::Action,
        to: &str,
        ports: Vec<model::port_or_range::PortOrRange>,
    ) -> model::Rule {
        model::Rule {
            action: action as i32,
            to: to.into(),
            protocol: Some(model::rule::Protocol::Tcp as i32),
            ports: ports
                .into_iter()
                .map(|ports| model::PortOrRange {
                    port_or_range: Some(ports),
                })
                .collect(),
        }
    }

    fn applying(mut member: cluster::Member, from: u32, to: u32) -> cluster::Member {
        member.applies = Some(cluster::Applies { from, to });
        member
    }

    fn connected_machine(id: &str, on: &str, address: &str, scope: u32) -> cluster::Placed {
        let mut placed = machine(id, on, address);
        if let Some(model::device::Kind::Net(net)) = placed
            .shape
            .as_mut()
            .and_then(|shape| shape.devices.first_mut())
            .and_then(|device| device.kind.as_mut())
        {
            net.scope = Some(scope);
            net.network = "net_c".into();
        }
        placed
    }

    fn connected_network(id: &str, vni: u32, range: &str) -> cluster::KeptNetwork {
        cluster::KeptNetwork {
            id: id.into(),
            range: Some(range.into()),
            extern_: Some(model::Extern {
                kind: Some(model::extern_::Kind::Evpn(model::Evpn {
                    vni,
                    import: vec!["65000:1".into()],
                    export: vec!["65000:1".into()],
                })),
            }),
            ..Default::default()
        }
    }

    /// A cluster of two workers, worker-1's build applying rules `from` to
    /// `to`, with a machine of the cluster's own and one of a connected
    /// network on each, and the connected network itself.
    fn two_workers(from: u32, to: u32) -> virtax_cluster::state::State {
        let mut state = with_members(
            crate::machines_held::with(
                cluster::State::default(),
                vec![
                    machine("mch_own0", "worker-0", "10.64.0.7"),
                    connected_machine("mch_con0", "worker-0", "10.9.0.7", 10042),
                    machine("mch_own1", "worker-1", "10.64.0.9"),
                    connected_machine("mch_con1", "worker-1", "10.9.0.9", 10042),
                ],
            ),
            vec![
                applying(worker("worker-0", "10.1.0.1"), 5, 7),
                applying(worker("worker-1", "10.1.0.2"), from, to),
            ],
        );
        let Ok(_) = state.put::<virtax_cluster::state::Networks>(connected_network(
            "net_c",
            10042,
            "10.9.0.0/24",
        ));
        state
    }

    fn routed(routes: &Routes) -> Vec<(&str, Scope)> {
        routes
            .nets
            .iter()
            .map(|net| (net.owner.as_str(), net.scope))
            .collect()
    }

    #[test]
    fn a_net_has_its_scope_and_a_connected_network_its_range_from_the_state() {
        let state = two_workers(5, 7);
        let routes = routes(&state, 7, &"worker-0".into(), &|machine, net| {
            format!("t-{machine}-{net}")
        });
        let vni = Vni::new(10042).expect("a number");
        assert_eq!(
            routed(&routes),
            [
                ("mch_own0", Scope::Cluster),
                ("mch_con0", Scope::Evpn(vni)),
                ("mch_own1", Scope::Cluster),
                ("mch_con1", Scope::Evpn(vni)),
            ]
        );
        assert_eq!(
            routes.connected,
            [ConnectedRoute {
                vni,
                network: NetworkId::new("net_c"),
                range: Block::new(Ipv4Addr::new(10, 9, 0, 0), 24).expect("a block"),
            }]
        );
    }

    #[test]
    fn a_net_of_a_connected_network_is_placed_on_no_worker_whose_build_cannot_apply_its_rules() {
        let own = |state: &virtax_cluster::state::State| {
            let routes = routes(state, 7, &"worker-0".into(), &|machine, net| {
                format!("t-{machine}-{net}")
            });
            routed(&routes)
                .into_iter()
                .map(|(owner, _)| owner.to_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            own(&two_workers(5, 6)),
            ["mch_own0", "mch_con0", "mch_own1"],
            "a worker of a build before rules 7 is never a connected net's place"
        );
        assert_eq!(
            own(&two_workers(5, 7)),
            ["mch_own0", "mch_con0", "mch_own1", "mch_con1"]
        );
        let mut behind = two_workers(5, 7);
        let Ok(_) = behind.put::<virtax_cluster::state::Members>(applying(
            worker("worker-1", "10.1.0.2"),
            5,
            6,
        ));
        assert_eq!(
            own(&behind),
            ["mch_own0", "mch_con0", "mch_own1"],
            "a worker that falls behind is out of every connected net's place at once"
        );
        let mut unsaid = two_workers(5, 7);
        let Ok(_) = unsaid.put::<virtax_cluster::state::Members>(worker("worker-1", "10.1.0.2"));
        assert_eq!(
            own(&unsaid),
            ["mch_own0", "mch_con0", "mch_own1"],
            "nor one that has not said what it applies"
        );
        let Ok(_) = behind.put::<virtax_cluster::state::Members>(applying(
            worker("worker-1", "10.1.0.2"),
            5,
            7,
        ));
        assert_eq!(
            own(&behind),
            ["mch_own0", "mch_con0", "mch_own1", "mch_con1"],
            "and a worker that comes back to rules 7 is a connected net's place again"
        );
    }

    #[test]
    fn a_net_is_the_net_a_vmm_holds_by_its_name_and_address_whatever_its_scope() {
        let wanted = crate::state::Net {
            name: "eth1".into(),
            address: "10.9.0.7".into(),
            scope: Some(10042),
        };
        let held = crate::state::Net {
            scope: None,
            ..wanted.clone()
        };
        assert!(wanted.is(&held), "what a vmm says it runs carries no scope");
        let moved = crate::state::Net {
            address: "10.9.0.8".into(),
            ..wanted.clone()
        };
        assert!(!wanted.is(&moved));
        assert_eq!(
            scope_of_net(&wanted),
            Some(Scope::Evpn(Vni::new(10042).expect("a number")))
        );
        assert_eq!(scope_of_net(&held), Some(Scope::Cluster));
        let unreadable = crate::state::Net {
            scope: Some(0),
            ..wanted
        };
        assert_eq!(scope_of_net(&unreadable), None);
    }

    #[test]
    fn a_net_whose_scope_names_no_routed_network_is_not_routed() {
        let state = with_members(
            crate::machines_held::with(
                cluster::State::default(),
                vec![
                    connected_machine("mch_zero", "worker-0", "10.9.0.7", 0),
                    connected_machine("mch_wide", "worker-0", "10.9.0.8", 1 << 24),
                    machine("mch_own", "worker-0", "10.64.0.7"),
                ],
            ),
            vec![applying(worker("worker-0", "10.1.0.1"), 5, 7)],
        );
        let routes = routes(&state, 7, &"worker-0".into(), &|machine, net| {
            format!("t-{machine}-{net}")
        });
        assert_eq!(routed(&routes), [("mch_own", Scope::Cluster)]);
    }

    #[test]
    fn the_nets_are_routed_in_the_order_their_machines_were_made_not_by_id() {
        let state = with_members(
            crate::machines_held::with(
                cluster::State::default(),
                vec![
                    machine("mch_z", "worker-1", "10.64.0.9"),
                    machine("mch_m", "worker-0", "10.64.0.7"),
                    machine("mch_a", "worker-1", "10.64.0.5"),
                ],
            ),
            vec![
                worker("worker-0", "10.1.0.1"),
                worker("worker-1", "10.1.0.2"),
            ],
        );
        let routes = routes(&state, 7, &"worker-0".into(), &|machine, net| {
            format!("t-{machine}-{net}")
        });
        assert_eq!(
            routes
                .nets
                .iter()
                .map(|net| net.owner.as_str())
                .collect::<Vec<_>>(),
            ["mch_z", "mch_m", "mch_a"]
        );
    }

    #[test]
    fn a_rule_an_older_build_let_in_that_cannot_be_read_shuts_its_net_and_no_other() {
        use model::port_or_range::PortOrRange::{Port, Ports as Span};
        use model::rule::Action::{Allow, Deny};
        let span = |from, to| Span(model::PortRange { from, to });
        let deny_all = written(Deny, "0.0.0.0/0", Vec::new());
        let unread: Vec<(Vec<model::Rule>, usize)> = vec![
            (
                vec![
                    written(Allow, "10.9.0.0/16", vec![Port(70000)]),
                    deny_all.clone(),
                ],
                0,
            ),
            (vec![written(Allow, "10.9.0.0/16", vec![Port(0)])], 0),
            (vec![written(Allow, "10.9.0.0/16", vec![span(90, 80)])], 0),
            (vec![written(Allow, "10.9.0.0/16", vec![span(0, 80)])], 0),
            (
                vec![written(Allow, "10.9.0.0/16", vec![span(80, 65536)])],
                0,
            ),
            (vec![deny_all.clone(), written(Deny, "", Vec::new())], 1),
            (vec![written(Deny, "10.0.0.0/33", Vec::new())], 0),
            (vec![written(Deny, "nowhere", Vec::new())], 0),
            (
                vec![model::Rule {
                    action: 7,
                    ..written(Deny, "10.9.0.0/16", Vec::new())
                }],
                0,
            ),
            (
                vec![model::Rule {
                    protocol: Some(9),
                    ..written(Deny, "10.9.0.0/16", Vec::new())
                }],
                0,
            ),
            (
                vec![model::Rule {
                    ports: vec![model::PortOrRange {
                        port_or_range: None,
                    }],
                    ..written(Deny, "10.9.0.0/16", Vec::new())
                }],
                0,
            ),
        ];
        for (rules, at) in unread {
            let state = with_members(
                crate::machines_held::with(
                    cluster::State::default(),
                    vec![
                        with_rules(machine("mch_a", "worker-0", "10.64.0.2"), rules.clone()),
                        with_rules(
                            machine("mch_b", "worker-0", "10.64.0.3"),
                            vec![written(
                                Allow,
                                "10.9.0.0/16",
                                vec![Port(443), span(8000, 8099)],
                            )],
                        ),
                        machine("mch_c", "worker-0", "10.64.0.4"),
                    ],
                ),
                vec![worker("worker-0", "10.1.0.1")],
            );
            let routes = routes(&state, 7, &"worker-0".into(), &|machine, net| {
                format!("t-{machine}-{net}")
            });
            assert!(
                matches!(&routes.nets[0].egress, Egress::Unread { rule, .. } if *rule == at),
                "{rules:?} gives {:?}",
                routes.nets[0].egress
            );
            assert_eq!(
                routes.nets[1].egress,
                Egress::Rules(vec![Rule {
                    action: Action::Allow,
                    to: Block::new(Ipv4Addr::new(10, 9, 0, 0), 16).unwrap(),
                    protocol: Some(Protocol::Tcp),
                    ports: vec![Ports::one(443).unwrap(), Ports::new(8000, 8099).unwrap()],
                }])
            );
            assert_eq!(routes.nets[2].egress, Egress::Nothing);
        }
    }

    #[test]
    fn the_api_and_the_worker_count_a_nets_rules_alike_and_bound_them_alike() {
        assert_eq!(virtax_machine::MOST_RULES, virtax_network::MOST_RULES);
        let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = |below: u32| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            u32::try_from(seed >> 33).unwrap_or(0) % below
        };
        for _ in 0..5_000 {
            let rules: Vec<model::Rule> = (0..next(12))
                .map(|_| {
                    let ports = (0..next(6))
                        .map(|_| {
                            let from = 1 + next(60_000);
                            model::PortOrRange {
                                port_or_range: Some(match next(2) {
                                    0 => model::port_or_range::PortOrRange::Port(from),
                                    _ => {
                                        model::port_or_range::PortOrRange::Ports(model::PortRange {
                                            from,
                                            to: from + next(5_000),
                                        })
                                    }
                                }),
                            }
                        })
                        .collect();
                    model::Rule {
                        action: i32::try_from(next(2)).unwrap_or(0),
                        to: format!("10.{}.0.0/{}", next(256), 8 + next(25)),
                        protocol: match next(4) {
                            0 => None,
                            protocol => Some(i32::try_from(protocol - 1).unwrap_or(0)),
                        },
                        ports,
                    }
                })
                .collect();
            let read = egress(Some(&model::Egress {
                egress: Some(model::egress::Egress::Rules(model::Rules {
                    rules: rules.clone(),
                })),
            }));
            assert!(matches!(read, Egress::Rules(_)), "{rules:?}");
            assert_eq!(
                virtax_machine::rules_counted(&rules),
                virtax_network::egress_entries(&read),
                "{rules:?}"
            );
        }
    }

    #[test]
    fn a_net_whose_egress_says_nothing_is_read_as_said_nothing() {
        let with = |egress: Option<model::Egress>| {
            let mut placed = machine("mch_a", "worker-0", "10.64.0.2");
            if let Some(model::device::Kind::Net(net)) = placed
                .shape
                .as_mut()
                .and_then(|shape| shape.devices.first_mut())
                .and_then(|device| device.kind.as_mut())
            {
                net.egress = egress;
            }
            let state = with_members(
                crate::machines_held::with(cluster::State::default(), vec![placed]),
                vec![worker("worker-0", "10.1.0.1")],
            );
            routes(&state, 7, &"worker-0".into(), &|machine, net| {
                format!("t-{machine}-{net}")
            })
            .nets[0]
                .egress
                .clone()
        };
        assert_eq!(with(Some(model::Egress { egress: None })), Egress::Unsaid);
        assert_eq!(with(None), Egress::Unsaid);
        assert_eq!(
            with(Some(model::Egress {
                egress: Some(model::egress::Egress::Everything(true)),
            })),
            Egress::Everything
        );
    }

    #[test]
    fn a_rule_about_ipv6_addresses_is_read_as_matching_nothing_a_machine_sends() {
        let state = with_members(
            crate::machines_held::with(
                cluster::State::default(),
                vec![with_rules(
                    machine("mch_a", "worker-0", "10.64.0.2"),
                    vec![
                        written(model::rule::Action::Deny, "::/0", Vec::new()),
                        written(model::rule::Action::Deny, "10.9.0.0/16", Vec::new()),
                    ],
                )],
            ),
            vec![worker("worker-0", "10.1.0.1")],
        );
        let routes = routes(&state, 7, &"worker-0".into(), &|machine, net| {
            format!("t-{machine}-{net}")
        });
        let Egress::Rules(rules) = &routes.nets[0].egress else {
            panic!("{:?}", routes.nets[0].egress);
        };
        assert_eq!(
            rules.iter().map(|rule| rule.to).collect::<Vec<_>>(),
            [Block::new(Ipv4Addr::new(10, 9, 0, 0), 16).unwrap()]
        );
    }

    #[test]
    fn a_net_here_goes_to_its_tap_and_one_elsewhere_to_its_worker() {
        let state = with_members(
            crate::machines_held::with(
                cluster::State::default(),
                vec![
                    machine("mch_a", "worker-0", "10.64.0.2"),
                    machine("mch_b", "worker-1", "10.64.0.3"),
                ],
            ),
            vec![
                worker("worker-0", "10.1.0.1"),
                worker("worker-1", "10.1.0.2"),
            ],
        );
        let routes = routes(&state, 7, &"worker-0".into(), &|machine, net| {
            format!("t-{machine}-{net}")
        });
        assert_eq!(routes.nets.len(), 2);
        assert_eq!(
            routes.nets[0].place,
            Place::Here {
                tap: "t-mch_a-eth0".parse().unwrap()
            }
        );
        assert_eq!(
            routes.nets[1].place,
            Place::On {
                worker: Ipv4Addr::new(10, 1, 0, 2)
            }
        );
        assert_eq!(routes.nets[0].egress, Egress::Nothing);
        assert_eq!(
            (routes.nets[0].owner.as_str(), routes.nets[0].name.as_str()),
            ("mch_a", "eth0")
        );
        assert_eq!(routes.nets[1].at, Position(7));
        assert_eq!(routes.hosts.len(), 1);
        assert_eq!(routes.hosts[0].underlay, Ipv4Addr::new(10, 1, 0, 2));
    }

    #[test]
    fn what_a_public_port_points_at_answers_back_through_its_ingress_node() {
        let mut state = with_members(
            crate::machines_held::with(
                cluster::State {
                    ..Default::default()
                },
                vec![machine("mch_a", "worker-0", "10.64.0.2")],
            ),
            vec![
                worker("worker-0", "10.1.0.1"),
                cluster::Member {
                    node: Some(cluster::Learner {
                        kind: Some(cluster::learner::Kind::Ingress(cluster::Ingress {
                            name: "ingress-0".into(),
                            at: "10.1.0.9".into(),
                        })),
                    }),
                    ..Default::default()
                },
            ],
        );
        let Ok(_) = state.put::<virtax_cluster::state::Ranges>(cluster::Range {
            held: vec![cluster::range::Held {
                address: "203.0.113.7".into(),
                by: "ingress-0".into(),
            }],
            ..Default::default()
        });
        let Ok(_) = state.put::<virtax_cluster::state::Ports>(cluster::PublicPort {
            address: "203.0.113.7".into(),
            port: 443,
            protocol: cluster::Protocol::Tcp.into(),
            to: Some(cluster::Target {
                machine: "mch_a".into(),
                net: "eth0".into(),
                port: 8443,
            }),
            ..Default::default()
        });
        let routes = routes(&state, 1, &"worker-0".into(), &|_, _| "tap".into());
        assert_eq!(
            routes.replies,
            vec![ReplyRoute {
                address: Ipv4Addr::new(10, 64, 0, 2),
                protocol: Transport::Tcp,
                port: 8443,
                ingress: Ipv4Addr::new(10, 1, 0, 9),
            }]
        );
    }

    #[test]
    fn the_gateway_is_the_first_address_of_the_range_after_its_own() {
        let gateway = |range: &str| gateway(range.parse().expect("a block"));
        assert_eq!(gateway("10.64.0.0/10"), Ipv4Addr::new(10, 64, 0, 1));
        assert_eq!(gateway("10.70.3.9/10"), Ipv4Addr::new(10, 64, 0, 1));
        assert_eq!(gateway("172.16.8.0/22"), Ipv4Addr::new(172, 16, 8, 1));
    }

    #[test]
    fn the_worker_asks_at_most_four_name_servers_of_the_configuration_that_are_ipv4_addresses() {
        let given = [
            "9.9.9.9",
            "dns.example",
            "2620:fe::fe",
            "1.1.1.1",
            "8.8.8.8",
            "8.8.4.4",
            "4.4.4.4",
        ]
        .map(String::from);
        assert_eq!(
            name_servers(&given),
            [[9, 9, 9, 9], [1, 1, 1, 1], [8, 8, 8, 8], [8, 8, 4, 4]].map(Ipv4Addr::from)
        );
    }
}
