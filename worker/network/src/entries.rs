use std::collections::HashMap;
use std::hash::Hash;
use std::net::{Ipv4Addr, SocketAddrV4};

use virtax_network_maps::{self as maps, MOST_BLOCKS, MOST_RULES};

use crate::{
    Action, Block, Egress, Error, Flow, NetRoute, NetworkId, Position, Protocol, PublicRoute, Rule,
    Transport,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Located {
    Here { tap: u32 },
    There { worker: Ipv4Addr },
    Nowhere,
}

pub(crate) fn number(network: &NetworkId) -> u64 {
    // FNV-1a over 64 bits: its offset basis and its prime.
    const BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    network
        .as_str()
        .bytes()
        .fold(BASIS, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(PRIME)
        })
        .max(1)
}

pub(crate) fn net(network: u64, located: Located, at: Position, moved: bool) -> maps::Net {
    let (kind, place) = match located {
        Located::Here { tap } => (maps::place::HERE, tap),
        Located::There { worker } => (maps::place::THERE, u32::from_ne_bytes(worker.octets())),
        Located::Nowhere => (0, 0),
    };
    maps::Net {
        network,
        at: at.0,
        place,
        kind,
        moved: u8::from(moved),
        _pad: [0; 2],
    }
}

pub(crate) fn replaces(new: &maps::Net, old: &maps::Net) -> bool {
    let caught_up = new.kind == old.kind && new.place == old.place;
    new.at >= old.at && (old.moved == 0 || caught_up)
}

const NO_BLOCK: maps::Block = maps::Block {
    address: [0; 4],
    mask: [0; 4],
};

const NO_RULE: maps::Rule = maps::Rule {
    block: NO_BLOCK,
    first: 0,
    last: 0,
    protocol: maps::protocol::ANY,
    allow: 0,
    _pad: [0; 2],
};

fn verdict(verdict: u8) -> maps::Egress {
    maps::Egress {
        verdict,
        count: 0,
        _pad: [0; 2],
        rules: [NO_RULE; MOST_RULES],
    }
}

/// What a net whose rules cannot be carried out is given: nothing out.
pub(crate) fn closed() -> maps::Egress {
    verdict(maps::verdict::NOTHING)
}

/// A net whose rules cannot be carried out, and why.
pub(crate) struct Closed<'a> {
    pub(crate) net: &'a NetRoute,
    pub(crate) why: Error,
}

/// Each net's egress entry by its address. A net whose rules cannot be
/// carried out lets nothing out, and is among the closed; every other net
/// gets its own entry as if that one were not there.
pub(crate) fn egresses<'a>(
    nets: impl IntoIterator<Item = &'a NetRoute>,
) -> (HashMap<maps::Address, maps::Egress>, Vec<Closed<'a>>) {
    let mut closed = Vec::new();
    let entries = nets
        .into_iter()
        .map(|net| {
            let entry = egress(net.address, &net.egress).unwrap_or_else(|why| {
                closed.push(Closed { net, why });
                verdict(maps::verdict::NOTHING)
            });
            (net.address.octets(), entry)
        })
        .collect();
    (entries, closed)
}

/// How many entries a net's rules make: what [`MOST_RULES`] bounds.
pub fn egress_entries(egress: &Egress) -> usize {
    match egress {
        Egress::Rules(rules) => rules.iter().map(|rule| flatten(rule).len()).sum(),
        Egress::Everything | Egress::Nothing | Egress::Unread { .. } | Egress::Unsaid => 0,
    }
}

pub(crate) fn egress(address: Ipv4Addr, egress: &Egress) -> Result<maps::Egress, Error> {
    let mut entry = verdict(maps::verdict::EVERYTHING);
    match egress {
        Egress::Everything => {}
        Egress::Nothing => entry.verdict = maps::verdict::NOTHING,
        Egress::Unsaid => return Err(Error::EgressUnsaid { address }),
        Egress::Unread { rule, why } => {
            return Err(Error::RuleNotRead {
                address,
                rule: *rule,
                why: why.clone(),
            });
        }
        Egress::Rules(rules) => {
            let flat: Vec<maps::Rule> = rules.iter().flat_map(flatten).collect();
            let count = u8::try_from(flat.len())
                .ok()
                .filter(|_| flat.len() <= MOST_RULES)
                .ok_or(Error::Rules {
                    address,
                    entries: flat.len(),
                })?;
            entry.verdict = maps::verdict::RULES;
            entry.count = count;
            entry.rules[..flat.len()].copy_from_slice(&flat);
        }
    }
    Ok(entry)
}

fn block(block: Block) -> maps::Block {
    let mask = block.mask();
    maps::Block {
        address: (block.address() & mask).octets(),
        mask: mask.octets(),
    }
}

pub(crate) fn protocol(transport: Transport) -> u8 {
    match transport {
        Transport::Tcp => maps::protocol::TCP,
        Transport::Udp => maps::protocol::UDP,
    }
}

pub(crate) fn port_key(address: Ipv4Addr, port: u16, transport: Transport) -> maps::PortKey {
    maps::PortKey {
        address: address.octets(),
        port: port.to_be_bytes(),
        protocol: protocol(transport),
        _pad: 0,
    }
}

pub(crate) fn flow_key(flow: &Flow) -> maps::FlowKey {
    maps::FlowKey {
        machine: flow.machine.octets(),
        caller: flow.other.octets(),
        machine_port: flow.machine_port.to_be_bytes(),
        caller_port: flow.other_port.to_be_bytes(),
        protocol: protocol(flow.transport),
        _pad: [0; 3],
    }
}

pub(crate) fn flow(key: &maps::FlowKey) -> Option<Flow> {
    let transport = match key.protocol {
        maps::protocol::TCP => Transport::Tcp,
        maps::protocol::UDP => Transport::Udp,
        _ => return None,
    };
    Some(Flow {
        machine: Ipv4Addr::from(key.machine),
        machine_port: u16::from_be_bytes(key.machine_port),
        other: Ipv4Addr::from(key.caller),
        other_port: u16::from_be_bytes(key.caller_port),
        transport,
    })
}

pub(crate) fn public(route: &PublicRoute) -> Result<maps::Public, Error> {
    let mut entry = maps::Public {
        address: route.to.address.octets(),
        port: route.to.port.to_be_bytes(),
        everyone: 1,
        count: 0,
        from: [NO_BLOCK; MOST_BLOCKS],
    };
    if let Some(blocks) = &route.from {
        let count = u8::try_from(blocks.len())
            .ok()
            .filter(|_| blocks.len() <= MOST_BLOCKS)
            .ok_or(Error::Blocks {
                address: route.address,
                port: route.port,
                protocol: route.protocol,
                blocks: blocks.len(),
            })?;
        entry.everyone = 0;
        entry.count = count;
        for (slot, given) in entry.from.iter_mut().zip(blocks) {
            *slot = block(*given);
        }
    }
    Ok(entry)
}

/// `given` as the programs read blocks; none when there are more than they
/// hold.
pub(crate) fn blocks(given: &[Block]) -> Option<maps::Blocks> {
    let count = u8::try_from(given.len())
        .ok()
        .filter(|_| given.len() <= MOST_BLOCKS)?;
    let mut blocks = maps::Blocks {
        count,
        _pad: [0; 3],
        blocks: [maps::Block {
            address: [0; 4],
            mask: [0; 4],
        }; MOST_BLOCKS],
    };
    for (slot, given) in blocks.blocks.iter_mut().zip(given) {
        *slot = block(*given);
    }
    Some(blocks)
}

/// The public ports whose answers leave from the worker: those of `routes`
/// at an address in `answered_from`.
pub(crate) fn from_worker(
    routes: &[PublicRoute],
    answered_from: &[Block],
) -> HashMap<maps::PortKey, u8> {
    routes
        .iter()
        .filter(|route| {
            answered_from
                .iter()
                .any(|block| block.contains(route.address))
        })
        .map(|route| (port_key(route.address, route.port, route.protocol), 1))
        .collect()
}

/// The largest TCP segment a caller may offer through each public port of
/// `routes`: the cap of the first block of `caps` its address lies in, kept
/// only where it is below what a machine sends anyway.
pub(crate) fn segments(
    routes: &[PublicRoute],
    caps: &[(Block, u16)],
) -> HashMap<maps::PortKey, u16> {
    routes
        .iter()
        .filter(|route| route.protocol == Transport::Tcp)
        .filter_map(|route| {
            let (_, cap) = caps
                .iter()
                .find(|(block, _)| block.contains(route.address))?;
            (*cap < maps::LARGEST_SEGMENT)
                .then(|| (port_key(route.address, route.port, route.protocol), *cap))
        })
        .collect()
}

pub(crate) fn back(under: SocketAddrV4) -> maps::Back {
    maps::Back {
        address: under.ip().octets(),
        port: under.port().to_be_bytes(),
        _pad: [0; 2],
    }
}

pub(crate) fn public_ports(
    routes: &[PublicRoute],
) -> Result<HashMap<maps::PortKey, maps::Public>, Error> {
    let mut public = HashMap::with_capacity(routes.len());
    for route in routes {
        let outside = port_key(route.address, route.port, route.protocol);
        if public.insert(outside, self::public(route)?).is_some() {
            return Err(Error::PublicTwice {
                address: route.address,
                port: route.port,
                protocol: route.protocol,
            });
        }
    }
    Ok(public)
}

fn flatten(rule: &Rule) -> Vec<maps::Rule> {
    let block = block(rule.to);
    let protocol = match rule.protocol {
        None => maps::protocol::ANY,
        Some(Protocol::Icmp) => maps::protocol::ICMP,
        Some(Protocol::Tcp) => maps::protocol::TCP,
        Some(Protocol::Udp) => maps::protocol::UDP,
    };
    let allow = match rule.action {
        Action::Allow => 1,
        Action::Deny => 0,
    };
    let entry = |first, last| maps::Rule {
        block,
        first,
        last,
        protocol,
        allow,
        _pad: [0; 2],
    };
    match rule.ports.as_slice() {
        [] => vec![entry(0, u16::MAX)],
        ports => ports
            .iter()
            .map(|ports| entry(ports.from(), ports.to()))
            .collect(),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Changes<K, V> {
    pub(crate) put: Vec<(K, V)>,
    pub(crate) remove: Vec<K>,
}

pub(crate) fn changes<K, V>(
    current: &HashMap<K, V>,
    wanted: &HashMap<K, V>,
    replaces: impl Fn(&V, &V) -> bool,
) -> Changes<K, V>
where
    K: Copy + Eq + Hash,
    V: Copy + PartialEq,
{
    let put = wanted
        .iter()
        .filter(|(key, new)| {
            current
                .get(*key)
                .is_none_or(|old| old != *new && replaces(new, old))
        })
        .map(|(key, new)| (*key, *new))
        .collect();
    let remove = current
        .keys()
        .filter(|key| !wanted.contains_key(*key))
        .copied()
        .collect();
    Changes { put, remove }
}

pub(crate) fn always<V>(_: &V, _: &V) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::net::Ipv4Addr;

    use virtax_network_maps::{self as maps, MOST_RULES};

    use super::{Changes, Located, always, changes, egress, egresses, net, number, replaces};
    use crate::{
        Action, Block, Egress, Error, NetRoute, NetworkId, Place, Ports, Position, Protocol, Rule,
    };

    fn rule(
        action: Action,
        block: (Ipv4Addr, u8),
        protocol: Option<Protocol>,
        ports: &[(u16, u16)],
    ) -> Rule {
        Rule {
            action,
            to: Block::new(block.0, block.1).expect("a prefix length of at most 32"),
            protocol,
            ports: ports
                .iter()
                .map(|(from, to)| Ports::new(*from, *to).expect("an ordered span"))
                .collect(),
        }
    }

    #[test]
    fn a_network_numbers_the_same_way_every_time_and_never_zero() {
        let one = NetworkId::new("net-6f1c");
        assert_eq!(number(&one), number(&NetworkId::new("net-6f1c")));
        assert_ne!(number(&one), number(&NetworkId::new("net-6f1d")));
        assert_eq!(number(&NetworkId::new("")), 0xcbf2_9ce4_8422_2325);
        assert_eq!(number(&NetworkId::new("a")), 0xaf63_dc4c_8601_ec8c);
        assert_ne!(number(&one), 0);
    }

    #[test]
    fn everything_and_nothing_carry_no_rules() {
        let everything = egress(Ipv4Addr::new(10, 0, 0, 2), &Egress::Everything).expect("fits");
        assert_eq!(
            (everything.verdict, everything.count),
            (maps::verdict::EVERYTHING, 0)
        );
        let nothing = egress(Ipv4Addr::new(10, 0, 0, 2), &Egress::Nothing).expect("fits");
        assert_eq!(
            (nothing.verdict, nothing.count),
            (maps::verdict::NOTHING, 0)
        );
    }

    #[test]
    fn a_rule_with_spans_of_ports_becomes_one_entry_for_each_in_order() {
        let rules = Egress::Rules(vec![
            rule(
                Action::Deny,
                (Ipv4Addr::new(192, 168, 7, 99), 24),
                Some(Protocol::Tcp),
                &[(22, 22), (8000, 8080)],
            ),
            rule(Action::Allow, (Ipv4Addr::new(0, 0, 0, 0), 0), None, &[]),
            rule(
                Action::Deny,
                (Ipv4Addr::new(1, 1, 1, 1), 32),
                Some(Protocol::Icmp),
                &[],
            ),
        ]);
        let entry = egress(Ipv4Addr::new(10, 0, 0, 2), &rules).expect("fits");
        assert_eq!((entry.verdict, entry.count), (maps::verdict::RULES, 4));
        let seen: Vec<_> = entry.rules[..4]
            .iter()
            .map(|rule| {
                (
                    rule.block.address,
                    rule.block.mask,
                    rule.protocol,
                    rule.first,
                    rule.last,
                    rule.allow,
                )
            })
            .collect();
        assert_eq!(
            seen,
            [
                (
                    [192, 168, 7, 0],
                    [255, 255, 255, 0],
                    maps::protocol::TCP,
                    22,
                    22,
                    0
                ),
                (
                    [192, 168, 7, 0],
                    [255, 255, 255, 0],
                    maps::protocol::TCP,
                    8000,
                    8080,
                    0
                ),
                ([0, 0, 0, 0], [0, 0, 0, 0], maps::protocol::ANY, 0, 65535, 1),
                (
                    [1, 1, 1, 1],
                    [255, 255, 255, 255],
                    maps::protocol::ICMP,
                    0,
                    65535,
                    0
                ),
            ]
        );
        assert!(
            entry.rules[4..]
                .iter()
                .all(|rule| rule.allow == 0 && rule.last == 0)
        );
    }

    #[test]
    fn more_entries_than_the_map_holds_is_an_error() {
        let ports: Vec<(u16, u16)> = (1..=17).map(|port| (port, port)).collect();
        let address = Ipv4Addr::new(10, 0, 0, 2);
        let fits = Egress::Rules(vec![
            rule(Action::Allow, (address, 32), None, &ports[..16]),
            rule(Action::Deny, (address, 32), None, &ports[..16]),
        ]);
        assert_eq!(egress(address, &fits).expect("fits").count, 32);
        let over = Egress::Rules(vec![
            rule(Action::Allow, (address, 32), None, &ports[..16]),
            rule(Action::Deny, (address, 32), None, &ports),
        ]);
        let Err(Error::Rules { entries, .. }) = egress(address, &over) else {
            panic!("33 entries cannot fit in {MOST_RULES}");
        };
        assert_eq!(entries, 33);
    }

    fn route(last: u8, egress: Egress) -> NetRoute {
        NetRoute {
            scope: crate::Scope::Cluster,
            address: Ipv4Addr::new(10, 0, 0, last),
            network: NetworkId::new("n"),
            place: Place::On {
                worker: Ipv4Addr::new(10, 20, 0, 1),
            },
            egress,
            at: Position(1),
            owner: format!("mch_{last}"),
            name: "eth0".to_owned(),
        }
    }

    fn verdicts(entries: &HashMap<maps::Address, maps::Egress>) -> Vec<(u8, u8, u8)> {
        let mut seen: Vec<_> = entries
            .iter()
            .map(|(address, entry)| (address[3], entry.verdict, entry.count))
            .collect();
        seen.sort_unstable();
        seen
    }

    #[test]
    fn a_net_whose_rules_cannot_be_carried_out_lets_nothing_out_and_holds_up_no_other() {
        let ports: Vec<(u16, u16)> = (1..=33).map(|port| (port, port)).collect();
        let over = |last| {
            Egress::Rules(vec![rule(
                Action::Allow,
                (Ipv4Addr::new(10, 0, 0, last), 32),
                None,
                &ports,
            )])
        };
        let fits = Egress::Rules(vec![rule(
            Action::Deny,
            (Ipv4Addr::new(192, 168, 0, 0), 16),
            Some(Protocol::Tcp),
            &[(22, 22), (80, 90)],
        )]);
        let mut nets = vec![
            route(2, Egress::Everything),
            route(3, over(3)),
            route(4, fits.clone()),
            route(5, Egress::Nothing),
        ];
        let (entries, closed) = egresses(&nets);
        assert_eq!(
            verdicts(&entries),
            [
                (2, maps::verdict::EVERYTHING, 0),
                (3, maps::verdict::NOTHING, 0),
                (4, maps::verdict::RULES, 2),
                (5, maps::verdict::NOTHING, 0),
            ]
        );
        let closed: Vec<_> = closed
            .iter()
            .map(|closed| {
                (
                    closed.net.owner.as_str(),
                    closed.net.name.as_str(),
                    &closed.why,
                )
            })
            .collect();
        assert!(
            matches!(
                closed.as_slice(),
                [("mch_3", "eth0", Error::Rules { entries: 33, .. })]
            ),
            "only the net over the limit is closed, named by machine and net"
        );

        nets[1].egress = Egress::Rules(vec![rule(
            Action::Allow,
            (Ipv4Addr::new(10, 0, 0, 3), 32),
            None,
            &ports[..32],
        )]);
        let (entries, closed) = egresses(&nets);
        assert!(closed.is_empty());
        assert_eq!(
            verdicts(&entries),
            [
                (2, maps::verdict::EVERYTHING, 0),
                (3, maps::verdict::RULES, 32),
                (4, maps::verdict::RULES, 2),
                (5, maps::verdict::NOTHING, 0),
            ],
            "the corrected list opens the net again"
        );
    }

    #[test]
    fn a_net_with_a_rule_that_cannot_be_read_lets_nothing_out_and_holds_up_no_other() {
        let unread = Egress::Unread {
            rule: 1,
            why: "70000 is not a port".to_owned(),
        };
        let nets = vec![route(2, Egress::Everything), route(3, unread)];
        let (entries, closed) = egresses(&nets);
        assert_eq!(
            verdicts(&entries),
            [
                (2, maps::verdict::EVERYTHING, 0),
                (3, maps::verdict::NOTHING, 0)
            ]
        );
        assert!(matches!(
            closed.as_slice(),
            [super::Closed {
                why: Error::RuleNotRead { rule: 1, .. },
                ..
            }]
        ));
        assert_eq!(closed[0].net.owner, "mch_3");
    }

    #[test]
    fn a_net_whose_egress_says_nothing_lets_nothing_out_and_is_among_the_closed() {
        let nets = vec![route(2, Egress::Everything), route(3, Egress::Unsaid)];
        let (entries, closed) = egresses(&nets);
        assert_eq!(
            verdicts(&entries),
            [
                (2, maps::verdict::EVERYTHING, 0),
                (3, maps::verdict::NOTHING, 0)
            ]
        );
        assert!(matches!(
            closed.as_slice(),
            [super::Closed {
                why: Error::EgressUnsaid { .. },
                ..
            }]
        ));
    }

    #[test]
    fn blocks_and_ports_refuse_what_cannot_be() {
        assert!(matches!(
            Block::new(Ipv4Addr::LOCALHOST, 33),
            Err(Error::Prefix(33))
        ));
        assert!(matches!(
            Ports::new(9, 8),
            Err(Error::Ports { from: 9, to: 8 })
        ));
        assert!(matches!(Ports::new(0, 8), Err(Error::Ports { .. })));
        assert_eq!(
            Block::new(Ipv4Addr::LOCALHOST, 0).expect("a prefix").mask(),
            Ipv4Addr::UNSPECIFIED
        );
        assert_eq!(
            Block::new(Ipv4Addr::LOCALHOST, 20)
                .expect("a prefix")
                .mask(),
            Ipv4Addr::new(255, 255, 240, 0)
        );
    }

    #[test]
    fn a_range_reads_as_an_address_and_a_prefix_and_holds_its_hosts() {
        let range: Block = "10.64.0.0/10".parse().expect("a block");
        assert_eq!(range.mask(), Ipv4Addr::new(255, 192, 0, 0));
        assert_eq!(range.to_string(), "10.64.0.0/10");
        assert!(range.holds_host(Ipv4Addr::new(10, 64, 0, 1)));
        assert!(range.holds_host(Ipv4Addr::new(10, 127, 255, 254)));
        assert!(!range.holds_host(Ipv4Addr::new(10, 64, 0, 0)));
        assert!(!range.holds_host(Ipv4Addr::new(10, 127, 255, 255)));
        assert!(!range.holds_host(Ipv4Addr::new(10, 128, 0, 1)));
        for small in ["10.64.0.0/31", "10.64.0.0/32"] {
            let small: Block = small.parse().expect("a block");
            assert!(!small.holds_host(Ipv4Addr::new(10, 64, 0, 1)));
        }
        for unreadable in ["10.64.0.0", "10.64.0/10", "10.64.0.0/x", "10.64.0.0/33"] {
            assert!(unreadable.parse::<Block>().is_err(), "{unreadable}");
        }
    }

    const HERE: Located = Located::Here { tap: 7 };
    const THERE: Located = Located::There {
        worker: Ipv4Addr::new(10, 50, 0, 2),
    };

    #[test]
    fn an_entry_from_an_older_state_never_replaces_a_newer_one() {
        let old = net(5, HERE, Position(10), false);
        assert!(!replaces(&net(5, THERE, Position(9), false), &old));
        assert!(replaces(&net(5, THERE, Position(10), false), &old));
        assert!(replaces(&net(5, THERE, Position(11), false), &old));
    }

    #[test]
    fn a_move_stays_until_the_cluster_has_the_net_in_the_same_place() {
        let moved = net(5, THERE, Position(10), true);
        assert!(!replaces(&net(5, HERE, Position(12), false), &moved));
        assert!(replaces(&net(5, THERE, Position(12), false), &moved));
        assert!(!replaces(&net(5, THERE, Position(9), false), &moved));
    }

    #[test]
    fn changes_add_change_and_remove_but_keep_what_must_stay() {
        let current = HashMap::from([(1, 10), (2, 20), (3, 30)]);
        let wanted = HashMap::from([(2, 21), (3, 29), (4, 40)]);
        let Changes { mut put, remove } = changes(&current, &wanted, |new, old| new > old);
        put.sort_unstable();
        assert_eq!(put, [(2, 21), (4, 40)]);
        assert_eq!(remove, [1]);
        let same = changes(&current, &current, always);
        assert!(same.put.is_empty() && same.remove.is_empty());
    }
}
