use std::net::Ipv4Addr;
use std::time::Duration;

use aya::Ebpf;
use aya::maps::Map;
use aya::programs::tc::TcAttachType;
use virtax_network_maps::{self as maps, Address, MOST_BLOCKS, names};

use super::{
    GATEWAY, TcpSeen, attached, carries, isolated, kernel_name, programs, read, receive, routes,
    tap, tcp_answer, tcp_frame, udp_frame,
};
use crate::netlink::{Change, Netlink};
use crate::network::{EDGES, edge_pin, table};
use crate::{
    Block, CardName, Edge, Error, Network, PublicRoute, Routes, Settings, TUNNEL, Target,
    Transport, system,
};

const PUBLIC: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 10);
const MACHINE: Ipv4Addr = Ipv4Addr::new(10, 1, 2, 3);
const OTHER_MACHINE: Ipv4Addr = Ipv4Addr::new(10, 1, 2, 4);
const CALLER: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 9);
const STRANGER: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 33);
const SHARED: [&str; 5] = [
    names::NETS,
    names::UNDERLAYS,
    names::SEEN,
    names::CONFIG,
    names::TRACE,
];

fn card(name: &str) -> CardName {
    Netlink::open()
        .expect("a netlink socket")
        .make_pair(name, &format!("{name}-p"))
        .expect("a card");
    name.parse().expect("a device name")
}

fn with_edge(mut settings: Settings, card: CardName) -> Settings {
    settings.edges = vec![Edge { card }];
    settings
}

fn callers() -> Block {
    Block::new(Ipv4Addr::new(198, 51, 100, 0), 24).expect("a block")
}

fn public(port: u16, protocol: Transport, to: Target, from: Option<Vec<Block>>) -> PublicRoute {
    PublicRoute {
        address: PUBLIC,
        port,
        protocol,
        to,
        from,
    }
}

fn target(address: Ipv4Addr, port: u16) -> Target {
    Target { address, port }
}

fn key(address: Ipv4Addr, port: u16, protocol: u8) -> maps::PortKey {
    maps::PortKey {
        address: address.octets(),
        port: port.to_be_bytes(),
        protocol,
        _pad: 0,
    }
}

const NO_BLOCK: maps::Block = maps::Block {
    address: [0; 4],
    mask: [0; 4],
};

fn entry(to: Target, from: Option<Vec<maps::Block>>) -> maps::Public {
    let mut entry = maps::Public {
        address: to.address.octets(),
        port: to.port.to_be_bytes(),
        everyone: 1,
        count: 0,
        from: [NO_BLOCK; MOST_BLOCKS],
    };
    if let Some(blocks) = from {
        entry.everyone = 0;
        entry.count = u8::try_from(blocks.len()).expect("few");
        entry.from[..blocks.len()].copy_from_slice(&blocks);
    }
    entry
}

fn edge(network: &mut Network) -> &mut Ebpf {
    network.edge.as_mut().expect("the edge is loaded")
}

fn sorted<V: aya::Pod>(network: &mut Network, name: &'static str) -> Vec<(maps::PortKey, V)> {
    let mut entries: Vec<(maps::PortKey, V)> = table::<maps::PortKey, V>(edge(network), name)
        .expect("the map")
        .iter()
        .collect::<Result<_, _>>()
        .expect("the map can be read");
    entries.sort_unstable_by_key(|(key, _)| (key.address, key.port, key.protocol));
    entries
}

fn map_id(ebpf: &Ebpf, name: &str) -> u32 {
    match ebpf.map(name) {
        Some(Map::HashMap(data) | Map::Array(data)) => data.info().expect("the map's info").id(),
        _ => unreachable!("{name} is a hash map or an array"),
    }
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_edge_runs_back_out_before_from_other_hosts_and_at_the_edge_on_its_card_with_the_same_maps() {
    isolated("edge-open", |settings| {
        let pins = settings.pins.clone();
        let card = card("vx-edge");
        let mut network = Network::open(with_edge(settings, card)).expect("the network opens");
        let tunnel = system::index(TUNNEL).expect("the tunnel");
        let index = system::index("vx-edge").expect("the card");
        assert_eq!(
            attached(tunnel, TcAttachType::Ingress),
            [kernel_name("back_out"), kernel_name("from_other_hosts")]
        );
        assert_eq!(
            attached(index, TcAttachType::Ingress),
            [kernel_name("at_the_edge")]
        );
        for name in ["back_out", names::PUBLIC, names::ENTERED] {
            assert!(pins.join(name).exists(), "{name} is pinned");
        }
        assert!(
            pins.join(EDGES).join("vx-edge").exists(),
            "at_the_edge is pinned for its card"
        );

        for name in SHARED {
            assert_eq!(
                map_id(&network.ebpf, name),
                map_id(edge(&mut network), name),
                "{name} is one map"
            );
        }
        let net = maps::Net {
            network: 7,
            at: 1,
            place: 42,
            kind: maps::place::HERE,
            moved: 0,
            _pad: [0; 2],
        };
        table::<Address, maps::Net>(&mut network.ebpf, names::NETS)
            .expect("the worker's map")
            .insert(&MACHINE.octets(), &net, 0)
            .expect("written");
        let seen = table::<Address, maps::Net>(edge(&mut network), names::NETS)
            .expect("the edge's map")
            .get(&MACHINE.octets(), 0)
            .expect("the edge sees what the worker wrote");
        assert_eq!(seen, net);
        let config = aya::maps::Array::<_, maps::Config>::try_from(
            edge(&mut network)
                .map_mut(names::CONFIG)
                .expect("the configuration"),
        )
        .expect("an array")
        .get(&0, 0)
        .expect("the configuration can be read");
        assert_eq!((config.gateway, config.tunnel), (GATEWAY.octets(), tunnel));
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn reopening_keeps_the_edge_in_order_moves_it_to_a_new_card_and_takes_it_away_without_one() {
    isolated("edge-reopen", |settings| {
        let pins = settings.pins.clone();
        let first = card("vx-edge-a");
        let second = card("vx-edge-b");
        let mut network =
            Network::open(with_edge(settings.clone(), first.clone())).expect("the network opens");
        let machine = tap("vx-reopen-e");
        network
            .tap(&machine, crate::Scope::Cluster, MACHINE)
            .expect("the tap");
        let mut given = routes(&machine);
        given.public = vec![public(443, Transport::Tcp, target(MACHINE, 8443), None)];
        network.apply(&given).expect("apply");
        let tunnel = system::index(TUNNEL).expect("the tunnel");
        let a = system::index("vx-edge-a").expect("a card");
        let b = system::index("vx-edge-b").expect("a card");
        let hooks = [(tunnel, TcAttachType::Ingress), (a, TcAttachType::Ingress)];
        let before = programs(&hooks);
        drop(network);
        assert_eq!(programs(&hooks), before);

        let mut network =
            Network::open(with_edge(settings.clone(), first)).expect("the network opens again");
        let after = programs(&hooks);
        assert_eq!(after.len(), 3);
        assert!(after.iter().zip(&before).all(|(new, old)| new != old));
        assert_eq!(
            attached(tunnel, TcAttachType::Ingress),
            [kernel_name("back_out"), kernel_name("from_other_hosts")]
        );
        assert_eq!(
            sorted::<maps::Public>(&mut network, names::PUBLIC).len(),
            1,
            "the public ports outlive the program"
        );
        drop(network);

        let network =
            Network::open(with_edge(settings.clone(), second)).expect("the network opens on b");
        assert!(attached(a, TcAttachType::Ingress).is_empty());
        assert_eq!(
            attached(b, TcAttachType::Ingress),
            [kernel_name("at_the_edge")]
        );
        assert_eq!(
            attached(tunnel, TcAttachType::Ingress),
            [kernel_name("back_out"), kernel_name("from_other_hosts")]
        );
        drop(network);

        let mut network = Network::open(settings).expect("the network opens without an edge");
        assert!(network.edge.is_none());
        assert!(attached(b, TcAttachType::Ingress).is_empty());
        assert_eq!(
            attached(tunnel, TcAttachType::Ingress),
            [kernel_name("from_other_hosts")]
        );
        for name in [EDGES, "back_out", names::PUBLIC, names::ENTERED] {
            assert!(!pins.join(name).exists(), "{name} is gone");
        }
        given.public.clear();
        network.apply(&given).expect("apply without public ports");
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn apply_brings_the_public_ports_and_their_way_back_to_the_routes_given() {
    isolated("edge-apply", |settings| {
        let card = card("vx-edge");
        let mut network = Network::open(with_edge(settings, card)).expect("the network opens");
        let machine = tap("vx-apply-e");
        network
            .tap(&machine, crate::Scope::Cluster, MACHINE)
            .expect("the tap");
        let mut given = routes(&machine);
        given.public = vec![
            public(443, Transport::Tcp, target(MACHINE, 8443), None),
            public(
                53,
                Transport::Udp,
                target(OTHER_MACHINE, 5353),
                Some(vec![
                    Block::new(Ipv4Addr::new(198, 51, 100, 77), 24).expect("a block"),
                    Block::new(STRANGER, 32).expect("a block"),
                ]),
            ),
            public(22, Transport::Tcp, target(MACHINE, 22), Some(vec![])),
        ];
        network.apply(&given).expect("apply");
        let callers = maps::Block {
            address: [198, 51, 100, 0],
            mask: [255, 255, 255, 0],
        };
        let stranger = maps::Block {
            address: STRANGER.octets(),
            mask: [255; 4],
        };
        assert_eq!(
            sorted::<maps::Public>(&mut network, names::PUBLIC),
            [
                (
                    key(PUBLIC, 22, maps::protocol::TCP),
                    entry(target(MACHINE, 22), Some(vec![]))
                ),
                (
                    key(PUBLIC, 53, maps::protocol::UDP),
                    entry(target(OTHER_MACHINE, 5353), Some(vec![callers, stranger]))
                ),
                (
                    key(PUBLIC, 443, maps::protocol::TCP),
                    entry(target(MACHINE, 8443), None)
                ),
            ]
        );

        given.public.remove(1);
        given.public[0] = public(
            443,
            Transport::Tcp,
            target(MACHINE, 9443),
            Some(vec![self::callers()]),
        );
        network.apply(&given).expect("apply again");
        let changed = [
            (
                key(PUBLIC, 22, maps::protocol::TCP),
                entry(target(MACHINE, 22), Some(vec![])),
            ),
            (
                key(PUBLIC, 443, maps::protocol::TCP),
                entry(target(MACHINE, 9443), Some(vec![callers])),
            ),
        ];
        assert_eq!(sorted::<maps::Public>(&mut network, names::PUBLIC), changed);

        let mut crowded = given.clone();
        crowded.public[1].from = Some(vec![self::callers(); MOST_BLOCKS + 1]);
        assert!(matches!(
            network.apply(&crowded),
            Err(Error::Blocks {
                blocks: 17,
                port: 22,
                ..
            })
        ));
        let mut twice = given.clone();
        twice
            .public
            .push(public(443, Transport::Tcp, target(MACHINE, 80), None));
        assert!(matches!(
            network.apply(&twice),
            Err(Error::PublicTwice { port: 443, .. })
        ));
        assert_eq!(sorted::<maps::Public>(&mut network, names::PUBLIC), changed);

        let mut one_target = given.clone();
        one_target
            .public
            .push(public(8080, Transport::Tcp, target(MACHINE, 9443), None));
        network
            .apply(&one_target)
            .expect("two public ports may point at one target");
        assert_eq!(sorted::<maps::Public>(&mut network, names::PUBLIC).len(), 3);

        given.public.clear();
        network.apply(&given).expect("apply with no public port");
        assert!(sorted::<maps::Public>(&mut network, names::PUBLIC).is_empty());
    });
}

/// The ingress node asks the worker to send the answers itself only for
/// public ports at an address in its own ranges whose answers leave from
/// the worker, and the set follows the routes.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn apply_has_the_answers_of_ports_in_ranges_whose_answers_leave_from_the_worker_leave_from_it() {
    isolated("edge-from-worker", |mut settings| {
        settings.answered_from = vec![Block::new(PUBLIC, 32).expect("a block")];
        let card = card("vx-edge-w");
        let mut network = Network::open(with_edge(settings, card)).expect("the network opens");
        let machine = tap("vx-from-w");
        network
            .tap(&machine, crate::Scope::Cluster, MACHINE)
            .expect("the tap");
        let mut given = routes(&machine);
        given.public = vec![
            public(443, Transport::Tcp, target(MACHINE, 8443), None),
            public(53, Transport::Udp, target(MACHINE, 53), None),
            PublicRoute {
                address: STRANGER,
                ..public(443, Transport::Tcp, target(MACHINE, 8443), None)
            },
        ];
        network.apply(&given).expect("apply");
        assert_eq!(
            sorted::<u8>(&mut network, names::FROM_WORKER),
            [
                (key(PUBLIC, 53, maps::protocol::UDP), 1),
                (key(PUBLIC, 443, maps::protocol::TCP), 1),
            ],
            "only the ports at the range's address"
        );
        given.public.remove(1);
        network.apply(&given).expect("apply again");
        assert_eq!(
            sorted::<u8>(&mut network, names::FROM_WORKER),
            [(key(PUBLIC, 443, maps::protocol::TCP), 1)]
        );
    });
}

/// Apply caps the largest segment of every TCP public port at its range's
/// cap, and sets none where the cap changes nothing a machine sends (1410
/// or more) nor on a UDP port.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn apply_caps_the_largest_segment_of_each_tcp_public_port_where_it_changes_something() {
    isolated("edge-segments", |mut settings| {
        let roomy = Ipv4Addr::new(203, 0, 113, 20);
        settings.largest_segments = vec![
            (Block::new(PUBLIC, 32).expect("a block"), 1360),
            (Block::new(roomy, 32).expect("a block"), 1410),
        ];
        let card = card("vx-edge-s");
        let mut network = Network::open(with_edge(settings, card)).expect("the network opens");
        let machine = tap("vx-segment");
        network
            .tap(&machine, crate::Scope::Cluster, MACHINE)
            .expect("the tap");
        let mut given = routes(&machine);
        given.public = vec![
            public(443, Transport::Tcp, target(MACHINE, 8443), None),
            public(53, Transport::Udp, target(MACHINE, 53), None),
            PublicRoute {
                address: roomy,
                ..public(443, Transport::Tcp, target(MACHINE, 8443), None)
            },
            PublicRoute {
                address: STRANGER,
                ..public(443, Transport::Tcp, target(MACHINE, 8443), None)
            },
        ];
        network.apply(&given).expect("apply");
        assert_eq!(
            sorted::<u16>(&mut network, names::SEGMENTS),
            [(key(PUBLIC, 443, maps::protocol::TCP), 1360)],
            "the TCP port at the capped range's address, and no other"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn public_ports_without_an_edge_are_an_error_and_change_nothing() {
    isolated("edge-none", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        assert!(network.edge.is_none());
        let machine = tap("vx-none-e");
        network
            .tap(&machine, crate::Scope::Cluster, MACHINE)
            .expect("the tap");
        let mut given = routes(&machine);
        given.public = vec![public(443, Transport::Tcp, target(MACHINE, 8443), None)];
        assert!(matches!(network.apply(&given), Err(Error::NoEdge)));
        assert!(read::<Address, maps::Net>(&mut network, names::NETS).is_empty());
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn remove_takes_the_edge_away_and_leaves_the_card() {
    isolated("edge-remove", |settings| {
        let pins = settings.pins.clone();
        let card = card("vx-edge");
        let mut network = Network::open(with_edge(settings, card)).expect("the network opens");
        let machine = tap("vx-remove-e");
        network
            .tap(&machine, crate::Scope::Cluster, MACHINE)
            .expect("the tap");
        let mut given = routes(&machine);
        given.public = vec![public(443, Transport::Tcp, target(MACHINE, 8443), None)];
        network.apply(&given).expect("apply");
        network.remove().expect("remove");
        let index = system::index("vx-edge").expect("the card stays");
        assert!(attached(index, TcAttachType::Ingress).is_empty());
        assert_eq!(system::index(TUNNEL), None);
        assert!(!pins.exists());
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn what_arrives_at_a_public_port_reaches_the_machine_here_with_the_callers_address() {
    isolated("edge-carry", |settings| {
        let name = tap("vx-card-e");
        system::make_tap(&name).expect("a card");
        let card = system::queue(&name).expect("a queue of the card");
        let index = system::index(name.as_str()).expect("the card");
        Netlink::open()
            .expect("a netlink socket")
            .set(index, Change::Up)
            .expect("the card up");
        let settings = with_edge(settings, name.as_str().parse().expect("a device name"));
        let mut network = Network::open(settings).expect("the network opens");
        let machine = tap("vx-carry-e");
        network
            .tap(&machine, crate::Scope::Cluster, MACHINE)
            .expect("the tap");
        let mut given: Routes = routes(&machine);
        given.public = vec![public(
            7777,
            Transport::Udp,
            target(MACHINE, 9999),
            Some(vec![callers()]),
        )];
        network.apply(&given).expect("apply");
        let queue = system::queue(&machine).expect("a queue of the tap, as a vmm opens it");

        let send = |from: Ipv4Addr, payload: &[u8]| {
            let frame = udp_frame((from, 40000), (PUBLIC, 7777), payload);
            std::io::Write::write_all(&mut &card, &frame).expect("the caller sends");
        };
        let seen = (0..15)
            .find_map(|_| {
                send(CALLER, b"to the public port");
                receive(&queue, Duration::from_millis(200), |seen| {
                    seen.to == (MACHINE, 9999)
                })
            })
            .expect("the machine hears the caller");
        assert_eq!(seen.from, CALLER);
        assert_eq!(seen.destination, maps::hardware(MACHINE.octets()));
        assert_eq!(seen.source, maps::hardware(GATEWAY.octets()));
        assert_eq!(seen.payload, b"to the public port");

        send(STRANGER, b"from a stranger");
        assert!(
            receive(&queue, Duration::from_millis(500), |seen| seen.from
                == STRANGER)
            .is_none(),
            "a caller outside the blocks is not let in"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_edge_on_two_cards_carries_a_public_port_from_either_and_leaves_every_other_port_to_the_host()
{
    const SYN: u8 = 0x02;
    const SYN_ACK: u8 = 0x12;
    isolated("edge-shared", |settings| {
        let first = tap("vx-card-f");
        system::make_tap(&first).expect("the first card");
        let first_card = system::queue(&first).expect("a queue of the first card");
        let first_index = system::index(first.as_str()).expect("the first card");
        let name = tap("vx-card.2063");
        system::make_tap(&name).expect("a card");
        let card = system::queue(&name).expect("a queue of the card");
        let index = system::index(name.as_str()).expect("the card");
        let mut netlink = Netlink::open().expect("a netlink socket");
        netlink
            .set(index, Change::Hardware(maps::hardware(GATEWAY.octets())))
            .expect("the card's hardware address");
        netlink.set(index, Change::Up).expect("the card up");
        netlink.without_arp(index).expect("no ARP on the card");
        netlink
            .add_address(index, PUBLIC)
            .expect("the public address");
        netlink
            .add_route(index, CALLER, PUBLIC)
            .expect("a way back to the caller");
        carries(&mut netlink, &name);
        netlink
            .set(
                first_index,
                Change::Hardware(maps::hardware(GATEWAY.octets())),
            )
            .expect("the first card's hardware address");
        netlink
            .set(first_index, Change::Up)
            .expect("the first card up");
        carries(&mut netlink, &first);

        let mut settings = with_edge(settings, first.as_str().parse().expect("a device name"));
        settings.edges.push(Edge {
            card: name.as_str().parse().expect("a device name"),
        });
        let mut network = Network::open(settings).expect("the network opens");
        let machine = tap("vx-shared-m");
        network
            .tap(&machine, crate::Scope::Cluster, MACHINE)
            .expect("the tap");
        let mut given: Routes = routes(&machine);
        given.public = vec![public(7777, Transport::Udp, target(MACHINE, 9999), None)];
        network.apply(&given).expect("apply");
        let queue = system::queue(&machine).expect("a queue of the tap, as a vmm opens it");
        for index in [first_index, index] {
            assert_eq!(
                attached(index, TcAttachType::Ingress),
                [kernel_name("at_the_edge")]
            );
        }

        let _ssh = std::net::TcpListener::bind((PUBLIC, 22)).expect("the host's own SSH listener");
        let _https =
            std::net::TcpListener::bind((PUBLIC, 443)).expect("the host's own HTTPS listener");
        let dns = std::net::UdpSocket::bind((PUBLIC, 53)).expect("the host's own DNS listener");
        dns.set_read_timeout(Some(Duration::from_millis(200)))
            .expect("a timeout");

        let send =
            |frame: &[u8]| std::io::Write::write_all(&mut &card, frame).expect("the caller sends");
        let seen = (0..15)
            .find_map(|_| {
                send(&udp_frame(
                    (CALLER, 40000),
                    (PUBLIC, 7777),
                    b"to the public port",
                ));
                receive(&queue, Duration::from_millis(200), |seen| {
                    seen.to == (MACHINE, 9999)
                })
            })
            .expect("the given-out port reaches the machine from the second card");
        assert_eq!(seen.from, CALLER);
        let seen = (0..15)
            .find_map(|_| {
                let frame = udp_frame((CALLER, 40003), (PUBLIC, 7777), b"from the first card");
                std::io::Write::write_all(&mut &first_card, &frame).expect("the caller sends");
                receive(&queue, Duration::from_millis(200), |seen| {
                    seen.to == (MACHINE, 9999) && seen.payload == b"from the first card"
                })
            })
            .expect("the given-out port reaches the machine from the first card");
        assert_eq!(seen.from, CALLER);

        let mut buffer = [0; 64];
        let heard = (0..15).find_map(|_| {
            send(&udp_frame((CALLER, 40001), (PUBLIC, 53), b"a question"));
            dns.recv_from(&mut buffer).ok()
        });
        let (read, from) = heard.expect("53 reaches the host's own listener");
        assert_eq!(&buffer[..read], b"a question");
        assert_eq!(from, (CALLER, 40001).into());

        for port in [22, 443] {
            let answered = (0..15).any(|_| {
                send(&tcp_frame((CALLER, 40002), (PUBLIC, port), SYN));
                let deadline = std::time::Instant::now() + Duration::from_millis(200);
                let mut frame = vec![0; 65_536];
                while std::time::Instant::now() < deadline {
                    let mut wait = libc::pollfd {
                        fd: std::os::fd::AsRawFd::as_raw_fd(&card),
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    // SAFETY: poll reads and writes one pollfd, which lives across the call.
                    if unsafe { libc::poll(&raw mut wait, 1, 50) } <= 0 {
                        continue;
                    }
                    let Ok(read) = std::io::Read::read(&mut &card, &mut frame) else {
                        continue;
                    };
                    let wanted = TcpSeen {
                        from: (PUBLIC, port),
                        to: (CALLER, 40002),
                        flags: SYN_ACK,
                    };
                    if tcp_answer(&frame[..read]) == Some(wanted) {
                        return true;
                    }
                }
                false
            });
            assert!(answered, "{port} reaches the host's own listener");
        }
        assert!(
            receive(&queue, Duration::from_millis(300), |seen| seen.from
                == CALLER)
            .is_none(),
            "nothing but the given-out port reaches the machine"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_edge_runs_on_vlan_cards_whose_names_have_a_dot() {
    isolated("edge-vlan", |settings| {
        let pins = settings.pins.clone();
        let first = card("vx-edge.2063");
        let second = card("vx-bond.2063");
        let mut both = with_edge(settings.clone(), first.clone());
        both.edges.push(Edge {
            card: second.clone(),
        });
        let network = Network::open(both).expect("the network opens on VLAN cards");
        let a = system::index("vx-edge.2063").expect("a card");
        let b = system::index("vx-bond.2063").expect("a card");
        for index in [a, b] {
            assert_eq!(
                attached(index, TcAttachType::Ingress),
                [kernel_name("at_the_edge")]
            );
        }
        for card in [&first, &second] {
            assert!(
                pins.join(EDGES).join(edge_pin(card)).exists(),
                "{card} is pinned"
            );
        }
        drop(network);

        let network =
            Network::open(with_edge(settings, second)).expect("the network opens again on one");
        assert!(attached(a, TcAttachType::Ingress).is_empty());
        assert_eq!(
            attached(b, TcAttachType::Ingress),
            [kernel_name("at_the_edge")]
        );
        assert!(!pins.join(EDGES).join(edge_pin(&first)).exists());
        drop(network);
    });
}

/// Runs `test` on another thread in a network namespace of its own, set up as
/// [`isolated`] sets one up, with `pins` as its pin directory: a second node's
/// network beside the first on the same host.
fn beside<T: Send>(
    settings: &Settings,
    pins: &std::path::Path,
    test: impl FnOnce(Settings) -> T + Send,
) -> T {
    let mut settings = settings.clone();
    settings.pins = pins.to_owned();
    settings.edges = Vec::new();
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                // SAFETY: unshare touches no memory; CLONE_NEWNET moves only this thread to a network namespace of its own.
                let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
                assert_eq!(unshared, 0, "unshare: {}", std::io::Error::last_os_error());
                let mut netlink = Netlink::open().expect("a netlink socket");
                let lo = system::index("lo").expect("lo");
                netlink.set(lo, Change::Up).expect("lo up");
                netlink
                    .add_address(lo, super::THIS)
                    .expect("this host's address on lo");
                if !super::dummies() {
                    netlink
                        .make_pair(crate::DEVICE, "virtax-net0p")
                        .expect("a pair in place of the dummy");
                    let pair = system::index(crate::DEVICE).expect("the pair");
                    netlink
                        .without_arp(pair)
                        .expect("a pair that answers no ARP, as a dummy");
                }
                test(settings)
            })
            .join()
            .expect("the second node's thread")
    })
}

/// An ingress node and a worker on one host, each in a network namespace and
/// with a pin directory of its own: the worker's network, opened after the
/// ingress's, leaves the edge attached on the card and the ingress's maps
/// pinned, and each has its tunnel on the same port in its own namespace.
/// Sharing one pin directory, as both did before --pins, the worker's open
/// took the edge away.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_ingress_and_a_worker_on_one_host_each_keep_their_network() {
    isolated("one-host", |settings| {
        let card = card("vx-onehost");
        let index = system::index(card.as_str()).expect("the card");
        let ingress =
            Network::open(with_edge(settings.clone(), card)).expect("the ingress's network opens");
        assert!(attached(index, TcAttachType::Ingress).contains(&kernel_name("at_the_edge")));
        let pins = std::path::PathBuf::from(format!("{}-worker", settings.pins.display()));
        let worker_tunnel = beside(&settings, &pins, |settings| {
            let worker = Network::open(settings).expect("the worker's network opens beside it");
            let tunnel = system::index(TUNNEL);
            drop(worker);
            tunnel
        });
        drop(std::fs::remove_dir_all(&pins));
        assert!(
            worker_tunnel.is_some(),
            "the worker has its tunnel in its namespace"
        );
        assert!(
            attached(index, TcAttachType::Ingress).contains(&kernel_name("at_the_edge")),
            "the edge is still attached on the card"
        );
        assert!(
            settings.pins.join(names::PUBLIC).exists(),
            "the ingress's public ports stay pinned"
        );
        assert!(
            system::index(TUNNEL).is_some(),
            "the ingress keeps its tunnel"
        );
        drop(ingress);
    });
}

/// A second network over a pin directory another holds, as a worker beside
/// an ingress node with no --pins of its own: it is refused, naming the
/// directory, and the edge stays attached on the card. Opened over it, it
/// would have taken the edge away with no error.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_second_network_over_one_pin_directory_is_refused_and_the_edge_stays() {
    isolated("held-pins", |settings| {
        let card = card("vx-held");
        let index = system::index(card.as_str()).expect("the card");
        let ingress =
            Network::open(with_edge(settings.clone(), card)).expect("the ingress's network opens");
        let pins = settings.pins.clone();
        let refused = beside(&settings, &pins, |settings| {
            Network::open(settings).err().map(|error| error.to_string())
        });
        let refused = refused.expect("the second network is refused");
        assert!(
            refused.contains("is held by another network")
                && refused.contains(&*pins.to_string_lossy()),
            "refused, naming the directory: {refused}"
        );
        assert!(
            attached(index, TcAttachType::Ingress).contains(&kernel_name("at_the_edge")),
            "the edge is still attached on the card"
        );
        drop(ingress);
    });
}

/// A network that replaces another, as an upgrade starts the new program
/// while the old one ends: it waits for the old one to let go of the pin
/// directory, and opens.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_network_waits_a_moment_for_the_one_it_replaces_to_let_go() {
    isolated("replaced", |settings| {
        let (opened, open) = std::sync::mpsc::channel();
        let old = settings.clone();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                let network = Network::open(old).expect("the old network opens");
                let _ = opened.send(());
                std::thread::sleep(Duration::from_millis(200));
                drop(network);
            });
            open.recv().expect("the old network is open");
            Network::open(settings.clone()).expect("the new network opens once the old lets go");
        });
    });
}
