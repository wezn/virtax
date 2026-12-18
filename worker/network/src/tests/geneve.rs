//! The tunnel's own Geneve, for real: packets wrapped by hand with the
//! option that names the ingress node a public call came through, sent from
//! another underlay address to this host's tunnel port, and what the worker
//! the machine is on enters for them.

use std::net::SocketAddrV4;

use super::*;

const CALLER: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 7);
const MACHINE: Ipv4Addr = Ipv4Addr::new(10, 1, 2, 3);
const NOT_AN_INGRESS: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 9);
const NO_HOST: Ipv4Addr = Ipv4Addr::new(10, 50, 0, 7);

/// A Geneve packet of kind `wrapped`, naming `ingress` in the option when
/// given, around the Ethernet frame `inner`.
fn geneve(wrapped: u32, ingress: Option<Ipv4Addr>, inner: &[u8]) -> Vec<u8> {
    let vni = wrapped.to_be_bytes();
    let words = if ingress.is_some() { 2 } else { 0 };
    let mut packet = vec![words, 0, 0x65, 0x58, vni[1], vni[2], vni[3], 0];
    if let Some(ingress) = ingress {
        let class = maps::option::CLASS.to_be_bytes();
        packet.extend([
            class[0],
            class[1],
            maps::option::INGRESS,
            maps::option::WORDS,
        ]);
        packet.extend(ingress.octets());
    }
    packet.extend(inner);
    packet
}

/// The Ethernet frame of `frame`, without its virtio-net header.
fn inner_of(frame: &[u8]) -> Vec<u8> {
    let mut inner = frame[VIRTIO_NET_HEADER..].to_vec();
    inner[..6].copy_from_slice(&[0x02, 0, 0, 0, 0, 0x99]);
    inner
}

/// A TCP segment from `from` to `to` whose IP packet is `length` bytes, with
/// the don't-fragment bit set, as a full-size segment of an upload is.
fn tcp_of_length(from: (Ipv4Addr, u16), to: (Ipv4Addr, u16), length: u16) -> Vec<u8> {
    let payload = usize::from(length) - 40;
    let mut segment = Vec::with_capacity(20 + payload);
    segment.extend(from.1.to_be_bytes());
    segment.extend(to.1.to_be_bytes());
    segment.extend([0, 0, 0, 1, 0, 0, 0, 1, 0x50, 0x18, 0xff, 0xff, 0, 0, 0, 0]);
    segment.extend(std::iter::repeat_n(0x5a, payload));
    let mut pseudo = Vec::new();
    pseudo.extend(from.0.octets());
    pseudo.extend(to.0.octets());
    pseudo.extend([0, 6]);
    pseudo.extend(u16::try_from(segment.len()).expect("small").to_be_bytes());
    pseudo.extend(&segment);
    segment[16..18].copy_from_slice(&checksum(&pseudo).to_be_bytes());
    let mut ip = vec![0x45, 0];
    ip.extend(length.to_be_bytes());
    ip.extend([0, 0, 0x40, 0, 64, 6, 0, 0]);
    ip.extend(from.0.octets());
    ip.extend(to.0.octets());
    let sum = checksum(&ip);
    ip[10..12].copy_from_slice(&sum.to_be_bytes());
    let mut frame = Vec::new();
    frame.extend([0x02, 0, 0, 0, 0, 0x99]);
    frame.extend(maps::hardware(from.0.octets()));
    frame.extend([0x08, 0x00]);
    frame.extend(ip);
    frame.extend(segment);
    frame
}

/// Sends `packet` from the underlay address `from` to this host's tunnel.
fn send(from: Ipv4Addr, packet: &[u8]) {
    let socket = std::net::UdpSocket::bind((from, 0)).expect("a socket on the underlay address");
    socket
        .send_to(packet, (THIS, maps::GENEVE_PORT))
        .expect("sent wrapped");
}

/// The ingress node the flow from the caller's port `port` to the machine's
/// port 80 goes back through, as this worker has it entered, if it has.
fn entered(network: &mut Network, port: u16) -> Option<Ipv4Addr> {
    network
        .connections(MACHINE)
        .expect("the connections")
        .public
        .iter()
        .find(|public| public.flow.other_port == port)
        .map(|public| public.ingress)
}

/// Waits up to [`super::COMES_WITHIN`] for the flow from the caller's port
/// `port` to be entered, and says through which ingress node.
fn entered_within(network: &mut Network, port: u16) -> Option<Ipv4Addr> {
    let started = std::time::Instant::now();
    while started.elapsed() < super::COMES_WITHIN {
        if let Some(ingress) = entered(network, port) {
            return Some(ingress);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    None
}

/// A machine here, its tap made, the routes applied, and the underlay
/// addresses `senders` on lo for wrapped packets to come from.
fn with_the_machine_here(settings: Settings, senders: &[Ipv4Addr]) -> Network {
    let mut network = Network::open(settings).expect("the network opens");
    let name = tap("vx-geneve");
    network
        .tap(&name, crate::Scope::Cluster, MACHINE)
        .expect("the tap");
    network.apply(&routes(&name)).expect("apply");
    let lo = system::index("lo").expect("lo");
    for sender in senders {
        network
            .netlink
            .add_address(lo, *sender)
            .expect("an underlay address to wrap from");
    }
    network
}

/// The tunnel device's counters: received packets, sent packets, and those
/// it dropped or failed to send.
fn tunnel_counters() -> (u64, u64, u64) {
    let dev = std::fs::read_to_string("/proc/thread-self/net/dev").expect("the device counters");
    let line = dev
        .lines()
        .find(|line| line.trim_start().starts_with(&format!("{TUNNEL}:")))
        .expect("the tunnel's counters");
    let numbers: Vec<u64> = line
        .split_once(':')
        .expect("a name")
        .1
        .split_whitespace()
        .map(|number| number.parse().expect("a counter"))
        .collect();
    (numbers[1], numbers[9], numbers[10] + numbers[11])
}

/// A public call sent on by the worker the machine moved from names the
/// ingress node it came through; the worker the machine is on enters the
/// flow with that ingress node, as for a call that came straight.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_call_sent_on_over_the_real_tunnel_naming_its_ingress_is_entered_with_that_ingress() {
    isolated("geneve-named", |settings| {
        let mut network = with_the_machine_here(settings, &[OTHER, INGRESS]);
        let straight = inner_of(&tcp_frame((CALLER, 39999), (MACHINE, 80), 0x02));
        send(INGRESS, &geneve(maps::wrapped::PUBLIC, None, &straight));
        assert_eq!(
            entered_within(&mut network, 39999),
            Some(INGRESS),
            "a call that came straight from the ingress node is entered with it"
        );
        let call = inner_of(&tcp_frame((CALLER, 40000), (MACHINE, 80), 0x02));
        send(OTHER, &geneve(maps::wrapped::SENT_ON, Some(INGRESS), &call));
        assert_eq!(
            entered_within(&mut network, 40000),
            Some(INGRESS),
            "the flow goes back through the ingress node the option names"
        );
        let plain = inner_of(&tcp_frame((CALLER, 40001), (MACHINE, 80), 0x02));
        send(OTHER, &geneve(maps::wrapped::SENT_ON, None, &plain));
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(
            entered(&mut network, 40001),
            None,
            "a call sent on naming no ingress enters nothing, as before"
        );
    });
}

/// An option only a worker may give, and it may name only an ingress node:
/// from another underlay host, or naming an address that is no ingress
/// node, it enters nothing. A public call enters a flow only when an
/// ingress node wrapped it.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_option_from_a_host_that_is_no_worker_or_naming_no_ingress_enters_nothing() {
    isolated("geneve-forged", |settings| {
        let mut network = with_the_machine_here(settings, &[OTHER, INGRESS, NO_HOST]);
        let call = inner_of(&tcp_frame((CALLER, 40002), (MACHINE, 80), 0x02));
        send(
            INGRESS,
            &geneve(maps::wrapped::SENT_ON, Some(INGRESS), &call),
        );
        let call = inner_of(&tcp_frame((CALLER, 40003), (MACHINE, 80), 0x02));
        send(
            OTHER,
            &geneve(maps::wrapped::SENT_ON, Some(NOT_AN_INGRESS), &call),
        );
        let call = inner_of(&tcp_frame((CALLER, 40006), (MACHINE, 80), 0x02));
        send(OTHER, &geneve(maps::wrapped::PUBLIC, None, &call));
        let call = inner_of(&tcp_frame((CALLER, 40007), (MACHINE, 80), 0x02));
        send(NO_HOST, &geneve(maps::wrapped::PUBLIC, None, &call));
        std::thread::sleep(Duration::from_millis(500));
        let public: Vec<(u16, Ipv4Addr)> = network
            .connections(MACHINE)
            .expect("the connections")
            .public
            .iter()
            .map(|public| (public.flow.other_port, public.ingress))
            .collect();
        eprintln!("entered: {public:?}");
        assert_eq!(
            entered(&mut network, 40006),
            None,
            "a public call wrapped by a worker is no call from an ingress node"
        );
        assert_eq!(
            entered(&mut network, 40007),
            None,
            "a public call wrapped by a host the cluster does not know is ignored"
        );
        assert_eq!(
            entered(&mut network, 40002),
            None,
            "an option sent by an underlay host that is no worker is ignored"
        );
        assert_eq!(
            entered(&mut network, 40003),
            None,
            "an option naming an address that is no ingress node is ignored"
        );
    });
}

/// A Geneve packet of kind `wrapped` whose one option names the public port
/// `public` in `words` four-byte words, around the Ethernet frame `inner`.
fn geneve_public(wrapped: u32, public: SocketAddrV4, words: u8, inner: &[u8]) -> Vec<u8> {
    let vni = wrapped.to_be_bytes();
    let mut packet = vec![words + 1, 0, 0x65, 0x58, vni[1], vni[2], vni[3], 0];
    let class = maps::option::CLASS.to_be_bytes();
    packet.extend([class[0], class[1], maps::option::PUBLIC, words]);
    packet.extend(public.ip().octets());
    packet.extend(public.port().to_be_bytes());
    packet.extend(std::iter::repeat_n(0, usize::from(words) * 4 - 6));
    packet.extend(inner);
    packet
}

/// The public port the answers of the flow from the caller's port `port`
/// leave under from this worker, waiting up to a second for its flow.
fn answers_within(network: &mut Network, port: u16) -> Option<Option<SocketAddrV4>> {
    entered_within(network, port)?;
    network
        .connections(MACHINE)
        .expect("the connections")
        .public
        .iter()
        .find(|public| public.flow.other_port == port)
        .map(|public| public.answers)
}

/// The public option over the real tunnel: an ingress node naming a public
/// port in this worker's own ranges whose answers leave from it has the
/// flow's answers leave under it; one outside them, or an option of another
/// length, leaves the answers going back through the ingress node.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_public_port_named_over_the_real_tunnel_is_kept_for_the_flow_when_it_is_the_workers() {
    isolated("geneve-public", |mut settings| {
        settings.answered_from = vec!["198.51.100.0/24".parse().expect("a block")];
        let mut network = with_the_machine_here(settings, &[INGRESS]);
        let ours = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 10), 443);
        let call = inner_of(&tcp_frame((CALLER, 40010), (MACHINE, 80), 0x02));
        send(
            INGRESS,
            &geneve_public(maps::wrapped::PUBLIC, ours, 2, &call),
        );
        assert_eq!(answers_within(&mut network, 40010), Some(Some(ours)));

        let theirs = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 10), 443);
        let call = inner_of(&tcp_frame((CALLER, 40011), (MACHINE, 80), 0x02));
        send(
            INGRESS,
            &geneve_public(maps::wrapped::PUBLIC, theirs, 2, &call),
        );
        assert_eq!(
            answers_within(&mut network, 40011),
            Some(None),
            "an address outside the worker's ranges is not sent from"
        );
        let counted = network.drops_since();
        assert_eq!(
            counted.carried_back,
            [("public-port-not-ours", 1)],
            "the refused option is counted as carried back"
        );
        assert!(
            counted.dropped.is_empty(),
            "and not as a drop: {:?}",
            counted.dropped
        );

        let call = inner_of(&tcp_frame((CALLER, 40012), (MACHINE, 80), 0x02));
        send(
            INGRESS,
            &geneve_public(maps::wrapped::PUBLIC, ours, 3, &call),
        );
        assert_eq!(
            answers_within(&mut network, 40012),
            Some(None),
            "an option of another length is not read"
        );
    });
}

/// An IP counter of this thread's network namespace.
fn ip_counter(name: &str) -> u64 {
    let snmp = std::fs::read_to_string("/proc/thread-self/net/snmp").expect("the snmp counters");
    let mut lines = snmp.lines().filter(|line| line.starts_with("Ip:"));
    let names = lines.next().expect("the names");
    let values = lines.next().expect("the values");
    names
        .split_whitespace()
        .zip(values.split_whitespace())
        .find(|(each, _)| *each == name)
        .and_then(|(_, value)| value.parse().ok())
        .unwrap_or_else(|| panic!("no counter {name}"))
}

/// The bytes lo has sent: underlay IP packets, counted without the
/// Ethernet header lo takes off as it sends.
fn lo_sent() -> u64 {
    let dev = std::fs::read_to_string("/proc/thread-self/net/dev").expect("the device counters");
    let line = dev
        .lines()
        .find(|line| line.trim_start().starts_with("lo:"))
        .expect("lo's counters");
    line.split_once(':')
        .expect("a name")
        .1
        .split_whitespace()
        .nth(8)
        .and_then(|bytes| bytes.parse().ok())
        .expect("lo's bytes sent")
}

/// What sending one packet over the tunnel did: tunnel packets in, tunnel
/// packets dropped or failed, IP fragments made, and whether what was
/// wrapped carried the option (none: it took more than one packet).
type Measured = (u64, u64, u64, Option<bool>);

/// The bytes of the underlay IP packet that wraps an IP packet of `length`
/// bytes, with an option of `option` bytes.
fn wrapping(length: u16, option: u16) -> u64 {
    u64::from(20 + 8 + 8 + option + 14 + length)
}

/// What sending one public segment of `length` bytes from the ingress node
/// does: tunnel packets in, tunnel packets dropped or failed, IP fragments
/// made, and whether what this worker sent on carried the option.
fn sent_on(port: u16, length: u16) -> Measured {
    let (received, _, failed) = tunnel_counters();
    let fragments = ip_counter("FragCreates");
    let bytes = lo_sent();
    let segment = tcp_of_length((CALLER, port), (MACHINE, 80), length);
    send(INGRESS, &geneve(maps::wrapped::PUBLIC, None, &segment));
    std::thread::sleep(Duration::from_millis(300));
    let (received_after, _, failed_after) = tunnel_counters();
    let sent = lo_sent() - bytes;
    let carried = match sent.checked_sub(wrapping(length, 0)) {
        Some(on) if on == wrapping(length, 8) => Some(true),
        Some(on) if on == wrapping(length, 0) => Some(false),
        _ => None,
    };
    (
        received_after - received,
        failed_after - failed,
        ip_counter("FragCreates") - fragments,
        carried,
    )
}

/// A full-size public segment for a machine that moved is sent on to the
/// worker it moved to whole, in one underlay packet: the underlay here has
/// 1,500 bytes, as staging's, and machines 1,450, so the option that names
/// its ingress goes with a segment only when the two still fit.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_full_size_public_segment_for_a_machine_that_moved_is_sent_on_whole() {
    isolated("geneve-full", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-geneve-full");
        network
            .tap(&name, crate::Scope::Cluster, MACHINE)
            .expect("the tap");
        let mut moved = routes(&name);
        moved.nets[0].place = Place::On { worker: OTHER };
        network.apply(&moved).expect("apply");
        let lo = system::index("lo").expect("lo");
        network
            .netlink
            .set(lo, Change::Mtu(1500))
            .expect("an underlay of 1500 bytes");
        for sender in [OTHER, INGRESS] {
            network
                .netlink
                .add_address(lo, sender)
                .expect("an underlay address");
        }
        let small = sent_on(40004, 60);
        let fits = sent_on(40005, 1442);
        let full = sent_on(40006, 1450);
        eprintln!(
            "(tunnel packets in, dropped or failed, fragments made): 60 bytes {small:?}, 1442 bytes {fits:?}, 1450 bytes {full:?}"
        );
        assert_eq!(
            small,
            (2, 0, 0, Some(true)),
            "a small segment comes in, and comes back sent on to the worker the machine is on, naming its ingress"
        );
        assert_eq!(
            fits,
            (2, 0, 0, Some(true)),
            "a segment that fits with the option is sent on whole, naming its ingress"
        );
        assert_eq!(
            full,
            (2, 0, 0, Some(false)),
            "a full-size segment is sent on whole, without the option"
        );
    });
}

/// An ingress node in this namespace: its card a tap the test writes the
/// caller's frames to, a public port 443 at `public` to the machine on the
/// worker OTHER, port 80, and the underlay on lo at 1,500 bytes, as
/// staging's. The ranges whose answers leave from the worker are
/// `answered_from`.
fn an_ingress_node(
    mut settings: Settings,
    public: Ipv4Addr,
    answered_from: Vec<Block>,
) -> (Network, std::fs::File) {
    let card = tap("vx-card-g");
    system::make_tap(&card).expect("a card");
    let queue = system::queue(&card).expect("a queue of the card");
    let index = system::index(card.as_str()).expect("the card");
    Netlink::open()
        .expect("a netlink socket")
        .set(index, Change::Up)
        .expect("the card up");
    settings.edges = vec![crate::Edge {
        card: card.as_str().parse().expect("a device name"),
    }];
    settings.answered_from = answered_from;
    let mut network = Network::open(settings).expect("the network opens");
    let machine = tap("vx-geneve-e");
    network
        .tap(&machine, crate::Scope::Cluster, MACHINE)
        .expect("the tap");
    let mut given = routes(&machine);
    given.public = vec![crate::PublicRoute {
        address: public,
        port: 443,
        protocol: Transport::Tcp,
        to: crate::Target {
            address: Ipv4Addr::new(10, 1, 2, 4),
            port: 80,
        },
        from: None,
    }];
    network.apply(&given).expect("apply");
    let lo = system::index("lo").expect("lo");
    network
        .netlink
        .set(lo, Change::Mtu(1500))
        .expect("an underlay of 1500 bytes");
    network
        .netlink
        .add_address(lo, OTHER)
        .expect("the worker's underlay address");
    (network, queue)
}

/// What one upload segment of `length` bytes, don't-fragment set, from the
/// caller's port `port` to the public port does at the ingress node: tunnel
/// packets in, tunnel packets dropped or failed, IP fragments made, and
/// whether what the node wrapped, in one underlay packet, carried the public
/// option (none: it took more than one).
fn wrapped_at_the_edge(card: &std::fs::File, public: Ipv4Addr, port: u16, length: u16) -> Measured {
    let (received, _, failed) = tunnel_counters();
    let fragments = ip_counter("FragCreates");
    let bytes = lo_sent();
    let mut frame = vec![0; VIRTIO_NET_HEADER];
    frame.extend(tcp_of_length((CALLER, port), (public, 443), length));
    std::io::Write::write_all(&mut &*card, &frame).expect("the caller sends");
    std::thread::sleep(Duration::from_millis(300));
    let (received_after, _, failed_after) = tunnel_counters();
    let sent = lo_sent() - bytes;
    let carried = match sent {
        _ if sent == wrapping(length, 12) => Some(true),
        _ if sent == wrapping(length, 0) => Some(false),
        _ => None,
    };
    (
        received_after - received,
        failed_after - failed,
        ip_counter("FragCreates") - fragments,
        carried,
    )
}

/// The ingress node wraps every upload segment to a port whose answers leave
/// from the worker in one underlay packet of at most 1,500 bytes: the public
/// option goes only with a segment that still fits with it, so a full-size
/// segment with don't-fragment set arrives whole, without it.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_full_size_upload_segment_to_a_port_whose_answers_leave_from_the_worker_arrives_whole() {
    isolated("geneve-edge-full", |settings| {
        let public = Ipv4Addr::new(198, 51, 100, 10);
        let (_network, card) = an_ingress_node(
            settings,
            public,
            vec![Block::new(public, 32).expect("a block")],
        );
        let sizes = [60, 1437, 1438, 1439, 1449, 1450];
        let seen: Vec<(u16, Measured)> = sizes
            .iter()
            .zip(41000..)
            .map(|(length, port)| (*length, wrapped_at_the_edge(&card, public, port, *length)))
            .collect();
        eprintln!(
            "(length, (tunnel packets in, dropped or failed, fragments made, option)): {seen:?}"
        );
        for (length, (received, failed, fragments, option)) in seen {
            assert_eq!(
                (failed, fragments),
                (0, 0),
                "{length} bytes: nothing dropped or fragmented"
            );
            assert_eq!(received, 1, "{length} bytes: one tunnel packet arrives");
            assert_eq!(
                option,
                Some(length + 12 <= 1450),
                "{length} bytes: the option only when it still fits"
            );
        }
    });
}

/// Waits up to a second for a frame on the machine's tap whose IP packet is
/// `length` bytes from the caller's port `port`.
fn arrives(queue: &std::fs::File, port: u16, length: u16) -> bool {
    use std::io::Read as _;
    use std::os::fd::AsRawFd as _;
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    let mut buffer = vec![0; 65_536];
    while let Some(left) = deadline.checked_duration_since(std::time::Instant::now()) {
        let mut wait = libc::pollfd {
            fd: queue.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let milliseconds = libc::c_int::try_from(left.as_millis()).unwrap_or(libc::c_int::MAX);
        // SAFETY: poll reads and writes one pollfd, which lives across the call.
        if unsafe { libc::poll(&raw mut wait, 1, milliseconds) } <= 0 {
            continue;
        }
        let read = (&*queue).read(&mut buffer).expect("a frame from the tap");
        let ip = &buffer[VIRTIO_NET_HEADER + 14..read];
        if ip.len() >= 24
            && u16::from_be_bytes([ip[2], ip[3]]) == length
            && u16::from_be_bytes([ip[20], ip[21]]) == port
        {
            return true;
        }
    }
    false
}

/// Over the real tunnel at the underlay's size: once the worker learned a
/// flow's public port from a small packet, a full-size upload segment with
/// don't-fragment set, which the ingress node sends without the option,
/// arrives whole at the machine, and the flow's answers still leave from
/// the worker.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_full_size_segment_without_the_option_arrives_whole_and_its_flow_still_answers_from_the_worker()
{
    isolated("geneve-public-full", |mut settings| {
        settings.answered_from = vec!["198.51.100.0/24".parse().expect("a block")];
        let mut network = with_the_machine_here(settings, &[INGRESS]);
        let name = tap("vx-geneve");
        let queue = system::queue(&name).expect("a queue of the tap, as a vmm opens it");
        carries(&mut network.netlink, &name);
        let lo = system::index("lo").expect("lo");
        network
            .netlink
            .set(lo, Change::Mtu(1500))
            .expect("an underlay of 1500 bytes");
        let ours = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 10), 443);
        let call = inner_of(&tcp_frame((CALLER, 40020), (MACHINE, 80), 0x02));
        send(
            INGRESS,
            &geneve_public(maps::wrapped::PUBLIC, ours, 2, &call),
        );
        assert_eq!(answers_within(&mut network, 40020), Some(Some(ours)));

        let (received, _, failed) = tunnel_counters();
        let reassembled = ip_counter("ReasmReqds");
        let segment = tcp_of_length((CALLER, 40020), (MACHINE, 80), 1450);
        send(INGRESS, &geneve(maps::wrapped::PUBLIC, None, &segment));
        assert!(
            arrives(&queue, 40020, 1450),
            "the full-size segment reaches the machine"
        );
        let (received_after, _, failed_after) = tunnel_counters();
        assert_eq!(
            (
                received_after - received,
                failed_after - failed,
                ip_counter("ReasmReqds") - reassembled
            ),
            (1, 0, 0),
            "one whole tunnel packet, nothing dropped or reassembled"
        );
        assert_eq!(
            answers_within(&mut network, 40020),
            Some(Some(ours)),
            "the flow's answers still leave from the worker"
        );
    });
}

/// The ingress option of today's path, measured at every size near the
/// underlay's: a public segment sent on to the worker a machine moved to is
/// never fragmented nor dropped, whether it carries the option or not.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn no_segment_sent_on_with_or_without_the_ingress_option_is_fragmented_at_any_size() {
    isolated("geneve-sweep", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-geneve-sw");
        network
            .tap(&name, crate::Scope::Cluster, MACHINE)
            .expect("the tap");
        let mut moved = routes(&name);
        moved.nets[0].place = Place::On { worker: OTHER };
        network.apply(&moved).expect("apply");
        let lo = system::index("lo").expect("lo");
        network
            .netlink
            .set(lo, Change::Mtu(1500))
            .expect("an underlay of 1500 bytes");
        for sender in [OTHER, INGRESS] {
            network
                .netlink
                .add_address(lo, sender)
                .expect("an underlay address");
        }
        let seen: Vec<(u16, Measured)> = (1436..=1450)
            .zip(42000..)
            .map(|(length, port)| (length, sent_on(port, length)))
            .collect();
        eprintln!(
            "(length, (tunnel packets in, dropped or failed, fragments made, option)): {seen:?}"
        );
        for (length, (received, failed, fragments, option)) in seen {
            assert_eq!(
                (received, failed, fragments),
                (2, 0, 0),
                "{length} bytes: whole, nothing dropped"
            );
            assert_eq!(option, Some(length + 8 <= 1450), "{length} bytes");
        }
    });
}

/// A machine stopped and started again on this worker at once: its tap goes
/// away and comes back with the same address on a new index, and no route
/// changes, so a pass applies nothing. A public call wrapped by the ingress
/// node reaches the machine before, and again after, on the new tap. A
/// hibernation and a wake call the network the same way (untap, then tap
/// anew): this is their test too.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_machine_started_again_on_a_new_tap_is_reached_with_no_apply() {
    isolated("geneve-again", |mut settings| {
        settings.answered_from = vec!["198.51.100.0/24".parse().expect("a block")];
        let mut network = with_the_machine_here(settings, &[INGRESS]);
        let name = tap("vx-geneve");
        let ours = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 10), 443);
        let call = |port| tcp_of_length((CALLER, port), (MACHINE, 80), 60);
        let queue = system::queue(&name).expect("a queue of the tap, as a vmm opens it");
        carries(&mut network.netlink, &name);
        let before = system::index(name.as_str()).expect("the tap");
        send(
            INGRESS,
            &geneve_public(maps::wrapped::PUBLIC, ours, 2, &call(40030)),
        );
        assert!(arrives(&queue, 40030, 60), "the call reaches the machine");

        drop(queue);
        network
            .untap(&name)
            .expect("the machine stops: its tap is gone");
        network
            .tap(&name, crate::Scope::Cluster, MACHINE)
            .expect("the machine starts again: a tap anew");
        let queue = system::queue(&name).expect("a queue of the new tap");
        carries(&mut network.netlink, &name);
        let after = system::index(name.as_str()).expect("the new tap");
        assert_ne!(before, after, "the tap is a new device");
        send(
            INGRESS,
            &geneve_public(maps::wrapped::PUBLIC, ours, 2, &call(40031)),
        );
        assert!(
            arrives(&queue, 40031, 60),
            "the call reaches the machine on its new tap, before any apply"
        );
    });
}

/// A call to `to`'s port 80 from the caller's port `port`, as the ingress
/// node wraps a public call.
fn public_call(to: Ipv4Addr, port: u16) -> Vec<u8> {
    geneve_public(
        maps::wrapped::PUBLIC,
        SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 10), 443),
        2,
        &tcp_of_length((CALLER, port), (to, 80), 60),
    )
}

/// A running machine with two nets, one unplugged and plugged in again: the
/// net's tap goes away and comes back on a new index with the same address,
/// the routes as they were. A public call reaches the net again with no
/// apply, and the other net, never touched, all along.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_net_unplugged_and_plugged_again_on_a_running_machine_is_reached_with_no_apply() {
    isolated("geneve-plug", |mut settings| {
        settings.answered_from = vec!["198.51.100.0/24".parse().expect("a block")];
        let mut network = with_the_machine_here(settings, &[INGRESS]);
        let first = tap("vx-geneve");
        let second = tap("vx-geneve2");
        let plugged = Ipv4Addr::new(10, 1, 2, 5);
        network
            .tap(&second, crate::Scope::Cluster, plugged)
            .expect("the second net's tap");
        let mut given = routes(&first);
        let mut net = given.nets[0].clone();
        net.address = plugged;
        net.place = Place::Here {
            tap: second.clone(),
        };
        given.nets.push(net);
        network.apply(&given).expect("apply");
        let first_queue = system::queue(&first).expect("a queue of the first tap");
        let queue = system::queue(&second).expect("a queue of the second tap");
        carries(&mut network.netlink, &first);
        carries(&mut network.netlink, &second);
        send(INGRESS, &public_call(plugged, 40040));
        assert!(arrives(&queue, 40040, 60), "the second net is reached");

        drop(queue);
        network.untap(&second).expect("the net is unplugged");
        send(INGRESS, &public_call(MACHINE, 40041));
        assert!(
            arrives(&first_queue, 40041, 60),
            "the other net is reached meanwhile"
        );
        let before = system::index(first.as_str());
        network
            .tap(&second, crate::Scope::Cluster, plugged)
            .expect("the net is plugged in again: a tap anew");
        let queue = system::queue(&second).expect("a queue of the new tap");
        carries(&mut network.netlink, &second);
        send(INGRESS, &public_call(plugged, 40042));
        assert!(
            arrives(&queue, 40042, 60),
            "the net plugged in again is reached on its new tap, before any apply"
        );
        assert_eq!(
            system::index(first.as_str()),
            before,
            "the other net's tap is untouched"
        );
        send(INGRESS, &public_call(MACHINE, 40043));
        assert!(
            arrives(&first_queue, 40043, 60),
            "and the other net is still reached"
        );
    });
}

/// A machine moved away and back within one pass, as the worker does it:
/// pointed at the worker it goes to and its tap taken away, then its tap made
/// anew on its way back and its net pointed at it, with no apply between.
/// A public call reaches it on the new tap.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_machine_moved_away_and_back_within_one_pass_is_reached_with_no_apply() {
    isolated("geneve-back", |mut settings| {
        settings.answered_from = vec!["198.51.100.0/24".parse().expect("a block")];
        let mut network = with_the_machine_here(settings, &[INGRESS]);
        let name = tap("vx-geneve");
        let queue = system::queue(&name).expect("a queue of the tap");
        carries(&mut network.netlink, &name);
        send(INGRESS, &public_call(MACHINE, 40050));
        assert!(arrives(&queue, 40050, 60), "the call reaches the machine");

        drop(queue);
        network
            .moved(
                crate::Scope::Cluster,
                MACHINE,
                &Place::On { worker: OTHER },
                Position(6),
            )
            .expect("the machine goes to the other worker");
        network.untap(&name).expect("its tap here is taken away");
        let before = system::index(name.as_str());
        network
            .tap(&name, crate::Scope::Cluster, MACHINE)
            .expect("on its way back, a tap anew");
        network
            .moved(
                crate::Scope::Cluster,
                MACHINE,
                &Place::Here { tap: name.clone() },
                Position(7),
            )
            .expect("its net is pointed back here");
        let queue = system::queue(&name).expect("a queue of the new tap");
        carries(&mut network.netlink, &name);
        assert_ne!(system::index(name.as_str()), before);
        send(INGRESS, &public_call(MACHINE, 40051));
        assert!(
            arrives(&queue, 40051, 60),
            "the call reaches the machine back on its new tap, before any apply"
        );
    });
}
