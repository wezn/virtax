//! The host's links to the fabric carry the fabric's own and nothing else,
//! for real: a switch's side and a card to the outside in namespaces of
//! their own, joined to this host's by pairs of cards, and what reaches a
//! machine's tap or the far side, or does not.

use std::os::fd::AsRawFd as _;
use std::process::Command;

use super::*;

const VNI: u32 = 10042;
const ENDPOINT: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 50);
const FAR: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 61);
const ROUTER: [u8; 6] = [2, 0, 0, 0, 0, 0xaa];
const FAR_ROUTER: [u8; 6] = [2, 0, 0, 0, 0, 0x61];
const CONNECTED: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 3);
const OWN: Ipv4Addr = Ipv4Addr::new(10, 1, 2, 3);
const BEYOND: Ipv4Addr = Ipv4Addr::new(172, 16, 5, 9);
const SWITCH: Ipv4Addr = Ipv4Addr::new(10, 200, 1, 2);
const STRANGER: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 99);
const CARD: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 1);
const NEIGHBOUR: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 2);

fn sh(script: &str) {
    let status = Command::new("sh")
        .args(["-c", &format!("set -e\n{script}")])
        .status()
        .expect("sh runs");
    assert!(status.success(), "{script}");
}

/// Runs `work` in the named network namespace `name`, on a thread of its own.
fn inside<T: Send>(name: &str, work: impl FnOnce() -> T + Send) -> T {
    let path = format!("/run/netns/{name}");
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let namespace = std::fs::File::open(&path).expect("the namespace");
                // SAFETY: setns moves only this thread, to a namespace whose descriptor lives across the call.
                let entered = unsafe { libc::setns(namespace.as_raw_fd(), libc::CLONE_NEWNET) };
                assert_eq!(entered, 0, "setns: {}", io::Error::last_os_error());
                work()
            })
            .join()
            .expect("the namespace's thread")
    })
}

/// The far side of this host's two links (a switch and the far endpoint
/// behind it, in one namespace) and a neighbour on the card to the outside,
/// taken away when dropped.
struct World {
    far: String,
    outside: String,
}

impl Drop for World {
    fn drop(&mut self) {
        for name in [&self.far, &self.outside] {
            drop(
                Command::new("ip")
                    .args(["netns", "delete", name.as_str()])
                    .status(),
            );
        }
    }
}

impl World {
    fn new(test: &str) -> Self {
        let world = Self {
            far: format!("vxf-{}-{test}", std::process::id()),
            outside: format!("vxo-{}-{test}", std::process::id()),
        };
        let (far, outside) = (&world.far, &world.outside);
        sh(&format!(
            "echo 1 > /proc/sys/net/ipv4/ip_forward
            for k in all default; do echo 0 > /proc/sys/net/ipv4/conf/$k/rp_filter; done
            ip netns add {far}
            ip netns add {outside}
            ip address add {ENDPOINT}/32 dev lo
            ip link add l1 type veth peer name s1 netns {far}
            ip link add l2 type veth peer name s2 netns {far}
            ip link add h0 type veth peer name o0 netns {outside}
            ip address add 10.200.1.1/30 dev l1
            ip address add 10.200.2.1/30 dev l2
            ip address add {CARD}/24 dev h0
            for card in l1 l2 h0; do ip link set $card up; echo 0 > /proc/sys/net/ipv4/conf/$card/rp_filter; done
            ip route add default via {NEIGHBOUR} dev h0
            ip route add {FAR}/32 via {SWITCH} dev l1
            ip netns exec {far} sh -c '
              set -e
              ip link set lo up
              ip address add {FAR}/32 dev lo
              ip address add {STRANGER}/32 dev lo
              ip address add {SWITCH}/30 dev s1
              ip address add 10.200.2.2/30 dev s2
              ip link set s1 up
              ip link set s2 up
              for k in all default s1 s2; do echo 0 > /proc/sys/net/ipv4/conf/$k/rp_filter; done
              ip route add {ENDPOINT}/32 via 10.200.1.1 dev s1
              ip route add 10.1.0.0/16 via 10.200.1.1 dev s1'
            ip netns exec {outside} sh -c '
              set -e
              ip link set lo up
              ip address add {NEIGHBOUR}/24 dev o0
              ip link set o0 up
              for k in all default o0; do echo 0 > /proc/sys/net/ipv4/conf/$k/rp_filter; done
              ip route add default via {CARD} dev o0'"
        ));
        world
    }

    /// Has this host and the far side reach each other by `link` alone.
    fn by(&self, link: u8) {
        let far = &self.far;
        sh(&format!(
            "ip route replace {FAR}/32 via 10.200.{link}.2 dev l{link}
            ip netns exec {far} ip route replace {ENDPOINT}/32 via 10.200.{link}.1 dev s{link}"
        ));
    }
}

fn settings_with_an_endpoint(mut settings: Settings) -> Settings {
    settings.endpoint = Some(crate::Endpoint {
        address: ENDPOINT,
        router: ROUTER,
        links: vec![
            "l1".parse().expect("a card's name"),
            "l2".parse().expect("a card's name"),
        ],
    });
    settings
}

/// The network opened with this host as an endpoint, a machine of a
/// connected network at [`CONNECTED`] and one of the cluster's own at
/// [`OWN`], each with its tap's queue open, and the fabric having said that
/// 172.16.0.0/16 is reached at [`FAR`].
/// The routes opened() applies: a net of the cluster's own and one of the
/// connected network, each at its tap here.
fn opened_routes() -> Routes {
    let own = tap("vx-own0");
    let connected = tap("vx-conn0");
    let vni = crate::Vni::new(VNI).expect("a number");
    let mut given = routes(&own);
    given.nets.truncate(1);
    given.nets[0].egress = Egress::Everything;
    let mut net = given.nets[0].clone();
    net.scope = crate::Scope::Evpn(vni);
    net.address = CONNECTED;
    net.network = NetworkId::new("network-c");
    net.place = Place::Here { tap: connected };
    given.nets.push(net);
    given.connected = vec![crate::ConnectedRoute {
        vni,
        network: NetworkId::new("network-c"),
        range: Block::new(Ipv4Addr::new(10, 0, 0, 0), 24).expect("a block"),
    }];
    given
}

fn opened(settings: Settings, endpoints: &[Ipv4Addr]) -> (Network, std::fs::File, std::fs::File) {
    let pins = settings.pins.clone();
    let mut network =
        Network::open(settings_with_an_endpoint(settings)).expect("the network opens");
    for endpoint in endpoints {
        admit(&pins, *endpoint);
    }
    let own = tap("vx-own0");
    let connected = tap("vx-conn0");
    let vni = crate::Vni::new(VNI).expect("a number");
    network
        .tap(&own, crate::Scope::Cluster, OWN)
        .expect("the tap of the cluster's own");
    network
        .tap(&connected, crate::Scope::Evpn(vni), CONNECTED)
        .expect("the tap of a connected network");
    network.apply(&opened_routes()).expect("apply");
    let mut ways = [virtax_fabric_maps::Way::default(); virtax_fabric_maps::MOST_WAYS];
    ways[0] = virtax_fabric_maps::Way {
        endpoint: FAR.octets(),
        router: FAR_ROUTER,
        _pad: [0; 2],
    };
    LpmTrie::<_, virtax_fabric_maps::Reached, virtax_fabric_maps::Ways>::try_from(
        network
            .ebpf
            .map_mut(virtax_fabric_maps::LEARNED)
            .expect("the map"),
    )
    .expect("a trie")
    .insert(
        &aya::maps::lpm_trie::Key::new(
            32 + 16,
            virtax_fabric_maps::Reached {
                vni: VNI,
                address: [172, 16, 0, 0],
            },
        ),
        &virtax_fabric_maps::Ways { count: 1, ways },
        0,
    )
    .expect("learned");
    let own_queue = system::queue(&own).expect("a queue of the tap");
    let connected_queue = system::queue(&connected).expect("a queue of the tap");
    carries(&mut network.netlink, &own);
    carries(&mut network.netlink, &connected);
    (network, own_queue, connected_queue)
}

/// The far endpoints of the network pinned at `pins`, read by its pin, as
/// the speaker opens it.
fn far_endpoints(pins: &Path) -> aya::maps::HashMap<aya::maps::MapData, [u8; 4], u8> {
    let data = aya::maps::MapData::from_pin(pins.join(virtax_fabric_maps::ENDPOINTS))
        .expect("the far endpoints are pinned");
    aya::maps::HashMap::try_from(aya::maps::Map::HashMap(data)).expect("a hash")
}

/// Has the fabric told the host the way to `endpoint`, as the speaker does.
fn admit(pins: &Path, endpoint: Ipv4Addr) {
    far_endpoints(pins)
        .insert(&endpoint.octets(), &1, 0)
        .expect("a far endpoint");
}

fn forget_endpoint(pins: &Path, endpoint: Ipv4Addr) {
    far_endpoints(pins)
        .remove(&endpoint.octets())
        .expect("the far endpoint was there");
}

/// A packet wrapped the fabric's way under [`VNI`] for the connected
/// machine, from [`BEYOND`].
fn wrapped_for_the_machine(payload: &[u8]) -> Vec<u8> {
    let frame = udp_frame((BEYOND, 5555), (CONNECTED, 9999), payload);
    let mut inner = frame[VIRTIO_NET_HEADER..].to_vec();
    inner[..6].copy_from_slice(&ROUTER);
    inner[6..12].copy_from_slice(&FAR_ROUTER);
    let vni = VNI.to_be_bytes();
    let mut wrapped = vec![0x08, 0, 0, 0, vni[1], vni[2], vni[3], 0];
    wrapped.extend(inner);
    wrapped
}

fn send_from(namespace: &str, from: Ipv4Addr, to: Ipv4Addr, port: u16, packet: &[u8]) {
    let packet = packet.to_vec();
    inside(namespace, move || {
        let socket = std::net::UdpSocket::bind((from, 0)).expect("a socket");
        socket.send_to(&packet, (to, port)).expect("sent");
    });
}

/// Whether the connected machine hears `payload` within a few tries of
/// `send`.
fn the_machine_hears(queue: &std::fs::File, payload: &[u8], send: impl Fn()) -> bool {
    (0..5).any(|_| {
        send();
        receive(queue, Duration::from_millis(200), |seen| {
            seen.payload == payload
        })
        .is_some()
    })
}

/// What a socket bound at `at` in `namespace` hears within `within`: each
/// datagram with its source and the hop count it arrived with.
fn heard_at(
    namespace: &str,
    at: (Ipv4Addr, u16),
    within: Duration,
    send: impl FnOnce() + Send,
) -> Option<(Vec<u8>, Ipv4Addr, u8)> {
    let (bound, ready) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let listening = scope.spawn(|| {
            inside(namespace, || {
                let socket = std::net::UdpSocket::bind(at).expect("a socket");
                socket.set_read_timeout(Some(within)).expect("a timeout");
                let on: libc::c_int = 1;
                // SAFETY: the option is an int that lives across the call.
                let set = unsafe {
                    libc::setsockopt(
                        socket.as_raw_fd(),
                        libc::IPPROTO_IP,
                        libc::IP_RECVTTL,
                        (&raw const on).cast(),
                        size_of::<libc::c_int>() as libc::socklen_t,
                    )
                };
                assert_eq!(set, 0, "IP_RECVTTL: {}", io::Error::last_os_error());
                bound.send(()).expect("told");
                received_with_ttl(&socket)
            })
        });
        ready.recv().expect("bound");
        send();
        listening.join().expect("the listener")
    })
}

fn received_with_ttl(socket: &std::net::UdpSocket) -> Option<(Vec<u8>, Ipv4Addr, u8)> {
    let mut buffer = vec![0u8; 65_536];
    let mut control = [0u8; 64];
    // SAFETY: sockaddr_in is plain integers, for which zero is a valid value.
    let mut from: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    let mut part = libc::iovec {
        iov_base: buffer.as_mut_ptr().cast(),
        iov_len: buffer.len(),
    };
    // SAFETY: msghdr is plain integers and pointers, for which zero is a valid value.
    let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
    message.msg_name = (&raw mut from).cast();
    message.msg_namelen = size_of::<libc::sockaddr_in>() as libc::socklen_t;
    message.msg_iov = &raw mut part;
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    message.msg_controllen = control.len();
    // SAFETY: every pointer in message addresses a live buffer of the length it gives.
    let read = unsafe { libc::recvmsg(socket.as_raw_fd(), &raw mut message, 0) };
    if read < 0 {
        return None;
    }
    let mut ttl = 0;
    // SAFETY: the control buffer was filled by recvmsg, and the macros walk it within msg_controllen.
    unsafe {
        let mut header = libc::CMSG_FIRSTHDR(&raw const message);
        while !header.is_null() {
            if (*header).cmsg_level == libc::IPPROTO_IP && (*header).cmsg_type == libc::IP_TTL {
                ttl = *libc::CMSG_DATA(header).cast::<libc::c_int>();
            }
            header = libc::CMSG_NXTHDR(&raw const message, header);
        }
    }
    buffer.truncate(usize::try_from(read).expect("a length"));
    Some((
        buffer,
        Ipv4Addr::from(u32::from_be(from.sin_addr.s_addr)),
        u8::try_from(ttl).expect("a hop count"),
    ))
}

/// Takes the worker's rules for the links away, as a control: what they
/// stop then passes.
fn without_the_rules() {
    sh("nft delete table inet virtax-fabric");
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_fabrics_own_passes_by_either_link_with_this_endpoint_as_source() {
    isolated("honest", |settings| {
        let pins = settings.pins.clone();
        let world = World::new("honest");
        let (_network, _own, machine) = opened(settings, &[FAR]);
        for link in [1, 2] {
            world.by(link);
            let payload = format!("in by l{link}").into_bytes();
            let wrapped = wrapped_for_the_machine(&payload);
            assert!(
                the_machine_hears(&machine, &payload, || send_from(
                    &world.far,
                    FAR,
                    ENDPOINT,
                    maps::VXLAN_PORT,
                    &wrapped
                )),
                "the machine hears the fabric by l{link}"
            );
            let out = udp_frame((CONNECTED, 4444), (BEYOND, 7777), b"out");
            let heard = heard_at(
                &world.far,
                (FAR, maps::VXLAN_PORT),
                Duration::from_secs(2),
                || {
                    std::io::Write::write_all(&mut &machine, &out).expect("the machine sends");
                },
            )
            .unwrap_or_else(|| panic!("the far endpoint hears the machine by l{link}"));
            let (packet, source, hops) = heard;
            assert_eq!(source, ENDPOINT);
            assert_eq!(hops, 64, "the hop count the program set, as it left");
            assert_eq!(packet[0], 0x08, "a VNI is given");
            assert_eq!(
                u32::from_be_bytes([0, packet[4], packet[5], packet[6]]),
                VNI
            );
            assert_eq!(packet[8..14], FAR_ROUTER);
            assert_eq!(packet[14..20], ROUTER);
        }
        forget_endpoint(&pins, FAR);
        let wrapped = wrapped_for_the_machine(b"no endpoint");
        assert!(
            !the_machine_hears(&machine, b"no endpoint", || send_from(
                &world.far,
                FAR,
                ENDPOINT,
                maps::VXLAN_PORT,
                &wrapped
            )),
            "with the far endpoints emptied nothing is taken"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_wrapped_packet_by_a_card_that_is_no_link_is_never_taken() {
    isolated("by-card", |settings| {
        let pins = settings.pins.clone();
        let world = World::new("by-card");
        sh(&format!(
            "ip netns exec {} ip route add {ENDPOINT}/32 via {CARD} dev o0",
            world.outside
        ));
        let (_network, _own, machine) = opened(settings, &[FAR]);
        let wrapped = wrapped_for_the_machine(b"by the card");
        for to in [ENDPOINT, CARD] {
            assert!(
                !the_machine_hears(&machine, b"by the card", || send_from(
                    &world.outside,
                    NEIGHBOUR,
                    to,
                    maps::VXLAN_PORT,
                    &wrapped
                )),
                "nothing wrapped to {to} by the card reaches the machine"
            );
        }
        admit(&pins, NEIGHBOUR);
        without_the_rules();
        assert!(
            the_machine_hears(&machine, b"by the card", || send_from(
                &world.outside,
                NEIGHBOUR,
                ENDPOINT,
                maps::VXLAN_PORT,
                &wrapped
            )),
            "without the rules it would have"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_wrapped_packet_by_a_link_from_an_address_no_link_reaches_is_never_taken() {
    isolated("stranger", |settings| {
        let pins = settings.pins.clone();
        let world = World::new("stranger");
        let (_network, _own, machine) = opened(settings, &[FAR]);
        let wrapped = wrapped_for_the_machine(b"from a stranger");
        assert!(
            !the_machine_hears(&machine, b"from a stranger", || send_from(
                &world.far,
                STRANGER,
                ENDPOINT,
                maps::VXLAN_PORT,
                &wrapped
            )),
            "what comes by a link from an address reached by the card is dropped"
        );
        admit(&pins, STRANGER);
        without_the_rules();
        assert!(
            the_machine_hears(&machine, b"from a stranger", || send_from(
                &world.far,
                STRANGER,
                ENDPOINT,
                maps::VXLAN_PORT,
                &wrapped
            )),
            "without the rules it would have"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_machine_reaches_neither_a_far_endpoint_nor_a_switch_by_its_own_address() {
    isolated("bare-out", |settings| {
        let world = World::new("bare-out");
        let (_network, own, _machine) = opened(settings, &[FAR]);
        for to in [FAR, SWITCH] {
            let frame = udp_frame((OWN, 4444), (to, 7777), b"bare");
            let heard = heard_at(&world.far, (to, 7777), Duration::from_millis(600), || {
                std::io::Write::write_all(&mut &own, &frame).expect("the machine sends");
            });
            assert!(heard.is_none(), "nothing reaches {to} unwrapped");
        }
        without_the_rules();
        let frame = udp_frame((OWN, 4444), (FAR, 7777), b"bare");
        let heard = heard_at(&world.far, (FAR, 7777), Duration::from_secs(2), || {
            std::io::Write::write_all(&mut &own, &frame).expect("the machine sends");
        });
        assert!(heard.is_some(), "without the rules it would have");
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn nothing_unwrapped_from_a_link_reaches_a_machine() {
    isolated("bare-in", |settings| {
        let world = World::new("bare-in");
        let (_network, own, _machine) = opened(settings, &[FAR]);
        let sent = || send_from(&world.far, FAR, OWN, 9999, b"bare in");
        let hears = |queue: &std::fs::File| {
            (0..5).any(|_| {
                sent();
                receive(queue, Duration::from_millis(200), |seen| {
                    seen.payload == b"bare in"
                })
                .is_some()
            })
        };
        assert!(!hears(&own), "a switch reaches no machine unwrapped");
        without_the_rules();
        assert!(hears(&own), "without the rules it would have");
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn what_the_endpoint_sends_never_leaves_by_the_card_when_its_way_is_gone() {
    isolated("way-gone", |settings| {
        let world = World::new("way-gone");
        sh(&format!(
            "ip route delete {FAR}/32
            ip netns exec {} ip address add {FAR}/32 dev lo",
            world.outside
        ));
        let (_network, _own, machine) = opened(settings, &[FAR]);
        let out = udp_frame((CONNECTED, 4444), (BEYOND, 7777), b"out");
        let heard = heard_at(
            &world.outside,
            (FAR, maps::VXLAN_PORT),
            Duration::from_millis(600),
            || std::io::Write::write_all(&mut &machine, &out).expect("the machine sends"),
        );
        assert!(
            heard.is_none(),
            "nothing of the endpoint leaves by the card"
        );
        without_the_rules();
        let heard = heard_at(
            &world.outside,
            (FAR, maps::VXLAN_PORT),
            Duration::from_secs(2),
            || std::io::Write::write_all(&mut &machine, &out).expect("the machine sends"),
        );
        assert!(heard.is_some(), "without the rules it would have");
    });
}

/// What the switch side in the namespace `name` counted of what is wrapped
/// the fabric's way under its counter `counter`: `from_b` for what arrived
/// from B, `to_a` for what it passed on toward A.
fn wrapped_counted(name: &str, counter: &str) -> u64 {
    let output = Command::new("ip")
        .args([
            "netns", "exec", name, "nft", "list", "counter", "inet", "watch", counter,
        ])
        .output()
        .expect("ip runs");
    let listed = String::from_utf8_lossy(&output.stdout);
    listed
        .split_whitespace()
        .skip_while(|word| *word != "packets")
        .nth(1)
        .and_then(|count| count.parse().ok())
        .expect("a count")
}

/// Another worker, B, in a namespace of its own: an endpoint of the same
/// fabric by its link `lb`, with the /32 to this host's endpoint by that
/// link, and the switch side between the two hosts forwarding.
struct Two {
    b: String,
    fabric: String,
}

impl Drop for Two {
    fn drop(&mut self) {
        for name in [&self.b, &self.fabric] {
            drop(
                Command::new("ip")
                    .args(["netns", "delete", name.as_str()])
                    .status(),
            );
        }
    }
}

const ENDPOINT_B: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 52);
/// B's machine: an address of the cluster's own that A routes to nothing of
/// its own, as one on another worker that A does not know yet.
const B_MACHINE: Ipv4Addr = Ipv4Addr::new(10, 1, 2, 77);
const B: Ipv4Addr = Ipv4Addr::new(10, 50, 0, 2);

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_machine_on_another_worker_wraps_nothing_into_this_endpoint_by_its_links() {
    two_hosts("two-hosts", false);
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_machine_on_another_worker_wraps_nothing_in_even_where_every_address_is_reached_by_a_link() {
    two_hosts("two-hosts-default", true);
}

/// B's machine wraps a packet to A's endpoint. With `by_links`, A's own
/// default route goes by its link, so that every address, the machine's
/// too, is one A reaches by a link and only the far endpoints can judge.
fn two_hosts(name: &str, by_links: bool) {
    isolated(name, |settings| {
        let a_pins = settings.pins.clone();
        let two = Two {
            b: format!("vxb-{}-{by_links}", std::process::id()),
            fabric: format!("vxs-{}-{by_links}", std::process::id()),
        };
        let (b, fabric) = (&two.b, &two.fabric);
        let port = maps::VXLAN_PORT;
        sh(&format!(
            "echo 1 > /proc/sys/net/ipv4/ip_forward
            for k in all default; do echo 0 > /proc/sys/net/ipv4/conf/$k/rp_filter; done
            ip netns add {b}
            ip netns add {fabric}
            ip address add {ENDPOINT}/32 dev lo
            ip link add l1 type veth peer name s1 netns {fabric}
            ip address add 10.200.1.1/30 dev l1
            ip link set l1 up
            echo 0 > /proc/sys/net/ipv4/conf/l1/rp_filter
            ip link add lb type veth peer name sb netns {fabric}
            ip link set lb netns {b}
            ip netns exec {fabric} sh -c '
              set -e
              echo 1 > /proc/sys/net/ipv4/ip_forward
              for k in all default; do echo 0 > /proc/sys/net/ipv4/conf/$k/rp_filter; done
              ip address add {SWITCH}/30 dev s1
              ip address add 10.200.3.2/30 dev sb
              ip link set s1 up
              ip link set sb up
              for k in s1 sb; do echo 0 > /proc/sys/net/ipv4/conf/$k/rp_filter; done
              ip route add {ENDPOINT}/32 via 10.200.1.1 dev s1
              ip route add {ENDPOINT_B}/32 via 10.200.3.1 dev sb
              nft -f - <<RULES
              table inet watch {{
                counter from_b {{}}
                counter to_a {{}}
                chain arrived {{
                  type filter hook prerouting priority -300; policy accept;
                  iifname \"sb\" udp dport {port} counter name from_b
                }}
                chain passed {{
                  type filter hook forward priority 0; policy accept;
                  oifname \"s1\" udp dport {port} counter name to_a
                }}
              }}
RULES'
            ip netns exec {b} sh -c '
              set -e
              echo 1 > /proc/sys/net/ipv4/ip_forward
              for k in all default; do echo 0 > /proc/sys/net/ipv4/conf/$k/rp_filter; done
              ip link set lo up
              ip address add {B}/32 dev lo
              ip address add {ENDPOINT_B}/32 dev lo
              ip address add 10.200.3.1/30 dev lb
              ip link set lb up
              echo 0 > /proc/sys/net/ipv4/conf/lb/rp_filter
              ip route add {ENDPOINT}/32 via 10.200.3.2 dev lb'"
        ));
        if by_links {
            sh("ip route add default via 10.200.1.2 dev l1");
        }
        let (_a, _own, machine) = opened(settings.clone(), &[FAR]);
        let pins = Pins(PathBuf::from(format!(
            "/sys/fs/bpf/virtax-net-test-{}-{name}-b",
            std::process::id()
        )));
        let mut on_b = settings;
        on_b.this = B;
        on_b.underlay = B;
        on_b.pins = pins.0.clone();
        on_b.endpoint = Some(crate::Endpoint {
            address: ENDPOINT_B,
            router: [2, 0, 0, 0, 0, 0xbb],
            links: vec!["lb".parse().expect("a card's name")],
        });
        // SAFETY: gettid has no preconditions.
        let a = format!("/proc/{}/task/{}/ns/net", std::process::id(), unsafe {
            libc::gettid()
        });
        let payload = b"wrapped by a machine on B";
        let wrapped = wrapped_for_the_machine(payload);
        inside(b, || {
            let mut netlink = Netlink::open().expect("a netlink socket");
            if !super::dummies() {
                netlink
                    .make_pair(DEVICE, "virtax-net0p")
                    .expect("a pair in place of the dummy");
                let pair = system::index(DEVICE).expect("the pair");
                netlink
                    .without_arp(pair)
                    .expect("a pair that answers no ARP");
            }
            let mut network = Network::open(on_b).expect("B's network opens");
            let own = tap("vx-own-b");
            network
                .tap(&own, crate::Scope::Cluster, B_MACHINE)
                .expect("the tap of B's machine");
            let mut given = routes(&own);
            given.nets.truncate(1);
            given.nets[0].egress = Egress::Everything;
            given.nets[0].address = B_MACHINE;
            network.apply(&given).expect("apply on B");
            let queue = system::queue(&own).expect("a queue of the tap");
            carries(&mut network.netlink, &own);
            let frame = udp_frame((B_MACHINE, 4444), (ENDPOINT, maps::VXLAN_PORT), &wrapped);
            let send =
                || std::io::Write::write_all(&mut &queue, &frame).expect("B's machine sends");
            let hears = || {
                (0..5).any(|_| {
                    send();
                    receive(&machine, Duration::from_millis(200), |seen| {
                        seen.payload == payload
                    })
                    .is_some()
                })
            };

            assert!(!hears(), "the machine on A hears nothing from B's machine");
            assert_eq!(
                wrapped_counted(fabric, "from_b"),
                0,
                "B passes nothing of its machine on by its link"
            );

            sh("nft delete table inet virtax-fabric");
            assert!(
                !hears(),
                "A takes nothing wrapped from an address it reaches by no link"
            );
            assert!(
                wrapped_counted(fabric, "to_a") > 0,
                "without B's rules it reaches A by A's link"
            );

            admit(&a_pins, B_MACHINE);
            if by_links {
                assert!(
                    hears(),
                    "where A reaches every address by a link only the far endpoints judge, and the machine is now one"
                );
            } else {
                assert!(
                    !hears(),
                    "A's rules stop what comes from an address A reaches by no link, the far endpoints apart"
                );
                sh(&format!(
                    "nsenter --net={a} nft delete table inet virtax-fabric"
                ));
                assert!(hears(), "without A's rules either, A would have taken it");
            }
        });
        drop(pins);
    });
}

/// Whether a datagram sent from `from` in `sender` to `to` is heard at `to`
/// in `listener`, over IPv6.
fn heard_over_ipv6(
    sender: &str,
    from: std::net::Ipv6Addr,
    listener: &str,
    to: std::net::Ipv6Addr,
) -> bool {
    let (bound, ready) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let listening = scope.spawn(|| {
            inside(listener, || {
                let socket = std::net::UdpSocket::bind((to, 7777)).expect("a socket");
                socket
                    .set_read_timeout(Some(Duration::from_millis(600)))
                    .expect("a timeout");
                bound.send(()).expect("told");
                let mut buffer = [0; 64];
                socket.recv_from(&mut buffer).is_ok()
            })
        });
        ready.recv().expect("bound");
        inside(sender, || {
            let socket = std::net::UdpSocket::bind((from, 0)).expect("a socket");
            for _ in 0..3 {
                socket.send_to(b"over IPv6", (to, 7777)).expect("sent");
            }
        });
        listening.join().expect("the listener")
    })
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn nothing_is_passed_through_a_link_over_ipv6_either() {
    isolated("ipv6", |settings| {
        let world = World::new("ipv6");
        let (far, outside) = (&world.far, &world.outside);
        sh(&format!(
            "echo 1 > /proc/sys/net/ipv6/conf/all/forwarding
            ip -6 address add fd00:1::1/64 dev l1 nodad
            ip -6 address add fd00:2::1/64 dev h0 nodad
            ip netns exec {far} sh -c '
              set -e
              ip -6 address add fd00:1::2/64 dev s1 nodad
              ip -6 route add fd00:2::/64 via fd00:1::1 dev s1'
            ip netns exec {outside} sh -c '
              set -e
              ip -6 address add fd00:2::2/64 dev o0 nodad
              ip -6 route add fd00:1::/64 via fd00:2::1 dev o0'"
        ));
        let (_network, _own, _machine) = opened(settings, &[FAR]);
        let by_the_link: std::net::Ipv6Addr = "fd00:1::2".parse().expect("an address");
        let by_the_card: std::net::Ipv6Addr = "fd00:2::2".parse().expect("an address");
        assert!(
            !heard_over_ipv6(far, by_the_link, outside, by_the_card),
            "nothing that arrives by a link leaves the host again"
        );
        assert!(
            !heard_over_ipv6(outside, by_the_card, far, by_the_link),
            "nothing leaves the host by a link that it did not wrap"
        );
        without_the_rules();
        assert!(
            heard_over_ipv6(far, by_the_link, outside, by_the_card),
            "without the rules it would have"
        );
        assert!(
            heard_over_ipv6(outside, by_the_card, far, by_the_link),
            "without the rules it would have"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_stranger_on_the_fabrics_network_is_never_taken_where_every_address_is_reached_by_a_link() {
    isolated("stranger-default", |settings| {
        let pins = settings.pins.clone();
        let world = World::new("stranger-default");
        sh("ip route replace default via 10.200.1.2 dev l1");
        let (_network, _own, machine) = opened(settings, &[FAR]);
        let wrapped = wrapped_for_the_machine(b"from a stranger");
        let sent = || {
            send_from(&world.far, STRANGER, ENDPOINT, maps::VXLAN_PORT, &wrapped);
        };
        assert!(
            !the_machine_hears(&machine, b"from a stranger", sent),
            "an address reached by a link that is no far endpoint is not taken"
        );
        admit(&pins, STRANGER);
        assert!(
            the_machine_hears(&machine, b"from a stranger", sent),
            "once it is a far endpoint, it is"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_endpoint_with_no_way_to_another_yet_takes_nothing_and_breaks_nothing() {
    isolated("no-way-yet", |settings| {
        let pins = settings.pins.clone();
        let world = World::new("no-way-yet");
        sh(&format!("ip route delete {FAR}/32"));
        let (_network, _own, machine) = opened(settings, &[]);
        let wrapped = wrapped_for_the_machine(b"too early");
        let sent = || send_from(&world.far, FAR, ENDPOINT, maps::VXLAN_PORT, &wrapped);
        assert!(
            !the_machine_hears(&machine, b"too early", sent),
            "nothing is taken before the fabric told the way to anyone"
        );
        world.by(1);
        admit(&pins, FAR);
        assert!(
            the_machine_hears(&machine, b"too early", sent),
            "and once it has, the way works"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_link_renamed_while_its_rules_stand_passes_nothing_on() {
    isolated("renamed", |settings| {
        let world = World::new("renamed");
        let (mut network, own, _machine) = opened(settings, &[FAR]);
        sh("ip link set l1 down
            ip link set l1 name l1x
            ip link set l1x up
            echo 0 > /proc/sys/net/ipv4/conf/l1x/rp_filter
            ip route replace 10.200.1.0/30 dev l1x");
        let sent = || send_from(&world.far, FAR, OWN, 9999, b"by a renamed link");
        let hears = |queue: &std::fs::File| {
            (0..5).any(|_| {
                sent();
                receive(queue, Duration::from_millis(200), |seen| {
                    seen.payload == b"by a renamed link"
                })
                .is_some()
            })
        };
        assert!(
            !hears(&own),
            "a renamed link passes nothing on by its index"
        );
        network.keep_the_links().expect("the rules written again");
        assert!(!hears(&own), "nor once the rules are written again");
        without_the_rules();
        assert!(hears(&own), "without the rules it would have");
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_machine_at_an_address_this_host_routes_is_never_taken_while_the_rules_stand_even_as_an_endpoint()
 {
    isolated("routed-admitted", |settings| {
        let pins = settings.pins.clone();
        let world = World::new("routed-admitted");
        sh(&format!(
            "ip netns exec {} ip address add {OWN}/32 dev lo",
            world.far
        ));
        let (_network, _own, machine) = opened(settings, &[FAR]);
        admit(&pins, OWN);
        let wrapped = wrapped_for_the_machine(b"from a routed address");
        let sent = || send_from(&world.far, OWN, ENDPOINT, maps::VXLAN_PORT, &wrapped);
        assert!(
            !the_machine_hears(&machine, b"from a routed address", sent),
            "an address this host routes to its own machines is reached by no link, whatever the map says"
        );
        without_the_rules();
        assert!(
            the_machine_hears(&machine, b"from a routed address", sent),
            "without the rules it would have"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_endpoint_taken_out_of_the_map_is_refused_at_the_next_packet_and_taken_once_it_is_back() {
    isolated("endpoint-out", |settings| {
        let pins = settings.pins.clone();
        let world = World::new("endpoint-out");
        let (_network, _own, machine) = opened(settings, &[FAR]);
        let wrapped = wrapped_for_the_machine(b"from the far endpoint");
        let sent = || send_from(&world.far, FAR, ENDPOINT, maps::VXLAN_PORT, &wrapped);
        assert!(the_machine_hears(&machine, b"from the far endpoint", sent));
        forget_endpoint(&pins, FAR);
        sent();
        assert!(
            receive(&machine, Duration::from_millis(300), |seen| {
                seen.payload == b"from the far endpoint"
            })
            .is_none(),
            "the very next packet is refused"
        );
        admit(&pins, FAR);
        sent();
        assert!(
            receive(&machine, Duration::from_millis(500), |seen| {
                seen.payload == b"from the far endpoint"
            })
            .is_some(),
            "and the next is taken once it is back"
        );
    });
}

/// How many packets the kernel dropped by its check of a packet's way back,
/// as it counts them in this namespace.
fn way_back_drops() -> u64 {
    let netstat = std::fs::read_to_string("/proc/net/netstat").expect("the counters");
    let mut lines = netstat.lines().filter(|line| line.starts_with("TcpExt:"));
    let (Some(names), Some(values)) = (lines.next(), lines.next()) else {
        panic!("the TcpExt counters");
    };
    names
        .split_whitespace()
        .zip(values.split_whitespace())
        .find(|(name, _)| *name == "IPReversePathFilter")
        .map(|(_, value)| value.parse().expect("a count"))
        .expect("the counter of the way back's drops")
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_fabrics_tunnel_carries_both_ways_whatever_the_hosts_check_of_the_way_back() {
    for all in ["0", "1", "2"] {
        isolated(&format!("way-back-{all}"), |settings| {
            let world = World::new(&format!("wb{all}"));
            sh(&format!(
                "for k in all default; do echo {all} > /proc/sys/net/ipv4/conf/$k/rp_filter; done"
            ));
            let (_network, _own, machine) = opened(settings, &[FAR]);
            let tunnel = std::fs::read_to_string(format!(
                "/proc/sys/net/ipv4/conf/{}/rp_filter",
                crate::FABRIC_TUNNEL
            ))
            .expect("the tunnel's check");
            assert_eq!(
                tunnel.trim(),
                all,
                "the tunnel to the fabric keeps the check the host gives new devices: it is not turned off"
            );
            let before = way_back_drops();
            for link in [1, 2] {
                world.by(link);
                let payload = format!("in by l{link} with all at {all}").into_bytes();
                let wrapped = wrapped_for_the_machine(&payload);
                assert!(
                    the_machine_hears(&machine, &payload, || send_from(
                        &world.far,
                        FAR,
                        ENDPOINT,
                        maps::VXLAN_PORT,
                        &wrapped
                    )),
                    "the machine hears the fabric by l{link} with all at {all}, the tunnel's own at {}",
                    tunnel.trim()
                );
                let out = udp_frame((CONNECTED, 4444), (BEYOND, 7777), b"out");
                assert!(
                    heard_at(
                        &world.far,
                        (FAR, maps::VXLAN_PORT),
                        Duration::from_secs(2),
                        || {
                            std::io::Write::write_all(&mut &machine, &out)
                                .expect("the machine sends");
                        }
                    )
                    .is_some(),
                    "the far endpoint hears the machine by l{link} with all at {all}"
                );
            }
            assert_eq!(
                way_back_drops(),
                before,
                "nothing dropped by the way back's check with all at {all}"
            );
        });
    }
}

/// Whether the host has the fabric's rules.
fn the_rules_are_there() -> bool {
    Command::new("nft")
        .args(["list", "table", "inet", "virtax-fabric"])
        .output()
        .expect("nft runs")
        .status
        .success()
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_host_that_loses_its_endpoint_loses_the_fabrics_rules_first_and_a_stop_after_them_is_finished_later()
 {
    isolated("taken-back", |settings| {
        let _world = World::new("back");
        let pins = settings.pins.clone();
        let fabric_pin = pins.join("from_the_fabric");
        drop(Network::open(settings_with_an_endpoint(settings.clone())).expect("an endpoint's"));
        assert!(the_rules_are_there());
        assert!(system::index(crate::FABRIC_TUNNEL).is_some());

        // As a stop leaves it after the rules: the tunnel and the pin are left.
        sh("nft delete table inet virtax-fabric");
        drop(Network::open(settings.clone()).expect("no endpoint now"));
        assert!(!the_rules_are_there());
        assert_eq!(
            system::index(crate::FABRIC_TUNNEL),
            None,
            "the tunnel left is taken away"
        );
        assert!(!fabric_pin.exists(), "and its pin");

        drop(
            Network::open(settings_with_an_endpoint(settings.clone()))
                .expect("an endpoint's again"),
        );
        drop(Network::open(settings).expect("no endpoint again"));
        assert!(!the_rules_are_there(), "the rules go with the endpoint");
        assert_eq!(system::index(crate::FABRIC_TUNNEL), None);
        assert!(!fabric_pin.exists());
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_links_card_remade_behind_the_network_is_found_and_its_rules_written_again_by_the_next_apply() {
    isolated("drift-link", |settings| {
        let world = World::new("drift");
        let (mut network, _own, _machine) = opened(settings, &[FAR]);
        assert_eq!(network.drifted().expect("compared"), None);
        let far = &world.far;
        sh(&format!(
            "ip link delete l1
            ip link add l1 type veth peer name s1 netns {far}
            ip address add 10.200.1.1/30 dev l1
            ip link set l1 up"
        ));
        let why = network.drifted().expect("compared").expect("found");
        assert!(why.contains("l1"), "{why}");
        network.redo();
        network.apply(&opened_routes()).expect("the next apply");
        assert_eq!(
            network.drifted().expect("compared"),
            None,
            "the links' rules written again"
        );
    });
}

/// A machine of a connected network stopped and started again on this
/// worker at once: its tap goes away and comes back on a new index with the
/// same address, the routes as they were. A packet from the fabric's far
/// endpoint reaches it before, and again after, on the new tap, with no
/// apply.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_connected_machine_started_again_on_a_new_tap_is_reached_from_the_fabric_with_no_apply() {
    isolated("connected-again", |settings| {
        let world = World::new("connected-again");
        let (mut network, _own, machine) = opened(settings, &[FAR]);
        let wrapped = wrapped_for_the_machine(b"from the fabric");
        let sent = || send_from(&world.far, FAR, ENDPOINT, maps::VXLAN_PORT, &wrapped);
        assert!(the_machine_hears(&machine, b"from the fabric", sent));

        drop(machine);
        let connected = tap("vx-conn0");
        let vni = crate::Vni::new(VNI).expect("a number");
        let before = system::index(connected.as_str());
        network
            .untap(&connected)
            .expect("the machine stops: its tap is gone");
        network
            .tap(&connected, crate::Scope::Evpn(vni), CONNECTED)
            .expect("the machine starts again: a tap anew");
        let machine = system::queue(&connected).expect("a queue of the new tap");
        carries(&mut network.netlink, &connected);
        assert_ne!(
            system::index(connected.as_str()),
            before,
            "the tap is a new device"
        );
        assert!(
            the_machine_hears(&machine, b"from the fabric", sent),
            "the fabric's packet reaches the machine on its new tap, before any apply"
        );
    });
}
