//! A single node's host made ready by `host up`, as root, in a network
//! namespace that stands for the host, with another behind its card for the
//! world outside: a port in the set reaches the ingress node's namespace and
//! is answered from the public address, every other port is the host's, the
//! set follows as ports come and go, a run again keeps it, and `host down`
//! takes it all back. worker/kernel/try/in-stock-vm runs it on each kernel.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use virtax_ingress::single_node::{SingleNode, VETH};
use virtax_network::{SingleNodePorts, Transport};

const PUBLIC: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 10);
const ROUTER: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 1);
const CARD: &str = "vx-card";
const PORT: u16 = 30_000;
const HOSTS_OWN: u16 = 22;
/// A port in the host's local port range, outside the range's spans.
const HOSTS_LOCAL: u16 = 40_000;
const FAR: u16 = 9_999;
const PATIENCE: Duration = Duration::from_secs(2);

fn run(program: &str, arguments: &[&str]) {
    let output = Command::new(program)
        .args(arguments)
        .output()
        .expect("the command runs");
    assert!(
        output.status.success(),
        "{program} {arguments:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Runs `work` on a thread of its own in the named namespace.
fn in_namespace<T: Send + 'static>(name: &str, work: impl FnOnce() -> T + Send + 'static) -> T {
    let path = format!("/run/netns/{name}");
    std::thread::spawn(move || {
        let file = std::fs::File::open(&path).expect("the namespace");
        // SAFETY: setns takes a descriptor that stays open across the call and moves only this thread.
        let moved = unsafe { libc::setns(file.as_raw_fd(), libc::CLONE_NEWNET) };
        assert_eq!(moved, 0, "setns: {}", std::io::Error::last_os_error());
        work()
    })
    .join()
    .expect("the namespace's thread")
}

/// Answers every connection to `at` with `word`, on a thread of its own in
/// the namespace given, or in this thread's when none is.
fn answering(namespace: Option<&str>, at: SocketAddrV4, word: &'static str) {
    let listen = move || {
        let listener = TcpListener::bind(at).expect("a listener");
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut stream = stream;
                drop(stream.write_all(word.as_bytes()));
            }
        });
    };
    match namespace {
        Some(name) => in_namespace(name, listen),
        None => listen(),
    }
}

/// What a connection to `to` from the namespace given, or from this
/// thread's, answers: None when it is refused or never answered. The host's
/// own connections leave from the public address, the card's.
fn asked(namespace: Option<&str>, to: SocketAddrV4) -> Option<String> {
    let ask = move || {
        let mut stream = TcpStream::connect_timeout(&SocketAddr::V4(to), PATIENCE).ok()?;
        stream.set_read_timeout(Some(PATIENCE)).ok()?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer).ok()?;
        Some(answer)
    };
    match namespace {
        Some(name) => in_namespace(name, ask),
        None => ask(),
    }
}

/// An ICMP "fragmentation needed" message (MTU 1280) about a TCP packet
/// from `from` to `to`, as a router on the way sends it back to `from`.
fn fragmentation_needed(from: SocketAddrV4, to: SocketAddrV4) -> Vec<u8> {
    let mut quoted = vec![0x45, 0, 0, 40, 0, 0, 0x40, 0, 64, 6, 0, 0];
    quoted.extend(from.ip().octets());
    quoted.extend(to.ip().octets());
    quoted.extend(from.port().to_be_bytes());
    quoted.extend(to.port().to_be_bytes());
    quoted.extend([0, 0, 0, 1]);
    let mut message = vec![3, 4, 0, 0, 0, 0];
    message.extend(1280_u16.to_be_bytes());
    message.extend(quoted);
    let mut sum: u32 = message
        .chunks(2)
        .map(|pair| u32::from(u16::from_be_bytes([pair[0], *pair.get(1).unwrap_or(&0)])))
        .sum();
    while sum > 0xffff {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    let checksum = !u16::try_from(sum).unwrap_or(u16::MAX);
    message[2..4].copy_from_slice(&checksum.to_be_bytes());
    message
}

fn raw_icmp() -> std::os::fd::OwnedFd {
    // SAFETY: socket takes no pointer; the descriptor it answers is owned at once.
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_RAW, libc::IPPROTO_ICMP) };
    assert!(
        fd >= 0,
        "a raw ICMP socket: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: the descriptor was just made and is owned by nothing else.
    unsafe { <std::os::fd::OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(fd) }
}

/// Sends `message` as ICMP to `to` from this thread's namespace.
fn send_icmp(to: Ipv4Addr, message: &[u8]) {
    let socket = raw_icmp();
    // SAFETY: sockaddr_in is plain data for which all zeroes is a valid value.
    let mut address: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    address.sin_family = libc::AF_INET as libc::sa_family_t;
    address.sin_addr.s_addr = u32::from_ne_bytes(to.octets());
    // SAFETY: the buffer and the address live across the call, with their sizes given.
    let sent = unsafe {
        libc::sendto(
            socket.as_raw_fd(),
            message.as_ptr().cast(),
            message.len(),
            0,
            (&raw const address).cast(),
            u32::try_from(size_of::<libc::sockaddr_in>()).unwrap_or(0),
        )
    };
    assert!(sent >= 0, "sendto: {}", std::io::Error::last_os_error());
}

/// The source ports of the packets quoted by the "fragmentation needed"
/// messages this thread's namespace receives within a while.
fn quoted_ports_received(within: Duration) -> Vec<u16> {
    let socket = raw_icmp();
    let wait = libc::timeval {
        tv_sec: 0,
        tv_usec: 200_000,
    };
    // SAFETY: the option's value lives across the call, with its size given.
    unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVTIMEO,
            (&raw const wait).cast(),
            u32::try_from(size_of::<libc::timeval>()).unwrap_or(0),
        )
    };
    let started = std::time::Instant::now();
    let mut ports = Vec::new();
    while started.elapsed() < within {
        let mut buffer = [0_u8; 1500];
        // SAFETY: the buffer lives across the call, with its size given.
        let got = unsafe {
            libc::recv(
                socket.as_raw_fd(),
                buffer.as_mut_ptr().cast(),
                buffer.len(),
                0,
            )
        };
        let Ok(got) = usize::try_from(got) else {
            continue;
        };
        let header = usize::from(buffer[0] & 0x0f) * 4;
        let quoted = header + 8;
        if got < quoted + 24 || buffer[header] != 3 || buffer[header + 1] != 4 {
            continue;
        }
        let inner = quoted + usize::from(buffer[quoted] & 0x0f) * 4;
        ports.push(u16::from_be_bytes([buffer[inner], buffer[inner + 1]]));
    }
    ports
}

/// What a connection to `to` from `from`, a port of this thread's own,
/// answers: None when it is refused or never answered.
fn asked_from(from: SocketAddrV4, to: SocketAddrV4) -> Option<String> {
    let address = |at: SocketAddrV4| libc::sockaddr_in {
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: at.port().to_be(),
        sin_addr: libc::in_addr {
            s_addr: u32::from_ne_bytes(at.ip().octets()),
        },
        sin_zero: [0; 8],
    };
    let size = u32::try_from(size_of::<libc::sockaddr_in>()).unwrap_or(0);
    // SAFETY: socket takes no pointer; the descriptor it answers is owned at once.
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) };
    if fd < 0 {
        return None;
    }
    // SAFETY: the descriptor was just made and is owned by nothing else.
    let socket = unsafe { <std::os::fd::OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(fd) };
    let patience = libc::timeval {
        tv_sec: 3,
        tv_usec: 0,
    };
    let (from, to) = (address(from), address(to));
    // SAFETY: every pointer is to a value that lives across its call, with its size given.
    let connected = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_SNDTIMEO,
            (&raw const patience).cast(),
            u32::try_from(size_of::<libc::timeval>()).unwrap_or(0),
        ) == 0
            && libc::bind(socket.as_raw_fd(), (&raw const from).cast(), size) == 0
            && libc::connect(socket.as_raw_fd(), (&raw const to).cast(), size) == 0
    };
    if !connected {
        return None;
    }
    let mut stream = TcpStream::from(socket);
    stream.set_read_timeout(Some(PATIENCE)).ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).ok()?;
    Some(answer)
}

fn reserved() -> String {
    std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_reserved_ports")
        .expect("the reserved ports")
}

#[test]
#[ignore = "needs root: worker/kernel/try/in-stock-vm runs it"]
fn a_single_nodes_host_hands_the_ingress_nodes_ports_across_and_keeps_the_rest() {
    let id = std::process::id();
    let world = format!("vx-world-{id}");
    let namespace = format!("vx-ing-{id}");
    let pins = PathBuf::from(format!("/sys/fs/bpf/virtax-single-node-test-{id}"));
    let (world_for_host, namespace_for_host, pins_for_host) =
        (world.clone(), namespace.clone(), pins.clone());
    std::thread::spawn(move || {
        // SAFETY: unshare touches no memory; CLONE_NEWNET moves only this thread, and what it starts, to a namespace of its own: the host's here.
        let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
        assert_eq!(unshared, 0, "unshare: {}", std::io::Error::last_os_error());
        let (world, namespace, pins) = (world_for_host, namespace_for_host, pins_for_host);
        run("ip", &["link", "set", "lo", "up"]);
        run("ip", &["netns", "add", &world]);
        run("ip", &["link", "add", CARD, "type", "veth", "peer", "name", "wan", "netns", &world]);
        run("ip", &["address", "add", &format!("{PUBLIC}/24"), "dev", CARD]);
        run("ip", &["link", "set", CARD, "up"]);
        run("ip", &["-n", &world, "address", "add", &format!("{ROUTER}/24"), "dev", "wan"]);
        run("ip", &["-n", &world, "link", "set", "wan", "up"]);
        run("ip", &["-n", &world, "link", "set", "lo", "up"]);
        run("ip", &["route", "add", "default", "via", &ROUTER.to_string()]);
        let host = SingleNode {
            namespace: namespace.clone(),
            card: CARD.into(),
            address: PUBLIC,
            worker: Ipv4Addr::new(10, 255, 255, 249),
            ingress: Ipv4Addr::new(10, 255, 255, 250),
            control: Ipv4Addr::new(10, 255, 255, 251),
            prefix: 29,
            public_ports: std::iter::once(PORT..=PORT + 10).collect(),
            pins: pins.clone(),
        };
        let mut wide = host.clone();
        wide.public_ports = std::iter::once(10_000..=65_535).collect();
        let refused = wide.up().expect_err("a range over the host's whole local port range is refused");
        assert!(
            refused.to_string().contains("no port for its own connections"),
            "refused in words: {refused:#}"
        );
        assert!(
            !std::path::Path::new(&format!("/run/netns/{namespace}")).exists(),
            "and nothing is made"
        );
        // Something of the host's own on the address's 80, which the ingress
        // node serves itself: refused in words, and nothing made.
        let listening = TcpListener::bind((Ipv4Addr::UNSPECIFIED, 80)).expect("a listener of the host's");
        let refused = host.up().expect_err("a host listener on 80 is refused");
        assert!(
            refused.to_string().contains("listens on") && refused.to_string().contains(":80"),
            "refused in words: {refused:#}"
        );
        assert!(
            !std::path::Path::new(&format!("/run/netns/{namespace}")).exists(),
            "and nothing is made"
        );
        drop(listening);
        // What the operator reserved before, one port inside the range's
        // spans and one outside, is the operator's: `down` leaves both.
        std::fs::write("/proc/sys/net/ipv4/ip_local_reserved_ports", "30005,50000\n")
            .expect("the operator's reserved ports");
        host.up().expect("the host is made ready");
        assert!(
            reserved().contains(&format!("{PORT}-{}", PORT + 10)),
            "the range's ports are kept from the host's own: {}",
            reserved()
        );
        assert_eq!(
            in_namespace(&namespace, || std::fs::read_to_string("/proc/sys/net/ipv4/ip_forward")
                .expect("the namespace's forwarding")),
            "1\n",
            "the namespace forwards, as the edge's way back needs"
        );
        let public = |port| SocketAddrV4::new(PUBLIC, port);
        answering(Some(&namespace), public(PORT), "ingress");
        answering(None, public(HOSTS_OWN), "host");
        answering(Some(&world), SocketAddrV4::new(ROUTER, FAR), "world");

        assert_eq!(
            asked(Some(&world), public(PORT)),
            None,
            "a port not in the set is not handed across"
        );
        let mut ports = SingleNodePorts::open(&pins).expect("the set");
        ports
            .keep(&[(Transport::Tcp, PORT)])
            .expect("the port given out");
        assert_eq!(
            asked(Some(&world), public(PORT)).as_deref(),
            Some("ingress"),
            "a port given out is answered inside the ingress node's namespace, from the public address"
        );
        assert_eq!(
            asked(Some(&world), public(HOSTS_OWN)).as_deref(),
            Some("host"),
            "the host's own port is the host's"
        );
        assert_eq!(
            asked(None, SocketAddrV4::new(ROUTER, FAR)).as_deref(),
            Some("world"),
            "the host's own connection out from the public address is answered"
        );
        // The cluster gives out a port on 22 and one in the host's own local
        // port range, outside the range's spans: neither is handed across.
        ports
            .keep(&[
                (Transport::Tcp, PORT),
                (Transport::Tcp, HOSTS_OWN),
                (Transport::Tcp, HOSTS_LOCAL),
            ])
            .expect("ports given out outside the spans");
        assert_eq!(
            asked(Some(&world), public(HOSTS_OWN)).as_deref(),
            Some("host"),
            "a port given out on 22 leaves the host's sshd the host's"
        );
        assert_eq!(
            asked_from(public(HOSTS_LOCAL), SocketAddrV4::new(ROUTER, FAR)).as_deref(),
            Some("world"),
            "a port given out in the host's local range leaves the answers to the host's own connection from it the host's"
        );
        assert_eq!(
            asked(Some(&world), public(PORT)).as_deref(),
            Some("ingress"),
            "a port in the spans is still handed across"
        );
        assert_eq!(
            asked(Some(&namespace), SocketAddrV4::new(ROUTER, FAR)).as_deref(),
            Some("world"),
            "the ingress node's own connection out leaves masqueraded"
        );

        // An ICMP error about a flow in the set reaches the ingress node, so
        // that its path's MTU is learned; one about the host's own flow
        // stays the host's.
        let listening = Duration::from_millis(1500);
        let inside = {
            let namespace = namespace.clone();
            std::thread::spawn(move || in_namespace(&namespace, move || quoted_ports_received(listening)))
        };
        let on_the_host = std::thread::spawn(move || quoted_ports_received(listening));
        std::thread::sleep(Duration::from_millis(300));
        let far = SocketAddrV4::new(ROUTER, FAR);
        in_namespace(&world, move || {
            send_icmp(PUBLIC, &fragmentation_needed(public(PORT), far));
            send_icmp(PUBLIC, &fragmentation_needed(public(HOSTS_OWN), far));
        });
        let inside = inside.join().expect("the namespace's listener");
        let on_the_host = on_the_host.join().expect("the host's listener");
        assert_eq!(inside, vec![PORT], "only the error about the ingress node's flow reaches its namespace");
        assert_eq!(on_the_host, vec![HOSTS_OWN], "the error about the host's own flow stays the host's");

        host.up().expect("a run again");
        assert_eq!(
            asked(Some(&world), public(PORT)).as_deref(),
            Some("ingress"),
            "a run again keeps the set"
        );

        ports.keep(&[]).expect("the port taken back");
        answering(None, public(PORT), "host again");
        assert_eq!(
            asked(Some(&world), public(PORT)).as_deref(),
            Some("host again"),
            "a port taken back is the host's again"
        );

        host.down().expect("taken back");
        assert!(!std::path::Path::new(&format!("/run/netns/{namespace}")).exists());
        assert!(!pins.exists(), "the host's pins are gone");
        let veth = Command::new("ip").args(["link", "show", "dev", VETH]).output().expect("ip runs");
        assert!(!veth.status.success(), "the veth is gone");
        assert_eq!(
            reserved(),
            "30005,50000\n",
            "down takes out only what up added; the operator's reserved ports stay"
        );
        run("ip", &["netns", "del", &world]);
    })
    .join()
    .expect("the host's thread");
}
