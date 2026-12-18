//! A single node whole, as root, in a network namespace that stands for the
//! host, with another behind its card for the world outside: `host up`, the
//! worker's network in the host's namespace and the ingress node's in its own,
//! and a machine, a namespace of its own behind a veth that stands for its
//! tap. A public port from outside reaches the machine and is answered from
//! the public address; the host's own port and connections stay the host's; a
//! port comes and goes; a host through the ingress node reaches the machine;
//! the machine reaches the outside; and a restart of the ingress node, of the
//! worker and of the host each leave it all working.
//! worker/kernel/try/in-stock-vm runs it on each kernel.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use virtax_ingress::single_node::{PEER, SingleNode};
use virtax_network::{
    CardName, Edge, Egress, HostKind, HostRoute, NetRoute, Network, NetworkId, Outside, Place,
    Position, PublicRoute, Routes, Scope, Settings, SingleNodePorts, Target, Transport,
};

const PUBLIC: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 10);
const ROUTER: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 1);
const CARD: &str = "vx-card";
const WORKER: Ipv4Addr = Ipv4Addr::new(10, 255, 255, 249);
const INGRESS: Ipv4Addr = Ipv4Addr::new(10, 255, 255, 250);
const CONTROL: Ipv4Addr = Ipv4Addr::new(10, 255, 255, 251);
const GATEWAY: Ipv4Addr = Ipv4Addr::new(10, 64, 0, 1);
const MACHINE: Ipv4Addr = Ipv4Addr::new(10, 64, 0, 2);
const TAP: &str = "vx-m1";
/// Another machine on the same single node, and its public port.
const OTHER: Ipv4Addr = Ipv4Addr::new(10, 64, 0, 3);
const OTHER_TAP: &str = "vx-m2";
const OTHERS: u16 = 30_002;
const PORT: u16 = 30_000;
const LATER: u16 = 30_001;
const HTTPS: u16 = 443;
const HOSTS_OWN: u16 = 22;
const FAR: u16 = 9_999;
const SERVED: u16 = 80;
/// A UDP public port to the machine's port SERVED, and a TCP one to its
/// port BULKY, which takes a large upload and answers a large download.
const DATAGRAMS: u16 = 30_003;
const BULK: u16 = 30_004;
const BULKY: u16 = 81;
/// Many times any segment, the card's MTU and the machine's alike.
const BULK_SIZE: usize = 4 << 20;
const PATIENCE: Duration = Duration::from_secs(3);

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

fn enter(name: &str) {
    let file = std::fs::File::open(format!("/run/netns/{name}")).expect("the namespace");
    // SAFETY: setns takes a descriptor that stays open across the call and moves only this thread.
    let moved = unsafe { libc::setns(file.as_raw_fd(), libc::CLONE_NEWNET) };
    assert_eq!(moved, 0, "setns: {}", std::io::Error::last_os_error());
}

/// Runs `work` on a thread of its own in the named namespace.
fn in_namespace<T: Send + 'static>(name: &str, work: impl FnOnce() -> T + Send + 'static) -> T {
    let name = name.to_owned();
    std::thread::spawn(move || {
        enter(&name);
        work()
    })
    .join()
    .expect("the namespace's thread")
}

/// Answers every connection to `at` with what `answer` makes, on a thread
/// of its own in the namespace given, or in this thread's.
fn answering(
    namespace: Option<&str>,
    at: SocketAddrV4,
    answer: impl Fn() -> String + Send + 'static,
) {
    let listen = move || {
        let listener = TcpListener::bind(at).expect("a listener");
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut stream = stream;
                drop(stream.write_all(answer().as_bytes()));
            }
        });
    };
    match namespace {
        Some(name) => in_namespace(name, listen),
        None => listen(),
    }
}

/// What a connection to `to` from the namespace given, or this thread's,
/// answers: None when it is refused or never answered.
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

/// Asks `to` from `namespace` until it answers `wanted`, a few times: a
/// network made again takes a moment to carry.
fn answers(namespace: Option<&str>, to: SocketAddrV4, wanted: &str) -> bool {
    (0..10).any(|_| {
        let got = asked(namespace, to);
        if got.as_deref() == Some(wanted) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(300));
        false
    })
}

struct Names {
    world: String,
    ingress: String,
    machine: String,
    other: String,
    worker_pins: PathBuf,
    ingress_pins: PathBuf,
    host_pins: PathBuf,
}

impl Names {
    fn new() -> Self {
        let id = std::process::id();
        Self {
            world: format!("vx-world-{id}"),
            ingress: format!("vx-ing-{id}"),
            machine: format!("vx-mach-{id}"),
            other: format!("vx-other-{id}"),
            worker_pins: PathBuf::from(format!("/sys/fs/bpf/virtax-worker-test-{id}")),
            ingress_pins: PathBuf::from(format!("/sys/fs/bpf/virtax-ingress-test-{id}")),
            host_pins: PathBuf::from(format!("/sys/fs/bpf/virtax-single-node-test-{id}")),
        }
    }

    fn host(&self) -> SingleNode {
        SingleNode {
            namespace: self.ingress.clone(),
            card: CARD.into(),
            address: PUBLIC,
            worker: WORKER,
            ingress: INGRESS,
            control: CONTROL,
            prefix: 29,
            public_ports: std::iter::once(PORT..=PORT + 10).collect(),
            pins: self.host_pins.clone(),
        }
    }
}

fn card() -> CardName {
    CARD.parse().expect("a card")
}

fn worker_settings(names: &Names) -> Settings {
    Settings {
        addresses: "10.64.0.0/10".parse().expect("a block"),
        gateway: GATEWAY,
        this: WORKER,
        mtu: virtax_network::MTU,
        name_servers: vec![GATEWAY],
        underlay: WORKER,
        pins: names.worker_pins.clone(),
        outside: Some(Outside {
            card: card(),
            source_ports: virtax_network::widest_outside(
                &std::iter::once(PORT..=PORT + 10).collect::<Vec<_>>(),
            ),
        }),
        edges: Vec::new(),
        answered_from: Vec::new(),
        largest_segments: Vec::new(),
        endpoint: None,
        single_node: Some(names.host_pins.clone()),
    }
}

fn ingress_settings(names: &Names) -> Settings {
    Settings {
        addresses: "10.64.0.0/10".parse().expect("a block"),
        gateway: GATEWAY,
        this: INGRESS,
        mtu: virtax_network::MTU,
        name_servers: Vec::new(),
        underlay: INGRESS,
        pins: names.ingress_pins.clone(),
        outside: None,
        edges: vec![Edge {
            card: PEER.parse().expect("the veth's name"),
        }],
        answered_from: Vec::new(),
        largest_segments: Vec::new(),
        endpoint: None,
        single_node: None,
    }
}

fn net(address: Ipv4Addr, place: Place) -> NetRoute {
    NetRoute {
        scope: Scope::Cluster,
        address,
        network: NetworkId::new("net_1"),
        place,
        egress: Egress::Everything,
        at: Position(1),
        owner: format!("mch_{address}"),
        name: String::from("eth0"),
    }
}

fn worker_routes() -> Routes {
    Routes {
        nets: vec![
            net(
                MACHINE,
                Place::Here {
                    tap: TAP.parse().expect("the tap's name"),
                },
            ),
            net(
                OTHER,
                Place::Here {
                    tap: OTHER_TAP.parse().expect("the tap's name"),
                },
            ),
        ],
        hosts: vec![HostRoute {
            address: INGRESS,
            underlay: INGRESS,
            kind: HostKind::Ingress,
        }],
        services: Vec::new(),
        nodes: Vec::new(),
        replies: Vec::new(),
        public: Vec::new(),
        connected: Vec::new(),
    }
}

fn public(port: u16) -> PublicRoute {
    let (protocol, address, to) = match port {
        OTHERS => (Transport::Tcp, OTHER, SERVED),
        DATAGRAMS => (Transport::Udp, MACHINE, SERVED),
        BULK => (Transport::Tcp, MACHINE, BULKY),
        _ => (Transport::Tcp, MACHINE, SERVED),
    };
    PublicRoute {
        address: PUBLIC,
        port,
        protocol,
        to: Target { address, port: to },
        from: None,
    }
}

fn ingress_routes(ports: &[u16]) -> Routes {
    Routes {
        nets: vec![
            net(MACHINE, Place::On { worker: WORKER }),
            net(OTHER, Place::On { worker: WORKER }),
        ],
        hosts: vec![HostRoute {
            address: WORKER,
            underlay: WORKER,
            kind: HostKind::Worker,
        }],
        services: Vec::new(),
        nodes: Vec::new(),
        replies: Vec::new(),
        public: ports
            .iter()
            .copied()
            .chain([OTHERS, DATAGRAMS, BULK])
            .map(public)
            .collect(),
        connected: Vec::new(),
    }
}

/// The worker's network, opened in the host's namespace with the machine's
/// tap, and its routes applied.
fn worker(names: &Names) -> Network {
    let mut network = Network::open(worker_settings(names)).expect("the worker's network opens");
    network
        .tap(
            &TAP.parse().expect("the tap's name"),
            Scope::Cluster,
            MACHINE,
        )
        .expect("the machine's tap");
    network
        .tap(
            &OTHER_TAP.parse().expect("the tap's name"),
            Scope::Cluster,
            OTHER,
        )
        .expect("the other machine's tap");
    network
        .apply(&worker_routes())
        .expect("the worker's routes");
    network
}

/// The ingress node's network, opened in its namespace, with `ports`
/// carried, and the host's set kept for them as the ingress node keeps it.
/// The network lives on a thread of its own there until `stop` is sent.
fn ingress(names: &Names, ports: Vec<u16>) -> std::sync::mpsc::Sender<Vec<u16>> {
    let (send, take) = std::sync::mpsc::channel::<Vec<u16>>();
    let (ready, readied) = std::sync::mpsc::channel();
    let (namespace, settings, host_pins) = (
        names.ingress.clone(),
        ingress_settings(names),
        names.host_pins.clone(),
    );
    std::thread::spawn(move || {
        enter(&namespace);
        let mut network = Network::open(settings).expect("the ingress node's network opens");
        let mut set = SingleNodePorts::open(&host_pins).expect("the host's set");
        let mut carry = |network: &mut Network, ports: &[u16]| {
            network
                .apply(&ingress_routes(ports))
                .expect("the ingress node's routes");
            let mut handed: Vec<(Transport, u16)> =
                ports.iter().map(|port| (Transport::Tcp, *port)).collect();
            handed.push((Transport::Tcp, HTTPS));
            handed.push((Transport::Tcp, OTHERS));
            handed.push((Transport::Udp, DATAGRAMS));
            handed.push((Transport::Tcp, BULK));
            set.keep(&handed).expect("the set kept");
        };
        carry(&mut network, &ports);
        let _ = ready.send(());
        for ports in take {
            if ports.is_empty() {
                break;
            }
            carry(&mut network, &ports);
            let _ = ready.send(());
        }
        drop(network);
        let _ = ready.send(());
    });
    readied.recv().expect("the ingress node carries");
    // The caller sends ports to carry next, or none to stop; every send is
    // answered once it is done.
    let (outer, inner) = std::sync::mpsc::channel::<Vec<u16>>();
    std::thread::spawn(move || {
        for ports in inner {
            let stop = ports.is_empty();
            drop(send.send(ports));
            let _ = readied.recv();
            if stop {
                break;
            }
        }
    });
    outer
}

fn machine_at(namespace: &str, tap: &str, address: Ipv4Addr, word: &'static str) {
    run("ip", &["netns", "add", namespace]);
    run(
        "ip",
        &[
            "link", "add", tap, "type", "veth", "peer", "name", "eth0", "netns", namespace,
        ],
    );
    let inside = |arguments: &[&str]| {
        let mut all = vec!["-n", namespace];
        all.extend_from_slice(arguments);
        run("ip", &all);
    };
    inside(&["link", "set", "lo", "up"]);
    inside(&[
        "link",
        "set",
        "eth0",
        "mtu",
        &virtax_network::MTU.to_string(),
    ]);
    // A machine's hardware address is made of its own address, as its vmm
    // gives it: the programs send to it and take from it by that alone.
    let [a, b, c, d] = address.octets();
    inside(&[
        "link",
        "set",
        "eth0",
        "address",
        &format!("02:00:{a:02x}:{b:02x}:{c:02x}:{d:02x}"),
    ]);
    inside(&["address", "add", &format!("{address}/10"), "dev", "eth0"]);
    inside(&["link", "set", "eth0", "up"]);
    inside(&["route", "add", "default", "via", &GATEWAY.to_string()]);
    // What the machine opens leaves from a port the range gives out, so that
    // only the worker's masquerade, keeping its source ports off the range,
    // lets the answer come back to the machine rather than go across to the
    // ingress node.
    run(
        "ip",
        &[
            "netns",
            "exec",
            namespace,
            "sysctl",
            "-qw",
            &format!("net.ipv4.ip_local_port_range={PORT} {PORT}"),
        ],
    );
    answering(
        Some(namespace),
        SocketAddrV4::new(address, SERVED),
        move || String::from(word),
    );
}

/// The byte at `at` of a large transfer.
fn bulk_byte(at: usize) -> u8 {
    u8::try_from(at % 251).unwrap_or(0)
}

/// The machine's UDP echo on SERVED and its large transfers on BULKY: it
/// reads all a caller sends, then says how many bytes came and sends
/// BULK_SIZE of its own.
fn machine_serves(namespace: &str) {
    in_namespace(namespace, || {
        let socket =
            std::net::UdpSocket::bind(SocketAddrV4::new(MACHINE, SERVED)).expect("a UDP socket");
        std::thread::spawn(move || {
            let mut buffer = [0_u8; 1500];
            while let Ok((got, from)) = socket.recv_from(&mut buffer) {
                let mut answer = b"machine heard ".to_vec();
                answer.extend_from_slice(&buffer[..got]);
                drop(socket.send_to(&answer, from));
            }
        });
        let listener = TcpListener::bind(SocketAddrV4::new(MACHINE, BULKY)).expect("a listener");
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                std::thread::spawn(move || {
                    let mut stream = stream;
                    let mut came = 0_usize;
                    let mut whole = true;
                    let mut buffer = vec![0_u8; 65_536];
                    while let Ok(got) = stream.read(&mut buffer) {
                        if got == 0 {
                            break;
                        }
                        whole &= buffer[..got]
                            .iter()
                            .enumerate()
                            .all(|(index, byte)| *byte == bulk_byte(came + index));
                        came += got;
                    }
                    let said = format!("{came} {whole}\n");
                    let mut answer = said.into_bytes();
                    answer.extend((0..BULK_SIZE).map(bulk_byte));
                    drop(stream.write_all(&answer));
                });
            }
        });
    });
}

/// What the machine answers a datagram sent to `to` from the namespace
/// given, from `to` alone: None when nothing does.
fn datagram(namespace: &str, to: SocketAddrV4) -> Option<String> {
    in_namespace(namespace, move || {
        let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
        socket.connect(to).ok()?;
        socket
            .set_read_timeout(Some(Duration::from_millis(500)))
            .ok()?;
        (0..6).find_map(|_| {
            socket.send(b"hello").ok()?;
            let mut buffer = [0_u8; 1500];
            let got = socket.recv(&mut buffer).ok()?;
            Some(String::from_utf8_lossy(&buffer[..got]).into_owned())
        })
    })
}

/// Sends BULK_SIZE bytes to `to` from the namespace given and reads the
/// answer: what the machine said of the upload, and whether the download
/// came whole.
fn transferred(namespace: &str, to: SocketAddrV4) -> Option<(String, bool)> {
    in_namespace(namespace, move || {
        let mut stream = TcpStream::connect_timeout(&SocketAddr::V4(to), PATIENCE).ok()?;
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .ok()?;
        let upload: Vec<u8> = (0..BULK_SIZE).map(bulk_byte).collect();
        stream.write_all(&upload).ok()?;
        stream.shutdown(std::net::Shutdown::Write).ok()?;
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer).ok()?;
        let line = answer.iter().position(|byte| *byte == b'\n')?;
        let said = String::from_utf8_lossy(&answer[..line]).into_owned();
        let download = &answer[line + 1..];
        let whole = download.len() == BULK_SIZE
            && download
                .iter()
                .enumerate()
                .all(|(index, byte)| *byte == bulk_byte(index));
        Some((said, whole))
    })
}

fn machine(names: &Names) {
    machine_at(&names.machine, TAP, MACHINE, "machine");
    machine_serves(&names.machine);
    machine_at(&names.other, OTHER_TAP, OTHER, "other machine");
}

/// A stand-in for the ingress node's proxy: on the public address's 443,
/// it asks the machine and hands its answer back.
fn proxy(names: &Names) {
    answering(
        Some(&names.ingress),
        SocketAddrV4::new(PUBLIC, HTTPS),
        || asked(None, SocketAddrV4::new(MACHINE, SERVED)).unwrap_or_default(),
    );
}

fn world(names: &Names) {
    run("ip", &["netns", "add", &names.world]);
    run(
        "ip",
        &[
            "link",
            "add",
            CARD,
            "type",
            "veth",
            "peer",
            "name",
            "wan",
            "netns",
            &names.world,
        ],
    );
    run(
        "ip",
        &["address", "add", &format!("{PUBLIC}/24"), "dev", CARD],
    );
    run("ip", &["link", "set", CARD, "up"]);
    run(
        "ip",
        &[
            "-n",
            &names.world,
            "address",
            "add",
            &format!("{ROUTER}/24"),
            "dev",
            "wan",
        ],
    );
    run("ip", &["-n", &names.world, "link", "set", "wan", "up"]);
    run("ip", &["-n", &names.world, "link", "set", "lo", "up"]);
    run(
        "ip",
        &["route", "add", "default", "via", &ROUTER.to_string()],
    );
    answering(Some(&names.world), SocketAddrV4::new(ROUTER, FAR), || {
        String::from("world")
    });
}

fn remove(path: &Path) {
    drop(std::fs::remove_dir_all(path));
}

/// Everything the single node carries, asked once.
fn carries(names: &Names, what: &str) {
    let world = Some(names.world.as_str());
    let at = |port| SocketAddrV4::new(PUBLIC, port);
    assert!(
        answers(world, at(PORT), "machine"),
        "{what}: a public port from outside reaches the machine, answered from the public address"
    );
    assert!(
        answers(world, at(HTTPS), "machine"),
        "{what}: a host through the ingress node reaches the machine"
    );
    assert_eq!(
        datagram(&names.world, at(DATAGRAMS)).as_deref(),
        Some("machine heard hello"),
        "{what}: a UDP public port reaches the machine, answered from the public address"
    );
    assert_eq!(
        transferred(&names.world, at(BULK)),
        Some((format!("{BULK_SIZE} true"), true)),
        "{what}: a large upload and a large download through a public port come whole"
    );
    assert!(
        answers(world, at(HOSTS_OWN), "host"),
        "{what}: the host's own port is the host's"
    );
    assert!(
        answers(None, SocketAddrV4::new(ROUTER, FAR), "world"),
        "{what}: the host's own connection out is answered"
    );
    assert!(
        answers(
            Some(&names.machine),
            SocketAddrV4::new(ROUTER, FAR),
            "world"
        ),
        "{what}: the machine reaches the outside"
    );
    let machine = Some(names.machine.as_str());
    assert!(
        answers(machine, at(OTHERS), "other machine"),
        "{what}: a machine reaches another machine's public port on the host's own address"
    );
    assert!(
        answers(machine, at(HTTPS), "machine"),
        "{what}: a machine reaches a host through the ingress node on the host's own address"
    );
    assert!(
        answers(machine, at(PORT), "machine"),
        "{what}: a machine reaches its own public port on the host's own address"
    );
    assert_eq!(
        asked(machine, at(HOSTS_OWN)),
        None,
        "{what}: a machine is still kept from the host's own port"
    );
}

#[test]
#[ignore = "needs root: worker/kernel/try/in-stock-vm runs it"]
fn a_single_node_carries_its_public_ports_and_keeps_the_hosts_through_every_restart() {
    std::thread::spawn(|| {
        // SAFETY: unshare touches no memory; CLONE_NEWNET moves only this thread, and what it starts, to a namespace of its own: the host's here.
        let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
        assert_eq!(unshared, 0, "unshare: {}", std::io::Error::last_os_error());
        let names = Names::new();
        run("ip", &["link", "set", "lo", "up"]);
        world(&names);
        answering(None, SocketAddrV4::new(PUBLIC, HOSTS_OWN), || {
            String::from("host")
        });
        let host = names.host();
        host.up().expect("the host is made ready");
        machine(&names);
        let mut worker_network = worker(&names);
        let mut ingress_network = ingress(&names, vec![PORT]);
        proxy(&names);
        carries(&names, "at first");
        let counted = worker_network.drops_since().dropped;
        assert!(
            counted
                .iter()
                .any(|(reason, count)| *reason == "handed-across" && *count > 0),
            "the hairpin's hand-overs are counted by name: {counted:?}"
        );

        let world_ns = Some(names.world.as_str());
        let later = SocketAddrV4::new(PUBLIC, LATER);
        answering(None, later, || String::from("host's own"));
        assert!(
            answers(world_ns, later, "host's own"),
            "a port not given out is the host's"
        );
        ingress_network.send(vec![PORT, LATER]).expect("carried");
        assert!(
            answers(world_ns, later, "machine"),
            "a port given out at run time is handed across at once"
        );
        ingress_network.send(vec![PORT]).expect("carried");
        assert!(
            answers(world_ns, later, "host's own"),
            "a port taken back is the host's again"
        );

        ingress_network
            .send(Vec::new())
            .expect("the ingress node stops");
        ingress_network = ingress(&names, vec![PORT]);
        carries(&names, "after the ingress node started again");

        drop(worker_network);
        worker_network = worker(&names);
        carries(&names, "after the worker started again");

        // A host that starts again has none of it: the namespaces, the
        // devices and the pins are gone, and the unit makes the host ready
        // before the three programs start again.
        ingress_network
            .send(Vec::new())
            .expect("the ingress node stops");
        drop(worker_network);
        host.down().expect("all taken back");
        run("ip", &["link", "del", TAP]);
        run("ip", &["netns", "del", &names.machine]);
        run("ip", &["link", "del", OTHER_TAP]);
        run("ip", &["netns", "del", &names.other]);
        remove(&names.worker_pins);
        remove(&names.ingress_pins);
        host.up().expect("the host is made ready again");
        machine(&names);
        worker_network = worker(&names);
        ingress_network = ingress(&names, vec![PORT]);
        proxy(&names);
        carries(&names, "after the host started again");

        ingress_network
            .send(Vec::new())
            .expect("the ingress node stops");
        drop(worker_network);
        host.down().expect("all taken back");
        run("ip", &["netns", "del", &names.machine]);
        run("ip", &["netns", "del", &names.other]);
        run("ip", &["netns", "del", &names.world]);
        remove(&names.worker_pins);
        remove(&names.ingress_pins);
    })
    .join()
    .expect("the host's thread");
}
