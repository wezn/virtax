use std::ffi::CString;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::ffi::OsStrExt;
use std::process::Command;
use std::time::Duration;

use aya::maps::lpm_trie::{Key, LpmTrie};
use aya::maps::{Array, HashMap, MapData};
use aya::programs::SchedClassifier;
use aya::{Ebpf, EbpfLoader, Pod};
use tempfile::TempDir;
use virtax_network_maps::{
    Address, Block, Config, Egress, Fabric, FlowKey, Hardware, Host, Left, MOST_NAME_SERVERS,
    MOST_RULES, Net, Range, Rule, Scoped, Tap, Trace, flags, hardware, host, names, node, place,
    protocol, reason, scope, verdict, wrapped,
};

// The TC actions of linux/pkt_cls.h.
const DROPPED: i32 = 2;
const REDIRECTED: i32 = 7;

// BPF_PROG_TEST_RUN in the bpf command enum of linux/bpf.h.
const TEST_RUN: libc::c_long = 10;

const LOOPBACK: u32 = 1;
const ELSEWHERE_TAP: u32 = 42;
const OTHER_NETWORK_TAP: u32 = 43;
const TUNNEL: u32 = 99;
const DEVICE: u32 = 98;

const GATEWAY: Address = [10, 255, 255, 1];
const SERVICE: Address = [10, 255, 255, 53];
const LINK_LOCAL_SERVICE: Address = [169, 254, 1, 1];
const THIS_HOST: Address = [192, 168, 0, 10];
const OTHER_WORKER: Address = [192, 168, 0, 11];
const NEW_WORKER: Address = [192, 168, 0, 12];
const INGRESS: Address = [192, 168, 0, 20];
const OTHER_INGRESS: Address = [192, 168, 0, 21];
const STRANGER: Address = [192, 168, 0, 99];
const CONTROL: Address = [192, 168, 0, 30];

const SENDER: Address = [10, 0, 0, 2];
const NEIGHBOUR: Address = [10, 0, 0, 3];
const REMOTE: Address = [10, 0, 0, 4];
const MOVED: Address = [10, 0, 0, 5];
const FOREIGN: Address = [10, 0, 1, 2];
const FOREIGN_REMOTE: Address = [10, 0, 1, 3];

const OUTSIDE: Address = [203, 0, 113, 7];
const FAR_OUTSIDE: Address = [198, 51, 100, 9];
const UNSPECIFIED: Address = [0, 0, 0, 0];
const CARD_ADDRESS: Address = [192, 0, 2, 1];

const NETWORK: u64 = 1;
const OTHER_NETWORK: u64 = 2;
const PUBLISHED_PORT: u16 = 8080;

const UNTOUCHED: Trace = Trace {
    action: u32::MAX,
    ifindex: u32::MAX,
    remote: [0xff; 4],
    wrapped: u32::MAX,
    reason: u32::MAX,
    ingress: [0xff; 4],
};

#[derive(Clone, Copy)]
enum Program {
    AtTheMachine,
    AtTheConnectedMachine,
    FromTheFabric,
    FromTheNames,
    FromOtherHosts,
    FromThisHost,
}

impl Program {
    const ALL: [Self; 6] = [
        Self::AtTheMachine,
        Self::AtTheConnectedMachine,
        Self::FromTheFabric,
        Self::FromTheNames,
        Self::FromOtherHosts,
        Self::FromThisHost,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::AtTheMachine => "at_the_machine",
            Self::AtTheConnectedMachine => "at_the_connected_machine",
            Self::FromTheFabric => "from_the_fabric",
            Self::FromTheNames => "from_the_names",
            Self::FromOtherHosts => "from_other_hosts",
            Self::FromThisHost => "from_this_host",
        }
    }
}

struct Pins {
    directory: TempDir,
}

impl Pins {
    fn mount() -> Self {
        let directory = tempfile::tempdir().expect("a directory for the pins");
        let path = CString::new(directory.path().as_os_str().as_bytes()).expect("a path");
        // SAFETY: every argument is a NUL-terminated string that outlives the call.
        let mounted = unsafe {
            libc::mount(
                c"bpf".as_ptr(),
                path.as_ptr(),
                c"bpf".as_ptr(),
                0,
                std::ptr::null(),
            )
        };
        assert_eq!(
            mounted,
            0,
            "mounting a bpf filesystem for the pins: {}",
            std::io::Error::last_os_error()
        );
        Self { directory }
    }
}

impl Drop for Pins {
    fn drop(&mut self) {
        let path = CString::new(self.directory.path().as_os_str().as_bytes()).expect("a path");
        // SAFETY: the path is a NUL-terminated string that outlives the call.
        unsafe { libc::umount2(path.as_ptr(), libc::MNT_DETACH) };
    }
}

#[repr(C)]
#[derive(Default)]
struct SkBuff {
    before_ifindex: [u32; 10],
    ifindex: u32,
    tc_index: u32,
    cb: [u32; 5],
    after_cb: [u32; 31],
}

#[repr(C)]
#[derive(Default)]
struct TestRun {
    program: u32,
    retval: u32,
    size_in: u32,
    size_out: u32,
    data_in: u64,
    data_out: u64,
    repeat: u32,
    duration: u32,
    context_size_in: u32,
    context_size_out: u32,
    context_in: u64,
    context_out: u64,
    flags: u32,
    cpu: u32,
    batch_size: u32,
    pad: u32,
}

struct Run {
    action: i32,
    packet: Vec<u8>,
    trace: Trace,
}

struct Kernel {
    ebpf: Ebpf,
    _pins: Pins,
}

impl Kernel {
    /// The programs loaded with the maps filled, in a network namespace of
    /// this thread's own, where the device the machines' traffic enters the
    /// host by is [`DEVICE`] and everything outside is routed out of a card
    /// whose own address is [`CARD_ADDRESS`]: what a machine opens is looked
    /// up in the host's real routes.
    fn new() -> Self {
        // SAFETY: unshare has no memory preconditions; it moves only this thread into a network namespace of its own.
        let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
        assert_eq!(
            unshared,
            0,
            "a network namespace: {}",
            std::io::Error::last_os_error()
        );
        let [a, b, c, d] = CARD_ADDRESS;
        let script = format!(
            "set -e
            ip link set lo up
            ip link add machines0 index {DEVICE} type bridge
            ip link set machines0 up
            ip link add card0 type bridge
            ip link set card0 up
            ip address add {a}.{b}.{c}.{d}/24 dev card0
            ip neighbour replace {a}.{b}.{c}.254 lladdr 02:00:00:00:00:fe dev card0 nud permanent
            ip route add default via {a}.{b}.{c}.254 dev card0
            echo 1 > /proc/sys/net/ipv4/conf/all/forwarding"
        );
        let status = Command::new("sh")
            .args(["-c", &script])
            .status()
            .expect("sh runs");
        assert!(status.success(), "setting up the host's routes");
        let pins = Pins::mount();
        let mut ebpf = EbpfLoader::new()
            .default_map_pin_directory(pins.directory.path())
            .load(virtax_network::programs())
            .expect("the programs load");
        for program in Program::ALL {
            let classifier: &mut SchedClassifier = ebpf
                .program_mut(program.name())
                .expect("the program is in the object")
                .try_into()
                .expect("the program is a classifier");
            classifier.load().expect("the verifier accepts the program");
        }
        let mut kernel = Self { ebpf, _pins: pins };
        kernel.fill();
        kernel
    }

    fn fill(&mut self) {
        let mut name_servers = [UNSPECIFIED; MOST_NAME_SERVERS];
        name_servers[0] = SERVICE;
        let config = Config {
            gateway: GATEWAY,
            mask: [255, 192, 0, 0],
            this: THIS_HOST,
            underlay: THIS_HOST,
            tunnel: TUNNEL,
            device: DEVICE,
            mtu: 1450,
            servers: 1,
            flags: flags::TRACE,
            name_servers,
        };
        self.array(names::CONFIG)
            .set(0, &config, 0)
            .expect("config");

        let mut taps = self.hash::<u32, Tap>(names::TAPS);
        taps.insert(&LOOPBACK, &Tap { address: SENDER }, 0)
            .expect("tap");
        taps.insert(&ELSEWHERE_TAP, &Tap { address: NEIGHBOUR }, 0)
            .expect("tap");
        taps.insert(&OTHER_NETWORK_TAP, &Tap { address: FOREIGN }, 0)
            .expect("tap");

        let mut nets = self.hash::<Address, Net>(names::NETS);
        for (address, net) in [
            (SENDER, here(NETWORK, LOOPBACK)),
            (NEIGHBOUR, here(NETWORK, ELSEWHERE_TAP)),
            (REMOTE, there(NETWORK, OTHER_WORKER, false)),
            (MOVED, there(NETWORK, NEW_WORKER, true)),
            (FOREIGN, here(OTHER_NETWORK, OTHER_NETWORK_TAP)),
            (FOREIGN_REMOTE, there(OTHER_NETWORK, OTHER_WORKER, false)),
        ] {
            nets.insert(&address, &net, 0).expect("net");
        }
        let mut everything = rules(&[]);
        everything.verdict = verdict::EVERYTHING;
        for address in [SENDER, NEIGHBOUR, REMOTE, MOVED, FOREIGN, FOREIGN_REMOTE] {
            self.egress(address, everything);
        }

        let hosts = [
            (THIS_HOST, host::THIS),
            (OTHER_WORKER, host::WORKER),
            (NEW_WORKER, host::WORKER),
            (INGRESS, host::INGRESS),
            (OTHER_INGRESS, host::INGRESS),
        ];
        for map in [names::HOSTS, names::UNDERLAYS] {
            let mut known = self.hash::<Address, Host>(map);
            for (address, kind) in hosts {
                let entry = Host {
                    underlay: address,
                    kind,
                    _pad: [0; 3],
                };
                known.insert(&address, &entry, 0).expect("host");
            }
        }

        let mut nodes = self.hash::<Address, u8>(names::NODES);
        for (address, _) in hosts {
            nodes.insert(&address, &node::NODE, 0).expect("node");
        }
        nodes.insert(&CONTROL, &node::NODE, 0).expect("node");
        nodes
            .insert(&CARD_ADDRESS, &node::HERE, 0)
            .expect("the host's own address");

        let mut services = self.hash::<Address, u8>(names::SERVICES);
        services.insert(&GATEWAY, &1, 0).expect("service");
        services.insert(&SERVICE, &1, 0).expect("service");
        services
            .insert(&LINK_LOCAL_SERVICE, &1, 0)
            .expect("service");
    }

    fn hash<K: Pod, V: Pod>(&mut self, name: &str) -> HashMap<&mut MapData, K, V> {
        HashMap::try_from(self.ebpf.map_mut(name).expect("the map is in the object"))
            .expect("the map is a hash")
    }

    fn array<V: Pod>(&mut self, name: &str) -> Array<&mut MapData, V> {
        Array::try_from(self.ebpf.map_mut(name).expect("the map is in the object"))
            .expect("the map is an array")
    }

    fn egress(&mut self, address: Address, egress: Egress) {
        self.hash::<Address, Egress>(names::EGRESS)
            .insert(&address, &egress, 0)
            .expect("egress");
    }

    /// Has the programs take `device` for the one the machines' traffic
    /// enters the host by.
    fn enter_by(&mut self, device: u32) {
        let mut config = self.array::<Config>(names::CONFIG);
        let mut changed = config.get(&0, 0).expect("config");
        changed.device = device;
        config.set(0, &changed, 0).expect("config");
    }

    /// Has the programs take `gateway` and `mask` for the machines' network.
    fn served_as(&mut self, gateway: Address, mask: Address) {
        let mut config = self.array::<Config>(names::CONFIG);
        let mut changed = config.get(&0, 0).expect("config");
        changed.gateway = gateway;
        changed.mask = mask;
        config.set(0, &changed, 0).expect("config");
    }

    fn counted(&mut self, why: u32) -> u64 {
        let counts = aya::maps::PerCpuArray::<_, u64>::try_from(
            self.ebpf.map(names::DROPS).expect("the drops' counts"),
        )
        .expect("per processor");
        counts.get(&why, 0).expect("the count").iter().sum()
    }

    fn counts(&mut self) -> Vec<u64> {
        (0..reason::MOST).map(|why| self.counted(why)).collect()
    }

    fn seen(&mut self, address: Address) -> Option<u64> {
        self.hash::<Address, u64>(names::SEEN).get(&address, 0).ok()
    }

    fn sent_by_the_machine(&mut self, packet: &[u8]) -> Run {
        let context = SkBuff {
            ifindex: LOOPBACK,
            ..SkBuff::default()
        };
        self.run(Program::AtTheMachine, packet, &context)
    }

    fn sent_by_another_host(&mut self, packet: &[u8], wrapper: Address, wrapping: u32) -> Run {
        let mut context = SkBuff::default();
        context.cb[0] = u32::from_be_bytes(wrapper);
        context.cb[1] = wrapping;
        self.run(Program::FromOtherHosts, packet, &context)
    }

    /// A packet another worker sent on, naming the ingress node it came
    /// through, as a worker a machine left does.
    fn sent_on_naming(&mut self, packet: &[u8], wrapper: Address, ingress: Address) -> Run {
        let mut context = SkBuff::default();
        context.cb[0] = u32::from_be_bytes(wrapper);
        context.cb[1] = wrapped::SENT_ON;
        context.cb[2] = u32::from_be_bytes(ingress);
        self.run(Program::FromOtherHosts, packet, &context)
    }

    fn sent_by_this_host(&mut self, packet: &[u8]) -> Run {
        self.run(Program::FromThisHost, packet, &SkBuff::default())
    }

    fn run(&mut self, program: Program, packet: &[u8], context: &SkBuff) -> Run {
        self.tried(program, packet, context)
            .unwrap_or_else(|error| panic!("BPF_PROG_TEST_RUN: {error}"))
    }

    /// [`Kernel::run`], or why the kernel's test runner would not take the
    /// packet at all: an older kernel's refuses some frames a tap may still
    /// carry.
    fn tried(
        &mut self,
        program: Program,
        packet: &[u8],
        context: &SkBuff,
    ) -> Result<Run, std::io::Error> {
        self.array(names::TRACE)
            .set(0, &UNTOUCHED, 0)
            .expect("trace");
        let classifier: &SchedClassifier = self
            .ebpf
            .program(program.name())
            .expect("the program is in the object")
            .try_into()
            .expect("the program is a classifier");
        let fd = classifier
            .fd()
            .expect("the program is loaded")
            .as_fd()
            .as_raw_fd();
        let mut out = vec![0u8; 4096];
        let mut attr = TestRun {
            program: u32::try_from(fd).expect("a descriptor"),
            size_in: u32::try_from(packet.len()).expect("a packet size"),
            size_out: u32::try_from(out.len()).expect("a buffer size"),
            data_in: packet.as_ptr() as u64,
            data_out: out.as_mut_ptr() as u64,
            repeat: 1,
            context_size_in: u32::try_from(size_of::<SkBuff>()).expect("a context size"),
            context_in: (&raw const *context) as u64,
            ..TestRun::default()
        };
        // SAFETY: attr is a BPF_PROG_TEST_RUN request whose pointers address live buffers of the sizes it gives.
        let ran =
            unsafe { libc::syscall(libc::SYS_bpf, TEST_RUN, &raw mut attr, size_of::<TestRun>()) };
        if ran != 0 {
            return Err(std::io::Error::last_os_error());
        }
        out.truncate(usize::try_from(attr.size_out).expect("a packet size"));
        let trace = self.array::<Trace>(names::TRACE).get(&0, 0).expect("trace");
        Ok(Run {
            action: i32::try_from(attr.retval).expect("a TC action"),
            packet: out,
            trace,
        })
    }
}

fn here(network: u64, tap: u32) -> Net {
    Net {
        network,
        at: 1,
        place: tap,
        kind: place::HERE,
        moved: 0,
        _pad: [0; 2],
    }
}

fn there(network: u64, worker: Address, moved: bool) -> Net {
    Net {
        network,
        at: 1,
        place: u32::from_ne_bytes(worker),
        kind: place::THERE,
        moved: u8::from(moved),
        _pad: [0; 2],
    }
}

fn frame(destination: Hardware, source: Hardware, kind: u16, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(14 + payload.len());
    frame.extend_from_slice(&destination);
    frame.extend_from_slice(&source);
    frame.extend_from_slice(&kind.to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

const ETHERNET_IPV4: u16 = 0x0800;
const ETHERNET_ARP: u16 = 0x0806;
const ETHERNET_IPV6: u16 = 0x86dd;

fn ipv4(source: Address, destination: Address, protocol: u8, payload: &[u8]) -> Vec<u8> {
    ipv4_fragment(source, destination, protocol, payload, DONT_FRAGMENT)
}

const DONT_FRAGMENT: u16 = 0x4000;

/// As [`ipv4`], with the flags and fragment offset word `fragment`.
fn ipv4_fragment(
    source: Address,
    destination: Address,
    protocol: u8,
    payload: &[u8],
    fragment: u16,
) -> Vec<u8> {
    let length = u16::try_from(20 + payload.len()).expect("a packet size");
    let mut header = vec![0x45, 0];
    header.extend_from_slice(&length.to_be_bytes());
    header.extend_from_slice(&[0, 1]);
    header.extend_from_slice(&fragment.to_be_bytes());
    header.extend_from_slice(&[64, protocol, 0, 0]);
    header.extend_from_slice(&source);
    header.extend_from_slice(&destination);
    let sum = header
        .chunks(2)
        .map(|word| u32::from(u16::from_be_bytes([word[0], word[1]])))
        .sum::<u32>();
    let folded = (sum & 0xffff) + (sum >> 16);
    let checksum = !u16::try_from((folded & 0xffff) + (folded >> 16)).expect("folded");
    header[10..12].copy_from_slice(&checksum.to_be_bytes());
    header.extend_from_slice(payload);
    header
}

fn tcp(source: u16, destination: u16) -> Vec<u8> {
    let mut segment = Vec::with_capacity(20);
    segment.extend_from_slice(&source.to_be_bytes());
    segment.extend_from_slice(&destination.to_be_bytes());
    segment.extend_from_slice(&[0, 0, 0, 1, 0, 0, 0, 0, 0x50, 0x02, 0xff, 0xff, 0, 0, 0, 0]);
    segment
}

const FIN: u8 = 0x01;
const SYN: u8 = 0x02;
const ACK: u8 = 0x10;

fn tcp_flagged(source: u16, destination: u16, flags: u8) -> Vec<u8> {
    let mut segment = tcp(source, destination);
    segment[13] = flags;
    segment
}

fn udp(source: u16, destination: u16, payload: &[u8]) -> Vec<u8> {
    let length = u16::try_from(8 + payload.len()).expect("a datagram size");
    let mut datagram = Vec::with_capacity(8 + payload.len());
    datagram.extend_from_slice(&source.to_be_bytes());
    datagram.extend_from_slice(&destination.to_be_bytes());
    datagram.extend_from_slice(&length.to_be_bytes());
    datagram.extend_from_slice(&[0, 0]);
    datagram.extend_from_slice(payload);
    datagram
}

fn echo() -> Vec<u8> {
    vec![8, 0, 0xf7, 0xfe, 0, 1, 0, 0]
}

fn from_machine(source: Address, destination: Address, protocol: u8, payload: &[u8]) -> Vec<u8> {
    frame(
        hardware(GATEWAY),
        hardware(source),
        ETHERNET_IPV4,
        &ipv4(source, destination, protocol, payload),
    )
}

fn tcp_from_sender(destination: Address, port: u16) -> Vec<u8> {
    from_machine(SENDER, destination, protocol::TCP, &tcp(40000, port))
}

fn wrapped_packet(source: Address, destination: Address) -> Vec<u8> {
    frame(
        [0x02, 0, 0, 0, 0, 0x99],
        [0x02, 0, 0, 0, 0, 0x98],
        ETHERNET_IPV4,
        &ipv4(source, destination, protocol::TCP, &tcp(40000, 443)),
    )
}

fn arp_request(sender_hardware: Hardware, sender: Address, target: Address) -> Vec<u8> {
    let mut arp = vec![0, 1, 0x08, 0, 6, 4, 0, 1];
    arp.extend_from_slice(&sender_hardware);
    arp.extend_from_slice(&sender);
    arp.extend_from_slice(&[0; 6]);
    arp.extend_from_slice(&target);
    frame([0xff; 6], sender_hardware, ETHERNET_ARP, &arp)
}

fn rule(allow: bool, block: (Address, u8), protocol: u8, ports: (u16, u16)) -> Rule {
    let mask = u32::MAX
        .checked_shl(32 - u32::from(block.1))
        .unwrap_or(0)
        .to_be_bytes();
    Rule {
        block: Block {
            address: block.0,
            mask,
        },
        first: ports.0,
        last: ports.1,
        protocol,
        allow: u8::from(allow),
        _pad: [0; 2],
    }
}

fn rules(list: &[Rule]) -> Egress {
    let empty = rule(false, (UNSPECIFIED, 0), protocol::ANY, (0, 0));
    let mut rules = [empty; MOST_RULES];
    rules[..list.len()].copy_from_slice(list);
    Egress {
        verdict: verdict::RULES,
        count: u8::try_from(list.len()).expect("a rule count"),
        _pad: [0; 2],
        rules,
    }
}

fn every_port() -> (u16, u16) {
    (0, u16::MAX)
}

fn dropped(run: &Run, why: u32) {
    assert_eq!(run.action, DROPPED);
    assert_eq!(run.trace.action, DROPPED as u32);
    assert_eq!(run.trace.reason, why);
}

fn into_the_host(run: &Run) {
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(
        run.trace,
        Trace {
            action: REDIRECTED as u32,
            ifindex: DEVICE,
            ..Trace::default()
        }
    );
    assert_eq!(run.packet[..6], hardware(GATEWAY));
}

fn redirected(run: &Run, ifindex: u32) {
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(
        run.trace,
        Trace {
            action: REDIRECTED as u32,
            ifindex,
            ..Trace::default()
        }
    );
}

fn wrapped_to(run: &Run, remote: Address, wrapping: u32) {
    wrapped_naming(run, remote, wrapping, UNSPECIFIED);
}

/// As [`wrapped_to`], the wrap naming `ingress` as the ingress node the
/// packet came through.
fn wrapped_naming(run: &Run, remote: Address, wrapping: u32, ingress: Address) {
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(
        run.trace,
        Trace {
            action: REDIRECTED as u32,
            ifindex: TUNNEL,
            remote,
            wrapped: wrapping,
            reason: reason::NONE,
            ingress,
        }
    );
}

fn delivered_as_from_the_gateway(run: &Run, sent: &[u8], receiver: Address) {
    assert_eq!(run.packet.len(), sent.len());
    assert_eq!(run.packet[0..6], hardware(receiver));
    assert_eq!(run.packet[6..12], hardware(GATEWAY));
    assert_eq!(run.packet[12..], sent[12..]);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_arp_request_is_answered_with_the_gateway() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_by_the_machine(&arp_request(hardware(SENDER), SENDER, NEIGHBOUR));
    redirected(&run, LOOPBACK);
    let mut answer = vec![0, 1, 0x08, 0, 6, 4, 0, 2];
    answer.extend_from_slice(&hardware(GATEWAY));
    answer.extend_from_slice(&NEIGHBOUR);
    answer.extend_from_slice(&hardware(SENDER));
    answer.extend_from_slice(&SENDER);
    assert_eq!(
        run.packet,
        frame(hardware(SENDER), hardware(GATEWAY), ETHERNET_ARP, &answer)
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_arp_probe_is_not_answered() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_by_the_machine(&arp_request(hardware(SENDER), UNSPECIFIED, SENDER));
    dropped(&run, reason::ARP);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_arp_request_for_the_machines_own_address_is_not_answered() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_by_the_machine(&arp_request(hardware(SENDER), SENDER, SENDER));
    dropped(&run, reason::ARP);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_arp_request_in_another_machines_name_is_dropped() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_by_the_machine(&arp_request(hardware(NEIGHBOUR), NEIGHBOUR, GATEWAY));
    dropped(&run, reason::SPOOFED);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn ipv6_is_dropped() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_by_the_machine(&frame(
        hardware(GATEWAY),
        hardware(SENDER),
        ETHERNET_IPV6,
        &[0x60; 40],
    ));
    dropped(&run, reason::NOT_IPV4);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_wrong_source_address_is_dropped() {
    let mut kernel = Kernel::new();
    let packet = frame(
        hardware(GATEWAY),
        hardware(SENDER),
        ETHERNET_IPV4,
        &ipv4(NEIGHBOUR, OUTSIDE, protocol::TCP, &tcp(40000, 443)),
    );
    dropped(&kernel.sent_by_the_machine(&packet), reason::SPOOFED);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_wrong_source_hardware_address_is_dropped() {
    let mut kernel = Kernel::new();
    let packet = frame(
        hardware(GATEWAY),
        hardware(NEIGHBOUR),
        ETHERNET_IPV4,
        &ipv4(SENDER, OUTSIDE, protocol::TCP, &tcp(40000, 443)),
    );
    dropped(&kernel.sent_by_the_machine(&packet), reason::SPOOFED);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn the_question_for_settings_reaches_dhcp() {
    let mut kernel = Kernel::new();
    let packet = frame(
        [0xff; 6],
        hardware(SENDER),
        ETHERNET_IPV4,
        &ipv4(
            UNSPECIFIED,
            [255; 4],
            protocol::UDP,
            &udp(68, 67, &[1; 240]),
        ),
    );
    let run = kernel.sent_by_the_machine(&packet);
    assert_eq!(run.trace.reason, reason::DHCP);
    assert_eq!(run.trace.action, run.action as u32);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn to_a_machine_here_is_delivered_to_its_tap() {
    let mut kernel = Kernel::new();
    let packet = tcp_from_sender(NEIGHBOUR, 22);
    let run = kernel.sent_by_the_machine(&packet);
    redirected(&run, ELSEWHERE_TAP);
    delivered_as_from_the_gateway(&run, &packet, NEIGHBOUR);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn sending_and_being_sent_to_update_seen() {
    let mut kernel = Kernel::new();
    assert_eq!(kernel.seen(SENDER), None);
    assert_eq!(kernel.seen(NEIGHBOUR), None);
    kernel.sent_by_the_machine(&tcp_from_sender(NEIGHBOUR, 22));
    let sent = kernel.seen(SENDER).expect("the sender was seen");
    let received = kernel.seen(NEIGHBOUR).expect("the receiver was seen");
    assert!(sent > 0 && received >= sent);
    kernel.sent_by_this_host(&wrapped_packet(SERVICE, NEIGHBOUR));
    assert!(kernel.seen(NEIGHBOUR).expect("seen again") >= received);
    assert_eq!(kernel.seen(REMOTE), None);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn to_a_net_on_another_network_is_dropped() {
    let mut kernel = Kernel::new();
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(FOREIGN, 22)),
        reason::OTHER_NETWORK,
    );
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(FOREIGN_REMOTE, 22)),
        reason::OTHER_NETWORK,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn to_a_machine_on_another_worker_is_wrapped_to_that_worker() {
    let mut kernel = Kernel::new();
    let packet = tcp_from_sender(REMOTE, 22);
    let run = kernel.sent_by_the_machine(&packet);
    wrapped_to(&run, OTHER_WORKER, wrapped::NORMAL);
    assert_eq!(run.packet, packet);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn to_a_host_service_is_passed_to_the_host() {
    let mut kernel = Kernel::new();
    let packet = from_machine(SENDER, SERVICE, protocol::UDP, &udp(5353, 53, &[0; 12]));
    let run = kernel.sent_by_the_machine(&packet);
    into_the_host(&run);
    assert_eq!(run.packet, packet);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machine_of_the_clusters_own_reaches_a_link_local_address_only_when_a_host_service_has_it() {
    let mut kernel = Kernel::new();
    let packet = tcp_from_sender([169, 254, 169, 254], 80);
    dropped(&kernel.sent_by_the_machine(&packet), reason::NODE);
    let packet = tcp_from_sender(LINK_LOCAL_SERVICE, 80);
    let run = kernel.sent_by_the_machine(&packet);
    into_the_host(&run);
    assert_eq!(run.packet, packet);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machine_opens_nothing_to_a_node_at_its_own_address() {
    let mut kernel = Kernel::new();
    for (node, port) in [
        (GATEWAY, 22),
        (THIS_HOST, 22),
        (OTHER_WORKER, 22),
        (OTHER_WORKER, 7403),
        (INGRESS, 7400),
        (CONTROL, 7400),
    ] {
        dropped(
            &kernel.sent_by_the_machine(&tcp_from_sender(node, port)),
            reason::NODE,
        );
    }
    for node in [GATEWAY, THIS_HOST, OTHER_WORKER, INGRESS, CONTROL] {
        dropped(
            &kernel.sent_by_the_machine(&from_machine(SENDER, node, protocol::ICMP, &echo())),
            reason::NODE,
        );
    }
    for node in [GATEWAY, THIS_HOST, CONTROL] {
        dropped(
            &kernel.sent_by_the_machine(&from_machine(
                SENDER,
                node,
                protocol::UDP,
                &udp(40000, 6082, &[0; 8]),
            )),
            reason::NODE,
        );
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machine_opens_nothing_to_a_node_whatever_its_nets_rules_let_out() {
    let mut kernel = Kernel::new();
    kernel.egress(
        SENDER,
        rules(&[rule(true, (UNSPECIFIED, 0), protocol::ANY, every_port())]),
    );
    for node in [THIS_HOST, OTHER_WORKER, INGRESS, CONTROL] {
        dropped(
            &kernel.sent_by_the_machine(&tcp_from_sender(node, 22)),
            reason::NODE,
        );
    }
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_machine_opens_nothing_to_the_card_of_the_host_it_is_on() {
    let mut kernel = Kernel::new();
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(CARD_ADDRESS, 22)),
        reason::NODE,
    );
    dropped(
        &kernel.sent_by_the_machine(&from_machine(
            SENDER,
            CARD_ADDRESS,
            protocol::UDP,
            &udp(40000, 53, &[0; 8]),
        )),
        reason::NODE,
    );
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 22)));
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn what_a_machine_opens_is_dropped_when_the_hosts_routes_cannot_be_looked_up() {
    let mut kernel = Kernel::new();
    kernel.enter_by(4242);
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(CARD_ADDRESS, 443)),
        reason::NODE,
    );
    for destination in [OUTSIDE, FAR_OUTSIDE] {
        dropped(
            &kernel.sent_by_the_machine(&tcp_from_sender(destination, 443)),
            reason::UNLOOKED,
        );
        dropped(
            &kernel.sent_by_the_machine(&from_machine(
                SENDER,
                destination,
                protocol::ICMP,
                &echo(),
            )),
            reason::UNLOOKED,
        );
    }
    for destination in [OUTSIDE, FAR_OUTSIDE] {
        redirected(
            &kernel.sent_by_the_machine(&from_machine(
                SENDER,
                destination,
                protocol::UDP,
                &udp(40000, 53, &[0; 8]),
            )),
            4242,
        );
    }
    dropped(
        &kernel.sent_by_the_machine(&from_machine(
            SENDER,
            CARD_ADDRESS,
            protocol::UDP,
            &udp(40000, 53, &[0; 8]),
        )),
        reason::NODE,
    );
    redirected(
        &kernel.sent_by_the_machine(&from_machine(
            SENDER,
            OUTSIDE,
            protocol::TCP,
            &tcp_flagged(443, 40000, ACK),
        )),
        4242,
    );
    kernel.enter_by(DEVICE);
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)));
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn the_gateway_answers_names_and_nothing_else() {
    let mut kernel = Kernel::new();
    let asked = from_machine(SENDER, GATEWAY, protocol::UDP, &udp(5353, 53, &[0; 12]));
    let run = kernel.sent_by_the_machine(&asked);
    into_the_host(&run);
    assert_eq!(run.packet[6..], asked[6..]);
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(GATEWAY, 53)));
    into_the_host(&kernel.sent_by_the_machine(&from_machine(
        SENDER,
        GATEWAY,
        protocol::TCP,
        &tcp_flagged(40000, 53, ACK),
    )));
    let mut refused = Vec::new();
    for port in [5353, 123, 443, 67, 54, 52] {
        refused.push((
            format!("udp {port}"),
            from_machine(SENDER, GATEWAY, protocol::UDP, &udp(40000, port, &[0; 12])),
        ));
    }
    for port in [22, 80, 443, 5353] {
        for flags in [SYN, ACK, SYN | ACK, ACK | FIN] {
            refused.push((
                format!("tcp {port} flags {flags:#04x}"),
                from_machine(
                    SENDER,
                    GATEWAY,
                    protocol::TCP,
                    &tcp_flagged(40000, port, flags),
                ),
            ));
        }
    }
    refused.push((
        String::from("icmp echo"),
        from_machine(SENDER, GATEWAY, protocol::ICMP, &echo()),
    ));
    for transport in [protocol::UDP, protocol::TCP] {
        refused.push((
            format!("a fragment after the first, of protocol {transport}, to 53"),
            frame(
                hardware(GATEWAY),
                hardware(SENDER),
                ETHERNET_IPV4,
                &ipv4_fragment(
                    SENDER,
                    GATEWAY,
                    transport,
                    &udp(40000, 53, &[0; 12]),
                    0x0003,
                ),
            ),
        ));
    }
    for (what, packet) in refused {
        let run = kernel.sent_by_the_machine(&packet);
        assert_eq!(
            (run.action, run.trace.reason),
            (DROPPED, reason::NODE),
            "{what} at the gateway"
        );
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_host_service_is_reached_on_any_port() {
    let mut kernel = Kernel::new();
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(SERVICE, 22)));
    into_the_host(&kernel.sent_by_the_machine(&from_machine(
        SENDER,
        SERVICE,
        protocol::ICMP,
        &echo(),
    )));
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn answers_to_what_a_node_opened_to_the_machine_pass() {
    let mut kernel = Kernel::new();
    let _ = kernel.sent_by_this_host(&from_this_host(THIS_HOST, SENDER, protocol::TCP, SYN));
    for flags in [SYN | ACK, ACK, ACK | FIN] {
        let answer = |node| {
            from_machine(
                SENDER,
                node,
                protocol::TCP,
                &tcp_flagged(8080, 40000, flags),
            )
        };
        into_the_host(&kernel.sent_by_the_machine(&answer(THIS_HOST)));
        wrapped_to(
            &kernel.sent_by_the_machine(&answer(INGRESS)),
            INGRESS,
            wrapped::NORMAL,
        );
        wrapped_to(
            &kernel.sent_by_the_machine(&answer(OTHER_WORKER)),
            OTHER_WORKER,
            wrapped::NORMAL,
        );
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn the_clusters_public_addresses_are_reached_as_from_outside() {
    let mut kernel = Kernel::new();
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)));
    into_the_host(&kernel.sent_by_the_machine(&from_machine(
        SENDER,
        OUTSIDE,
        protocol::ICMP,
        &echo(),
    )));
}

fn call(caller: Address, port: u16, protocol: u8) -> Vec<u8> {
    let transport = match protocol {
        protocol::UDP => udp(port, PUBLISHED_PORT, &[0; 8]),
        _ => tcp(port, PUBLISHED_PORT),
    };
    frame(
        [0x02, 0, 0, 0, 0, 0x99],
        [0x02, 0, 0, 0, 0, 0x98],
        ETHERNET_IPV4,
        &ipv4(caller, SENDER, protocol, &transport),
    )
}

fn answer(caller: Address, port: u16, protocol: u8) -> Vec<u8> {
    let transport = match protocol {
        protocol::UDP => udp(PUBLISHED_PORT, port, &[0; 8]),
        _ => tcp_flagged(PUBLISHED_PORT, port, SYN | ACK),
    };
    from_machine(SENDER, caller, protocol, &transport)
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_answer_goes_back_to_the_ingress_node_the_call_came_through_whoever_called() {
    let mut kernel = Kernel::new();
    for caller in [OUTSIDE, OTHER_WORKER, INGRESS] {
        let run = kernel.sent_by_another_host(
            &call(caller, 51000, protocol::TCP),
            INGRESS,
            wrapped::PUBLIC,
        );
        redirected(&run, LOOPBACK);
        wrapped_to(
            &kernel.sent_by_the_machine(&answer(caller, 51000, protocol::TCP)),
            INGRESS,
            wrapped::PUBLIC,
        );
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn only_the_flow_that_came_through_a_public_port_goes_back_that_way() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_by_another_host(
        &call(OUTSIDE, 51000, protocol::TCP),
        INGRESS,
        wrapped::PUBLIC,
    );
    redirected(&run, LOOPBACK);
    into_the_host(&kernel.sent_by_the_machine(&answer(OUTSIDE, 51001, protocol::TCP)));
    into_the_host(&kernel.sent_by_the_machine(&answer(OUTSIDE, 51000, protocol::UDP)));
    into_the_host(&kernel.sent_by_the_machine(&answer(FAR_OUTSIDE, 51000, protocol::TCP)));

    let run = kernel.sent_by_another_host(
        &call(INGRESS, 40000, protocol::TCP),
        INGRESS,
        wrapped::NORMAL,
    );
    redirected(&run, LOOPBACK);
    wrapped_to(
        &kernel.sent_by_the_machine(&answer(INGRESS, 40000, protocol::TCP)),
        INGRESS,
        wrapped::NORMAL,
    );
    wrapped_to(
        &kernel.sent_by_the_machine(&answer(OTHER_WORKER, 40000, protocol::TCP)),
        OTHER_WORKER,
        wrapped::NORMAL,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_flow_goes_back_through_the_ingress_node_it_last_came_through() {
    let mut kernel = Kernel::new();
    for through in [INGRESS, OTHER_INGRESS] {
        let run = kernel.sent_by_another_host(
            &call(OUTSIDE, 51000, protocol::TCP),
            through,
            wrapped::PUBLIC,
        );
        redirected(&run, LOOPBACK);
        wrapped_to(
            &kernel.sent_by_the_machine(&answer(OUTSIDE, 51000, protocol::TCP)),
            through,
            wrapped::PUBLIC,
        );
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_public_call_for_a_moved_machine_is_sent_on_and_marked_as_sent_on() {
    let mut kernel = Kernel::new();
    let packet = frame(
        [0x02, 0, 0, 0, 0, 0x99],
        [0x02, 0, 0, 0, 0, 0x98],
        ETHERNET_IPV4,
        &ipv4(OUTSIDE, MOVED, protocol::TCP, &tcp(51000, PUBLISHED_PORT)),
    );
    let run = kernel.sent_by_another_host(&packet, INGRESS, wrapped::PUBLIC);
    wrapped_naming(&run, NEW_WORKER, wrapped::SENT_ON, INGRESS);
}

/// A public call that a worker a machine left sent on, naming the ingress
/// node it came through, is answered back through that ingress node, as if
/// it had come from there: the flow is entered for it, so the answer of a
/// connection opened while the machine moved goes back the way it came.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_public_call_sent_on_naming_its_ingress_is_answered_through_that_ingress() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_on_naming(&call(OUTSIDE, 51000, protocol::TCP), OTHER_WORKER, INGRESS);
    redirected(&run, LOOPBACK);
    wrapped_to(
        &kernel.sent_by_the_machine(&answer(OUTSIDE, 51000, protocol::TCP)),
        INGRESS,
        wrapped::PUBLIC,
    );
}

/// A call sent on by a worker of an older build names no ingress node: it
/// is delivered, and its answer leaves as it did before, through this
/// worker's own card.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_call_sent_on_naming_no_ingress_is_delivered_and_answered_as_before() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_by_another_host(
        &call(OUTSIDE, 51000, protocol::TCP),
        OTHER_WORKER,
        wrapped::SENT_ON,
    );
    redirected(&run, LOOPBACK);
    into_the_host(&kernel.sent_by_the_machine(&answer(OUTSIDE, 51000, protocol::TCP)));
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn to_the_outside_without_rules_is_allowed() {
    let mut kernel = Kernel::new();
    let packet = tcp_from_sender(OUTSIDE, 443);
    let run = kernel.sent_by_the_machine(&packet);
    into_the_host(&run);
    assert_eq!(run.packet, packet);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_net_whose_verdict_is_not_there_yet_lets_nothing_out() {
    let mut kernel = Kernel::new();
    for address in [SENDER, MOVED] {
        kernel
            .hash::<Address, Egress>(names::EGRESS)
            .remove(&address)
            .expect("the verdict is taken out");
    }
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)),
        reason::EGRESS,
    );
    dropped(
        &kernel.sent_by_another_host(&left_from(MOVED, OUTSIDE), NEW_WORKER, wrapped::LEFT),
        reason::EGRESS,
    );
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(SERVICE, 53)));
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn to_the_outside_with_everything_allowed_is_allowed() {
    let mut kernel = Kernel::new();
    let mut everything = rules(&[]);
    everything.verdict = verdict::EVERYTHING;
    kernel.egress(SENDER, everything);
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)));
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn to_the_outside_with_nothing_allowed_is_denied() {
    let mut kernel = Kernel::new();
    let mut nothing = rules(&[rule(true, (UNSPECIFIED, 0), protocol::ANY, every_port())]);
    nothing.verdict = verdict::NOTHING;
    kernel.egress(SENDER, nothing);
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)),
        reason::EGRESS,
    );
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(SERVICE, 53)));
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn to_the_outside_by_an_allow_rule_is_allowed() {
    let mut kernel = Kernel::new();
    kernel.egress(
        SENDER,
        rules(&[
            rule(true, (OUTSIDE, 24), protocol::TCP, (443, 443)),
            rule(false, (UNSPECIFIED, 0), protocol::ANY, every_port()),
        ]),
    );
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)));
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn to_the_outside_by_a_deny_rule_is_denied() {
    let mut kernel = Kernel::new();
    kernel.egress(
        SENDER,
        rules(&[rule(false, (OUTSIDE, 32), protocol::ANY, every_port())]),
    );
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)),
        reason::EGRESS,
    );
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(FAR_OUTSIDE, 443)));
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn egress_rules_match_by_protocol_and_port() {
    let mut kernel = Kernel::new();
    kernel.egress(
        SENDER,
        rules(&[
            rule(false, (UNSPECIFIED, 0), protocol::TCP, (20, 22)),
            rule(false, (UNSPECIFIED, 0), protocol::ANY, (53, 53)),
            rule(false, (FAR_OUTSIDE, 32), protocol::ICMP, every_port()),
        ]),
    );
    for denied in [20, 21, 22] {
        dropped(
            &kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, denied)),
            reason::EGRESS,
        );
    }
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 23)));
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 19)));
    let udp_22 = from_machine(SENDER, OUTSIDE, protocol::UDP, &udp(40000, 22, &[0; 8]));
    into_the_host(&kernel.sent_by_the_machine(&udp_22));
    let udp_53 = from_machine(SENDER, OUTSIDE, protocol::UDP, &udp(40000, 53, &[0; 8]));
    dropped(&kernel.sent_by_the_machine(&udp_53), reason::EGRESS);
    let echo_outside = from_machine(SENDER, OUTSIDE, protocol::ICMP, &echo());
    into_the_host(&kernel.sent_by_the_machine(&echo_outside));
    let echo_far = from_machine(SENDER, FAR_OUTSIDE, protocol::ICMP, &echo());
    dropped(&kernel.sent_by_the_machine(&echo_far), reason::EGRESS);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn the_first_matching_egress_rule_wins() {
    let mut kernel = Kernel::new();
    let allow_web = rule(true, (OUTSIDE, 24), protocol::TCP, (443, 443));
    let deny_all = rule(false, (UNSPECIFIED, 0), protocol::ANY, every_port());
    kernel.egress(SENDER, rules(&[allow_web, deny_all]));
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)));
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(FAR_OUTSIDE, 443)),
        reason::EGRESS,
    );
    kernel.egress(SENDER, rules(&[deny_all, allow_web]));
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)),
        reason::EGRESS,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn every_one_of_the_most_rules_is_tried() {
    let mut kernel = Kernel::new();
    let mut list = [rule(false, (FAR_OUTSIDE, 32), protocol::UDP, (1, 1)); MOST_RULES];
    list[MOST_RULES - 1] = rule(false, (OUTSIDE, 32), protocol::TCP, (443, 443));
    kernel.egress(SENDER, rules(&list));
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)),
        reason::EGRESS,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_another_host_a_net_on_the_same_network_is_delivered() {
    let mut kernel = Kernel::new();
    let packet = wrapped_packet(REMOTE, SENDER);
    let run = kernel.sent_by_another_host(&packet, OTHER_WORKER, wrapped::NORMAL);
    redirected(&run, LOOPBACK);
    delivered_as_from_the_gateway(&run, &packet, SENDER);
    assert!(kernel.seen(SENDER).is_some());
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_another_host_a_net_on_another_network_is_refused() {
    let mut kernel = Kernel::new();
    let packet = wrapped_packet(FOREIGN_REMOTE, SENDER);
    dropped(
        &kernel.sent_by_another_host(&packet, OTHER_WORKER, wrapped::NORMAL),
        reason::OTHER_NETWORK,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_a_known_host_a_packet_from_outside_the_nets_is_delivered() {
    let mut kernel = Kernel::new();
    let packet = wrapped_packet(OUTSIDE, SENDER);
    let run = kernel.sent_by_another_host(&packet, INGRESS, wrapped::NORMAL);
    redirected(&run, LOOPBACK);
    delivered_as_from_the_gateway(&run, &packet, SENDER);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_an_unknown_underlay_a_packet_from_outside_the_nets_is_dropped() {
    let mut kernel = Kernel::new();
    let packet = wrapped_packet(OUTSIDE, SENDER);
    dropped(
        &kernel.sent_by_another_host(&packet, STRANGER, wrapped::NORMAL),
        reason::UNKNOWN_SOURCE,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_an_unknown_underlay_even_a_net_on_the_same_network_is_dropped() {
    let mut kernel = Kernel::new();
    let packet = wrapped_packet(REMOTE, SENDER);
    dropped(
        &kernel.sent_by_another_host(&packet, STRANGER, wrapped::NORMAL),
        reason::UNKNOWN_SOURCE,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_packet_for_a_moved_machine_is_sent_on_once() {
    let mut kernel = Kernel::new();
    let packet = wrapped_packet(REMOTE, MOVED);
    let run = kernel.sent_by_another_host(&packet, OTHER_WORKER, wrapped::NORMAL);
    wrapped_to(&run, NEW_WORKER, wrapped::SENT_ON);
    assert_eq!(run.packet, packet);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_packet_sent_on_is_not_sent_on_again() {
    let mut kernel = Kernel::new();
    let packet = wrapped_packet(REMOTE, MOVED);
    dropped(
        &kernel.sent_by_another_host(&packet, OTHER_WORKER, wrapped::SENT_ON),
        reason::SENT_ON_TWICE,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_another_host_to_this_host_is_passed_to_the_host() {
    let mut kernel = Kernel::new();
    for destination in [THIS_HOST, SERVICE] {
        let packet = wrapped_packet(INGRESS, destination);
        let run = kernel.sent_by_another_host(&packet, INGRESS, wrapped::NORMAL);
        into_the_host(&run);
        assert_eq!(run.packet[6..], packet[6..]);
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_another_host_a_machine_opens_nothing_to_this_host() {
    let mut kernel = Kernel::new();
    let _ = kernel.sent_by_this_host(&frame(
        hardware(REMOTE),
        hardware(GATEWAY),
        ETHERNET_IPV4,
        &ipv4(THIS_HOST, REMOTE, protocol::TCP, &tcp(40000, 443)),
    ));
    for destination in [THIS_HOST, SERVICE] {
        let opening = wrapped_packet(REMOTE, destination);
        dropped(
            &kernel.sent_by_another_host(&opening, OTHER_WORKER, wrapped::NORMAL),
            reason::NODE,
        );
    }
    let echo = frame(
        [0x02, 0, 0, 0, 0, 0x99],
        [0x02, 0, 0, 0, 0, 0x98],
        ETHERNET_IPV4,
        &ipv4(REMOTE, THIS_HOST, protocol::ICMP, &echo()),
    );
    dropped(
        &kernel.sent_by_another_host(&echo, OTHER_WORKER, wrapped::NORMAL),
        reason::NODE,
    );
    let answer = frame(
        [0x02, 0, 0, 0, 0, 0x99],
        [0x02, 0, 0, 0, 0, 0x98],
        ETHERNET_IPV4,
        &ipv4(
            REMOTE,
            THIS_HOST,
            protocol::TCP,
            &tcp_flagged(443, 40000, SYN | ACK),
        ),
    );
    into_the_host(&kernel.sent_by_another_host(&answer, OTHER_WORKER, wrapped::NORMAL));
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_another_host_to_an_unknown_address_is_dropped() {
    let mut kernel = Kernel::new();
    let packet = wrapped_packet(INGRESS, FAR_OUTSIDE);
    dropped(
        &kernel.sent_by_another_host(&packet, INGRESS, wrapped::NORMAL),
        reason::NO_ROUTE,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_this_host_to_a_machine_here_is_delivered_to_its_tap() {
    let mut kernel = Kernel::new();
    let packet = wrapped_packet(SERVICE, NEIGHBOUR);
    let run = kernel.sent_by_this_host(&packet);
    redirected(&run, ELSEWHERE_TAP);
    delivered_as_from_the_gateway(&run, &packet, NEIGHBOUR);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_this_host_to_a_machine_elsewhere_is_wrapped_to_its_worker() {
    let mut kernel = Kernel::new();
    let packet = wrapped_packet(OUTSIDE, REMOTE);
    let run = kernel.sent_by_this_host(&packet);
    wrapped_to(&run, OTHER_WORKER, wrapped::NORMAL);
    assert_eq!(run.packet, packet);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_this_host_to_anything_but_a_machine_is_dropped() {
    let mut kernel = Kernel::new();
    dropped(
        &kernel.sent_by_this_host(&wrapped_packet(THIS_HOST, OUTSIDE)),
        reason::NO_ROUTE,
    );
}

fn outside_flow(machine: Address, port: u16) -> FlowKey {
    FlowKey {
        machine,
        caller: OUTSIDE,
        machine_port: 40000u16.to_be_bytes(),
        caller_port: port.to_be_bytes(),
        protocol: protocol::TCP,
        _pad: [0; 3],
    }
}

fn tcp_with(flags: u8, port: u16) -> Vec<u8> {
    let mut segment = tcp(40000, port);
    segment[13] = flags;
    from_machine(SENDER, OUTSIDE, protocol::TCP, &segment)
}

impl Kernel {
    fn leave_behind(&mut self, port: u16, worker: Address, until: u64) {
        let left = Left {
            worker,
            _pad: [0; 4],
            until,
        };
        self.hash::<FlowKey, Left>(names::LEFT)
            .insert(&outside_flow(SENDER, port), &left, 0)
            .expect("left behind");
    }

    fn left(&mut self, port: u16) -> Option<Left> {
        self.hash::<FlowKey, Left>(names::LEFT)
            .get(&outside_flow(SENDER, port), 0)
            .ok()
    }

    fn opened(&mut self, port: u16) -> Option<u64> {
        self.hash::<FlowKey, u64>(names::OPENED)
            .get(&outside_flow(SENDER, port), 0)
            .ok()
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_a_machine_opens_to_the_outside_is_known_by_its_flow() {
    let mut kernel = Kernel::new();
    assert!(kernel.opened(443).is_none());
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)));
    assert!(kernel.opened(443).is_some());
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(SERVICE, 53)));
    let to_the_service = FlowKey {
        caller: SERVICE,
        ..outside_flow(SENDER, 53)
    };
    assert!(
        kernel
            .hash::<FlowKey, u64>(names::OPENED)
            .get(&to_the_service, 0)
            .is_err()
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_connection_left_behind_leaves_through_the_worker_it_was_opened_on() {
    let mut kernel = Kernel::new();
    kernel.leave_behind(443, OTHER_WORKER, u64::MAX);
    let packet = tcp_from_sender(OUTSIDE, 443);
    let run = kernel.sent_by_the_machine(&packet);
    wrapped_to(&run, OTHER_WORKER, wrapped::LEFT);
    assert_eq!(run.packet, packet);
    assert!(kernel.opened(443).is_none());
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 444)));
    assert!(kernel.opened(444).is_some());
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_connection_left_behind_still_keeps_the_nets_rules() {
    let mut kernel = Kernel::new();
    kernel.leave_behind(443, OTHER_WORKER, u64::MAX);
    kernel.egress(
        SENDER,
        rules(&[rule(false, (OUTSIDE, 32), protocol::TCP, every_port())]),
    );
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)),
        reason::EGRESS,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_connection_left_behind_leaves_here_once_its_time_is_up() {
    let mut kernel = Kernel::new();
    kernel.leave_behind(443, OTHER_WORKER, 1);
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)));
    assert!(kernel.left(443).is_none());
    assert!(kernel.opened(443).is_some());
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_connection_left_behind_ends_with_a_reset_and_winds_down_after_a_fin() {
    const FIN_ACK: u8 = 0x11;
    const RST: u8 = 0x04;
    let mut kernel = Kernel::new();
    kernel.leave_behind(443, OTHER_WORKER, u64::MAX);
    wrapped_to(
        &kernel.sent_by_the_machine(&tcp_with(FIN_ACK, 443)),
        OTHER_WORKER,
        wrapped::LEFT,
    );
    let left = kernel.left(443).expect("still left behind while it closes");
    assert!(left.until < u64::MAX);
    wrapped_to(
        &kernel.sent_by_the_machine(&tcp_with(RST, 443)),
        OTHER_WORKER,
        wrapped::LEFT,
    );
    assert!(kernel.left(443).is_none());
}

fn left_from(source: Address, destination: Address) -> Vec<u8> {
    frame(
        [0x02, 0, 0, 0, 0, 0x99],
        [0x02, 0, 0, 0, 0, 0x98],
        ETHERNET_IPV4,
        &ipv4(source, destination, protocol::TCP, &tcp(40000, 443)),
    )
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn the_worker_a_machine_left_takes_its_left_behind_connections_to_the_outside() {
    let mut kernel = Kernel::new();
    let packet = left_from(MOVED, OUTSIDE);
    let run = kernel.sent_by_another_host(&packet, NEW_WORKER, wrapped::LEFT);
    into_the_host(&run);
    assert_eq!(run.packet[6..], packet[6..]);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_left_behind_packet_is_refused_unless_its_machine_moved_to_the_sender_and_it_leaves() {
    let mut kernel = Kernel::new();
    for (packet, wrapper) in [
        (left_from(MOVED, OUTSIDE), OTHER_WORKER),
        (left_from(REMOTE, OUTSIDE), NEW_WORKER),
        (left_from(SENDER, OUTSIDE), NEW_WORKER),
        (left_from(MOVED, SENDER), NEW_WORKER),
        (left_from(MOVED, THIS_HOST), NEW_WORKER),
        (left_from(MOVED, INGRESS), NEW_WORKER),
    ] {
        dropped(
            &kernel.sent_by_another_host(&packet, wrapper, wrapped::LEFT),
            reason::NOT_LEFT_HERE,
        );
    }
    kernel.egress(
        MOVED,
        rules(&[rule(false, (OUTSIDE, 32), protocol::TCP, every_port())]),
    );
    dropped(
        &kernel.sent_by_another_host(&left_from(MOVED, OUTSIDE), NEW_WORKER, wrapped::LEFT),
        reason::EGRESS,
    );
}

/// A public call of `length` bytes of IP for the moved machine.
fn moved_call_of(length: usize) -> Vec<u8> {
    let mut segment = tcp(51000, PUBLISHED_PORT);
    segment.resize(length - 20, 0);
    frame(
        [0x02, 0, 0, 0, 0, 0x99],
        [0x02, 0, 0, 0, 0, 0x98],
        ETHERNET_IPV4,
        &ipv4(OUTSIDE, MOVED, protocol::TCP, &segment),
    )
}

/// A public packet that would not fit the underlay with the ingress named
/// goes on without it; one that fits names it. A flow is entered by its
/// first, small packet.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_full_size_public_packet_for_a_moved_machine_is_sent_on_naming_no_ingress() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_by_another_host(&moved_call_of(1450), INGRESS, wrapped::PUBLIC);
    wrapped_to(&run, NEW_WORKER, wrapped::SENT_ON);
    let run = kernel.sent_by_another_host(&moved_call_of(1442), INGRESS, wrapped::PUBLIC);
    wrapped_naming(&run, NEW_WORKER, wrapped::SENT_ON, INGRESS);
}

/// A packet sent on that names an address no ingress node has, or that comes
/// from a host that is no worker, enters no flow: its answer leaves as it
/// would without the name.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_named_ingress_counts_only_from_a_worker_and_only_for_an_ingress_node() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_on_naming(&call(OUTSIDE, 51000, protocol::TCP), OTHER_WORKER, OUTSIDE);
    redirected(&run, LOOPBACK);
    into_the_host(&kernel.sent_by_the_machine(&answer(OUTSIDE, 51000, protocol::TCP)));
    let run = kernel.sent_on_naming(&call(OUTSIDE, 51001, protocol::TCP), INGRESS, INGRESS);
    redirected(&run, LOOPBACK);
    into_the_host(&kernel.sent_by_the_machine(&answer(OUTSIDE, 51001, protocol::TCP)));
}

/// A public packet wrapped by a host that is no ingress node enters no flow.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_public_packet_counts_only_from_an_ingress_node() {
    let mut kernel = Kernel::new();
    let run = kernel.sent_by_another_host(
        &call(OUTSIDE, 51000, protocol::TCP),
        OTHER_WORKER,
        wrapped::PUBLIC,
    );
    redirected(&run, LOOPBACK);
    into_the_host(&kernel.sent_by_the_machine(&answer(OUTSIDE, 51000, protocol::TCP)));
}

fn ip(arguments: &[&str]) {
    let status = Command::new("ip")
        .args(arguments)
        .status()
        .expect("ip runs");
    assert!(status.success(), "ip {arguments:?}");
}

const MANY: [Address; 4] = [
    [255, 255, 255, 255],
    [10, 255, 255, 255],
    [224, 0, 0, 251],
    [239, 1, 2, 3],
];

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn what_a_machine_sends_to_every_address_or_to_a_group_reaches_nobody() {
    let mut kernel = Kernel::new();
    for destination in MANY {
        for (what, packet) in [
            (
                "udp",
                from_machine(
                    SENDER,
                    destination,
                    protocol::UDP,
                    &udp(40000, 9997, &[0; 8]),
                ),
            ),
            (
                "udp mdns",
                from_machine(
                    SENDER,
                    destination,
                    protocol::UDP,
                    &udp(5353, 5353, &[0; 8]),
                ),
            ),
            ("tcp syn", tcp_from_sender(destination, 22)),
            (
                "tcp ack",
                from_machine(
                    SENDER,
                    destination,
                    protocol::TCP,
                    &tcp_flagged(22, 40000, ACK),
                ),
            ),
            (
                "icmp",
                from_machine(SENDER, destination, protocol::ICMP, &echo()),
            ),
        ] {
            let run = kernel.sent_by_the_machine(&packet);
            assert_eq!(
                (run.action, run.trace.reason),
                (DROPPED, reason::NODE),
                "{what} to {destination:?}"
            );
        }
        let wrapped = frame(
            [0x02, 0, 0, 0, 0, 0x99],
            [0x02, 0, 0, 0, 0, 0x98],
            ETHERNET_IPV4,
            &ipv4(
                REMOTE,
                destination,
                protocol::UDP,
                &udp(40000, 9997, &[0; 8]),
            ),
        );
        dropped(
            &kernel.sent_by_another_host(&wrapped, OTHER_WORKER, wrapped::NORMAL),
            reason::NODE,
        );
    }
    let settings = frame(
        [0xff; 6],
        hardware(SENDER),
        ETHERNET_IPV4,
        &ipv4(
            UNSPECIFIED,
            [255; 4],
            protocol::UDP,
            &udp(68, 67, &[1; 240]),
        ),
    );
    assert_eq!(
        kernel.sent_by_the_machine(&settings).trace.reason,
        reason::DHCP
    );
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn the_first_packets_to_an_address_never_spoken_to_pass() {
    let mut kernel = Kernel::new();
    let [a, b, c, _] = CARD_ADDRESS;
    ip(&[
        "neighbour",
        "del",
        &format!("{a}.{b}.{c}.254"),
        "dev",
        "card0",
    ]);
    for destination in [[a, b, c, 50], OUTSIDE] {
        into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(destination, 443)));
        into_the_host(&kernel.sent_by_the_machine(&from_machine(
            SENDER,
            destination,
            protocol::UDP,
            &udp(40000, 443, &[0; 8]),
        )));
        into_the_host(&kernel.sent_by_the_machine(&from_machine(
            SENDER,
            destination,
            protocol::ICMP,
            &echo(),
        )));
    }
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn what_a_machine_opens_to_where_the_host_has_no_route_is_dropped() {
    let mut kernel = Kernel::new();
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)));
    ip(&["route", "del", "default"]);
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)),
        reason::NODE,
    );
    into_the_host(&kernel.sent_by_the_machine(&from_machine(
        SENDER,
        OUTSIDE,
        protocol::UDP,
        &udp(40000, 443, &[0; 8]),
    )));
    dropped(
        &kernel.sent_by_the_machine(&from_machine(SENDER, OUTSIDE, protocol::ICMP, &echo())),
        reason::NODE,
    );
}
const PSH: u8 = 0x08;
const NODE_PORT: u16 = 40000;
const MACHINE_PORT: u16 = 8080;

fn segment(protocol: u8, source: u16, destination: u16, flags: u8, payload: &[u8]) -> Vec<u8> {
    match protocol {
        protocol::UDP => udp(source, destination, payload),
        _ => {
            let mut segment = tcp_flagged(source, destination, flags);
            segment.extend_from_slice(payload);
            segment
        }
    }
}

/// What this host (from its address `node`) sends a machine at `machine`.
fn from_this_host(node: Address, machine: Address, protocol: u8, flags: u8) -> Vec<u8> {
    frame(
        hardware(machine),
        hardware(GATEWAY),
        ETHERNET_IPV4,
        &ipv4(
            node,
            machine,
            protocol,
            &segment(protocol, NODE_PORT, MACHINE_PORT, flags, &[0; 8]),
        ),
    )
}

/// What the machine at `machine` sends `node` back, as it leaves the
/// machine's tap.
fn back_to(machine: Address, node: Address, protocol: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
    from_machine(
        machine,
        node,
        protocol,
        &segment(protocol, MACHINE_PORT, NODE_PORT, flags, payload),
    )
}

/// As [`back_to`], as it arrives at `node` wrapped by the machine's worker.
fn wrapped_back_to(machine: Address, node: Address, protocol: u8, flags: u8) -> Vec<u8> {
    frame(
        [0x02, 0, 0, 0, 0, 0x99],
        [0x02, 0, 0, 0, 0, 0x98],
        ETHERNET_IPV4,
        &ipv4(
            machine,
            node,
            protocol,
            &segment(protocol, MACHINE_PORT, NODE_PORT, flags, b"data"),
        ),
    )
}

const PROBES: [u8; 3] = [SYN | ACK, ACK, ACK | PSH];

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn what_claims_to_answer_a_node_that_opened_nothing_is_dropped() {
    let mut kernel = Kernel::new();
    for flags in [ACK, ACK | PSH, SYN | ACK, FIN | ACK] {
        let mut elsewhere = from_this_host(THIS_HOST, SENDER, protocol::TCP, flags);
        elsewhere[36..38].copy_from_slice(&(MACHINE_PORT + 1).to_be_bytes());
        delivered_to_tap(&kernel.sent_by_this_host(&elsewhere));
    }
    for flags in PROBES {
        for node in [THIS_HOST, CARD_ADDRESS, GATEWAY] {
            dropped(
                &kernel.sent_by_the_machine(&back_to(SENDER, node, protocol::TCP, flags, b"data")),
                reason::NODE,
            );
        }
        dropped(
            &kernel.sent_by_another_host(
                &wrapped_back_to(REMOTE, THIS_HOST, protocol::TCP, flags),
                OTHER_WORKER,
                wrapped::NORMAL,
            ),
            reason::NODE,
        );
        wrapped_to(
            &kernel.sent_by_the_machine(&back_to(
                SENDER,
                OTHER_WORKER,
                protocol::TCP,
                flags,
                b"data",
            )),
            OTHER_WORKER,
            wrapped::NORMAL,
        );
    }
    for node in [THIS_HOST, CARD_ADDRESS] {
        dropped(
            &kernel.sent_by_the_machine(&back_to(SENDER, node, protocol::UDP, 0, b"data")),
            reason::NODE,
        );
    }
    dropped(
        &kernel.sent_by_another_host(
            &wrapped_back_to(REMOTE, THIS_HOST, protocol::UDP, 0),
            OTHER_WORKER,
            wrapped::NORMAL,
        ),
        reason::NODE,
    );
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn answers_to_what_this_host_opened_pass_and_nothing_beside_them() {
    let mut kernel = Kernel::new();
    for node in [THIS_HOST, CARD_ADDRESS] {
        delivered_to_tap(&kernel.sent_by_this_host(&from_this_host(
            node,
            SENDER,
            protocol::TCP,
            SYN,
        )));
        for flags in PROBES {
            into_the_host(&kernel.sent_by_the_machine(&back_to(
                SENDER,
                node,
                protocol::TCP,
                flags,
                b"data",
            )));
        }
        let mut other_port = back_to(SENDER, node, protocol::TCP, ACK, b"data");
        other_port[34..36].copy_from_slice(&22u16.to_be_bytes());
        dropped(&kernel.sent_by_the_machine(&other_port), reason::NODE);
        dropped(
            &kernel.sent_by_the_machine(&back_to(SENDER, node, protocol::UDP, 0, b"data")),
            reason::NODE,
        );
    }
    let mut unopened = back_to(SENDER, THIS_HOST, protocol::TCP, ACK, b"");
    unopened[36..38].copy_from_slice(&(NODE_PORT + 1).to_be_bytes());
    dropped(&kernel.sent_by_the_machine(&unopened), reason::NODE);
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn udp_answers_pass_only_to_what_this_host_opened() {
    let mut kernel = Kernel::new();
    delivered_to_tap(&kernel.sent_by_this_host(&from_this_host(
        THIS_HOST,
        SENDER,
        protocol::UDP,
        0,
    )));
    into_the_host(&kernel.sent_by_the_machine(&back_to(
        SENDER,
        THIS_HOST,
        protocol::UDP,
        0,
        b"answer",
    )));
    dropped(
        &kernel.sent_by_the_machine(&back_to(SENDER, THIS_HOST, protocol::TCP, ACK, b"")),
        reason::NODE,
    );
    let mut later = back_to(SENDER, THIS_HOST, protocol::UDP, 0, b"answer");
    let ip = 14;
    later[ip + 6..ip + 8].copy_from_slice(&0x2001u16.to_be_bytes());
    dropped(&kernel.sent_by_the_machine(&later), reason::NODE);
    wrapped_to(
        &kernel.sent_by_the_machine(&back_to(SENDER, INGRESS, protocol::UDP, 0, b"answer")),
        INGRESS,
        wrapped::NORMAL,
    );
    dropped(
        &kernel.sent_by_the_machine(&from_machine(
            SENDER,
            THIS_HOST,
            protocol::ICMP,
            &[3, 3, 0, 0, 0, 0, 0, 0],
        )),
        reason::NODE,
    );
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn the_record_on_this_host_judges_answers_wrapped_from_another_worker_and_follows_the_machine() {
    let mut kernel = Kernel::new();
    wrapped_to(
        &kernel.sent_by_this_host(&from_this_host(THIS_HOST, REMOTE, protocol::TCP, SYN)),
        OTHER_WORKER,
        wrapped::NORMAL,
    );
    for flags in PROBES {
        into_the_host(&kernel.sent_by_another_host(
            &wrapped_back_to(REMOTE, THIS_HOST, protocol::TCP, flags),
            OTHER_WORKER,
            wrapped::NORMAL,
        ));
    }
    kernel
        .hash::<Address, Net>(names::NETS)
        .insert(&REMOTE, &there(NETWORK, NEW_WORKER, false), 0)
        .expect("net");
    for flags in PROBES {
        into_the_host(&kernel.sent_by_another_host(
            &wrapped_back_to(REMOTE, THIS_HOST, protocol::TCP, flags),
            NEW_WORKER,
            wrapped::NORMAL,
        ));
    }
    dropped(
        &kernel.sent_by_another_host(
            &wrapped_back_to(MOVED, THIS_HOST, protocol::TCP, ACK),
            NEW_WORKER,
            wrapped::NORMAL,
        ),
        reason::NODE,
    );
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_machine_sends_a_control_nothing() {
    let mut kernel = Kernel::new();
    let _ = kernel.sent_by_this_host(&from_this_host(CONTROL, SENDER, protocol::TCP, SYN));
    let _ = kernel.sent_by_this_host(&from_this_host(CONTROL, SENDER, protocol::UDP, 0));
    for flags in [SYN, SYN | ACK, ACK, ACK | PSH, ACK | FIN] {
        dropped(
            &kernel.sent_by_the_machine(&back_to(SENDER, CONTROL, protocol::TCP, flags, b"")),
            reason::NODE,
        );
    }
    dropped(
        &kernel.sent_by_the_machine(&back_to(SENDER, CONTROL, protocol::UDP, 0, b"")),
        reason::NODE,
    );
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_full_record_puts_out_the_least_recently_used_flow_and_counts_it() {
    let mut kernel = Kernel::new();
    delivered_to_tap(&kernel.sent_by_this_host(&from_this_host(
        THIS_HOST,
        SENDER,
        protocol::TCP,
        SYN,
    )));
    let most = virtax_network_maps::most::BY_NODES;
    {
        let mut record = kernel.hash::<FlowKey, u64>(names::BY_NODES);
        for at in 0..most {
            let [_, a, b, c] = at.to_be_bytes();
            let key = FlowKey {
                machine: [10, a, b, c],
                caller: OUTSIDE,
                machine_port: MACHINE_PORT.to_be_bytes(),
                caller_port: NODE_PORT.to_be_bytes(),
                protocol: protocol::TCP,
                _pad: [0; 3],
            };
            record.insert(&key, &0, 0).expect("a flow");
        }
    }
    kernel
        .array::<u64>(names::BY_NODES_MADE)
        .set(0, &u64::from(most), 0)
        .expect("made");
    dropped(
        &kernel.sent_by_the_machine(&back_to(SENDER, THIS_HOST, protocol::TCP, ACK, b"")),
        reason::NODE,
    );
    let evicted = kernel.counted(reason::EVICTED);
    delivered_to_tap(&kernel.sent_by_this_host(&from_this_host(
        CARD_ADDRESS,
        SENDER,
        protocol::TCP,
        SYN,
    )));
    assert_eq!(kernel.counted(reason::EVICTED), evicted + 1);
    let _ = kernel.sent_by_this_host(&from_this_host(CARD_ADDRESS, SENDER, protocol::TCP, SYN));
    assert_eq!(kernel.counted(reason::EVICTED), evicted + 1);
    into_the_host(&kernel.sent_by_the_machine(&back_to(
        SENDER,
        CARD_ADDRESS,
        protocol::TCP,
        ACK,
        b"",
    )));
}

fn delivered_to_tap(run: &Run) {
    assert_eq!(run.action, REDIRECTED, "{:?}", run.trace);
    assert_eq!(run.trace.reason, reason::NONE, "{:?}", run.trace);
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn what_may_answer_asks_the_map_and_never_the_hosts_routes() {
    let mut kernel = Kernel::new();
    let unmapped = [192, 0, 2, 77];
    let [a, b, c, d] = unmapped;
    let status = Command::new("ip")
        .args([
            "address",
            "add",
            &format!("{a}.{b}.{c}.{d}/32"),
            "dev",
            "card0",
        ])
        .status()
        .expect("ip runs");
    assert!(status.success(), "an address the map was not told of");
    dropped(
        &kernel.sent_by_the_machine(&tcp_from_sender(unmapped, 22)),
        reason::NODE,
    );
    dropped(
        &kernel.sent_by_the_machine(&from_machine(SENDER, unmapped, protocol::ICMP, &echo())),
        reason::NODE,
    );
    for flags in PROBES {
        into_the_host(&kernel.sent_by_the_machine(&back_to(
            SENDER,
            unmapped,
            protocol::TCP,
            flags,
            b"",
        )));
    }
    into_the_host(&kernel.sent_by_the_machine(&back_to(SENDER, unmapped, protocol::UDP, 0, b"")));
    kernel
        .hash::<Address, u8>(names::NODES)
        .insert(&unmapped, &node::HERE, 0)
        .expect("the host's own address");
    dropped(
        &kernel.sent_by_the_machine(&back_to(SENDER, unmapped, protocol::TCP, ACK, b"")),
        reason::NODE,
    );
    dropped(
        &kernel.sent_by_the_machine(&back_to(SENDER, unmapped, protocol::UDP, 0, b"")),
        reason::NODE,
    );
    for never_out in [
        [127, 0, 0, 1],
        [224, 0, 0, 251],
        [255, 255, 255, 255],
        [0, 0, 0, 0],
    ] {
        dropped(
            &kernel.sent_by_the_machine(&back_to(SENDER, never_out, protocol::UDP, 0, b"")),
            reason::NODE,
        );
        dropped(
            &kernel.sent_by_the_machine(&back_to(SENDER, never_out, protocol::TCP, ACK, b"")),
            reason::NODE,
        );
    }
}

const RST: u8 = 0x04;

fn entries_made(kernel: &mut Kernel) -> u64 {
    kernel
        .array::<u64>(names::BY_NODES_MADE)
        .get(&0, 0)
        .expect("made")
}

fn with_ports(mut packet: Vec<u8>, source: u16, destination: u16) -> Vec<u8> {
    packet[34..36].copy_from_slice(&source.to_be_bytes());
    packet[36..38].copy_from_slice(&destination.to_be_bytes());
    packet
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn nothing_a_machine_sends_or_is_answered_writes_an_entry_and_an_idle_flow_stays() {
    let mut kernel = Kernel::new();
    for local in [GATEWAY, SERVICE] {
        kernel
            .hash::<Address, u8>(names::NODES)
            .insert(&local, &virtax_network_maps::node::HERE, 0)
            .expect("the host's own, as on a worker");
    }
    delivered_to_tap(&kernel.sent_by_this_host(&from_this_host(
        THIS_HOST,
        SENDER,
        protocol::TCP,
        SYN,
    )));
    let made = entries_made(&mut kernel);
    let question = |to: Address| from_machine(SENDER, to, protocol::UDP, &udp(0, 0, &[0; 8]));
    let answer = |from: Address, machine: Address| {
        frame(
            hardware(machine),
            hardware(GATEWAY),
            ETHERNET_IPV4,
            &ipv4(from, machine, protocol::UDP, &udp(0, 0, &[0; 8])),
        )
    };
    let asked = [
        (GATEWAY, None),
        (SERVICE, Some(7000_u16)),
        (OUTSIDE, Some(9000)),
    ];
    for exchange in 0..1_100_000_u32 {
        let (to, first) = asked[usize::try_from(exchange % 3).expect("an index")];
        let machine = if exchange % 2 == 0 { SENDER } else { NEIGHBOUR };
        let machine_port = u16::try_from(1 + exchange / 6 % 60_000).expect("a port");
        let asked_port = first.map_or(53, |first| first + machine_port % 64);
        if machine == SENDER {
            into_the_host(&kernel.sent_by_the_machine(&with_ports(
                question(to),
                machine_port,
                asked_port,
            )));
        }
        delivered_to_tap(&kernel.sent_by_this_host(&with_ports(
            answer(to, machine),
            asked_port,
            machine_port,
        )));
    }
    assert_eq!(entries_made(&mut kernel), made);
    assert_eq!(
        kernel.hash::<FlowKey, u64>(names::BY_NODES).keys().count(),
        1
    );
    into_the_host(&kernel.sent_by_the_machine(&back_to(
        SENDER,
        THIS_HOST,
        protocol::TCP,
        ACK,
        b"",
    )));
    delivered_to_tap(&kernel.sent_by_this_host(&from_this_host(
        GATEWAY,
        SENDER,
        protocol::TCP,
        SYN,
    )));
    assert_eq!(entries_made(&mut kernel), made + 1);
    into_the_host(&kernel.sent_by_the_machine(&back_to(SENDER, GATEWAY, protocol::TCP, ACK, b"")));
    delivered_to_tap(&kernel.sent_by_this_host(&with_ports(
        answer(GATEWAY, SENDER),
        53,
        MACHINE_PORT,
    )));
    assert_eq!(entries_made(&mut kernel), made + 1);
    dropped(
        &kernel.sent_by_the_machine(&back_to(SENDER, GATEWAY, protocol::UDP, 0, b"")),
        reason::NODE,
    );
    delivered_to_tap(&kernel.sent_by_this_host(&from_this_host(GATEWAY, SENDER, protocol::UDP, 0)));
    assert_eq!(entries_made(&mut kernel), made + 2);
    into_the_host(&kernel.sent_by_the_machine(&back_to(SENDER, GATEWAY, protocol::UDP, 0, b"")));
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_bare_reset_answers_a_recorded_flow_and_nothing_else() {
    let mut kernel = Kernel::new();
    dropped(
        &kernel.sent_by_the_machine(&back_to(SENDER, THIS_HOST, protocol::TCP, RST, b"")),
        reason::NODE,
    );
    dropped(
        &kernel.sent_by_another_host(
            &wrapped_back_to(REMOTE, THIS_HOST, protocol::TCP, RST),
            OTHER_WORKER,
            wrapped::NORMAL,
        ),
        reason::NODE,
    );
    delivered_to_tap(&kernel.sent_by_this_host(&from_this_host(
        THIS_HOST,
        SENDER,
        protocol::TCP,
        SYN,
    )));
    wrapped_to(
        &kernel.sent_by_this_host(&from_this_host(THIS_HOST, REMOTE, protocol::TCP, SYN)),
        OTHER_WORKER,
        wrapped::NORMAL,
    );
    into_the_host(&kernel.sent_by_the_machine(&back_to(
        SENDER,
        THIS_HOST,
        protocol::TCP,
        RST,
        b"",
    )));
    into_the_host(&kernel.sent_by_another_host(
        &wrapped_back_to(REMOTE, THIS_HOST, protocol::TCP, RST),
        OTHER_WORKER,
        wrapped::NORMAL,
    ));
    let mut unopened = back_to(SENDER, THIS_HOST, protocol::TCP, RST, b"");
    unopened[36..38].copy_from_slice(&(NODE_PORT + 1).to_be_bytes());
    dropped(&kernel.sent_by_the_machine(&unopened), reason::NODE);
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn the_networks_broadcast_is_its_last_address_whatever_its_width() {
    let mut kernel = Kernel::new();
    for (gateway, mask, last, unicast) in [
        (
            [10, 64, 0, 1],
            [255, 192, 0, 0],
            [10, 127, 255, 255],
            [[10, 64, 0, 255], [10, 64, 255, 255], [10, 127, 0, 255]],
        ),
        (
            [10, 64, 8, 1],
            [255, 255, 248, 0],
            [10, 64, 15, 255],
            [[10, 64, 8, 255], [10, 64, 14, 255], [10, 64, 16, 255]],
        ),
    ] {
        kernel.served_as(gateway, mask);
        for packet in [
            from_machine(SENDER, last, protocol::UDP, &udp(40000, 9997, &[0; 8])),
            tcp_from_sender(last, 22),
        ] {
            dropped(&kernel.sent_by_the_machine(&packet), reason::NODE);
        }
        for to in unicast {
            let run = kernel.sent_by_the_machine(&from_machine(
                SENDER,
                to,
                protocol::UDP,
                &udp(40000, 9997, &[0; 8]),
            ));
            assert_eq!(
                (run.action, run.trace.reason),
                (REDIRECTED, reason::NONE),
                "{to:?}"
            );
        }
    }
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn every_dropped_packet_is_counted_under_its_reason_and_nothing_else_is() {
    let mut kernel = Kernel::new();
    let before = kernel.counts();
    let mut expected = vec![0_u64; before.len()];
    let mut sent = |run: Run, why: u32| {
        dropped(&run, why);
        expected[usize::try_from(why).expect("a slot")] += 1;
    };
    sent(
        kernel.sent_by_the_machine(&frame(
            hardware(GATEWAY),
            hardware(SENDER),
            ETHERNET_IPV4,
            &ipv4(NEIGHBOUR, OUTSIDE, protocol::TCP, &tcp(40000, 443)),
        )),
        reason::SPOOFED,
    );
    sent(
        kernel.sent_by_the_machine(&frame(
            hardware(GATEWAY),
            hardware(SENDER),
            ETHERNET_IPV6,
            &[0x60; 40],
        )),
        reason::NOT_IPV4,
    );
    sent(
        kernel.sent_by_the_machine(&arp_request(hardware(SENDER), SENDER, SENDER)),
        reason::ARP,
    );
    sent(
        kernel.sent_by_the_machine(&frame(
            hardware(GATEWAY),
            hardware(SENDER),
            ETHERNET_IPV4,
            &[0x44; 20],
        )),
        reason::SHORT,
    );
    for _ in 0..2 {
        sent(
            kernel.sent_by_the_machine(&from_machine(
                SENDER,
                [224, 0, 0, 251],
                protocol::UDP,
                &udp(5353, 5353, &[0; 8]),
            )),
            reason::NODE,
        );
    }
    sent(
        kernel.sent_by_the_machine(&tcp_from_sender(CARD_ADDRESS, 22)),
        reason::NODE,
    );
    sent(
        kernel.sent_by_this_host(&wrapped_packet(THIS_HOST, OUTSIDE)),
        reason::NO_ROUTE,
    );
    sent(
        kernel.sent_by_another_host(
            &wrapped_packet(INGRESS, FAR_OUTSIDE),
            INGRESS,
            wrapped::NORMAL,
        ),
        reason::NO_ROUTE,
    );
    kernel.enter_by(4242);
    sent(
        kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)),
        reason::UNLOOKED,
    );
    kernel.enter_by(DEVICE);
    into_the_host(&kernel.sent_by_the_machine(&tcp_from_sender(OUTSIDE, 443)));
    let after = kernel.counts();
    let counted: Vec<u64> = after
        .iter()
        .zip(&before)
        .map(|(after, before)| after - before)
        .collect();
    assert_eq!(counted, expected);
    assert_eq!(counted.iter().sum::<u64>(), 10);
}

fn answered(kernel: &mut Kernel, flags: u8) -> Run {
    kernel.sent_by_the_machine(&back_to(SENDER, THIS_HOST, protocol::TCP, flags, b""))
}

fn node_sends(kernel: &mut Kernel, flags: u8) {
    delivered_to_tap(&kernel.sent_by_this_host(&from_this_host(
        THIS_HOST,
        SENDER,
        protocol::TCP,
        flags,
    )));
}

fn flow_of(machine: Address) -> FlowKey {
    FlowKey {
        machine,
        caller: THIS_HOST,
        machine_port: MACHINE_PORT.to_be_bytes(),
        caller_port: NODE_PORT.to_be_bytes(),
        protocol: protocol::TCP,
        _pad: [0; 3],
    }
}

/// The record's value of a connection that ended when the host started: as
/// a record ended longer ago than any tail looks.
const ENDED_LONG_AGO: u64 = 4;

/// Whether the record of `machine`'s flow is there and says its connection
/// ended.
fn ended(kernel: &mut Kernel, machine: Address) -> bool {
    kernel
        .hash::<FlowKey, u64>(names::BY_NODES)
        .get(&flow_of(machine), 0)
        .is_ok_and(|state| state & ENDED_LONG_AGO != 0)
}

/// How long what a machine sends on a connection that ended still passes:
/// the programs' own `TAIL`.
const TAIL: Duration = Duration::from_secs(120);

/// The time the programs read (`bpf_ktime_get_ns`): the host's monotonic
/// clock, which starts at its boot.
fn since_boot() -> Duration {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes one timespec, which lives across the call.
    let read = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut now) };
    assert_eq!(read, 0, "the monotonic clock");
    Duration::new(
        u64::try_from(now.tv_sec).expect("a time"),
        u32::try_from(now.tv_nsec).expect("nanoseconds"),
    )
}

/// As if the connection of `machine`'s flow had ended long before now: at
/// the clock's start, which is past the tail only once the host has been
/// up longer than [`TAIL`]. A machine booted just now, as a test's virtual
/// machine is, waits for that.
fn ended_long_ago(kernel: &mut Kernel, machine: Address) {
    let past = TAIL + Duration::from_secs(1);
    if let Some(wait) = past.checked_sub(since_boot()) {
        std::thread::sleep(wait);
    }
    kernel
        .hash::<FlowKey, u64>(names::BY_NODES)
        .insert(&flow_of(machine), &ENDED_LONG_AGO, 0)
        .expect("the record is there");
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_connection_the_node_closes_first_ends_at_the_nodes_last_acknowledgement_and_its_tail_still_passes()
 {
    let mut kernel = Kernel::new();
    node_sends(&mut kernel, SYN);
    into_the_host(&answered(&mut kernel, SYN | ACK));
    node_sends(&mut kernel, FIN | ACK);
    into_the_host(&answered(&mut kernel, ACK));
    into_the_host(&answered(&mut kernel, FIN | ACK));
    assert!(!ended(&mut kernel, SENDER));
    node_sends(&mut kernel, ACK);
    assert!(ended(&mut kernel, SENDER));
    into_the_host(&answered(&mut kernel, FIN | ACK));
    into_the_host(&answered(&mut kernel, ACK));
    ended_long_ago(&mut kernel, SENDER);
    dropped(&answered(&mut kernel, ACK), reason::NODE);
    dropped(&answered(&mut kernel, FIN | ACK), reason::NODE);
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_connection_the_machine_closes_first_ends_at_the_machines_last_acknowledgement_and_its_tail_still_passes()
 {
    let mut kernel = Kernel::new();
    node_sends(&mut kernel, SYN);
    into_the_host(&answered(&mut kernel, SYN | ACK));
    into_the_host(&answered(&mut kernel, FIN | ACK));
    node_sends(&mut kernel, ACK);
    into_the_host(&answered(&mut kernel, ACK | PSH));
    node_sends(&mut kernel, FIN | ACK);
    assert!(!ended(&mut kernel, SENDER));
    into_the_host(&answered(&mut kernel, ACK));
    assert!(ended(&mut kernel, SENDER));
    into_the_host(&answered(&mut kernel, ACK));
    ended_long_ago(&mut kernel, SENDER);
    dropped(&answered(&mut kernel, ACK), reason::NODE);
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn what_the_machine_still_sends_after_a_reset_passes_until_the_tail_is_past() {
    let mut kernel = Kernel::new();
    node_sends(&mut kernel, SYN);
    into_the_host(&answered(&mut kernel, ACK));
    node_sends(&mut kernel, RST);
    assert!(ended(&mut kernel, SENDER));
    for flags in [ACK | PSH, ACK, FIN | ACK] {
        into_the_host(&answered(&mut kernel, flags));
    }
    ended_long_ago(&mut kernel, SENDER);
    dropped(&answered(&mut kernel, ACK | PSH), reason::NODE);

    node_sends(&mut kernel, SYN);
    into_the_host(&answered(&mut kernel, ACK));
    into_the_host(&answered(&mut kernel, RST));
    assert!(ended(&mut kernel, SENDER));
    into_the_host(&answered(&mut kernel, ACK));
    ended_long_ago(&mut kernel, SENDER);
    dropped(&answered(&mut kernel, ACK), reason::NODE);

    wrapped_to(
        &kernel.sent_by_this_host(&from_this_host(THIS_HOST, REMOTE, protocol::TCP, SYN)),
        OTHER_WORKER,
        wrapped::NORMAL,
    );
    let from_remote = |kernel: &mut Kernel, flags: u8| {
        kernel.sent_by_another_host(
            &wrapped_back_to(REMOTE, THIS_HOST, protocol::TCP, flags),
            OTHER_WORKER,
            wrapped::NORMAL,
        )
    };
    into_the_host(&from_remote(&mut kernel, RST | ACK));
    into_the_host(&from_remote(&mut kernel, ACK));
    ended_long_ago(&mut kernel, REMOTE);
    dropped(&from_remote(&mut kernel, ACK), reason::NODE);
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_new_connection_on_the_addresses_and_ports_of_one_that_ended_starts_afresh() {
    let mut kernel = Kernel::new();
    node_sends(&mut kernel, SYN);
    node_sends(&mut kernel, RST);
    ended_long_ago(&mut kernel, SENDER);
    node_sends(&mut kernel, SYN);
    assert!(!ended(&mut kernel, SENDER));
    into_the_host(&answered(&mut kernel, SYN | ACK));
    into_the_host(&answered(&mut kernel, ACK | PSH));
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_flow_put_out_of_the_record_is_recorded_again_by_the_nodes_next_segment() {
    let mut kernel = Kernel::new();
    node_sends(&mut kernel, SYN);
    into_the_host(&answered(&mut kernel, ACK));
    kernel
        .hash::<FlowKey, u64>(names::BY_NODES)
        .remove(&flow_of(SENDER))
        .expect("the flow is put out, as a full record does");
    dropped(&answered(&mut kernel, ACK), reason::NODE);
    node_sends(&mut kernel, ACK | PSH);
    into_the_host(&answered(&mut kernel, ACK));
}

const VNI: u32 = 10042;
const CONNECTED: u64 = 3;
const CONNECTED_OTHER: u64 = 4;
const SCOPED_NEIGHBOUR_TAP: u32 = 46;
const OWN_SENDER_TAP: u32 = 47;

fn scoped(address: Address) -> Scoped {
    Scoped { vni: VNI, address }
}

impl Kernel {
    /// The machine at [`LOOPBACK`] on a net of a connected network with the
    /// address [`SENDER`] in [`VNI`], beside the nets of the cluster's own
    /// that have the same addresses: [`NEIGHBOUR`] of its network here,
    /// [`REMOTE`] on another worker, [`MOVED`] gone to a new one and
    /// [`FOREIGN`] of another network connected to the same routed network.
    fn connected() -> Self {
        let mut kernel = Self::new();
        kernel
            .hash::<u32, Tap>(names::TAPS)
            .remove(&LOOPBACK)
            .expect("the tap was the cluster's");
        kernel
            .hash::<u32, Scoped>(names::SCOPED_TAPS)
            .insert(&LOOPBACK, &scoped(SENDER), 0)
            .expect("tap");
        kernel
            .hash::<u32, Tap>(names::TAPS)
            .insert(&OWN_SENDER_TAP, &Tap { address: SENDER }, 0)
            .expect("tap");
        kernel
            .hash::<Address, Net>(names::NETS)
            .insert(&SENDER, &here(NETWORK, OWN_SENDER_TAP), 0)
            .expect("net");
        let mut nets = kernel.hash::<Scoped, Net>(names::SCOPED_NETS);
        for (address, net) in [
            (SENDER, here(CONNECTED, LOOPBACK)),
            (NEIGHBOUR, here(CONNECTED, SCOPED_NEIGHBOUR_TAP)),
            (REMOTE, there(CONNECTED, OTHER_WORKER, false)),
            (MOVED, there(CONNECTED, NEW_WORKER, true)),
            (FOREIGN, here(CONNECTED_OTHER, OTHER_NETWORK_TAP)),
        ] {
            nets.insert(&scoped(address), &net, 0).expect("net");
        }
        kernel
    }

    fn sent_by_the_connected_machine(&mut self, packet: &[u8]) -> Run {
        let context = SkBuff {
            ifindex: LOOPBACK,
            ..SkBuff::default()
        };
        self.run(Program::AtTheConnectedMachine, packet, &context)
    }

    fn scoped_seen(&mut self, address: Address) -> Option<u64> {
        self.hash::<Scoped, u64>(names::SCOPED_SEEN)
            .get(&scoped(address), 0)
            .ok()
    }
}

/// A packet another worker wrapped for the net at `destination` in the
/// connected scope `vni`.
fn wrapped_in(vni: u32, source: Address, destination: Address) -> Vec<u8> {
    let mut packet = wrapped_packet(source, destination);
    packet[..6].copy_from_slice(&scope::hardware(vni));
    packet
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machine_of_a_connected_network_reaches_the_net_of_its_scope_and_not_the_one_with_its_address()
{
    let mut kernel = Kernel::connected();
    let packet = tcp_from_sender(NEIGHBOUR, 22);
    let run = kernel.sent_by_the_connected_machine(&packet);
    redirected(&run, SCOPED_NEIGHBOUR_TAP);
    delivered_as_from_the_gateway(&run, &packet, NEIGHBOUR);
    assert!(kernel.scoped_seen(SENDER).is_some());
    assert!(kernel.scoped_seen(NEIGHBOUR).is_some());
    assert_eq!(kernel.seen(SENDER), None);
    assert_eq!(kernel.seen(NEIGHBOUR), None);

    kernel
        .hash::<Scoped, Net>(names::SCOPED_NETS)
        .remove(&scoped(NEIGHBOUR))
        .expect("the net was there");
    dropped(
        &kernel.sent_by_the_connected_machine(&packet),
        reason::EGRESS,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_net_of_a_connected_network_on_another_worker_is_wrapped_naming_its_scope() {
    let mut kernel = Kernel::connected();
    let packet = tcp_from_sender(REMOTE, 22);
    let run = kernel.sent_by_the_connected_machine(&packet);
    wrapped_to(&run, OTHER_WORKER, wrapped::SCOPED);
    assert_eq!(run.packet[..6], scope::hardware(VNI));
    assert_eq!(run.packet[6..], packet[6..]);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machine_of_a_connected_network_reaches_nothing_of_the_clusters_own() {
    let mut kernel = Kernel::connected();
    for destination in [
        SERVICE,
        CONTROL,
        OTHER_WORKER,
        THIS_HOST,
        CARD_ADDRESS,
        OUTSIDE,
    ] {
        let run = kernel.sent_by_the_connected_machine(&tcp_from_sender(destination, 443));
        assert_eq!(run.action, DROPPED, "to {destination:?}");
    }
    dropped(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender(GATEWAY, 80)),
        reason::NODE,
    );
    for names in [
        from_machine(SENDER, GATEWAY, protocol::UDP, &udp(5353, 53, &[0; 12])),
        from_machine(SENDER, GATEWAY, protocol::TCP, &tcp(40000, 53)),
    ] {
        dropped(
            &kernel.sent_by_the_connected_machine(&names),
            reason::NO_NAMES,
        );
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machine_of_a_connected_network_reaches_no_other_network_of_its_scope_this_way() {
    let mut kernel = Kernel::connected();
    let mut everything = rules(&[]);
    everything.verdict = verdict::EVERYTHING;
    kernel.scoped_egress(SENDER, everything);
    dropped(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender(FOREIGN, 22)),
        reason::NOT_REACHED,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machine_of_a_connected_network_sends_under_no_other_address() {
    let mut kernel = Kernel::connected();
    dropped(
        &kernel.sent_by_the_connected_machine(&from_machine(
            NEIGHBOUR,
            REMOTE,
            protocol::TCP,
            &tcp(40000, 22),
        )),
        reason::SPOOFED,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_another_worker_wraps_in_a_scope_reaches_the_net_of_that_scope_alone() {
    let mut kernel = Kernel::connected();
    let packet = wrapped_in(VNI, REMOTE, NEIGHBOUR);
    let run = kernel.sent_by_another_host(&packet, OTHER_WORKER, wrapped::SCOPED);
    redirected(&run, SCOPED_NEIGHBOUR_TAP);
    delivered_as_from_the_gateway(&run, &packet, NEIGHBOUR);

    let elsewhere = wrapped_in(VNI + 1, REMOTE, NEIGHBOUR);
    dropped(
        &kernel.sent_by_another_host(&elsewhere, OTHER_WORKER, wrapped::SCOPED),
        reason::NO_ROUTE,
    );
    let foreign = wrapped_in(VNI, FOREIGN, NEIGHBOUR);
    dropped(
        &kernel.sent_by_another_host(&foreign, OTHER_WORKER, wrapped::SCOPED),
        reason::OTHER_NETWORK,
    );
    dropped(
        &kernel.sent_by_another_host(&packet, INGRESS, wrapped::SCOPED),
        reason::UNKNOWN_SOURCE,
    );
    dropped(
        &kernel.sent_by_another_host(
            &wrapped_in(VNI, REMOTE, [10, 255, 255, 255]),
            OTHER_WORKER,
            wrapped::SCOPED,
        ),
        reason::NO_ROUTE,
    );
    redirected(
        &kernel.sent_by_another_host(&packet, NEW_WORKER, wrapped::SCOPED),
        SCOPED_NEIGHBOUR_TAP,
    );
    let unmarked = wrapped_packet(REMOTE, NEIGHBOUR);
    dropped(
        &kernel.sent_by_another_host(&unmarked, OTHER_WORKER, wrapped::SCOPED),
        reason::UNKNOWN_SOURCE,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_another_worker_wraps_without_a_scope_reaches_the_clusters_net() {
    let mut kernel = Kernel::connected();
    let packet = wrapped_packet(REMOTE, NEIGHBOUR);
    let run = kernel.sent_by_another_host(&packet, OTHER_WORKER, wrapped::NORMAL);
    redirected(&run, ELSEWHERE_TAP);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_packet_of_a_scope_for_a_machine_that_moved_is_sent_on_once_naming_its_scope() {
    let mut kernel = Kernel::connected();
    let packet = wrapped_in(VNI, REMOTE, MOVED);
    let run = kernel.sent_by_another_host(&packet, OTHER_WORKER, wrapped::SCOPED);
    wrapped_to(&run, NEW_WORKER, wrapped::SCOPED_SENT_ON);
    assert_eq!(run.packet, packet);
    dropped(
        &kernel.sent_by_another_host(&packet, OTHER_WORKER, wrapped::SCOPED_SENT_ON),
        reason::SENT_ON_TWICE,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_frame_wrapped_as_before_is_read_as_before_whatever_its_inner_destination() {
    for mut kernel in [Kernel::new(), Kernel::connected()] {
        let marked = wrapped_in(VNI, REMOTE, NEIGHBOUR);
        let run = kernel.sent_by_another_host(&marked, OTHER_WORKER, wrapped::NORMAL);
        redirected(&run, ELSEWHERE_TAP);
        let moved = wrapped_in(VNI, REMOTE, MOVED);
        let run = kernel.sent_by_another_host(&moved, OTHER_WORKER, wrapped::NORMAL);
        wrapped_to(&run, NEW_WORKER, wrapped::SENT_ON);
        assert_eq!(run.packet, moved);
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machine_of_the_clusters_own_is_wrapped_as_before_whatever_its_frame_says() {
    let mut kernel = Kernel::new();
    let mut packet = tcp_from_sender(REMOTE, 22);
    packet[..6].copy_from_slice(&scope::hardware(VNI));
    let run = kernel.sent_by_the_machine(&packet);
    wrapped_to(&run, OTHER_WORKER, wrapped::NORMAL);
    assert_eq!(run.packet, packet);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_this_host_sends_never_reaches_a_net_of_a_connected_network() {
    let answer = frame(
        hardware(GATEWAY),
        hardware(GATEWAY),
        ETHERNET_IPV4,
        &ipv4(GATEWAY, SENDER, protocol::UDP, &udp(53, 5353, &[0; 12])),
    );
    let mut kernel = Kernel::connected();
    redirected(&kernel.sent_by_this_host(&answer), OWN_SENDER_TAP);
    let mut only = Kernel::connected();
    only.hash::<Address, Net>(names::NETS)
        .remove(&SENDER)
        .expect("the cluster's net");
    dropped(&only.sent_by_this_host(&answer), reason::NO_ROUTE);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machine_of_a_connected_network_is_answered_where_an_address_is_and_its_settings() {
    let mut kernel = Kernel::connected();
    let run =
        kernel.sent_by_the_connected_machine(&arp_request(hardware(SENDER), SENDER, NEIGHBOUR));
    redirected(&run, LOOPBACK);
    let mut answer = vec![0, 1, 0x08, 0, 6, 4, 0, 2];
    answer.extend_from_slice(&hardware(GATEWAY));
    answer.extend_from_slice(&NEIGHBOUR);
    answer.extend_from_slice(&hardware(SENDER));
    answer.extend_from_slice(&SENDER);
    assert_eq!(
        run.packet,
        frame(hardware(SENDER), hardware(GATEWAY), ETHERNET_ARP, &answer)
    );
    dropped(
        &kernel.sent_by_the_connected_machine(&arp_request(hardware(NEIGHBOUR), NEIGHBOUR, SENDER)),
        reason::SPOOFED,
    );
    let settings = frame(
        [0xff; 6],
        hardware(SENDER),
        ETHERNET_IPV4,
        &ipv4(
            UNSPECIFIED,
            [255; 4],
            protocol::UDP,
            &udp(68, 67, &[1; 240]),
        ),
    );
    let run = kernel.sent_by_the_connected_machine(&settings);
    assert_eq!(run.trace.reason, reason::DHCP);
    assert_eq!(run.trace.action, run.action as u32);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_an_ingress_node_wraps_is_of_the_clusters_scope_whatever_its_inner_destination() {
    let mut kernel = Kernel::connected();
    let packet = wrapped_in(VNI, OUTSIDE, NEIGHBOUR);
    let run = kernel.sent_by_another_host(&packet, INGRESS, wrapped::PUBLIC);
    redirected(&run, ELSEWHERE_TAP);
}

const FABRIC_DEVICE: u32 = 97;
const ENDPOINT: Address = [192, 0, 2, 50];
const ROUTER: Hardware = [0x02, 0, 0, 0, 0, 0xaa];
const FAR: Address = [192, 0, 2, 61];
const FAR_ROUTER: Hardware = [0x02, 0, 0, 0, 0, 0x61];
const NEARER: Address = [192, 0, 2, 62];
const NEARER_ROUTER: Hardware = [0x02, 0, 0, 0, 0, 0x62];
const BEYOND: Address = [172, 16, 5, 9];

fn way(endpoint: Address, router: Hardware) -> virtax_fabric_maps::Way {
    virtax_fabric_maps::Way {
        endpoint,
        router,
        _pad: [0; 2],
    }
}

impl Kernel {
    /// As [`connected`](Self::connected), on a host that is an endpoint of
    /// the fabric, whose connected network has the range 10.0.0.0/24 in
    /// [`VNI`], and which has learned nothing yet.
    fn endpoint() -> Self {
        let mut kernel = Self::connected();
        Array::<_, Fabric>::try_from(kernel.ebpf.map_mut(names::FABRIC).expect("the map"))
            .expect("an array")
            .set(
                0,
                &Fabric {
                    device: FABRIC_DEVICE,
                    endpoint: ENDPOINT,
                    router: ROUTER,
                    _pad: [0; 2],
                },
                0,
            )
            .expect("the fabric");
        kernel
            .hash::<u32, u8>(names::SCOPES)
            .insert(&VNI, &1, 0)
            .expect("the scope");
        LpmTrie::<_, Range, u64>::try_from(kernel.ebpf.map_mut(names::RANGES).expect("the map"))
            .expect("a trie")
            .insert(
                &Key::new(
                    32 + 24,
                    Range {
                        vni: VNI,
                        address: [10, 0, 0, 0],
                    },
                ),
                &CONNECTED,
                0,
            )
            .expect("the range");
        let mut everything = rules(&[]);
        everything.verdict = verdict::EVERYTHING;
        kernel.scoped_egress(SENDER, everything);
        kernel
            .hash::<Address, u8>(virtax_fabric_maps::ENDPOINTS)
            .insert(&FAR, &1, 0)
            .expect("a far endpoint");
        kernel
    }

    fn scoped_egress(&mut self, address: Address, egress: Egress) {
        self.hash::<Scoped, Egress>(names::SCOPED_EGRESS)
            .insert(&scoped(address), &egress, 0)
            .expect("egress");
    }

    fn learn(&mut self, block: (Address, u8), ways: &[virtax_fabric_maps::Way]) {
        let mut all = [way([0; 4], [0; 6]); virtax_fabric_maps::MOST_WAYS];
        all[..ways.len()].copy_from_slice(ways);
        LpmTrie::<_, virtax_fabric_maps::Reached, virtax_fabric_maps::Ways>::try_from(
            self.ebpf
                .map_mut(virtax_fabric_maps::LEARNED)
                .expect("the map"),
        )
        .expect("a trie")
        .insert(
            &Key::new(
                32 + u32::from(block.1),
                virtax_fabric_maps::Reached {
                    vni: VNI,
                    address: block.0,
                },
            ),
            &virtax_fabric_maps::Ways {
                count: u32::try_from(ways.len()).expect("a count"),
                ways: all,
            },
            0,
        )
        .expect("learned");
    }

    fn sent_by_the_fabric(&mut self, packet: &[u8], vni: u32) -> Run {
        self.sent_by_the_fabric_to(packet, vni, ENDPOINT)
    }

    fn sent_by_the_fabric_to(&mut self, packet: &[u8], vni: u32, to: Address) -> Run {
        let mut context = SkBuff::default();
        context.cb[0] = u32::from_be_bytes(FAR);
        context.cb[1] = vni;
        context.cb[2] = u32::from_be_bytes(to);
        self.run(Program::FromTheFabric, packet, &context)
    }
}

fn into_the_fabric(run: &Run, endpoint: Address, router: Hardware) {
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(
        run.trace,
        Trace {
            action: REDIRECTED as u32,
            ifindex: FABRIC_DEVICE,
            remote: endpoint,
            wrapped: VNI,
            ..Trace::default()
        }
    );
    assert_eq!(run.packet[..6], router);
    assert_eq!(run.packet[6..12], ROUTER);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_is_for_no_net_of_its_network_goes_into_the_fabric_by_the_longest_block() {
    let mut kernel = Kernel::endpoint();
    kernel.learn(([172, 16, 0, 0], 16), &[way(FAR, FAR_ROUTER)]);
    kernel.learn(([172, 16, 5, 0], 24), &[way(NEARER, NEARER_ROUTER)]);
    let packet = tcp_from_sender(BEYOND, 443);
    let run = kernel.sent_by_the_connected_machine(&packet);
    into_the_fabric(&run, NEARER, NEARER_ROUTER);
    assert_eq!(run.packet[12..], packet[12..]);
    into_the_fabric(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender([172, 16, 9, 9], 443)),
        FAR,
        FAR_ROUTER,
    );
    dropped(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender([172, 17, 0, 1], 443)),
        reason::NOT_REACHED,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn one_flow_keeps_to_one_endpoint_of_those_the_fabric_names() {
    let mut kernel = Kernel::endpoint();
    kernel.learn(
        ([172, 16, 0, 0], 16),
        &[way(FAR, FAR_ROUTER), way(NEARER, NEARER_ROUTER)],
    );
    let mut used = std::collections::BTreeSet::new();
    for port in 40000..40064 {
        let packet = from_machine(SENDER, BEYOND, protocol::TCP, &tcp(port, 443));
        let first = kernel.sent_by_the_connected_machine(&packet);
        for _ in 0..4 {
            let again = kernel.sent_by_the_connected_machine(&packet);
            assert_eq!(
                again.trace.remote, first.trace.remote,
                "flow from port {port}"
            );
        }
        used.insert(first.trace.remote);
    }
    assert_eq!(used, [FAR, NEARER].into_iter().collect());
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_nets_rules_for_what_it_sends_out_are_applied_before_the_fabric() {
    let mut kernel = Kernel::endpoint();
    kernel.learn(([0, 0, 0, 0], 0), &[way(FAR, FAR_ROUTER)]);
    kernel.scoped_egress(
        SENDER,
        rules(&[rule(false, (BEYOND, 32), protocol::TCP, every_port())]),
    );
    dropped(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender(BEYOND, 443)),
        reason::EGRESS,
    );
    into_the_fabric(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender([172, 16, 5, 10], 443)),
        FAR,
        FAR_ROUTER,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_address_of_its_own_networks_range_is_never_sought_in_the_fabric() {
    let mut kernel = Kernel::endpoint();
    kernel.learn(([0, 0, 0, 0], 0), &[way(FAR, FAR_ROUTER)]);
    kernel.learn(([10, 0, 0, 0], 24), &[way(NEARER, NEARER_ROUTER)]);
    dropped(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender([10, 0, 0, 77], 22)),
        reason::NO_ROUTE,
    );
    into_the_fabric(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender(FOREIGN, 22)),
        FAR,
        FAR_ROUTER,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn every_address_but_the_hosts_and_the_nodes_is_sought_in_the_routed_network_alone() {
    let mut kernel = Kernel::endpoint();
    kernel.learn(([0, 0, 0, 0], 0), &[way(FAR, FAR_ROUTER)]);
    kernel
        .hash::<Address, Net>(names::NETS)
        .insert(&BEYOND, &here(NETWORK, ELSEWHERE_TAP), 0)
        .expect("a net of the cluster's own here");
    for destination in [
        FOREIGN_REMOTE,
        BEYOND,
        [10, 255, 0, 77],
        [10, 192, 0, 1],
        [10, 255, 255, 255],
    ] {
        let packet = tcp_from_sender(destination, 443);
        let run = kernel.sent_by_the_connected_machine(&packet);
        into_the_fabric(&run, FAR, FAR_ROUTER);
        assert_eq!(run.packet[12..], packet[12..], "to {destination:?}");
    }
    kernel
        .hash::<Address, Net>(names::NETS)
        .remove(&BEYOND)
        .expect("the cluster's net");
    into_the_fabric(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender(BEYOND, 443)),
        FAR,
        FAR_ROUTER,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn nothing_of_the_clusters_own_is_reached_through_the_fabric_even_by_its_default_route() {
    let mut kernel = Kernel::endpoint();
    kernel.learn(([0, 0, 0, 0], 0), &[way(FAR, FAR_ROUTER)]);
    LpmTrie::<_, Address, u8>::try_from(kernel.ebpf.map_mut(names::WIDE).expect("the map"))
        .expect("a trie")
        .insert(&Key::new(16, [198, 18, 0, 0]), &1, 0)
        .expect("a wide range");
    Array::<_, u32>::try_from(kernel.ebpf.map_mut(names::WIDE_HELD).expect("the map"))
        .expect("an array")
        .set(0, &1, 0)
        .expect("held");
    for (destination, why) in [
        (SERVICE, reason::NODE),
        (CONTROL, reason::NODE),
        (OTHER_WORKER, reason::NODE),
        (THIS_HOST, reason::NODE),
        (CARD_ADDRESS, reason::NODE),
        (GATEWAY, reason::NODE),
        ([198, 18, 4, 4], reason::NODE),
        ([127, 0, 0, 1], reason::NODE),
        ([169, 254, 169, 254], reason::NODE),
        ([169, 254, 0, 1], reason::NODE),
    ] {
        let run = kernel.sent_by_the_connected_machine(&tcp_from_sender(destination, 443));
        assert_eq!(
            (run.action, run.trace.reason),
            (DROPPED, why),
            "to {destination:?}"
        );
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn only_what_was_sent_to_this_hosts_endpoint_is_taken_from_the_fabric() {
    let packet = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4(BEYOND, NEIGHBOUR, protocol::TCP, &tcp(443, 40000)),
    );
    let mut kernel = Kernel::endpoint();
    for elsewhere in [CARD_ADDRESS, THIS_HOST, UNSPECIFIED] {
        dropped(
            &kernel.sent_by_the_fabric_to(&packet, VNI, elsewhere),
            reason::UNKNOWN_SOURCE,
        );
    }
    let mut no_endpoint = Kernel::connected();
    no_endpoint
        .hash::<u32, u8>(names::SCOPES)
        .insert(&VNI, &1, 0)
        .expect("the scope");
    dropped(
        &no_endpoint.sent_by_the_fabric(&packet, VNI),
        reason::UNKNOWN_SOURCE,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_host_that_is_no_endpoint_sends_nothing_into_the_fabric() {
    let mut kernel = Kernel::connected();
    kernel.learn(([0, 0, 0, 0], 0), &[way(FAR, FAR_ROUTER)]);
    let mut everything = rules(&[]);
    everything.verdict = verdict::EVERYTHING;
    kernel.scoped_egress(SENDER, everything);
    dropped(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender(BEYOND, 443)),
        reason::NOT_REACHED,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_the_fabric_sends_reaches_the_net_of_its_scope_here_or_is_sent_on_once() {
    let mut kernel = Kernel::endpoint();
    let here = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4(BEYOND, NEIGHBOUR, protocol::TCP, &tcp(443, 40000)),
    );
    let run = kernel.sent_by_the_fabric(&here, VNI);
    redirected(&run, SCOPED_NEIGHBOUR_TAP);
    delivered_as_from_the_gateway(&run, &here, NEIGHBOUR);

    let there = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4(BEYOND, REMOTE, protocol::TCP, &tcp(443, 40000)),
    );
    let run = kernel.sent_by_the_fabric(&there, VNI);
    wrapped_to(&run, OTHER_WORKER, wrapped::FABRIC);
    assert_eq!(run.packet[..6], scope::hardware(VNI));
    assert_eq!(run.packet[6..], there[6..]);

    dropped(
        &kernel.sent_by_the_fabric(&here, VNI + 1),
        reason::UNKNOWN_SCOPE,
    );
    let nobody = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4(BEYOND, [10, 0, 0, 99], protocol::TCP, &tcp(443, 40000)),
    );
    dropped(&kernel.sent_by_the_fabric(&nobody, VNI), reason::NO_ROUTE);
    let to_the_host = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4(BEYOND, GATEWAY, protocol::UDP, &udp(5353, 53, &[0; 12])),
    );
    dropped(
        &kernel.sent_by_the_fabric(&to_the_host, VNI),
        reason::NO_ROUTE,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_another_worker_sent_on_from_the_fabric_is_given_here_or_dropped() {
    let mut kernel = Kernel::endpoint();
    let packet = wrapped_in(VNI, BEYOND, NEIGHBOUR);
    let run = kernel.sent_by_another_host(&packet, OTHER_WORKER, wrapped::FABRIC);
    redirected(&run, SCOPED_NEIGHBOUR_TAP);
    dropped(
        &kernel.sent_by_another_host(
            &wrapped_in(VNI, BEYOND, REMOTE),
            OTHER_WORKER,
            wrapped::FABRIC,
        ),
        reason::SENT_ON_TWICE,
    );
    dropped(
        &kernel.sent_by_another_host(&packet, INGRESS, wrapped::FABRIC),
        reason::UNKNOWN_SOURCE,
    );
    dropped(
        &kernel.sent_by_another_host(
            &wrapped_packet(BEYOND, NEIGHBOUR),
            OTHER_WORKER,
            wrapped::FABRIC,
        ),
        reason::UNKNOWN_SOURCE,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn two_networks_of_one_routed_network_on_one_worker_never_seek_their_own_range_in_the_fabric() {
    let mut kernel = Kernel::endpoint();
    LpmTrie::<_, Range, u64>::try_from(kernel.ebpf.map_mut(names::RANGES).expect("the map"))
        .expect("a trie")
        .insert(
            &Key::new(
                32 + 24,
                Range {
                    vni: VNI,
                    address: [10, 0, 1, 0],
                },
            ),
            &CONNECTED_OTHER,
            0,
        )
        .expect("the other network's range");
    for address in [FOREIGN, NEIGHBOUR] {
        kernel
            .hash::<Address, Net>(names::NETS)
            .remove(&address)
            .expect("the cluster's net of that address");
    }
    kernel.learn(([10, 0, 0, 0], 24), &[way(FAR, FAR_ROUTER)]);
    kernel.learn(([10, 0, 1, 0], 24), &[way(NEARER, NEARER_ROUTER)]);

    dropped(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender([10, 0, 0, 77], 22)),
        reason::NO_ROUTE,
    );
    redirected(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender(NEIGHBOUR, 22)),
        SCOPED_NEIGHBOUR_TAP,
    );
    into_the_fabric(
        &kernel.sent_by_the_connected_machine(&tcp_from_sender(FOREIGN, 22)),
        NEARER,
        NEARER_ROUTER,
    );

    kernel
        .hash::<u32, Scoped>(names::SCOPED_TAPS)
        .insert(&LOOPBACK, &scoped(FOREIGN), 0)
        .expect("the other network's machine on this tap");
    kernel
        .hash::<Scoped, Net>(names::SCOPED_NETS)
        .insert(&scoped(FOREIGN), &here(CONNECTED_OTHER, LOOPBACK), 0)
        .expect("its net");
    let mut everything = rules(&[]);
    everything.verdict = verdict::EVERYTHING;
    kernel.scoped_egress(FOREIGN, everything);
    let from_the_other =
        |destination: Address| from_machine(FOREIGN, destination, protocol::TCP, &tcp(40000, 22));
    dropped(
        &kernel.sent_by_the_connected_machine(&from_the_other([10, 0, 1, 77])),
        reason::NO_ROUTE,
    );
    into_the_fabric(
        &kernel.sent_by_the_connected_machine(&from_the_other([10, 0, 0, 77])),
        FAR,
        FAR_ROUTER,
    );
    into_the_fabric(
        &kernel.sent_by_the_connected_machine(&from_the_other(NEIGHBOUR)),
        FAR,
        FAR_ROUTER,
    );
}

/// The value of the DHCP option `wanted` in an answer the programs wrote.
fn option_of(answer: &[u8], wanted: u8) -> Option<Vec<u8>> {
    const OPTIONS: usize = 14 + 20 + 8 + 236 + 4;
    let mut at = OPTIONS;
    while let Some(&code) = answer.get(at) {
        match code {
            255 => return None,
            0 => at += 1,
            code => {
                let length = usize::from(answer[at + 1]);
                if code == wanted {
                    return Some(answer[at + 2..at + 2 + length].to_vec());
                }
                at += 2 + length;
            }
        }
    }
    None
}

/// The DHCP options of an answer the programs wrote, by their codes.
fn options_of(answer: &[u8]) -> Vec<u8> {
    const OPTIONS: usize = 14 + 20 + 8 + 236 + 4;
    const PAD: u8 = 0;
    const END: u8 = 255;
    let mut codes = Vec::new();
    let mut at = OPTIONS;
    while let Some(&code) = answer.get(at) {
        match code {
            END => break,
            PAD => at += 1,
            code => {
                codes.push(code);
                at += 2 + usize::from(answer[at + 1]);
            }
        }
    }
    codes
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machine_of_a_connected_network_is_offered_its_way_to_the_gateway_and_the_gateway_for_names() {
    const DOMAIN_NAME_SERVER: u8 = 6;
    const ROUTER: u8 = 3;
    let discover = |sender: Address| {
        let mut question = vec![0u8; 240];
        question[0] = 1;
        question[1] = 1;
        question[2] = 6;
        question[28..34].copy_from_slice(&hardware(sender));
        question[236..240].copy_from_slice(&[99, 130, 83, 99]);
        question.extend_from_slice(&[53, 1, 1, 255]);
        frame(
            [0xff; 6],
            hardware(sender),
            ETHERNET_IPV4,
            &ipv4(
                UNSPECIFIED,
                [255; 4],
                protocol::UDP,
                &udp(68, 67, &question),
            ),
        )
    };
    let mut own = Kernel::new();
    let offered = own.sent_by_the_machine(&discover(SENDER));
    assert_eq!(offered.trace.reason, reason::DHCP);
    assert!(options_of(&offered.packet).contains(&DOMAIN_NAME_SERVER));
    let mut kernel = Kernel::connected();
    let run = kernel.sent_by_the_connected_machine(&discover(SENDER));
    assert_eq!(run.trace.reason, reason::DHCP);
    let options = options_of(&run.packet);
    assert!(options.contains(&ROUTER), "{options:?}");
    assert_eq!(
        option_of(&run.packet, DOMAIN_NAME_SERVER),
        Some(GATEWAY.to_vec()),
        "the gateway, which answers names in its own routed network"
    );
    const SUBNET_MASK: u8 = 1;
    const CLASSLESS_ROUTES: u8 = 121;
    assert_eq!(
        option_of(&run.packet, SUBNET_MASK),
        Some(vec![255; 4]),
        "alone on its link"
    );
    let mut routes = vec![32];
    routes.extend(GATEWAY);
    routes.extend([0, 0, 0, 0, 0]);
    routes.extend(GATEWAY);
    assert_eq!(
        option_of(&run.packet, CLASSLESS_ROUTES),
        Some(routes),
        "the gateway on the link, and every address by it"
    );
    assert_eq!(
        option_of(&offered.packet, SUBNET_MASK),
        Some(vec![255, 192, 0, 0])
    );
    assert_eq!(option_of(&offered.packet, CLASSLESS_ROUTES), None);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_the_fabric_a_broadcast_reaches_nobody_and_a_fragment_reaches_its_net_as_it_came() {
    let mut kernel = Kernel::endpoint();
    let broadcast = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4(BEYOND, [255; 4], protocol::UDP, &udp(5353, 9999, &[0; 8])),
    );
    dropped(&kernel.sent_by_the_fabric(&broadcast, VNI), reason::NODE);
    let group = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4(
            BEYOND,
            [224, 0, 0, 251],
            protocol::UDP,
            &udp(5353, 5353, &[0; 8]),
        ),
    );
    dropped(&kernel.sent_by_the_fabric(&group, VNI), reason::NODE);
    let clusters_broadcast = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4(
            BEYOND,
            [10, 255, 255, 255],
            protocol::UDP,
            &udp(5353, 9999, &[0; 8]),
        ),
    );
    dropped(
        &kernel.sent_by_the_fabric(&clusters_broadcast, VNI),
        reason::NO_ROUTE,
    );
    let later = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4_fragment(BEYOND, NEIGHBOUR, protocol::UDP, &[0x5a; 64], 0x0010),
    );
    let run = kernel.sent_by_the_fabric(&later, VNI);
    redirected(&run, SCOPED_NEIGHBOUR_TAP);
    delivered_as_from_the_gateway(&run, &later, NEIGHBOUR);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn only_what_a_far_endpoint_of_the_fabric_sends_is_taken() {
    let packet = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4(BEYOND, NEIGHBOUR, protocol::TCP, &tcp(443, 40000)),
    );
    let from = |kernel: &mut Kernel, sender: Address| {
        let mut context = SkBuff::default();
        context.cb[0] = u32::from_be_bytes(sender);
        context.cb[1] = VNI;
        context.cb[2] = u32::from_be_bytes(ENDPOINT);
        kernel.run(Program::FromTheFabric, &packet, &context)
    };
    let mut kernel = Kernel::endpoint();
    redirected(&from(&mut kernel, FAR), SCOPED_NEIGHBOUR_TAP);
    for stranger in [[203, 0, 113, 99], SENDER, OTHER_WORKER, NEARER] {
        dropped(&from(&mut kernel, stranger), reason::NOT_AN_ENDPOINT);
    }
    kernel
        .hash::<Address, u8>(virtax_fabric_maps::ENDPOINTS)
        .remove(&FAR)
        .expect("the far endpoint was there");
    dropped(&from(&mut kernel, FAR), reason::NOT_AN_ENDPOINT);
}

const NAMES_DEVICE: u32 = 48;

impl Kernel {
    /// Gives the routed network [`VNI`] its device for names, at
    /// `device`, as the worker does for one with a net here.
    fn names_at(&mut self, device: u32) {
        self.hash::<u32, u32>(names::NAMES_DEVICES)
            .insert(&VNI, &device, 0)
            .expect("the device");
        self.hash::<u32, u32>(names::NAMES_SCOPES)
            .insert(&device, &VNI, 0)
            .expect("its scope");
    }

    fn sent_by_the_names(&mut self, packet: &[u8]) -> Run {
        let context = SkBuff {
            ifindex: LOOPBACK,
            ..SkBuff::default()
        };
        self.run(Program::FromTheNames, packet, &context)
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_question_for_names_of_a_connected_net_goes_to_its_routed_networks_device_alone() {
    let mut kernel = Kernel::connected();
    kernel.names_at(NAMES_DEVICE);
    for question in [
        from_machine(SENDER, GATEWAY, protocol::UDP, &udp(5353, 53, &[0; 12])),
        from_machine(SENDER, GATEWAY, protocol::TCP, &tcp(40000, 53)),
    ] {
        let run = kernel.sent_by_the_connected_machine(&question);
        redirected(&run, NAMES_DEVICE);
        assert_eq!(run.packet[..6], hardware(GATEWAY));
        assert_eq!(run.packet[6..], question[6..]);
    }
    for elsewhere in [
        from_machine(SENDER, GATEWAY, protocol::UDP, &udp(5353, 67, &[0; 12])),
        from_machine(SENDER, GATEWAY, protocol::TCP, &tcp(40000, 80)),
        tcp_from_sender(SERVICE, 53),
    ] {
        let run = kernel.sent_by_the_connected_machine(&elsewhere);
        assert_eq!(run.action, DROPPED, "only names, and only at the gateway");
        assert_ne!(run.trace.ifindex, NAMES_DEVICE);
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_leaves_a_names_device_reaches_the_net_of_its_routed_network_here_alone() {
    let mut kernel = Kernel::connected();
    kernel.names_at(LOOPBACK);
    let answer = |to: Address| {
        frame(
            [0xff; 6],
            hardware(GATEWAY),
            ETHERNET_IPV4,
            &ipv4(GATEWAY, to, protocol::UDP, &udp(53, 5353, &[0; 12])),
        )
    };
    let run = kernel.sent_by_the_names(&answer(NEIGHBOUR));
    redirected(&run, SCOPED_NEIGHBOUR_TAP);
    delivered_as_from_the_gateway(&run, &answer(NEIGHBOUR), NEIGHBOUR);
    dropped(
        &kernel.sent_by_the_names(&answer(REMOTE)),
        reason::NOT_AN_ANSWER,
    );
    dropped(
        &kernel.sent_by_the_names(&answer([10, 0, 0, 99])),
        reason::NOT_AN_ANSWER,
    );
    let forged = frame(
        [0xff; 6],
        hardware(GATEWAY),
        ETHERNET_IPV4,
        &ipv4(SERVICE, NEIGHBOUR, protocol::UDP, &udp(53, 5353, &[0; 12])),
    );
    dropped(&kernel.sent_by_the_names(&forged), reason::NOT_AN_ANSWER);
    kernel
        .hash::<u32, u32>(names::NAMES_SCOPES)
        .remove(&LOOPBACK)
        .expect("the scope was there");
    dropped(
        &kernel.sent_by_the_names(&answer(NEIGHBOUR)),
        reason::NOT_AN_ANSWER,
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn from_the_fabric_a_packet_larger_than_a_machines_frames_reaches_its_net_whole() {
    let mut kernel = Kernel::endpoint();
    let large = frame(
        ROUTER,
        FAR_ROUTER,
        ETHERNET_IPV4,
        &ipv4(
            BEYOND,
            NEIGHBOUR,
            protocol::UDP,
            &udp(5353, 9999, &[0x5a; 2000]),
        ),
    );
    let run = kernel.sent_by_the_fabric(&large, VNI);
    redirected(&run, SCOPED_NEIGHBOUR_TAP);
    delivered_as_from_the_gateway(&run, &large, NEIGHBOUR);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_frame_too_short_for_an_ip_header_is_dropped_as_short() {
    let mut kernel = Kernel::new();
    let truncated = frame(
        hardware(GATEWAY),
        hardware(SENDER),
        ETHERNET_IPV4,
        &[0x45; 4],
    );
    let context = SkBuff {
        ifindex: LOOPBACK,
        ..SkBuff::default()
    };
    match kernel.tried(Program::AtTheMachine, &truncated, &context) {
        Ok(run) => dropped(&run, reason::SHORT),
        Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
            eprintln!(
                "this kernel's test runner takes no IPv4 frame this short ({error}): not tried here"
            );
        }
        Err(error) => panic!("BPF_PROG_TEST_RUN: {error}"),
    }
}
