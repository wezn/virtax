#![no_std]

pub const GENEVE_PORT: u16 = 6082;

/// Where a fabric's tunnel endpoints take what is wrapped for a routed
/// network.
pub const VXLAN_PORT: u16 = 4789;

/// The largest IP packet a machine sends and a wrapped packet carries, on
/// every node: the underlay's 1,500 bytes less the wrapping. Workers and
/// ingress nodes judge by it whether a packet fits an option, so they must
/// all use this one value.
pub const MTU: u16 = 1450;

/// The largest TCP segment a machine sends on its own net: its IP packets
/// less the IP and TCP headers. A cap on what callers offer at or above it
/// changes nothing a machine sends, so none is set.
pub const LARGEST_SEGMENT: u16 = MTU - 40;

pub const PIN_DIRECTORY: &str = "/sys/fs/bpf/virtax-net";

/// Where a single node's host pins its two programs and their maps: the
/// card's, which hands the ports the ingress node has across into its
/// namespace, and the veth's, which sends what it answers out of the card.
pub const SINGLE_NODE_PIN_DIRECTORY: &str = "/sys/fs/bpf/virtax-single-node";

/// What the host's programs are told: the public address, the host's end of
/// the veth (whose peer is the ingress node's), the card, and the hardware
/// address of the ingress node's end, which a packet handed across is given.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SingleNodeConfig {
    pub address: Address,
    pub veth: u32,
    pub card: u32,
    pub peer: Hardware,
    pub _pad: [u8; 2],
    /// How many of `given` and of `added` are said.
    pub spans: u32,
    pub added_spans: u32,
    /// The range's spans of ports: the only ports, with the node's own 53, 80
    /// and 443, that the host hands across; the rest are the host's whatever
    /// the cluster gives out.
    pub given: [PortSpan; MOST_SPANS],
    /// What `single-node up` added to the host's reserved ports, and so what
    /// `single-node down` takes out again: what the operator reserved before
    /// stays.
    pub added: [PortSpan; MOST_SPANS],
}

/// The most spans a single node's range, or what `up` reserved of it, has.
pub const MOST_SPANS: usize = 32;

/// A span of ports, both ends in it.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PortSpan {
    pub low: u16,
    pub high: u16,
}

/// The key of a port the host hands across: its protocol and its number.
pub const fn single_node_port(protocol: u8, port: u16) -> u32 {
    (protocol as u32) << 16 | port as u32
}

pub type Address = [u8; 4];
pub type Hardware = [u8; 6];

pub const fn hardware(address: Address) -> Hardware {
    [0x02, 0x00, address[0], address[1], address[2], address[3]]
}

/// A net's scope as the programs keep it: the number of the routed network
/// its network is connected to, or [`CLUSTER`](scope::CLUSTER) for the
/// cluster's own, which is never a routed network's number.
pub mod scope {
    pub const CLUSTER: u32 = 0;
    pub const MOST: u32 = 0x00ff_ffff;

    /// The first three bytes of the inner destination of a packet wrapped
    /// as [`SCOPED`](super::wrapped::SCOPED) or
    /// [`SCOPED_SENT_ON`](super::wrapped::SCOPED_SENT_ON); the last three are
    /// the routed network's number. Under any other kind the inner
    /// destination is never read for a scope.
    pub const MARK: [u8; 3] = [0x06, 0x00, 0x00];

    pub const fn hardware(vni: u32) -> super::Hardware {
        let number = vni.to_be_bytes();
        [MARK[0], MARK[1], MARK[2], number[1], number[2], number[3]]
    }

    /// The routed network a wrapped packet's inner destination names, or
    /// [`CLUSTER`] when it names none.
    pub const fn of(destination: super::Hardware) -> u32 {
        if destination[0] == MARK[0] && destination[1] == MARK[1] && destination[2] == MARK[2] {
            u32::from_be_bytes([0, destination[3], destination[4], destination[5]])
        } else {
            CLUSTER
        }
    }
}

/// An address within a routed network: what finds a net of a connected
/// network. A net of the cluster's own is found by its address alone.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Scoped {
    pub vni: u32,
    pub address: Address,
}

pub mod wrapped {
    pub const NORMAL: u32 = 1;
    pub const SENT_ON: u32 = 2;
    pub const PUBLIC: u32 = 3;
    pub const LEFT: u32 = 4;
    /// For a net of a connected network, its scope in the inner destination
    /// ([`scope::MARK`](super::scope::MARK)): as [`NORMAL`] in that scope.
    pub const SCOPED: u32 = 5;
    /// As [`SENT_ON`] in the scope the inner destination names.
    pub const SCOPED_SENT_ON: u32 = 6;
    /// Sent on once from the fabric, by a worker that does not have the net,
    /// to the one that has it, in the scope the inner destination names:
    /// given to the net there or dropped.
    pub const FABRIC: u32 = 7;

    /// The kind a packet for a net of the scope `vni` is wrapped as, for
    /// what it would be wrapped as in the cluster's own.
    pub const fn in_scope(kind: u32, vni: u32) -> u32 {
        match (vni, kind) {
            (super::scope::CLUSTER, kind) => kind,
            (_, SENT_ON) => SCOPED_SENT_ON,
            (_, FABRIC) => FABRIC,
            (_, _) => SCOPED,
        }
    }
}

/// The Geneve option a worker adds to a public packet it sends on to the
/// worker a machine moved to: the ingress node the packet came through, so
/// that the flow is entered there with it. Not critical: a program that
/// does not know it ignores it.
pub mod option {
    pub const CLASS: u16 = 0xff01;
    pub const INGRESS: u8 = 1;
    /// The option's data, in four-byte words.
    pub const WORDS: u8 = 1;
    /// The Geneve option an ingress node adds, alone, to what arrives at a
    /// public port whose range's answers leave from the workers: the public
    /// port's address and port, which the worker sends the answers out under.
    /// A worker that does not know it ignores it (it reads an option only
    /// when it is the one of [`INGRESS`] alone).
    pub const PUBLIC: u8 = 2;
    /// The public option's data, in four-byte words: address, port, two
    /// bytes of padding.
    pub const PUBLIC_WORDS: u8 = 2;
    /// The bytes the public option adds to a wrapped packet: its header and
    /// its data.
    pub const PUBLIC_BYTES: u16 = 4 + 4 * PUBLIC_WORDS as u16;

    /// Whether an IP packet of `length` bytes fits a network of `mtu`
    /// wrapped with the public option. The ingress node adds the option only
    /// to a packet that fits; a worker takes a packet that fits and comes
    /// without it as from a port whose answers do not leave from the worker.
    pub const fn public_fits(length: u16, mtu: u16) -> bool {
        length as u32 + PUBLIC_BYTES as u32 <= mtu as u32
    }
}

/// What this host is in the fabric, for the programs: the tunnel device to
/// the fabric, its endpoint, and the hardware address it writes as the
/// sender inside what it wraps. A device of 0 is no endpoint: nothing is
/// sent into the fabric.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fabric {
    pub device: u32,
    pub endpoint: Address,
    pub router: Hardware,
    pub _pad: [u8; 2],
}

/// The range of a connected network, within its scope: what a net of it
/// never seeks in the fabric.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Range {
    pub vni: u32,
    pub address: Address,
}

pub mod place {
    pub const HERE: u8 = 1;
    pub const THERE: u8 = 2;
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Net {
    pub network: u64,
    pub at: u64,
    pub place: u32,
    pub kind: u8,
    pub moved: u8,
    pub _pad: [u8; 2],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tap {
    pub address: Address,
}

pub mod host {
    pub const THIS: u8 = 1;
    pub const WORKER: u8 = 2;
    pub const INGRESS: u8 = 3;
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Host {
    pub underlay: Address,
    pub kind: u8,
    pub _pad: [u8; 3],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PortKey {
    pub address: Address,
    pub port: [u8; 2],
    pub protocol: u8,
    pub _pad: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FlowKey {
    pub machine: Address,
    pub caller: Address,
    pub machine_port: [u8; 2],
    pub caller_port: [u8; 2],
    pub protocol: u8,
    pub _pad: [u8; 3],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Through {
    pub ingress: Address,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Left {
    pub worker: Address,
    pub _pad: [u8; 4],
    pub until: u64,
}

pub const MOST_BLOCKS: usize = 16;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Block {
    pub address: Address,
    pub mask: Address,
}

/// Blocks of addresses: the first `count` of `blocks`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Blocks {
    pub count: u8,
    pub _pad: [u8; 3],
    pub blocks: [Block; MOST_BLOCKS],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Public {
    pub address: Address,
    pub port: [u8; 2],
    pub everyone: u8,
    pub count: u8,
    pub from: [Block; MOST_BLOCKS],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Back {
    pub address: Address,
    pub port: [u8; 2],
    pub _pad: [u8; 2],
}

pub mod verdict {
    pub const EVERYTHING: u8 = 1;
    pub const NOTHING: u8 = 2;
    pub const RULES: u8 = 3;
}

pub mod protocol {
    pub const ANY: u8 = 0;
    pub const ICMP: u8 = 1;
    pub const TCP: u8 = 6;
    pub const UDP: u8 = 17;
}

pub const MOST_RULES: usize = 32;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rule {
    pub block: Block,
    pub first: u16,
    pub last: u16,
    pub protocol: u8,
    pub allow: u8,
    pub _pad: [u8; 2],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Egress {
    pub verdict: u8,
    pub count: u8,
    pub _pad: [u8; 2],
    pub rules: [Rule; MOST_RULES],
}

pub const MOST_NAME_SERVERS: usize = 4;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    pub gateway: Address,
    pub mask: Address,
    pub this: Address,
    pub underlay: Address,
    pub tunnel: u32,
    pub device: u32,
    pub mtu: u16,
    pub servers: u8,
    pub flags: u8,
    pub name_servers: [Address; MOST_NAME_SERVERS],
}

pub mod flags {
    pub const TRACE: u8 = 1;
}

pub mod names {
    pub const SINGLE_NODE_CONFIG: &str = "VIRTAX_SINGLE_NODE_CONFIG";
    pub const SINGLE_NODE_PORTS: &str = "VIRTAX_SINGLE_NODE_PORTS";
    pub const NETS: &str = "VIRTAX_NETS";
    pub const TAPS: &str = "VIRTAX_TAPS";
    pub const HOSTS: &str = "VIRTAX_HOSTS";
    pub const UNDERLAYS: &str = "VIRTAX_UNDER";
    pub const SERVICES: &str = "VIRTAX_SERVICES";
    /// The addresses of the cluster's nodes, each the address its programs
    /// listen on in the network between the hosts, and this host's own
    /// addresses, each marked with the bits of [`node`](super::node): a
    /// machine opens nothing to them.
    pub const NODES: &str = "VIRTAX_NODES";
    /// What this node opened to machines: each flow, kept by the node that
    /// opened it, so that a machine's answers pass only to what was opened,
    /// wherever the machine moves.
    pub const BY_NODES: &str = "VIRTAX_BY_NODES";
    /// How many flows [`BY_NODES`] was ever given: once it is more than the
    /// map holds, each new one put out the least recently used.
    pub const BY_NODES_MADE: &str = "VIRTAX_BY_MADE";
    /// The ranges wider than one address that the host's local table
    /// delivers here, outside the blocks the programs take for the host's
    /// own anyway: a machine reaches none of their addresses.
    pub const WIDE: &str = "VIRTAX_WIDE";
    /// How many ranges [`WIDE`] holds: while none, it is not looked up.
    pub const WIDE_HELD: &str = "VIRTAX_WIDE_N";
    /// The nets of connected networks, by [`Scoped`](super::Scoped).
    pub const SCOPED_NETS: &str = "VIRTAX_SNETS";
    /// The taps of nets of connected networks: each one's routed network and
    /// address. A tap is in this map or in [`TAPS`], never in both.
    pub const SCOPED_TAPS: &str = "VIRTAX_STAPS";
    pub const SCOPED_SEEN: &str = "VIRTAX_SSEEN";
    pub const SCOPED_EGRESS: &str = "VIRTAX_SEGRESS";
    /// The routed networks the cluster's networks are connected to: what
    /// arrives from the fabric under any other number is dropped.
    pub const SCOPES: &str = "VIRTAX_SCOPES";
    /// The ranges of connected networks, by [`Range`](super::Range): each
    /// one's network.
    pub const RANGES: &str = "VIRTAX_RANGES";
    pub const FABRIC: &str = "VIRTAX_FABRIC";
    /// For each routed network with a net on this worker, the device its
    /// machines' questions for names are handed to.
    pub const NAMES_DEVICES: &str = "VIRTAX_NDEVS";
    /// For each such device, its routed network: what an answer leaving by it
    /// is for.
    pub const NAMES_SCOPES: &str = "VIRTAX_NSCOPE";
    pub const FLOWS: &str = "VIRTAX_FLOWS";
    pub const PUBLIC: &str = "VIRTAX_PUBLIC";
    pub const ENTERED: &str = "VIRTAX_ENTERED";
    pub const OPENED: &str = "VIRTAX_OPENED";
    pub const LEFT: &str = "VIRTAX_LEFT";
    pub const EGRESS: &str = "VIRTAX_EGRESS";
    pub const SEEN: &str = "VIRTAX_SEEN";
    pub const CONFIG: &str = "VIRTAX_CONFIG";
    pub const TRACE: &str = "VIRTAX_TRACE";
    pub const DROPS: &str = "VIRTAX_DROPS";
    /// On an ingress node: the public ports whose answers leave from the
    /// workers.
    pub const FROM_WORKER: &str = "VIRTAX_FROM_WORKER";
    /// On an ingress node: the largest TCP segment a caller may offer the
    /// machine behind each public port that caps it, in bytes.
    pub const SEGMENTS: &str = "VIRTAX_SEGMENTS";
    /// On a worker: for each caller of a public port whose answers leave
    /// from the workers, the public address and port its answers leave under.
    pub const ANSWERS: &str = "VIRTAX_ANSWERS";
    /// On a worker: the blocks of the ranges of its own configuration whose
    /// answers leave from the workers; no answer leaves under another.
    pub const ANSWERED_FROM: &str = "VIRTAX_ANSWERED_FROM";
}

/// What an address of [`names::NODES`] is, one bit each: the map says both
/// in one lookup.
pub mod node {
    /// A node of the cluster's address in the network between the hosts.
    pub const NODE: u8 = 1;
    /// An address of this host's own, on any of its devices.
    pub const HERE: u8 = 2;
}

pub mod most {
    pub const NETS: u32 = 262_144;
    pub const TAPS: u32 = 16_384;
    pub const HOSTS: u32 = 4_096;
    pub const SERVICES: u32 = 256;
    pub const PORTS: u32 = 65_536;
    pub const FLOWS: u32 = 262_144;
    pub const LEFT: u32 = 65_536;
    pub const BY_NODES: u32 = 1_048_576;
    pub const WIDE: u32 = 1_024;
    pub const SCOPES: u32 = 4_096;
    pub const RANGES: u32 = 4_096;
    pub const NAMES_DEVICES: u32 = 4_096;
    /// Every port of both protocols a single node's address may give out.
    pub const SINGLE_NODE_PORTS: u32 = 131_072;
}

pub mod reason {
    pub const NONE: u32 = 0;
    pub const SHORT: u32 = 1;
    pub const NOT_IPV4: u32 = 2;
    pub const NO_TAP: u32 = 3;
    pub const SPOOFED: u32 = 4;
    pub const ARP: u32 = 5;
    pub const OTHER_NETWORK: u32 = 6;
    pub const UNKNOWN_SOURCE: u32 = 7;
    pub const SENT_ON_TWICE: u32 = 8;
    pub const EGRESS: u32 = 9;
    pub const NO_ROUTE: u32 = 10;
    pub const NOT_WRAPPED: u32 = 11;
    pub const WRAPPING: u32 = 12;
    pub const DHCP: u32 = 13;
    pub const BLOCKED: u32 = 14;
    pub const REWRITING: u32 = 15;
    pub const NOT_LEFT_HERE: u32 = 16;
    /// Not a drop: a public option naming an address outside this worker's
    /// own from-worker ranges, or from no ingress node of the cluster, was
    /// ignored, and the answers go back through the ingress node.
    pub const ANSWER_NOT_OURS: u32 = 17;
    /// Not a drop: a machine's answer that was to leave from the worker
    /// found no resolved route out of its card, and went back through the
    /// ingress node.
    pub const ANSWER_NO_ROUTE: u32 = 18;
    /// A machine opened something to a node of the cluster at the node's own
    /// address, to an address of the host it is on, or to the gateway for
    /// anything but the names the worker answers there.
    pub const NODE: u32 = 19;
    /// A machine opened something whose destination the host's routes could
    /// not be looked up for, so it could not be told from an address of the
    /// host's own.
    pub const UNLOOKED: u32 = 20;
    /// Not a drop: a flow a node opened to a machine was recorded into a
    /// full record, which put out the least recently used flow; a long idle
    /// connection put out so is cut, its answers dropped as `node`.
    pub const EVICTED: u32 = 21;
    /// The reasons that count packets carried back through the ingress node
    /// rather than dropped.
    pub const CARRIED_BACK: [u32; 2] = [ANSWER_NOT_OURS, ANSWER_NO_ROUTE];
    /// A program ran before its settings were written, and dropped what it
    /// was given.
    pub const NO_CONFIG: u32 = 22;
    /// A packet was to be sent on to a device and the kernel refused it.
    pub const NOT_REDIRECTED: u32 = 23;
    /// A machine of a connected network sent to an address nothing the
    /// fabric told this host reaches, or this host has no endpoint.
    pub const NOT_REACHED: u32 = 24;
    /// Something arrived from the fabric under a number no connected network
    /// of the cluster has.
    pub const UNKNOWN_SCOPE: u32 = 25;
    /// Something arrived wrapped the fabric's way from an address that is no
    /// far endpoint the fabric told this host the way to.
    pub const NOT_AN_ENDPOINT: u32 = 26;
    /// A machine of a connected network asked for names, and its routed
    /// network has no device for names here (yet, or one not the worker's).
    pub const NO_NAMES: u32 = 27;
    /// What left a device for names was no answer from the gateway to a net
    /// of its routed network on this worker.
    pub const NOT_AN_ANSWER: u32 = 28;
    /// A machine's packet for a single node's public address, handed across
    /// into the ingress node's namespace as a caller's from outside: no drop,
    /// counted with them so that the hairpin shows beside its refusals.
    pub const HANDED_ACROSS: u32 = 29;
    /// A machine's packet for a single node's public address its egress
    /// rules do not let out.
    pub const NOT_HANDED_ACROSS: u32 = 30;
    /// How many reasons the drops' counts have room for.
    pub const MOST: u32 = 32;

    /// The reason a dropped packet is counted under: its own, or
    /// [`NOT_REDIRECTED`] for a packet the kernel refused to send on, which
    /// was given none.
    pub const fn counted(reason: u32) -> u32 {
        match reason {
            NONE => NOT_REDIRECTED,
            reason => reason,
        }
    }

    /// A reason's name, as the nodes say it.
    pub const fn name(reason: u32) -> &'static str {
        match reason {
            NONE => "none",
            SHORT => "short",
            NOT_IPV4 => "not-ipv4",
            NO_TAP => "no-tap",
            SPOOFED => "spoofed",
            ARP => "arp",
            OTHER_NETWORK => "other-network",
            UNKNOWN_SOURCE => "unknown-source",
            SENT_ON_TWICE => "sent-on-twice",
            EGRESS => "egress",
            NO_ROUTE => "no-route",
            NOT_WRAPPED => "not-wrapped",
            WRAPPING => "wrapping",
            DHCP => "dhcp",
            BLOCKED => "blocked",
            REWRITING => "rewriting",
            NOT_LEFT_HERE => "not-left-here",
            ANSWER_NOT_OURS => "public-port-not-ours",
            ANSWER_NO_ROUTE => "no-route-out-of-the-worker",
            NODE => "node",
            UNLOOKED => "route-not-looked-up",
            EVICTED => "opened-by-a-node-evicted",
            NO_CONFIG => "no-config",
            NOT_REDIRECTED => "not-redirected",
            NOT_REACHED => "not-reached-in-the-fabric",
            UNKNOWN_SCOPE => "unknown-routed-network",
            NOT_AN_ENDPOINT => "not-a-far-endpoint",
            NO_NAMES => "no-names-for-the-routed-network",
            NOT_AN_ANSWER => "not-an-answer-of-names",
            HANDED_ACROSS => "handed-across",
            NOT_HANDED_ACROSS => "not-handed-across",
            _ => "other",
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct Trace {
    pub action: u32,
    pub ifindex: u32,
    pub remote: Address,
    pub wrapped: u32,
    pub reason: u32,
    /// The ingress node a wrapped packet was said to have come through.
    pub ingress: Address,
}

#[cfg(feature = "user")]
mod user {
    use super::{
        Back, Blocks, Config, Egress, Fabric, FlowKey, Host, Left, Net, PortKey, Public, Range,
        Scoped, SingleNodeConfig, Tap, Through, Trace,
    };

    macro_rules! pod {
        ($($t:ty),*) => {$(
            // SAFETY: every type here is repr(C), made of integers and byte arrays only, with every padding byte a named field.
            unsafe impl aya::Pod for $t {}
        )*};
    }

    pod!(
        Net,
        Tap,
        Host,
        PortKey,
        FlowKey,
        Through,
        Left,
        Public,
        Back,
        Egress,
        Config,
        Trace,
        Blocks,
        Scoped,
        Fabric,
        Range,
        SingleNodeConfig
    );
}
