use std::io;
use std::net::Ipv4Addr;
use std::path::PathBuf;

use virtax_network_maps::{MOST_BLOCKS, MOST_NAME_SERVERS, MOST_RULES};

use crate::{Block, TapName, Transport};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(
        "the pin directory {} is held by another network on this host: two networks over one directory take each other's programs away, so this one does not open; give each node a directory of its own (the ingress node's --pins)",
        path.display()
    )]
    PinsHeld { path: std::path::PathBuf },
    #[error(
        "{what} are {spans}, more than the {most} a single node keeps: give the range fewer spans"
    )]
    TooManySpans {
        what: &'static str,
        spans: usize,
        most: usize,
    },
    #[error(
        "the pinned map {map} is of another shape than this build's (its {property} is {actual}, not {expected}): the host's speaker made it or keeps it, so the worker does not make it anew; a speaker and a worker of one build agree on it"
    )]
    SpeakersMap {
        map: String,
        property: &'static str,
        expected: u64,
        actual: u64,
    },
    #[error(
        "the single node's pinned map {map} is of another shape than this build's (its {property} is {actual}, not {expected}): `single-node up` made it and the host's programs share it, so the worker does not make it anew; run `single-node up` of this build"
    )]
    SingleNodeMap {
        map: String,
        property: &'static str,
        expected: u64,
        actual: u64,
    },
    #[error("{0} is not the number of a routed network: a whole number from 1 to 16777215")]
    NotAVni(u32),
    #[error("{0:?} is not a device name: 1 to 15 visible characters, none of them / : \" or \\")]
    DeviceName(String),
    #[error("a block's prefix length is at most 32, not {0}")]
    Prefix(u8),
    #[error("{0:?} is not an IPv4 block, an address and a prefix length such as 10.64.0.0/10")]
    Block(String),
    #[error("the gateway {gateway} is not a host address of the machines' range {addresses}")]
    Gateway { gateway: Ipv4Addr, addresses: Block },
    #[error(
        "a span of ports goes from a port to the same or a later one, from 1, not {from} to {to}"
    )]
    Ports { from: u16, to: u16 },
    #[error("at most {MOST_NAME_SERVERS} name servers, not {0}")]
    NameServers(usize),
    #[error("{0} blocks have their answers leave from the worker, at most {MOST_BLOCKS}")]
    AnsweredFrom(usize),
    #[error(
        "a single node's ranges are answered through its ingress node: a range whose answers leave from the worker would send a machine's answer to a machine of this host out of the card"
    )]
    AnsweredFromOnASingleNode,
    #[error("the egress rules of {address} make {entries} entries, at most {MOST_RULES}")]
    Rules { address: Ipv4Addr, entries: usize },
    #[error("the egress of {address} says nothing")]
    EgressUnsaid { address: Ipv4Addr },
    #[error("egress rule {rule} of {address} cannot be read: {why}")]
    RuleNotRead {
        address: Ipv4Addr,
        rule: usize,
        why: String,
    },
    #[error("public ports are carried only where the settings have an edge")]
    NoEdge,
    #[error(
        "public port {address}:{port} ({protocol:?}) lets in {blocks} blocks, at most {MOST_BLOCKS}"
    )]
    Blocks {
        address: Ipv4Addr,
        port: u16,
        protocol: Transport,
        blocks: usize,
    },
    #[error("public port {address}:{port} ({protocol:?}) is given twice")]
    PublicTwice {
        address: Ipv4Addr,
        port: u16,
        protocol: Transport,
    },
    #[error("there is no tap {0}")]
    NoTap(TapName),
    #[error("there is no net {0} to move")]
    NoNet(Ipv4Addr),
    #[error("net {0} is not moved to another worker at this worker's own address")]
    MovedHere(Ipv4Addr),
    #[error(
        "the tunnel to the fabric was not made: another VXLAN device on UDP 4789 may hold the port"
    )]
    FabricPort,
    #[error("this host is an endpoint of the fabric with no link to it")]
    NoLinks,
    #[error(
        "net {address} of the routed network {vni} has no tap here: the kernel refused the program for nets of connected networks"
    )]
    NoConnectedScopes { vni: crate::Vni, address: Ipv4Addr },
    #[error("there is no device {0}")]
    NoDevice(String),
    #[error("{0} is not on the kernel's file system for packet programs (bpf)")]
    NotBpf(PathBuf),
    #[error("the packet programs have no map {0}")]
    NoMap(&'static str),
    #[error("the packet programs have no program {0}")]
    NoProgram(&'static str),
    #[error("loading the packet programs")]
    Load(#[source] aya::EbpfError),
    #[error("program {name}")]
    Program {
        name: &'static str,
        #[source]
        source: aya::programs::ProgramError,
    },
    #[error("map {name}")]
    Map {
        name: &'static str,
        #[source]
        source: aya::maps::MapError,
    },
    #[error("{what} cannot be kept from the machines in {name}, so a machine could reach it")]
    NotKept {
        name: &'static str,
        what: String,
        #[source]
        source: aya::maps::MapError,
    },
    #[error("the link at {path}")]
    Link {
        path: PathBuf,
        #[source]
        source: aya::programs::links::LinkError,
    },
    #[error("pinning the link at {path}")]
    Pin {
        path: PathBuf,
        #[source]
        source: aya::pin::PinError,
    },
    #[error("netlink: {action}")]
    Netlink {
        action: String,
        #[source]
        source: io::Error,
    },
    #[error("{action} {path}")]
    File {
        action: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("nftables: {0}")]
    Nft(String),
    #[error("{action} the tap {tap}")]
    Tap {
        action: &'static str,
        tap: TapName,
        #[source]
        source: io::Error,
    },
}
