//! A single node's host: the card hands what arrives for a port the ingress
//! node has across into the ingress node's namespace, and what that
//! namespace answers from the public address leaves by the card.

#![no_std]
#![no_main]
#![expect(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "aya's program macros hand the kernel's context pointer to a safe function"
)]

use aya_ebpf::bindings::TC_ACT_SHOT;
use aya_ebpf::bindings::tcx_action_base::TCX_NEXT;
use aya_ebpf::helpers::{bpf_redirect_neigh, bpf_redirect_peer};
use aya_ebpf::macros::{classifier, map};
use aya_ebpf::maps::{Array, HashMap};
use aya_ebpf::programs::TcContext;
use virtax_network_maps::{Address, Hardware, SingleNodeConfig, most, protocol, single_node_port};

#[map(name = "VIRTAX_SINGLE_NODE_CONFIG")]
static CONFIG: Array<SingleNodeConfig> = Array::pinned(1, 0);

#[map(name = "VIRTAX_SINGLE_NODE_PORTS")]
static PORTS: HashMap<u32, u8> = HashMap::pinned(most::SINGLE_NODE_PORTS, 0);

const IPV4: [u8; 2] = [0x08, 0x00];
const ETHERNET: usize = 14;
const KIND: usize = 12;
const FRAGMENT_OFFSET: u16 = 0x1fff;
/// An IPv4 header's fixed part, with no options.
const MINIMUM_HEADER: usize = 20;

#[repr(C)]
#[derive(Clone, Copy)]
struct Ipv4 {
    version_length: u8,
    service: u8,
    length: [u8; 2],
    identification: [u8; 2],
    fragment: [u8; 2],
    ttl: u8,
    protocol: u8,
    checksum: [u8; 2],
    source: Address,
    destination: Address,
}

fn config() -> Option<&'static SingleNodeConfig> {
    CONFIG.get(0)
}

fn ipv4(ctx: &TcContext) -> Option<Ipv4> {
    let kind: [u8; 2] = ctx.load(KIND).ok()?;
    if kind != IPV4 {
        return None;
    }
    ctx.load(ETHERNET).ok()
}

/// On the card's ingress: a packet for the public address and a port in the
/// set goes into the ingress node's namespace as it came, but for the
/// hardware address it is for, which becomes the namespace's end of the
/// veth so that the node's own listeners take it. So does an ICMP error to
/// the address about a flow the ingress node answers (the packet it quotes
/// is from the address and a port in the set): fragmentation needed above
/// all, without which the path's MTU is never learned. Anything else is the
/// host's. A fragment after the first carries no port and stays the host's.
#[classifier]
pub fn to_the_ingress(ctx: TcContext) -> i32 {
    let Some(config) = config() else {
        return TCX_NEXT;
    };
    let Some(ip) = ipv4(&ctx) else {
        return TCX_NEXT;
    };
    if ip.destination != config.address || ip.version_length >> 4 != 4 {
        return TCX_NEXT;
    }
    if u16::from_be_bytes(ip.fragment) & FRAGMENT_OFFSET != 0 {
        return TCX_NEXT;
    }
    let header = usize::from(ip.version_length & 0x0f) * 4;
    // A header shorter than its fixed part is no packet: refused, as the
    // edge refuses it.
    if header < MINIMUM_HEADER {
        return TC_ACT_SHOT;
    }
    let Some(key) = handed(&ctx, &ip, header, config.address) else {
        return TCX_NEXT;
    };
    // SAFETY: the value is read and not kept past the program's run.
    if unsafe { PORTS.get(&key) }.is_none() {
        return TCX_NEXT;
    }
    let peer: Hardware = config.peer;
    if ctx.store(0, &peer, 0).is_err() {
        return TC_ACT_SHOT;
    }
    // SAFETY: bpf_redirect_peer only records where the packet goes once the program returns.
    unsafe { bpf_redirect_peer(config.veth, 0) as i32 }
}

/// ICMP's errors that quote the packet they are about.
const UNREACHABLE: u8 = 3;
const TIME_EXCEEDED: u8 = 11;
const PARAMETER_PROBLEM: u8 = 12;
/// An ICMP error's own header, before the packet it quotes.
const ICMP_HEADER: usize = 8;

/// The key in the set of what `ip` is for: its protocol and destination
/// port; for an ICMP error, the protocol and source port of the packet it
/// quotes, when that packet left from `address`.
fn handed(ctx: &TcContext, ip: &Ipv4, header: usize, address: Address) -> Option<u32> {
    let at = ETHERNET + header;
    match ip.protocol {
        protocol::TCP | protocol::UDP => {
            let port: [u8; 2] = ctx.load(at + 2).ok()?;
            Some(single_node_port(ip.protocol, u16::from_be_bytes(port)))
        }
        protocol::ICMP => {
            let kind: u8 = ctx.load(at).ok()?;
            if !matches!(kind, UNREACHABLE | TIME_EXCEEDED | PARAMETER_PROBLEM) {
                return None;
            }
            let quoted: Ipv4 = ctx.load(at + ICMP_HEADER).ok()?;
            if quoted.source != address
                || (quoted.protocol != protocol::TCP && quoted.protocol != protocol::UDP)
            {
                return None;
            }
            let inner = usize::from(quoted.version_length & 0x0f) * 4;
            if inner < MINIMUM_HEADER {
                return None;
            }
            let port: [u8; 2] = ctx.load(at + ICMP_HEADER + inner).ok()?;
            Some(single_node_port(quoted.protocol, u16::from_be_bytes(port)))
        }
        _ => None,
    }
}

/// On the host's end of the veth: what the ingress node sends from the
/// public address leaves by the card, its next hop found by the host.
/// Anything else from the namespace is the host's to route.
#[classifier]
pub fn from_the_ingress(ctx: TcContext) -> i32 {
    let Some(config) = config() else {
        return TCX_NEXT;
    };
    let Some(ip) = ipv4(&ctx) else {
        return TCX_NEXT;
    };
    if ip.source != config.address {
        return TCX_NEXT;
    }
    // SAFETY: with no parameters bpf_redirect_neigh looks up the next hop itself; it only records where the packet goes.
    unsafe { bpf_redirect_neigh(config.card, core::ptr::null_mut(), 0, 0) as i32 }
}

#[panic_handler]
fn panic(_: &core::panic::PanicInfo) -> ! {
    loop {}
}

#[unsafe(link_section = "license")]
#[unsafe(no_mangle)]
static LICENSE: [u8; 4] = *b"GPL\0";
