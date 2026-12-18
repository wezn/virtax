//! On a single node a machine may call its own public port on the host's
//! address. The ingress node hands the call back to it from the machine's own
//! address, which the machine's kernel refuses as no caller can have it. So
//! the call reaches the machine from the host's address, as a caller from
//! outside would come, keeping its port; and the machine's answers to that
//! address and port are given its own address back before they go back
//! through the ingress node, which knows the flow by it.

use aya_ebpf::bindings::{BPF_F_MARK_MANGLED_0, BPF_F_PSEUDO_HDR};
use aya_ebpf::programs::TcContext;
use virtax_network_maps::{Address, FlowKey, protocol};

use crate::maps;
use crate::packet::{ETHERNET, Packet, same};

const IP_CHECKSUM: usize = ETHERNET + 10;
const IP_SOURCE: usize = ETHERNET + 12;
const IP_DESTINATION: usize = ETHERNET + 16;
const TCP_CHECKSUM: usize = 16;
const UDP_CHECKSUM: usize = 6;
const ADDRESS_SIZE: u64 = 4;

/// What became of a packet: as it came, or given another address, after
/// which what was read of it must be read again.
pub enum Hairpin {
    Untouched,
    Readdressed,
    Spoilt,
}

/// A call through the ingress node to a machine from the machine's own
/// address and port: given the host's address as its caller.
pub fn called_by_itself(ctx: &TcContext, packet: &Packet) -> Hairpin {
    let Some(host) = maps::single_node_address() else {
        return Hairpin::Untouched;
    };
    if !same(&packet.ip.source, &packet.ip.destination) || packet.ports().is_none() {
        return Hairpin::Untouched;
    }
    readdress(ctx, packet, IP_SOURCE, packet.ip.source, host)
}

/// A machine's answer to the host's address and a port it called itself
/// from through the ingress node: given its own address back, so that it
/// goes back through the ingress node as the flow was entered.
pub fn answered_to_itself(ctx: &TcContext, packet: &Packet, own: Address) -> Hairpin {
    let Some(host) = maps::single_node_address() else {
        return Hairpin::Untouched;
    };
    if !same(&packet.ip.destination, &host) || !same(&packet.ip.source, &own) {
        return Hairpin::Untouched;
    }
    let Some(ports) = packet.ports() else {
        return Hairpin::Untouched;
    };
    let itself = FlowKey {
        machine: packet.ip.source,
        caller: packet.ip.source,
        machine_port: ports.source,
        caller_port: ports.destination,
        protocol: packet.ip.protocol,
        _pad: [0; 3],
    };
    if maps::through(&itself).is_none() {
        return Hairpin::Untouched;
    }
    readdress(ctx, packet, IP_DESTINATION, host, packet.ip.source)
}

/// Puts `new` for `old` at `at`, the source or destination address of a TCP
/// or UDP packet, keeping its checksums as the card or the kernel finishes
/// them.
fn readdress(ctx: &TcContext, packet: &Packet, at: usize, old: Address, new: Address) -> Hairpin {
    let (checksum, mangled) = match packet.ip.protocol {
        protocol::TCP => (TCP_CHECKSUM, 0),
        protocol::UDP => (UDP_CHECKSUM, u64::from(BPF_F_MARK_MANGLED_0)),
        _ => return Hairpin::Untouched,
    };
    let transport = packet.transport_at();
    let (old, new) = (
        u64::from(u32::from_ne_bytes(old)),
        u64::from(u32::from_ne_bytes(new)),
    );
    let rewritten = ctx
        .l3_csum_replace(IP_CHECKSUM, old, new, ADDRESS_SIZE)
        .and_then(|()| {
            ctx.l4_csum_replace(
                transport + checksum,
                old,
                new,
                u64::from(BPF_F_PSEUDO_HDR) | mangled | ADDRESS_SIZE,
            )
        })
        .and_then(|()| ctx.store(at, &u32::try_from(new).unwrap_or(0).to_ne_bytes(), 0));
    match rewritten {
        Ok(()) => Hairpin::Readdressed,
        Err(_) => Hairpin::Spoilt,
    }
}
