use aya_ebpf::bindings::TC_ACT_REDIRECT;
use aya_ebpf::programs::TcContext;
use virtax_network_maps::{Config, Scoped, Trace, hardware, host, reason, scope, wrapped};

use crate::decision::{Decision, Reason};
use crate::egress::{self, Leaving};
use crate::packet::{ARP, Frame, IPV4, Packet, same};
use crate::{arp, deliver, dhcp, fabric, machine, maps, names, nodes};

/// What a machine sends through the net of a connected network that `tap`
/// is: its questions of where an address is and for its settings answered
/// as on any net, the rest sent within its own network as any net's, and
/// what is for neither its network nor a host service, a node or this host
/// sought in the fabric by its scope alone, after its rules for what it may
/// send out: an address a machine of the cluster's own has is, to it, one of
/// its routed network's like any other.
pub fn at_the_machine(mut ctx: TcContext, config: &Config, ifindex: u32, tap: Scoped) -> i32 {
    let Some(frame) = Frame::headers(&ctx) else {
        return Decision::Drop(Reason::Short).conclude(&ctx, config);
    };
    let Some(ethernet) = frame.ethernet() else {
        return Decision::Drop(Reason::Short).conclude(&ctx, config);
    };
    let decision = if same(&ethernet.kind, &ARP) {
        arp::answer(frame, config, tap.address, ifindex)
    } else if !same(&ethernet.kind, &IPV4) {
        Decision::Drop(Reason::NotIpv4)
    } else if let Some(packet) = frame.ipv4() {
        if machine::asks_settings(&packet) {
            let action = dhcp::answer(
                &mut ctx,
                config,
                ifindex,
                tap.address,
                dhcp::Asking::Connected,
            );
            maps::trace(
                config,
                Trace {
                    action: action as u32,
                    ifindex: if action == TC_ACT_REDIRECT {
                        ifindex
                    } else {
                        0
                    },
                    reason: reason::DHCP,
                    ..Trace::default()
                },
            );
            return action;
        }
        match route(frame, config, tap) {
            Toward::Decided(decision) => decision,
            Toward::Fabric { destination } => {
                return fabric::send(&ctx, frame, config, tap.vni, destination);
            }
            Toward::Names { device } => return names::asked(&ctx, frame, config, device),
        }
    } else {
        Decision::Drop(Reason::Short)
    };
    decision.conclude(&ctx, config)
}

enum Toward {
    Decided(Decision),
    Fabric { destination: [u8; 4] },
    Names { device: u32 },
}

impl From<Decision> for Toward {
    fn from(decision: Decision) -> Self {
        Self::Decided(decision)
    }
}

// More arguments than a BPF call passes in registers: inlined it takes none.
#[inline(always)]
fn route(frame: Frame, config: &Config, tap: Scoped) -> Toward {
    let (Some(ethernet), Some(packet)) = (frame.ethernet(), frame.ipv4()) else {
        return Decision::Drop(Reason::Short).into();
    };
    let source = packet.ip.source;
    if !same(&source, &tap.address) || !same(&ethernet.source, &hardware(tap.address)) {
        return Decision::Drop(Reason::Spoofed).into();
    }
    let destination = packet.ip.destination;
    if nodes::never_outside(destination) {
        return Decision::Drop(Reason::Node).into();
    }
    maps::seen_in(tap.vni, source);
    if same(&destination, &config.gateway) {
        if !nodes::asks_names(&packet) {
            return Decision::Drop(Reason::Node).into();
        }
        return match maps::names_device(tap.vni) {
            Some(device) => Toward::Names { device },
            None => Decision::Drop(Reason::NoNames).into(),
        };
    }
    let Some(sender) = maps::scoped_net(tap) else {
        return Decision::Drop(Reason::NoTap).into();
    };
    if let Some(net) = maps::scoped_net(Scoped {
        vni: tap.vni,
        address: destination,
    }) && net.network == sender.network
    {
        return deliver::to_net(frame, config, &net, tap.vni, destination, wrapped::NORMAL).into();
    }
    if maps::range_of(tap.vni, destination) == Some(sender.network) {
        return Decision::Drop(Reason::NoRoute).into();
    }
    if maps::is_service(destination)
        || maps::node_kind(destination) != 0
        || maps::in_a_wide_range_here(destination)
    {
        return Decision::Drop(Reason::Node).into();
    }
    if !egress::allows(maps::scoped_egress(tap), &Leaving::of(&packet)) {
        return Decision::Drop(Reason::Egress).into();
    }
    Toward::Fabric { destination }
}

/// What another worker wrapped for a net of the connected scope `vni`: given
/// to its machine when it is here and the sender is a net of the same
/// network, sent on once when it moved, and dropped otherwise; what another
/// worker sent on from the fabric is given to the net here or dropped.
/// Nothing of it reaches a net of another scope or the host.
// More arguments than a BPF call passes in registers: inlined it takes none.
#[inline(always)]
pub fn from_other_hosts(
    frame: Frame,
    packet: &Packet,
    config: &Config,
    vni: u32,
    wrapper: [u8; 4],
    kind: u32,
) -> Decision {
    if vni == scope::CLUSTER || !maps::underlay_is(wrapper, host::WORKER) {
        return Decision::Drop(Reason::UnknownSource);
    }
    let destination = packet.ip.destination;
    let Some(net) = maps::scoped_net(Scoped {
        vni,
        address: destination,
    }) else {
        return Decision::Drop(Reason::NoRoute);
    };
    if kind == wrapped::FABRIC {
        return match deliver::here(&net) {
            Some(_) => deliver::to_net(frame, config, &net, vni, destination, wrapped::NORMAL),
            None => Decision::Drop(Reason::SentOnTwice),
        };
    }
    let Some(sender) = maps::scoped_net(Scoped {
        vni,
        address: packet.ip.source,
    }) else {
        return Decision::Drop(Reason::UnknownSource);
    };
    if sender.network != net.network {
        return Decision::Drop(Reason::OtherNetwork);
    }
    match (deliver::here(&net), kind) {
        (Some(_), _) => deliver::to_net(frame, config, &net, vni, destination, wrapped::NORMAL),
        (None, wrapped::SCOPED_SENT_ON) => Decision::Drop(Reason::SentOnTwice),
        (None, _) => deliver::to_net(frame, config, &net, vni, destination, wrapped::SENT_ON),
    }
}
