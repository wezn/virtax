use aya_ebpf::bindings::BPF_F_INGRESS;
use aya_ebpf::helpers::bpf_redirect;
use aya_ebpf::programs::TcContext;
use virtax_network_maps::{Config, Scoped, Trace, hardware, wrapped};

use crate::decision::{Decision, Reason};
use crate::packet::{self, Frame, IPV4, same};
use crate::{deliver, maps};

/// Hands a question for names of a machine of a connected network to the
/// device of its routed network, where the names' sockets of that routed
/// network alone hear it, as if it arrived there from the machine.
pub fn asked(ctx: &TcContext, frame: Frame, config: &Config, device: u32) -> i32 {
    let Some(ethernet) = frame.ethernet() else {
        return Decision::Drop(Reason::Short).conclude(ctx, config);
    };
    ethernet.destination = hardware(config.gateway);
    // SAFETY: bpf_redirect only records where the packet goes once the program returns.
    let action = unsafe { bpf_redirect(device, u64::from(BPF_F_INGRESS)) } as i32;
    maps::trace(
        config,
        Trace {
            action: action as u32,
            ifindex: device,
            ..Trace::default()
        },
    );
    action
}

/// What leaves a device for names: an answer from the gateway, given to the
/// net of that device's routed network here that it is for, and nothing
/// else to anyone.
pub fn answered(ctx: &TcContext, config: &Config) -> i32 {
    let ifindex = packet::fields(ctx).ifindex;
    decide(ctx, config, ifindex).conclude(ctx, config)
}

fn decide(ctx: &TcContext, config: &Config, ifindex: u32) -> Decision {
    let Some(vni) = maps::names_scope(ifindex) else {
        return Decision::Drop(Reason::NotAnAnswer);
    };
    let Some(frame) = Frame::headers(ctx) else {
        return Decision::Drop(Reason::Short);
    };
    let Some(ethernet) = frame.ethernet() else {
        return Decision::Drop(Reason::Short);
    };
    if !same(&ethernet.kind, &IPV4) {
        return Decision::Drop(Reason::NotIpv4);
    }
    let Some(packet) = frame.ipv4() else {
        return Decision::Drop(Reason::Short);
    };
    if !same(&packet.ip.source, &config.gateway) {
        return Decision::Drop(Reason::NotAnAnswer);
    }
    let destination = packet.ip.destination;
    match maps::scoped_net(Scoped {
        vni,
        address: destination,
    }) {
        Some(net) if deliver::here(&net).is_some() => {
            deliver::to_net(frame, config, &net, vni, destination, wrapped::NORMAL)
        }
        _ => Decision::Drop(Reason::NotAnAnswer),
    }
}
