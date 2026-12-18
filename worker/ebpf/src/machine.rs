use aya_ebpf::bindings::TC_ACT_REDIRECT;
use aya_ebpf::programs::TcContext;
use virtax_network_maps::{
    Address, Config, Hardware, Trace, hardware, host, node, protocol, reason, scope, wrapped,
};

use crate::answer::{self, NotSent};
use crate::decision::{Decision, Reason};
use crate::egress::{self, Leaving};
use crate::nodes::{Claim, Destination};
use crate::packet::{self, ARP, End, Frame, IPV4, Packet, same};
use crate::{arp, deliver, dhcp, maps, nodes};

const DHCP_CLIENT: [u8; 2] = 68u16.to_be_bytes();
const DHCP_SERVER: [u8; 2] = 67u16.to_be_bytes();

pub fn at_the_machine(mut ctx: TcContext, config: &Config) -> i32 {
    let ifindex = packet::fields(&ctx).ifindex;
    let Some(tap) = maps::tap(ifindex) else {
        return Decision::Drop(Reason::NoTap).conclude(&ctx, config);
    };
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
        if asks_settings(&packet) {
            let action = dhcp::answer(
                &mut ctx,
                config,
                ifindex,
                tap.address,
                dhcp::Asking::OfTheCluster,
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
        route(&ctx, frame, &packet, config, tap.address, ethernet.source)
    } else {
        Decision::Drop(Reason::Short)
    };
    decision.conclude(&ctx, config)
}

pub fn asks_settings(packet: &Packet) -> bool {
    packet.ip.protocol == protocol::UDP
        && packet.ports().is_some_and(|ports| {
            same(&ports.source, &DHCP_CLIENT) && same(&ports.destination, &DHCP_SERVER)
        })
}

/// What a machine sends to an address of this host as an answer: into the
/// host when this host opened its flow, dropped as an opening otherwise.
#[inline(always)]
fn judged_here(frame: Frame, packet: &Packet, config: &Config) -> Decision {
    if nodes::answers_what_this_node_opened(packet) {
        deliver::to_the_host(frame, config)
    } else {
        Decision::Drop(Reason::Node)
    }
}

fn route(
    ctx: &TcContext,
    frame: Frame,
    packet: &Packet,
    config: &Config,
    own: Address,
    sender_hardware: Hardware,
) -> Decision {
    let source = packet.ip.source;
    if !same(&source, &own) || !same(&sender_hardware, &hardware(own)) {
        return Decision::Drop(Reason::Spoofed);
    }
    if nodes::reaches_many(packet.ip.destination, config) {
        return Decision::Drop(Reason::Node);
    }
    maps::seen(source);
    let flow = packet.flow(End::Source);
    if let Some(ingress) = flow.as_ref().and_then(maps::through) {
        if maps::answers_leave_here()
            && let Some(flow) = &flow
            && let Some(public) = maps::answer(flow)
        {
            let service = packet.ip.service;
            match answer::send(ctx, config, flow, service, packet.transport_at(), public) {
                Ok(ifindex) => return Decision::Redirect { ifindex },
                Err(NotSent::Spoilt) => return Decision::Drop(Reason::Rewriting),
                Err(NotSent::Untouched) => maps::dropped(reason::ANSWER_NO_ROUTE),
            }
        }
        return Decision::Wrap {
            remote: ingress,
            wrapped: wrapped::PUBLIC,
        };
    }
    let destination = packet.ip.destination;
    if let Some(net) = maps::net(destination) {
        let one_network = maps::net(source).is_some_and(|sender| sender.network == net.network);
        if !one_network {
            return Decision::Drop(Reason::OtherNetwork);
        }
        return deliver::to_net(
            frame,
            config,
            &net,
            scope::CLUSTER,
            destination,
            wrapped::NORMAL,
        );
    }
    if same(&destination, &config.gateway) {
        return if nodes::asks_names(packet) || nodes::answers_what_this_node_opened(packet) {
            deliver::to_the_host(frame, config)
        } else {
            Decision::Drop(Reason::Node)
        };
    }
    if maps::is_service(destination) {
        return deliver::to_the_host(frame, config);
    }
    let kind = maps::node_kind(destination);
    let claim = nodes::claim(packet);
    let here = kind & node::HERE != 0
        || nodes::never_outside(destination)
        || maps::in_a_wide_range_here(destination);
    if here || kind != 0 {
        return match claim {
            Claim::Opens => Decision::Drop(Reason::Node),
            Claim::MayAnswer if here => judged_here(frame, packet, config),
            Claim::MayAnswer => match maps::host(destination) {
                Some(host) if host.kind == host::THIS => judged_here(frame, packet, config),
                Some(host) => Decision::Wrap {
                    remote: host.underlay,
                    wrapped: wrapped::NORMAL,
                },
                None => Decision::Drop(Reason::Node),
            },
        };
    }
    if let Claim::Opens = claim {
        match nodes::destination(ctx, config, packet) {
            Destination::ThisHost => return Decision::Drop(Reason::Node),
            Destination::Unknown => return Decision::Drop(Reason::Unlooked),
            Destination::Elsewhere => {}
        }
    }
    let leaving = Leaving::of(packet);
    if !egress::allows(maps::egress(source), &leaving) {
        return Decision::Drop(Reason::Egress);
    }
    if let Some(flow) = &flow {
        if let Some(worker) = maps::left_behind(flow, packet.tcp_flags()) {
            return Decision::Wrap {
                remote: worker,
                wrapped: wrapped::LEFT,
            };
        }
        maps::opened(flow);
    }
    deliver::to_the_host(frame, config)
}
