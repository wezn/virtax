use aya_ebpf::programs::TcContext;
use virtax_network_maps::{Config, protocol, scope, wrapped};

use crate::decision::{Decision, Reason};
use crate::packet::{End, Frame, IPV4, same};
use crate::{deliver, maps, nodes};

pub fn from_this_host(ctx: &TcContext, config: &Config) -> i32 {
    decide(ctx, config).conclude(ctx, config)
}

fn decide(ctx: &TcContext, config: &Config) -> Decision {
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
    let destination = packet.ip.destination;
    let Some(net) = maps::net(destination) else {
        return Decision::Drop(Reason::NoRoute);
    };
    if nodes::answered_only_by_a_record(&packet, config)
        && let Some(flow) = packet.flow(End::Destination)
    {
        match packet.ip.protocol {
            protocol::TCP => maps::node_sent(&flow, packet.tcp_flags()),
            protocol::UDP => maps::node_opened(&flow, 0),
            _ => {}
        }
    }
    deliver::to_net(
        frame,
        config,
        &net,
        scope::CLUSTER,
        destination,
        wrapped::NORMAL,
    )
}
