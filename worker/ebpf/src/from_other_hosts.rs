use aya_ebpf::programs::TcContext;
use virtax_network_maps::{
    Address, Config, FlowKey, Net, host, option, place, reason, scope, wrapped,
};

use crate::decision::{self, Decision, Reason};
use crate::egress::{self, Leaving};
use crate::hairpin::{self, Hairpin};
use crate::packet::{self, End, Frame, IPV4, Packet, same};
use crate::wrap::{self, NO_INGRESS, NO_PUBLIC, Wrapping};
use crate::{connected, deliver, maps, nodes};

/// What this program does with a packet: what any program decides, or send
/// it on naming the ingress node it came through.
enum Outcome {
    Decided(Decision),
    SentOnNaming { remote: Address, ingress: Address },
}

impl From<Decision> for Outcome {
    fn from(decision: Decision) -> Self {
        Self::Decided(decision)
    }
}

pub fn from_other_hosts(ctx: &TcContext, config: &Config) -> i32 {
    let traced = packet::fields(ctx).traced;
    match decide(ctx, config, traced) {
        Outcome::Decided(decision) => decision.conclude(ctx, config),
        Outcome::SentOnNaming { remote, ingress } => {
            decision::wrapped_naming(ctx, config, remote, wrapped::SENT_ON, ingress)
        }
    }
}

fn decide(ctx: &TcContext, config: &Config, traced: [u32; 5]) -> Outcome {
    let Some(wrapping) = wrap::unwrapped(ctx, config, traced) else {
        return Decision::Drop(Reason::NotWrapped).into();
    };
    if !maps::is_underlay(wrapping.source) {
        return Decision::Drop(Reason::UnknownSource).into();
    }
    let Some(frame) = Frame::headers(ctx) else {
        return Decision::Drop(Reason::Short).into();
    };
    let Some(ethernet) = frame.ethernet() else {
        return Decision::Drop(Reason::Short).into();
    };
    if !same(&ethernet.kind, &IPV4) {
        return Decision::Drop(Reason::NotIpv4).into();
    }
    let Some(packet) = frame.ipv4() else {
        return Decision::Drop(Reason::Short).into();
    };
    let destination = packet.ip.destination;
    let scoped = matches!(
        wrapping.wrapped,
        wrapped::SCOPED | wrapped::SCOPED_SENT_ON | wrapped::FABRIC
    );
    let many = match scoped {
        true => nodes::reaches_every(destination),
        false => nodes::reaches_many(destination, config),
    };
    if many {
        return Decision::Drop(Reason::Node).into();
    }
    // Kinds 5 to 7 come only from a worker that has a connected net or an endpoint, which is of a build that knows them (the wiring's condition); a build before reads them as normal.
    if scoped {
        return connected::from_other_hosts(
            frame,
            &packet,
            config,
            scope::of(ethernet.destination),
            wrapping.source,
            wrapping.wrapped,
        )
        .into();
    }
    if wrapping.wrapped == wrapped::LEFT {
        return left_here(frame, &packet, config, wrapping.source).into();
    }
    let Some(net) = maps::net(destination) else {
        return if !maps::is_this_host(destination) {
            Decision::Drop(Reason::NoRoute)
        } else if maps::net(packet.ip.source).is_some()
            && !nodes::answers_what_this_node_opened(&packet)
        {
            Decision::Drop(Reason::Node)
        } else {
            deliver::to_the_host(frame, config)
        }
        .into();
    };
    let here = deliver::here(&net).is_some();
    let through = match wrapping.wrapped {
        wrapped::PUBLIC if maps::underlay_is(wrapping.source, host::INGRESS) => wrapping.source,
        wrapped::SENT_ON
            if maps::underlay_is(wrapping.source, host::WORKER)
                && maps::underlay_is(wrapping.ingress, host::INGRESS) =>
        {
            wrapping.ingress
        }
        _ => NO_INGRESS,
    };
    if here
        && through != NO_INGRESS
        && let Some(flow) = packet.flow(End::Destination)
    {
        maps::entered(&flow, through);
        if wrapping.wrapped == wrapped::PUBLIC {
            answers(
                &wrapping,
                &flow,
                u16::from_be_bytes(packet.ip.length),
                config,
            );
        }
    }
    if wrapping.public.address != NO_PUBLIC.address
        && (wrapping.wrapped != wrapped::PUBLIC || through == NO_INGRESS)
    {
        maps::dropped(reason::ANSWER_NOT_OURS);
    }
    if !here {
        return if wrapping.wrapped == wrapped::SENT_ON {
            Decision::Drop(Reason::SentOnTwice).into()
        } else {
            sent_on(
                frame,
                config,
                &net,
                destination,
                named(&packet, config, through),
            )
        };
    }
    let sender = maps::net(packet.ip.source);
    if wrapping.wrapped == wrapped::PUBLIC
        && through != NO_INGRESS
        && let Hairpin::Spoilt = hairpin::called_by_itself(ctx, &packet)
    {
        return Decision::Drop(Reason::Rewriting).into();
    }
    // Read again whether it was readdressed or not: one way on, which the
    // verifier then goes through once.
    let Some(frame) = Frame::headers(ctx) else {
        return Decision::Drop(Reason::Short).into();
    };
    match sender {
        Some(sender) if sender.network != net.network => Decision::Drop(Reason::OtherNetwork),
        _ => deliver::to_net(
            frame,
            config,
            &net,
            scope::CLUSTER,
            destination,
            wrapped::NORMAL,
        ),
    }
    .into()
}

/// Where the answers of a call an ingress node wrapped to this worker leave:
/// from this worker under the public port the ingress node named, when its
/// address lies in one of this worker's own ranges whose answers leave from
/// the worker; otherwise back through the ingress node, and an option this
/// worker does not honour is counted. A packet of `length` bytes that names
/// none though it could have carried the option came through a port whose
/// answers go back through the ingress node, and so does its flow; one too
/// big to carry it leaves what was learned for its flow as it is.
fn answers(wrapping: &Wrapping, flow: &FlowKey, length: u16, config: &Config) {
    let public = &wrapping.public;
    if public.address == NO_PUBLIC.address {
        if option::public_fits(length, config.mtu) && maps::answers_leave_here() {
            maps::answer_through_ingress(flow);
        }
        return;
    }
    if maps::answered_from_here(public.address) {
        maps::answer_here(flow, public);
    } else {
        maps::answer_through_ingress(flow);
        maps::dropped(reason::ANSWER_NOT_OURS);
    }
}

/// The ingress node to name on a packet sent on: none when the option would
/// make it larger than the underlay carries. A flow is entered by its first,
/// small packet, so a full-size one goes on without it.
fn named(packet: &Packet, config: &Config, through: Address) -> Address {
    let length = u16::from_be_bytes(packet.ip.length);
    match length.saturating_add(wrap::OPTION_BYTES) <= config.mtu {
        true => through,
        false => NO_INGRESS,
    }
}

/// A packet for a machine that moved, sent on once to the worker it is on;
/// naming the ingress node it came through when it came through one.
fn sent_on(
    frame: Frame,
    config: &Config,
    net: &Net,
    destination: Address,
    through: Address,
) -> Outcome {
    if through == NO_INGRESS {
        return deliver::to_net(
            frame,
            config,
            net,
            scope::CLUSTER,
            destination,
            wrapped::SENT_ON,
        )
        .into();
    }
    match deliver::there(net) {
        Some(remote) => Outcome::SentOnNaming {
            remote,
            ingress: through,
        },
        None => Decision::Drop(Reason::NoRoute).into(),
    }
}

fn left_here(frame: Frame, packet: &Packet, config: &Config, wrapper: Address) -> Decision {
    let source = packet.ip.source;
    let destination = packet.ip.destination;
    let moved_there = maps::net(source)
        .is_some_and(|net| net.kind == place::THERE && net.place == u32::from_ne_bytes(wrapper));
    let outside = maps::net(destination).is_none()
        && maps::host(destination).is_none()
        && !maps::is_this_host(destination);
    if !moved_there || !outside {
        return Decision::Drop(Reason::NotLeftHere);
    }
    let leaving = Leaving::of(packet);

    if !egress::allows(maps::egress(source), &leaving) {
        return Decision::Drop(Reason::Egress);
    }
    deliver::to_the_host(frame, config)
}
