use aya_ebpf::bindings::{BPF_F_INGRESS, TC_ACT_SHOT};
use aya_ebpf::helpers::{bpf_redirect, bpf_redirect_peer};
use aya_ebpf::programs::TcContext;
use virtax_network_maps::{Address, Config, Trace, reason};

use crate::{maps, wrap};

#[derive(Clone, Copy)]
#[repr(u32)]
pub enum Reason {
    Short = reason::SHORT,
    NotIpv4 = reason::NOT_IPV4,
    NoTap = reason::NO_TAP,
    Spoofed = reason::SPOOFED,
    Arp = reason::ARP,
    OtherNetwork = reason::OTHER_NETWORK,
    UnknownSource = reason::UNKNOWN_SOURCE,
    SentOnTwice = reason::SENT_ON_TWICE,
    Egress = reason::EGRESS,
    NoRoute = reason::NO_ROUTE,
    NotWrapped = reason::NOT_WRAPPED,
    NotLeftHere = reason::NOT_LEFT_HERE,
    Rewriting = reason::REWRITING,
    Node = reason::NODE,
    Unlooked = reason::UNLOOKED,
    NotReached = reason::NOT_REACHED,
    UnknownScope = reason::UNKNOWN_SCOPE,
    NotAnEndpoint = reason::NOT_AN_ENDPOINT,
    NoNames = reason::NO_NAMES,
    NotAnAnswer = reason::NOT_AN_ANSWER,
    NotHandedAcross = reason::NOT_HANDED_ACROSS,
}

pub enum Decision {
    Host,
    Drop(Reason),
    Redirect {
        ifindex: u32,
    },
    Wrap {
        remote: Address,
        wrapped: u32,
    },
    /// Into the namespace behind the veth whose host's end this is.
    Peer {
        ifindex: u32,
    },
}

impl Decision {
    // Out of line, its frame on top of the machine program's passes the verifier's 512-byte stack.
    #[inline(always)]
    pub fn conclude(self, ctx: &TcContext, config: &Config) -> i32 {
        let (action, trace) = match self {
            Self::Host => (
                arrive(config.device),
                Trace {
                    ifindex: config.device,
                    ..Trace::default()
                },
            ),
            Self::Drop(reason) => (
                TC_ACT_SHOT,
                Trace {
                    reason: reason as u32,
                    ..Trace::default()
                },
            ),
            Self::Redirect { ifindex } => (
                redirect(ifindex),
                Trace {
                    ifindex,
                    ..Trace::default()
                },
            ),
            Self::Peer { ifindex } => {
                maps::dropped(reason::HANDED_ACROSS);
                (
                    peer(ifindex),
                    Trace {
                        ifindex,
                        reason: reason::HANDED_ACROSS,
                        ..Trace::default()
                    },
                )
            }
            Self::Wrap { remote, wrapped } => {
                match wrap::wrap(ctx, config, remote, wrapped, wrap::NO_INGRESS) {
                    Ok(()) => (
                        redirect(config.tunnel),
                        Trace {
                            ifindex: config.tunnel,
                            remote,
                            wrapped,
                            ..Trace::default()
                        },
                    ),
                    Err(()) => (
                        TC_ACT_SHOT,
                        Trace {
                            reason: reason::WRAPPING,
                            ..Trace::default()
                        },
                    ),
                }
            }
        };
        maps::trace(
            config,
            Trace {
                action: action as u32,
                ..trace
            },
        );
        action
    }
}

/// Sends a packet on to `remote`, wrapped as `wrapped` and naming `ingress`
/// as the ingress node it came through, and says so in the trace. Not a
/// [`Decision`], so that the decisions of the other programs stay as they
/// are for the verifier.
pub fn wrapped_naming(
    ctx: &TcContext,
    config: &Config,
    remote: Address,
    wrapped: u32,
    ingress: Address,
) -> i32 {
    match wrap::wrap(ctx, config, remote, wrapped, ingress) {
        Ok(()) => {
            let action = redirect(config.tunnel);
            maps::trace(
                config,
                Trace {
                    action: action as u32,
                    ifindex: config.tunnel,
                    remote,
                    wrapped,
                    ingress,
                    ..Trace::default()
                },
            );
            action
        }
        Err(()) => {
            maps::trace(
                config,
                Trace {
                    action: TC_ACT_SHOT as u32,
                    reason: reason::WRAPPING,
                    ..Trace::default()
                },
            );
            TC_ACT_SHOT
        }
    }
}

fn arrive(ifindex: u32) -> i32 {
    // SAFETY: bpf_redirect only records where the packet goes once the program returns.
    unsafe { bpf_redirect(ifindex, u64::from(BPF_F_INGRESS)) as i32 }
}

fn peer(ifindex: u32) -> i32 {
    // SAFETY: bpf_redirect_peer only records where the packet goes once the program returns.
    unsafe { bpf_redirect_peer(ifindex, 0) as i32 }
}

fn redirect(ifindex: u32) -> i32 {
    // SAFETY: bpf_redirect only records where the packet goes once the program returns.
    unsafe { bpf_redirect(ifindex, 0) as i32 }
}
