use aya_ebpf::EbpfContext;
use aya_ebpf::bindings::{__sk_buff, BPF_F_ZERO_CSUM_TX, TC_ACT_SHOT, bpf_tunnel_key};
use aya_ebpf::helpers::{
    bpf_get_hash_recalc, bpf_redirect, bpf_skb_get_tunnel_key, bpf_skb_set_tunnel_key,
};
use aya_ebpf::programs::TcContext;
use virtax_fabric_maps::MOST_WAYS;
use virtax_network_maps::{Address, Config, Fabric, Scoped, Trace, flags, reason, wrapped};

use crate::decision::{Decision, Reason};
use crate::packet::{self, Frame, IPV4, same};
use crate::{deliver, maps, nodes};

const TTL: u8 = 64;
const _: () = assert!(
    MOST_WAYS.is_power_of_two(),
    "a way is chosen under a mask of MOST_WAYS - 1"
);
const WHOLE_KEY: u32 = size_of::<bpf_tunnel_key>() as u32;

/// Sends what a machine of the connected scope `vni` sent to `destination`
/// into the fabric, wrapped under that number to an endpoint that reaches
/// the address, one flow keeping to one endpoint; dropped when nothing the
/// fabric told this host reaches it.
pub fn send(ctx: &TcContext, frame: Frame, config: &Config, vni: u32, destination: Address) -> i32 {
    let (Some(fabric), Some(reached)) = (maps::fabric(), maps::learned(vni, destination)) else {
        return Decision::Drop(Reason::NotReached).conclude(ctx, config);
    };
    let count = reached.count.min(MOST_WAYS as u32);
    if count == 0 {
        return Decision::Drop(Reason::NotReached).conclude(ctx, config);
    }
    // SAFETY: the context is the program's own skb.
    let hash = unsafe { bpf_get_hash_recalc(ctx.as_ptr().cast::<__sk_buff>()) };
    // Below count, from a product and a shift rather than a remainder, so that one flow keeps to one way.
    let chosen = ((u64::from(hash) * u64::from(count)) >> 32) as usize;
    // A verifier before 6.10 keeps no bound through a 64-bit product, and LLVM, which does, drops a mask it can
    // prove changes nothing: so the index passes black_box first, and the mask, which changes nothing since
    // count is at most MOST_WAYS, bounds it for every verifier.
    let chosen = core::hint::black_box(chosen) & (MOST_WAYS - 1);
    let Some(way) = reached.ways.get(chosen) else {
        return Decision::Drop(Reason::NotReached).conclude(ctx, config);
    };
    let Some(ethernet) = frame.ethernet() else {
        return Decision::Drop(Reason::Short).conclude(ctx, config);
    };
    ethernet.destination = way.router;
    ethernet.source = fabric.router;
    let endpoint = way.endpoint;
    match wrap(ctx, fabric, vni, endpoint) {
        Ok(()) => {
            // SAFETY: bpf_redirect only records where the packet goes once the program returns.
            let action = unsafe { bpf_redirect(fabric.device, 0) } as i32;
            maps::trace(
                config,
                Trace {
                    action: action as u32,
                    ifindex: fabric.device,
                    remote: endpoint,
                    wrapped: vni,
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

fn wrap(ctx: &TcContext, fabric: &Fabric, vni: u32, endpoint: Address) -> Result<(), ()> {
    // SAFETY: bpf_tunnel_key is plain integers, for which zero is a valid value.
    let mut key: bpf_tunnel_key = unsafe { core::mem::zeroed() };
    key.tunnel_id = vni;
    key.__bindgen_anon_1.remote_ipv4 = u32::from_be_bytes(endpoint);
    key.tunnel_ttl = TTL;
    key.__bindgen_anon_3.local_ipv4 = u32::from_be_bytes(fabric.endpoint);
    // SAFETY: the context is the program's own skb, and the key is a live stack value of the size given.
    let set = unsafe {
        bpf_skb_set_tunnel_key(
            ctx.as_ptr().cast::<__sk_buff>(),
            &raw mut key,
            WHOLE_KEY,
            u64::from(BPF_F_ZERO_CSUM_TX),
        )
    };
    if set < 0 { Err(()) } else { Ok(()) }
}

/// What the fabric sends this host's endpoint: given to the net of its
/// routed network here, sent on once to the worker that has it, and dropped
/// otherwise; never given to the host or to a net of another scope. What was
/// sent to any other address of the host, or arrives on a host that is no
/// endpoint, is dropped.
pub fn from_the_fabric(ctx: &TcContext, config: &Config) -> i32 {
    let Some(arrived) = arrived(ctx, config) else {
        return Decision::Drop(Reason::NotWrapped).conclude(ctx, config);
    };
    let for_this_endpoint =
        maps::fabric().is_some_and(|fabric| fabric.endpoint == arrived.endpoint);
    if !for_this_endpoint {
        return Decision::Drop(Reason::UnknownSource).conclude(ctx, config);
    }
    if !maps::is_far_endpoint(arrived.from) {
        return Decision::Drop(Reason::NotAnEndpoint).conclude(ctx, config);
    }
    decide(ctx, config, arrived.vni).conclude(ctx, config)
}

/// What a packet from the fabric arrived under: its number, the endpoint it
/// was sent to, and the one it came from.
struct Arrived {
    vni: u32,
    endpoint: Address,
    from: Address,
}

fn arrived(ctx: &TcContext, config: &Config) -> Option<Arrived> {
    if config.flags & flags::TRACE != 0 {
        let traced = packet::fields(ctx).traced;
        return Some(Arrived {
            vni: traced[1],
            endpoint: traced[2].to_be_bytes(),
            from: traced[0].to_be_bytes(),
        });
    }
    // SAFETY: bpf_tunnel_key is plain integers, for which zero is a valid value.
    let mut key: bpf_tunnel_key = unsafe { core::mem::zeroed() };
    // SAFETY: the context is the program's own skb, and the key is a live stack value of the size given.
    let got = unsafe {
        bpf_skb_get_tunnel_key(ctx.as_ptr().cast::<__sk_buff>(), &raw mut key, WHOLE_KEY, 0)
    };
    (got >= 0).then(|| Arrived {
        vni: key.tunnel_id,
        // SAFETY: on the way in, the helper fills local_ipv4 with the outer destination of a tunnel over IPv4, the only kind virtax makes.
        endpoint: unsafe { key.__bindgen_anon_3.local_ipv4 }.to_be_bytes(),
        // SAFETY: as above, remote_ipv4 with the outer source.
        from: unsafe { key.__bindgen_anon_1.remote_ipv4 }.to_be_bytes(),
    })
}

fn decide(ctx: &TcContext, config: &Config, vni: u32) -> Decision {
    if !maps::is_scope(vni) {
        return Decision::Drop(Reason::UnknownScope);
    }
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
    if nodes::reaches_every(destination) {
        return Decision::Drop(Reason::Node);
    }
    match maps::scoped_net(Scoped {
        vni,
        address: destination,
    }) {
        Some(net) => deliver::to_net(frame, config, &net, vni, destination, wrapped::FABRIC),
        None => Decision::Drop(Reason::NoRoute),
    }
}
