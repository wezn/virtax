#![no_std]
#![no_main]
#![feature(core_intrinsics)]
#![expect(
    internal_features,
    reason = "the BPF target has no atomic types, and a count shared by every processor needs an atomic add"
)]
#![expect(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "aya's program macros hand the kernel's context pointer to a safe function"
)]

mod answer;
mod arp;
mod connected;
mod decision;
mod deliver;
mod dhcp;
mod egress;
mod fabric;
mod from_other_hosts;
mod from_this_host;
mod hairpin;
mod machine;
mod maps;
mod names;
mod nodes;
mod packet;
mod wrap;

use aya_ebpf::bindings::TC_ACT_SHOT;
use aya_ebpf::macros::classifier;
use aya_ebpf::programs::TcContext;
use virtax_network_maps::reason;

#[classifier]
pub fn at_the_machine(ctx: TcContext) -> i32 {
    match maps::config() {
        Some(config) => machine::at_the_machine(ctx, config),
        None => not_configured(),
    }
}

/// The program at the tap of a net of a connected network: one of its own,
/// so that neither it nor the cluster's own runs out of the verifier's
/// stack for the other's sake.
#[classifier]
pub fn at_the_connected_machine(ctx: TcContext) -> i32 {
    let Some(config) = maps::config() else {
        return not_configured();
    };
    let ifindex = packet::fields(&ctx).ifindex;
    match maps::scoped_tap(ifindex) {
        Some(tap) => connected::at_the_machine(ctx, config, ifindex, tap),
        None => decision::Decision::Drop(decision::Reason::NoTap).conclude(&ctx, config),
    }
}

#[classifier]
pub fn from_other_hosts(ctx: TcContext) -> i32 {
    match maps::config() {
        Some(config) => from_other_hosts::from_other_hosts(&ctx, config),
        None => not_configured(),
    }
}

#[classifier]
pub fn from_the_fabric(ctx: TcContext) -> i32 {
    match maps::config() {
        Some(config) => fabric::from_the_fabric(&ctx, config),
        None => not_configured(),
    }
}

/// The program where a device for names lets out what the names' sockets
/// of its routed network answer.
#[classifier]
pub fn from_the_names(ctx: TcContext) -> i32 {
    match maps::config() {
        Some(config) => names::answered(&ctx, config),
        None => not_configured(),
    }
}

#[classifier]
pub fn from_this_host(ctx: TcContext) -> i32 {
    match maps::config() {
        Some(config) => from_this_host::from_this_host(&ctx, config),
        None => not_configured(),
    }
}

fn not_configured() -> i32 {
    maps::dropped(reason::NO_CONFIG);
    TC_ACT_SHOT
}

#[panic_handler]
fn panic(_: &core::panic::PanicInfo) -> ! {
    loop {}
}

#[unsafe(link_section = "license")]
#[unsafe(no_mangle)]
static LICENSE: [u8; 4] = *b"GPL\0";
