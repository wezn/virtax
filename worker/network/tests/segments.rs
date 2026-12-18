//! The largest TCP segment a caller may offer through a public port: as a
//! caller's opening of a connection passes the ingress node, an offer
//! larger than the port's cap is lowered to it, its checksum kept right, and
//! nothing else of any packet changes.

mod bench;

use aya::maps::HashMap;
use bench::{
    Bench, CALLER, CALLER_PORT, DEFAULT_SEGMENT, GUARDED_PORT, LOCAL_PORT, OPEN_PORT, PUBLIC, Run,
    checksums_right, largest_segment, opening, opening_carrying, port_key,
};
use virtax_network_maps::{PortKey, names, protocol};

const REDIRECTED: i32 = 7;
const SYN: u8 = 0x02;
const ACK: u8 = 0x10;
const NOP: u8 = 1;
const TIMESTAMPS: [u8; 10] = [8, 10, 0, 0, 0, 1, 0, 0, 0, 0];
const WINDOW_SCALE: [u8; 3] = [3, 3, 7];

/// Where the TCP checksum and the options start in what the edge sends on.
const TCP_CHECKSUM: usize = 14 + 20 + 16;
const OPTIONS: usize = 14 + 20 + 20;

/// What the same packet gives on a bench with no cap at all.
fn uncapped(packet: &[u8]) -> Run {
    let mut bench = Bench::new();
    bench.uncap_segments();
    bench.at_the_edge(packet)
}

/// Asserts that `run` is `before` but for the largest segment offered at
/// `at` in the options, which is now `cap`, and the checksum, still right.
fn assert_capped(run: &Run, before: &Run, at: usize, cap: u16) {
    assert_eq!(run.action, before.action);
    assert_eq!(run.trace, before.trace);
    assert_eq!(run.packet.len(), before.packet.len());
    let value = OPTIONS + at + 2;
    assert_eq!(
        run.packet[value..value + 2],
        cap.to_be_bytes(),
        "the offer is capped"
    );
    for (index, (now, then)) in run.packet.iter().zip(&before.packet).enumerate() {
        let allowed = (TCP_CHECKSUM..TCP_CHECKSUM + 2).contains(&index)
            || (value..value + 2).contains(&index);
        assert!(allowed || now == then, "byte {index} changed");
    }
    assert!(checksums_right(&run.packet), "checksums stay right");
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_larger_offer_is_lowered_to_the_ports_cap_on_the_way_to_a_worker_and_to_a_tap_here() {
    for port in [OPEN_PORT, LOCAL_PORT] {
        let packet = opening(
            (CALLER, CALLER_PORT),
            (PUBLIC, port),
            SYN,
            &largest_segment(1460),
        );
        let run = Bench::new().at_the_edge(&packet);
        assert_eq!(run.action, REDIRECTED, "port {port}");
        assert_capped(&run, &uncapped(&packet), 0, DEFAULT_SEGMENT);
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_offer_after_other_options_is_found_and_lowered() {
    let mut odd = vec![NOP, NOP];
    odd.extend(TIMESTAMPS);
    odd.extend(WINDOW_SCALE);
    for before in [vec![NOP, NOP], odd] {
        let at = before.len();
        let mut options = before;
        options.extend(largest_segment(9000));
        let packet = opening((CALLER, CALLER_PORT), (PUBLIC, OPEN_PORT), SYN, &options);
        let run = Bench::new().at_the_edge(&packet);
        assert_capped(&run, &uncapped(&packet), at, DEFAULT_SEGMENT);
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_offer_within_the_cap_no_offer_and_every_other_packet_are_left_as_they_are() {
    let caller = (CALLER, CALLER_PORT);
    let to = (PUBLIC, OPEN_PORT);
    for (name, packet) in [
        (
            "an offer at the cap",
            opening(caller, to, SYN, &largest_segment(DEFAULT_SEGMENT)),
        ),
        (
            "a smaller offer",
            opening(caller, to, SYN, &largest_segment(1200)),
        ),
        ("no offer", opening(caller, to, SYN, &[])),
        (
            "options but no offer",
            opening(caller, to, SYN, &TIMESTAMPS),
        ),
        (
            "an answer to an opening",
            opening(caller, to, SYN | ACK, &largest_segment(1460)),
        ),
        (
            "a later segment",
            opening(caller, to, ACK, &largest_segment(1460)),
        ),
    ] {
        assert_eq!(
            Bench::new().at_the_edge(&packet),
            uncapped(&packet),
            "{name}: as with no cap"
        );
    }
}

/// A cap that changes nothing a machine sends (1410 or more) is never set,
/// and a port without one leaves even a larger offer as it is: byte for
/// byte what a node with no cap at all sends on.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_port_without_a_cap_leaves_every_offer_as_it_is() {
    let packet = opening(
        (CALLER, CALLER_PORT),
        (PUBLIC, OPEN_PORT),
        SYN,
        &largest_segment(1460),
    );
    let mut bench = Bench::new();
    bench.uncap_segments();
    let run = bench.at_the_edge(&packet);
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(run.packet[OPTIONS + 2..OPTIONS + 4], 1460u16.to_be_bytes());
    assert_eq!(run, uncapped(&packet));
}

/// Whichever way the port's answers leave, the offer is capped the same.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn the_cap_holds_for_a_port_whose_answers_leave_from_the_worker() {
    let packet = opening(
        (CALLER, CALLER_PORT),
        (PUBLIC, GUARDED_PORT),
        SYN,
        &largest_segment(1460),
    );
    let mut bench = Bench::new();
    let mut before = Bench::new();
    for each in [&mut bench, &mut before] {
        HashMap::<_, PortKey, u8>::try_from(
            each.edge.map_mut(names::FROM_WORKER).expect("the map"),
        )
        .expect("a hash")
        .insert(&port_key(PUBLIC, GUARDED_PORT, protocol::TCP), &1, 0)
        .expect("from the worker");
    }
    before.uncap_segments();
    let run = bench.at_the_edge(&packet);
    assert_eq!(run.action, REDIRECTED);
    assert_capped(&run, &before.at_the_edge(&packet), 0, DEFAULT_SEGMENT);
}

/// An offer whose kind and length are the options' last two bytes, its
/// value outside them, in the payload an opening may carry, is no offer:
/// the packet passes exactly as it came, its payload untouched.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_offer_that_runs_past_the_options_leaves_the_packet_as_it_came() {
    let mut options = vec![NOP; 38];
    options.extend([2, 4]);
    let packet = opening_carrying(
        (CALLER, CALLER_PORT),
        (PUBLIC, OPEN_PORT),
        SYN,
        &options,
        &[0x23, 0x28, 0xaa, 0xbb],
    );
    let run = Bench::new().at_the_edge(&packet);
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(
        run.packet[OPTIONS + 40..OPTIONS + 44],
        [0x23, 0x28, 0xaa, 0xbb],
        "the payload is untouched"
    );
    assert_eq!(run, uncapped(&packet), "as with no cap");
}

/// A crafted opening that offers the largest segment twice has both offers
/// lowered: the receiver takes the last, so the cap must hold for every one.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn every_offer_of_an_opening_that_offers_twice_is_lowered() {
    let mut options = largest_segment(9000).to_vec();
    options.extend(largest_segment(9000));
    let packet = opening((CALLER, CALLER_PORT), (PUBLIC, OPEN_PORT), SYN, &options);
    let run = Bench::new().at_the_edge(&packet);
    let before = uncapped(&packet);
    assert_eq!(run.action, before.action);
    assert_eq!(run.packet.len(), before.packet.len());
    for at in [0, 4] {
        let value = OPTIONS + at + 2;
        assert_eq!(
            run.packet[value..value + 2],
            DEFAULT_SEGMENT.to_be_bytes(),
            "the offer at {at} is capped"
        );
    }
    for (index, (now, then)) in run.packet.iter().zip(&before.packet).enumerate() {
        let allowed = (TCP_CHECKSUM..TCP_CHECKSUM + 2).contains(&index)
            || [OPTIONS + 2, OPTIONS + 3, OPTIONS + 6, OPTIONS + 7].contains(&index);
        assert!(allowed || now == then, "byte {index} changed");
    }
    assert!(checksums_right(&run.packet), "checksums stay right");
}

/// An opening cut short of the options its header counts, its offer whole in
/// what came, is left as it came: the options are read whole or not at all.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_opening_cut_short_of_its_options_is_left_as_it_came() {
    let mut options = largest_segment(9000).to_vec();
    options.extend([NOP; 36]);
    let mut packet = opening((CALLER, CALLER_PORT), (PUBLIC, OPEN_PORT), SYN, &options);
    packet.truncate(OPTIONS + 4);
    let run = Bench::new().at_the_edge(&packet);
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(
        run.packet[OPTIONS..OPTIONS + 4],
        largest_segment(9000),
        "the offer is untouched"
    );
    assert_eq!(run, uncapped(&packet), "as with no cap");
}

/// The shapes of options a reader asked for, each with where its offer is
/// capped, or none when the packet is left as it came: an option of length 0
/// or 1, which ends the walk; the end of the options first; the offer after
/// SACK-permitted; options of 40 bytes exactly, the offer last; and a kind 2
/// of another length, passed over to the offer after it.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn every_shape_of_options_is_walked_as_the_receiver_reads_it() {
    const END: u8 = 0;
    const SACK_PERMITTED: [u8; 2] = [4, 2];
    let offer = largest_segment(9000);
    let mut forty = vec![NOP; 36];
    forty.extend(offer);
    let mut other_length = vec![2, 6, 0x23, 0x28, 0, 0];
    other_length.extend(offer);
    let shapes: [(&str, Vec<u8>, Option<usize>); 6] = [
        (
            "an option of length 0",
            [&[8, 0][..], &offer].concat(),
            None,
        ),
        (
            "an option of length 1",
            [&[8, 1][..], &offer].concat(),
            None,
        ),
        (
            "the end of the options first",
            [&[END][..], &offer].concat(),
            None,
        ),
        (
            "after SACK-permitted",
            [&SACK_PERMITTED[..], &offer].concat(),
            Some(2),
        ),
        ("40 bytes exactly", forty, Some(36)),
        ("a kind 2 of another length", other_length, Some(6)),
    ];
    for (name, options, capped) in shapes {
        let packet = opening((CALLER, CALLER_PORT), (PUBLIC, OPEN_PORT), SYN, &options);
        let run = Bench::new().at_the_edge(&packet);
        let before = uncapped(&packet);
        match capped {
            Some(at) => assert_capped(&run, &before, at, DEFAULT_SEGMENT),
            None => assert_eq!(run, before, "{name}: as with no cap"),
        }
        assert_eq!(run.action, REDIRECTED, "{name}");
    }
}
