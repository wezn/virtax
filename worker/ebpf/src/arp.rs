use virtax_network_maps::{Address, Config, hardware};

use crate::decision::{Decision, Reason};
use crate::packet::{Frame, IPV4, same};

const ETHERNET: [u8; 2] = [0x00, 0x01];
const REQUEST: [u8; 2] = [0x00, 0x01];
const REPLY: [u8; 2] = [0x00, 0x02];
const HARDWARE_LENGTH: u8 = 6;
const ADDRESS_LENGTH: u8 = 4;
const UNSPECIFIED: Address = [0; 4];

// Inlined into each program that answers, as with one such program: called, its frame on top of theirs goes over the verifier's 512 bytes.
#[inline(always)]
pub fn answer(frame: Frame, config: &Config, own: Address, ifindex: u32) -> Decision {
    let (Some(ethernet), Some(arp)) = (frame.ethernet(), frame.arp()) else {
        return Decision::Drop(Reason::Short);
    };
    let request = same(&arp.hardware, &ETHERNET)
        && same(&arp.protocol, &IPV4)
        && arp.hardware_length == HARDWARE_LENGTH
        && arp.protocol_length == ADDRESS_LENGTH
        && same(&arp.operation, &REQUEST);
    if !request || same(&arp.sender, &UNSPECIFIED) {
        return Decision::Drop(Reason::Arp);
    }
    let machine = hardware(own);
    if !same(&arp.sender, &own)
        || !same(&arp.sender_hardware, &machine)
        || !same(&ethernet.source, &machine)
    {
        return Decision::Drop(Reason::Spoofed);
    }
    if same(&arp.target, &own) {
        return Decision::Drop(Reason::Arp);
    }
    let gateway = hardware(config.gateway);
    let asked = arp.target;
    arp.operation = REPLY;
    arp.target_hardware = machine;
    arp.target = own;
    arp.sender_hardware = gateway;
    arp.sender = asked;
    ethernet.destination = machine;
    ethernet.source = gateway;
    Decision::Redirect { ifindex }
}
