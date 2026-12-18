use aya_ebpf::bindings::TC_ACT_SHOT;
use aya_ebpf::helpers::bpf_redirect;
use aya_ebpf::programs::TcContext;
use virtax_network_maps::{Address, Config, Hardware, MOST_NAME_SERVERS, hardware};

const ETHERNET: usize = 0;
const IP: usize = ETHERNET + 14;
const UDP: usize = IP + 20;
const BOOTP: usize = UDP + 8;
const XID: usize = BOOTP + 4;
const FLAGS: usize = BOOTP + 10;
const CIADDR: usize = BOOTP + 12;
const CHADDR: usize = BOOTP + 28;
const SNAME: usize = CHADDR + 16;
const COOKIE: usize = BOOTP + 236;
const OPTIONS: usize = COOKIE + 4;
// RFC 951: the vendor area of a BOOTP message is at least 64 bytes, so a message is at least 300 bytes.
const VENDOR: usize = 64;
const ANSWER: usize = COOKIE + VENDOR;
const NAMES: usize = COOKIE - SNAME;
const ZEROS: usize = 64;

// RFC 2131: the magic cookie that starts the options.
const MAGIC: [u8; 4] = [99, 130, 83, 99];
const BROADCAST: u8 = 0x80;
const IHL_5: u8 = 0x45;
const TTL: u8 = 64;
const UDP_PROTOCOL: u8 = 17;
const SERVER_PORT: u8 = 67;
const CLIENT_PORT: u8 = 68;

const BOOTREQUEST: u8 = 1;
const BOOTREPLY: u8 = 2;
const ETHERNET_HARDWARE: u8 = 1;
const ETHERNET_LENGTH: u8 = 6;

const PAD: u8 = 0;
const SUBNET_MASK: u8 = 1;
const ROUTER: u8 = 3;
const DOMAIN_NAME_SERVER: u8 = 6;
// RFC 3442: a client that is given these routes uses them and not the router option.
const CLASSLESS_ROUTES: u8 = 121;
const ALONE: [u8; 4] = [255; 4];
const ON_THE_LINK: [u8; 4] = [0; 4];
const INTERFACE_MTU: u8 = 26;
const REQUESTED_ADDRESS: u8 = 50;
const LEASE_TIME: u8 = 51;
const MESSAGE_TYPE: u8 = 53;
const SERVER_IDENTIFIER: u8 = 54;
const END: u8 = 255;

const DISCOVER: u8 = 1;
const OFFER: u8 = 2;
const REQUEST: u8 = 3;
const ACK: u8 = 5;
const NAK: u8 = 6;

const MOST_OPTIONS: usize = 64;
const EVERYWHERE: Address = [255; 4];
const NOWHERE: Address = [0; 4];
const EVERYONE: Hardware = [0xff; 6];
const FOREVER: [u8; 4] = [0xff; 4];

#[derive(Clone, Copy)]
enum Answer {
    Offer,
    Ack,
    Nak,
}

impl Answer {
    const fn kind(self) -> u8 {
        match self {
            Self::Offer => OFFER,
            Self::Ack => ACK,
            Self::Nak => NAK,
        }
    }
}

struct Question {
    xid: [u8; 4],
    flags: [u8; 2],
    ciaddr: Address,
    chaddr: Hardware,
}

/// The net that asks, as its settings differ: one of the cluster's own has
/// its address in the cluster's block with the gateway, and is offered the
/// name servers; one of a connected network has an address of its routed
/// network's, alone on its link, reaches the gateway by a route given with
/// the settings, and asks the gateway for names, which answers it in its
/// own routed network.
#[derive(Clone, Copy)]
pub enum Asking {
    OfTheCluster,
    Connected,
}

// Inlined into each program that answers, as with one such program: called, its frame on top of theirs goes over the verifier's 512 bytes.
#[inline(always)]
pub fn answer(
    ctx: &mut TcContext,
    config: &Config,
    ifindex: u32,
    address: Address,
    asking: Asking,
) -> i32 {
    let Some((question, answer)) = ask(ctx, address) else {
        return TC_ACT_SHOT;
    };
    if write(ctx, config, address, &question, answer, asking).is_none() {
        return TC_ACT_SHOT;
    }
    // SAFETY: bpf_redirect only records the target device; it is valid in a tc program for any ifindex.
    let action = unsafe { bpf_redirect(ifindex, 0) };
    i32::try_from(action).unwrap_or(TC_ACT_SHOT)
}

#[inline(always)]
fn ask(ctx: &TcContext, address: Address) -> Option<(Question, Answer)> {
    if (ctx.len() as usize) < OPTIONS || ctx.load::<u8>(IP).ok()? != IHL_5 {
        return None;
    }
    let [op, htype, hlen, _] = ctx.load::<[u8; 4]>(BOOTP).ok()?;
    if op != BOOTREQUEST || htype != ETHERNET_HARDWARE || hlen != ETHERNET_LENGTH {
        return None;
    }
    if ctx.load::<[u8; 4]>(COOKIE).ok()? != MAGIC {
        return None;
    }
    let question = Question {
        xid: ctx.load(XID).ok()?,
        flags: ctx.load(FLAGS).ok()?,
        ciaddr: ctx.load(CIADDR).ok()?,
        chaddr: ctx.load(CHADDR).ok()?,
    };
    let (kind, requested) = options(ctx);
    let answer = match kind? {
        DISCOVER => Answer::Offer,
        REQUEST if requested.unwrap_or(question.ciaddr) == address => Answer::Ack,
        REQUEST => Answer::Nak,
        _ => return None,
    };
    Some((question, answer))
}

struct Walk {
    at: usize,
    kind: Option<u8>,
    requested: Option<Address>,
}

#[inline(always)]
fn options(ctx: &TcContext) -> (Option<u8>, Option<Address>) {
    let mut walk = Walk {
        at: OPTIONS,
        kind: None,
        requested: None,
    };
    for _ in 0..MOST_OPTIONS {
        if step(ctx, &mut walk).is_none() {
            break;
        }
    }
    (walk.kind, walk.requested)
}

#[inline(always)]
fn step(ctx: &TcContext, walk: &mut Walk) -> Option<()> {
    let code = ctx.load::<u8>(walk.at).ok()?;
    match code {
        PAD => {
            walk.at += 1;
            return Some(());
        }
        END => return None,
        _ => {}
    }
    let length = ctx.load::<u8>(walk.at + 1).ok()?;
    match (code, length) {
        (MESSAGE_TYPE, 1) => walk.kind = ctx.load::<u8>(walk.at + 2).ok(),
        (REQUESTED_ADDRESS, 4) => walk.requested = ctx.load::<Address>(walk.at + 2).ok(),
        _ => {}
    }
    walk.at += 2 + usize::from(length);
    Some(())
}

#[inline(always)]
fn write(
    ctx: &TcContext,
    config: &Config,
    address: Address,
    question: &Question,
    answer: Answer,
    asking: Asking,
) -> Option<()> {
    let broadcast = matches!(answer, Answer::Nak) || question.flags[0] & BROADCAST != 0;
    let (to, toward) = if broadcast {
        (EVERYONE, EVERYWHERE)
    } else {
        (question.chaddr, address)
    };
    let (yiaddr, ciaddr) = match answer {
        Answer::Offer => (address, NOWHERE),
        Answer::Ack => (address, question.ciaddr),
        Answer::Nak => (NOWHERE, NOWHERE),
    };
    ctx.change_tail(ANSWER as u32, 0).ok()?;

    let from = hardware(config.gateway);
    let mut ethernet = [0u8; 14];
    ethernet[..6].copy_from_slice(&to);
    ethernet[6..12].copy_from_slice(&from);
    ethernet[12..].copy_from_slice(&[0x08, 0x00]);
    ctx.store(ETHERNET, &ethernet, 0).ok()?;

    let mut ip = [0u8; 20];
    ip[0] = IHL_5;
    ip[2..4].copy_from_slice(&((ANSWER - IP) as u16).to_be_bytes());
    ip[8] = TTL;
    ip[9] = UDP_PROTOCOL;
    ip[12..16].copy_from_slice(&config.gateway);
    ip[16..20].copy_from_slice(&toward);
    let sum = checksum(&ip);
    ip[10..12].copy_from_slice(&sum);
    ctx.store(IP, &ip, 0).ok()?;

    let mut udp = [0u8; 8];
    udp[1] = SERVER_PORT;
    udp[3] = CLIENT_PORT;
    udp[4..6].copy_from_slice(&((ANSWER - UDP) as u16).to_be_bytes());
    ctx.store(UDP, &udp, 0).ok()?;

    let mut bootp = [0u8; SNAME - BOOTP];
    bootp[0] = BOOTREPLY;
    bootp[1] = ETHERNET_HARDWARE;
    bootp[2] = ETHERNET_LENGTH;
    bootp[4..8].copy_from_slice(&question.xid);
    bootp[10..12].copy_from_slice(&question.flags);
    bootp[12..16].copy_from_slice(&ciaddr);
    bootp[16..20].copy_from_slice(&yiaddr);
    bootp[28..34].copy_from_slice(&question.chaddr);
    ctx.store(BOOTP, &bootp, 0).ok()?;

    let zeros = [0u8; ZEROS];
    for part in 0..NAMES / ZEROS {
        ctx.store(SNAME + part * ZEROS, &zeros, 0).ok()?;
    }

    let vendor = vendor(config, answer, asking);
    ctx.store(COOKIE, &vendor, 0).ok()
}

#[inline(always)]
fn vendor(config: &Config, answer: Answer, asking: Asking) -> [u8; VENDOR] {
    let mut vendor = [0u8; VENDOR];
    vendor[..4].copy_from_slice(&MAGIC);
    vendor[4..7].copy_from_slice(&[MESSAGE_TYPE, 1, answer.kind()]);
    vendor[7..9].copy_from_slice(&[SERVER_IDENTIFIER, 4]);
    vendor[9..13].copy_from_slice(&config.gateway);
    if matches!(answer, Answer::Nak) {
        vendor[13] = END;
        return vendor;
    }
    vendor[13..15].copy_from_slice(&[LEASE_TIME, 4]);
    vendor[15..19].copy_from_slice(&FOREVER);
    vendor[19..21].copy_from_slice(&[SUBNET_MASK, 4]);
    vendor[21..25].copy_from_slice(match asking {
        Asking::OfTheCluster => &config.mask,
        Asking::Connected => &ALONE,
    });
    vendor[25..27].copy_from_slice(&[ROUTER, 4]);
    vendor[27..31].copy_from_slice(&config.gateway);
    vendor[31..33].copy_from_slice(&[INTERFACE_MTU, 2]);
    vendor[33..35].copy_from_slice(&config.mtu.to_be_bytes());
    let end = match asking {
        Asking::OfTheCluster => {
            let servers = usize::from(config.servers).min(MOST_NAME_SERVERS);
            if servers == 0 {
                35
            } else {
                vendor[35] = DOMAIN_NAME_SERVER;
                vendor[36] = (servers * 4) as u8;
                for (slot, server) in config.name_servers.iter().take(servers).enumerate() {
                    vendor[37 + slot * 4..41 + slot * 4].copy_from_slice(server);
                }
                37 + servers * 4
            }
        }
        Asking::Connected => {
            vendor[35..37].copy_from_slice(&[CLASSLESS_ROUTES, 14]);
            vendor[37] = 32;
            vendor[38..42].copy_from_slice(&config.gateway);
            vendor[42..46].copy_from_slice(&ON_THE_LINK);
            vendor[46] = 0;
            vendor[47..51].copy_from_slice(&config.gateway);
            vendor[51..53].copy_from_slice(&[DOMAIN_NAME_SERVER, 4]);
            vendor[53..57].copy_from_slice(&config.gateway);
            57
        }
    };
    if let Some(last) = vendor.get_mut(end) {
        *last = END;
    }
    vendor
}

#[inline(always)]
fn checksum(header: &[u8; 20]) -> [u8; 2] {
    let mut sum = 0u32;
    for pair in header.as_chunks::<2>().0 {
        sum += u32::from(u16::from_be_bytes(*pair));
    }
    sum = (sum & 0xffff) + (sum >> 16);
    sum = (sum & 0xffff) + (sum >> 16);
    (!(sum as u16)).to_be_bytes()
}
