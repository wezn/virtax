//! A host's worker network opened as an endpoint of the stand-in fabric, with one net of a
//! connected network, and this program as that net's machine: it answers every UDP datagram
//! it is sent, and with --ask sends one to another machine each second and says each answer.
use std::fs::{File, OpenOptions};
use std::io::{Read as _, Write as _};
use std::net::Ipv4Addr;
use std::os::fd::AsRawFd as _;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context as _, bail};
use clap::Parser;
use virtax_network::{
    Block, ConnectedRoute, Egress, Endpoint, NetRoute, Network, NetworkId, Place, Position, Routes,
    Scope, Settings, TapName, Vni,
};
use virtax_network_maps::hardware;

// The header a tap opened with IFF_VNET_HDR puts before each frame (struct virtio_net_hdr).
const VIRTIO_NET_HEADER: usize = 10;
const PORT: u16 = 7777;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    pins: PathBuf,
    /// The node's own address, on the host's card to the outside.
    #[arg(long)]
    this: Ipv4Addr,
    #[arg(long)]
    endpoint: Ipv4Addr,
    #[arg(long, value_delimiter = ',')]
    links: Vec<String>,
    #[arg(long)]
    vni: u32,
    /// The connected network's range, as A.B.C.D/LEN.
    #[arg(long)]
    range: String,
    /// The machine's address, in the range.
    #[arg(long)]
    machine: Ipv4Addr,
    #[arg(long)]
    tap: String,
    /// Another machine to send to each second.
    #[arg(long)]
    ask: Option<Ipv4Addr>,
}

fn checksum(header: &[u8]) -> u16 {
    let sum: u32 = header
        .chunks(2)
        .map(|pair| u32::from(u16::from_be_bytes([pair[0], *pair.get(1).unwrap_or(&0)])))
        .sum();
    let folded = (sum & 0xffff) + (sum >> 16);
    !u16::try_from((folded & 0xffff) + (folded >> 16)).unwrap_or(0)
}

fn udp_frame(
    gateway: Ipv4Addr,
    from: (Ipv4Addr, u16),
    to: (Ipv4Addr, u16),
    payload: &[u8],
) -> Vec<u8> {
    let udp_length = u16::try_from(8 + payload.len()).unwrap_or(u16::MAX);
    let mut ip = vec![0x45, 0];
    ip.extend((20 + udp_length).to_be_bytes());
    ip.extend([0, 0, 0x40, 0, 64, 17, 0, 0]);
    ip.extend(from.0.octets());
    ip.extend(to.0.octets());
    let sum = checksum(&ip);
    ip[10..12].copy_from_slice(&sum.to_be_bytes());
    let mut frame = vec![0; VIRTIO_NET_HEADER];
    frame.extend(hardware(gateway.octets()));
    frame.extend(hardware(from.0.octets()));
    frame.extend([0x08, 0x00]);
    frame.extend(ip);
    frame.extend(from.1.to_be_bytes());
    frame.extend(to.1.to_be_bytes());
    frame.extend(udp_length.to_be_bytes());
    frame.extend([0, 0]);
    frame.extend(payload);
    frame
}

struct Datagram {
    from: (Ipv4Addr, u16),
    to: (Ipv4Addr, u16),
    payload: Vec<u8>,
}

fn datagram(frame: &[u8]) -> Option<Datagram> {
    let ethernet = frame.get(VIRTIO_NET_HEADER..)?;
    if ethernet.get(12..14)? != [0x08, 0x00] {
        return None;
    }
    let ip = ethernet.get(14..)?;
    let header = usize::from(ip.first()? & 0x0f) * 4;
    if *ip.get(9)? != 17 {
        return None;
    }
    let address = |at: usize| -> Option<Ipv4Addr> {
        Some(Ipv4Addr::from(
            <[u8; 4]>::try_from(ip.get(at..at + 4)?).ok()?,
        ))
    };
    let udp = ip.get(header..)?;
    let port =
        |at: usize| -> Option<u16> { Some(u16::from_be_bytes([*udp.get(at)?, *udp.get(at + 1)?])) };
    let length = usize::from(port(4)?);
    Some(Datagram {
        from: (address(12)?, port(0)?),
        to: (address(16)?, port(2)?),
        payload: udp.get(8..length)?.to_vec(),
    })
}

fn queue(name: &str) -> anyhow::Result<File> {
    let tun = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/net/tun")
        .context("opening /dev/net/tun")?;
    // SAFETY: ifreq is plain data for which all zeroes is a valid value.
    let mut request: libc::ifreq = unsafe { std::mem::zeroed() };
    for (slot, byte) in request.ifr_name.iter_mut().zip(name.bytes()) {
        *slot = libc::c_char::from_ne_bytes([byte]);
    }
    let flags = libc::IFF_TAP | libc::IFF_NO_PI | libc::IFF_VNET_HDR | libc::IFF_MULTI_QUEUE;
    request.ifr_ifru.ifru_flags = i16::try_from(flags)?;
    // SAFETY: TUNSETIFF reads and writes the ifreq it is given, which lives across the call.
    if unsafe { libc::ioctl(tun.as_raw_fd(), libc::TUNSETIFF, &raw mut request) } < 0 {
        bail!("a queue of {name}: {}", std::io::Error::last_os_error());
    }
    Ok(tun)
}

fn ready(queue: &File, within: Duration) -> bool {
    let mut wait = libc::pollfd {
        fd: queue.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let milliseconds = libc::c_int::try_from(within.as_millis()).unwrap_or(libc::c_int::MAX);
    // SAFETY: poll reads and writes one pollfd, which lives across the call.
    unsafe { libc::poll(&raw mut wait, 1, milliseconds) > 0 }
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_ansi(false)
        .init();
    let args = Args::parse();
    let gateway = Ipv4Addr::new(10, 64, 0, 1);
    let vni = Vni::new(args.vni)?;
    let (address, length) = args
        .range
        .split_once('/')
        .context("a range as A.B.C.D/LEN")?;
    let range = Block::new(address.parse()?, length.parse()?)?;
    let settings = Settings {
        addresses: Block::new(Ipv4Addr::new(10, 64, 0, 0), 10)?,
        gateway,
        this: args.this,
        mtu: 1450,
        name_servers: Vec::new(),
        underlay: args.this,
        pins: args.pins,
        outside: None,
        edges: Vec::new(),
        answered_from: Vec::new(),
        largest_segments: Vec::new(),
        single_node: None,
        endpoint: Some(Endpoint {
            address: args.endpoint,
            router: virtax_fabric_maps::router_address(args.endpoint.octets()),
            links: args
                .links
                .iter()
                .map(|link| link.parse())
                .collect::<Result<_, _>>()?,
        }),
    };
    let mut network = Network::open(settings)?;
    let tap: TapName = args.tap.parse()?;
    network.tap(&tap, Scope::Evpn(vni), args.machine)?;
    let network_id = NetworkId::new("connected");
    network.apply(&Routes {
        nets: vec![NetRoute {
            scope: Scope::Evpn(vni),
            address: args.machine,
            network: network_id.clone(),
            place: Place::Here { tap: tap.clone() },
            egress: Egress::Everything,
            at: Position(1),
            owner: "machine".to_owned(),
            name: "eth0".to_owned(),
        }],
        connected: vec![ConnectedRoute {
            vni,
            network: network_id,
            range,
        }],
        ..Routes::default()
    })?;
    let mut machine = queue(tap.as_str())?;
    println!("the machine {} is on {tap}", args.machine);
    let mut buffer = vec![0; 65_536];
    let mut asked = 0_u64;
    let mut next = Instant::now();
    loop {
        if let Some(far) = args.ask
            && Instant::now() >= next
        {
            asked += 1;
            let question = format!("question {asked}");
            machine.write_all(&udp_frame(
                gateway,
                (args.machine, PORT),
                (far, PORT),
                question.as_bytes(),
            ))?;
            next = Instant::now() + Duration::from_secs(1);
        }
        if !ready(&machine, Duration::from_millis(100)) {
            continue;
        }
        let read = machine.read(&mut buffer)?;
        let Some(heard) = datagram(&buffer[..read]) else {
            continue;
        };
        if heard.to.0 != args.machine {
            continue;
        }
        if let Some(asked) = heard.payload.strip_prefix(b"question ") {
            let mut answer = b"answer ".to_vec();
            answer.extend(asked);
            machine.write_all(&udp_frame(gateway, heard.to, heard.from, &answer))?;
            println!("asked by {}", heard.from.0);
        } else if heard.payload.starts_with(b"answer ") {
            println!(
                "answered by {}: {}",
                heard.from.0,
                String::from_utf8_lossy(&heard.payload)
            );
        }
        std::io::stdout().flush()?;
    }
}
