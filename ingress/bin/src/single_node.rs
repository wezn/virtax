//! A single node's host, made ready for its three programs and taken back:
//! the ingress node's network namespace and its veth, the nodes' own
//! addresses, the public address in the namespace, what the namespace sends
//! out masqueraded, the host kept off the range's ports, and the host's two
//! programs that hand the ingress node's ports across. Run by a unit before
//! the three programs on every start of the host; every step leaves what is
//! there already as it is, so a run again changes nothing.

use std::net::Ipv4Addr;
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::process::Command;

use anyhow::{Context, bail};

/// The host's end of the veth, and the ingress node's.
pub const VETH: &str = "vx-ing";
pub const PEER: &str = "vx-ing0";
/// The hardware address of the ingress node's end, fixed so that the host's
/// program writes it into what it hands across without asking.
pub const PEER_HARDWARE: [u8; 6] = [0x02, 0x76, 0x78, 0x69, 0x6e, 0x67];
const TABLE: &str = "virtax-single-node";

#[derive(Debug, Clone)]
pub struct SingleNode {
    pub namespace: String,
    pub card: String,
    pub address: Ipv4Addr,
    pub worker: Ipv4Addr,
    pub ingress: Ipv4Addr,
    pub control: Ipv4Addr,
    pub prefix: u8,
    pub public_ports: Vec<RangeInclusive<u16>>,
    pub pins: PathBuf,
}

/// A span of ports as the flag gives it: `30000-32767`, or one port.
pub fn span(text: &str) -> anyhow::Result<RangeInclusive<u16>> {
    virtax_network::port_span(text).with_context(|| format!("{text} is no span of ports"))
}

fn hardware(address: [u8; 6]) -> String {
    address
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(":")
}

fn run(program: &str, arguments: &[&str]) -> anyhow::Result<()> {
    let output = Command::new(program)
        .args(arguments)
        .output()
        .with_context(|| format!("{program} does not run"))?;
    if !output.status.success() {
        bail!(
            "{program} {} failed: {}",
            arguments.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(())
}

fn ip(arguments: &[&str]) -> anyhow::Result<()> {
    run("ip", arguments)
}

fn nft(ruleset: &str) -> anyhow::Result<()> {
    use std::io::Write;
    let mut child = Command::new("nft")
        .args(["-f", "-"])
        .stdin(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .context("nft does not run")?;
    child
        .stdin
        .take()
        .context("nft's input")?
        .write_all(ruleset.as_bytes())?;
    let output = child.wait_with_output()?;
    if !output.status.success() {
        bail!(
            "nft failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(())
}

fn there(path: &str) -> bool {
    std::path::Path::new(path).exists()
}

fn device_here(name: &str) -> bool {
    Command::new("ip")
        .args(["link", "show", "dev", name])
        .output()
        .is_ok_and(|output| output.status.success())
}

const RESERVED: &str = "/proc/sys/net/ipv4/ip_local_reserved_ports";

/// The ports the kernel's list reserves, as spans.
fn reserved() -> anyhow::Result<Vec<RangeInclusive<u16>>> {
    let text = std::fs::read_to_string(RESERVED).context("the host's reserved ports")?;
    text.trim()
        .split(',')
        .filter(|part| !part.trim().is_empty())
        .map(span)
        .collect()
}

fn write_reserved(spans: &[RangeInclusive<u16>]) -> anyhow::Result<()> {
    let text = spans
        .iter()
        .map(|span| match span.start() == span.end() {
            true => span.start().to_string(),
            false => format!("{}-{}", span.start(), span.end()),
        })
        .collect::<Vec<_>>()
        .join(",");
    // An empty list is written as an empty line: the kernel takes nothing
    // written as no change.
    std::fs::write(RESERVED, format!("{text}\n")).context("the host's reserved ports")
}

/// The ports of `spans`, one by one, kept to the spans no wider than the
/// kernel takes them.
fn ports(spans: &[RangeInclusive<u16>]) -> std::collections::BTreeSet<u16> {
    spans.iter().flat_map(|span| span.clone()).collect()
}

fn spans_of(ports: &std::collections::BTreeSet<u16>) -> Vec<RangeInclusive<u16>> {
    let mut spans: Vec<RangeInclusive<u16>> = Vec::new();
    for port in ports.iter().copied() {
        match spans.last_mut() {
            Some(span) if u32::from(*span.end()) + 1 == u32::from(port) => {
                *span = *span.start()..=port;
            }
            _ => spans.push(port..=port),
        }
    }
    spans
}

const LOCAL: &str = "/proc/sys/net/ipv4/ip_local_port_range";

/// The ports the host takes for its own connections.
fn local_range() -> anyhow::Result<RangeInclusive<u16>> {
    let text = std::fs::read_to_string(LOCAL).context("the host's local port range")?;
    let mut bounds = text.split_whitespace().map(str::parse::<u16>);
    match (bounds.next(), bounds.next()) {
        (Some(Ok(low)), Some(Ok(high))) if low <= high => Ok(low..=high),
        _ => bail!("the host's local port range reads as {text:?}"),
    }
}

/// How many ports of `local` the host keeps for its own connections once
/// `reserved` is kept from it.
fn local_ports_left(
    local: &RangeInclusive<u16>,
    reserved: &std::collections::BTreeSet<u16>,
) -> usize {
    local
        .clone()
        .filter(|port| !reserved.contains(port))
        .count()
}

fn shown(spans: &[RangeInclusive<u16>]) -> String {
    spans
        .iter()
        .map(|span| format!("{}-{}", span.start(), span.end()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The address a line of /proc's socket tables holds: four bytes for IPv4,
/// sixteen for IPv6, each word written in the host's byte order.
fn listed_address(text: &str) -> Option<std::net::IpAddr> {
    let words: Option<Vec<[u8; 4]>> = (0..text.len() / 8)
        .map(|word| {
            u32::from_str_radix(text.get(word * 8..word * 8 + 8)?, 16)
                .ok()
                .map(u32::to_ne_bytes)
        })
        .collect();
    match words?.concat().as_slice() {
        [a, b, c, d] => Some(Ipv4Addr::new(*a, *b, *c, *d).into()),
        bytes => <[u8; 16]>::try_from(bytes)
            .ok()
            .map(|bytes| std::net::Ipv6Addr::from(bytes).into()),
    }
}

/// Whether a socket of this host's own listens on `port` of `transport` where
/// a caller of `address` meets it: on the address, or on every address.
fn listened(
    address: Ipv4Addr,
    transport: virtax_network::Transport,
    port: u16,
) -> anyhow::Result<bool> {
    let (tables, listening): (&[&str], Option<&str>) = match transport {
        virtax_network::Transport::Tcp => (&["tcp", "tcp6"], Some("0A")),
        virtax_network::Transport::Udp => (&["udp", "udp6"], None),
    };
    for table in tables {
        let path = format!("/proc/thread-self/net/{table}");
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error).with_context(|| format!("reading {path}")),
        };
        for line in text.lines().skip(1) {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let (Some(local), Some(state)) = (fields.get(1), fields.get(3)) else {
                continue;
            };
            let Some((at, on)) = local.split_once(':') else {
                continue;
            };
            if u16::from_str_radix(on, 16).ok() != Some(port)
                || listening.is_some_and(|wanted| *state != wanted)
            {
                continue;
            }
            let meets = match listed_address(at) {
                Some(std::net::IpAddr::V4(at)) => at.is_unspecified() || at == address,
                Some(std::net::IpAddr::V6(at)) => {
                    at.is_unspecified() || at.to_ipv4_mapped() == Some(address)
                }
                None => false,
            };
            if meets {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

impl SingleNode {
    fn block(&self) -> String {
        let mask = u32::MAX
            .checked_shl(32 - u32::from(self.prefix))
            .unwrap_or(0);
        let network = Ipv4Addr::from(u32::from(self.worker) & mask);
        format!("{network}/{}", self.prefix)
    }

    /// Makes the host ready for its three programs. Whatever is there
    /// already is kept, so that a run on a host that has it changes nothing.
    pub fn up(&self) -> anyhow::Result<()> {
        if !(8..=30).contains(&self.prefix) {
            bail!(
                "a block of /{} holds no three nodes' addresses",
                self.prefix
            );
        }
        // The range's ports are kept from the host's own connections: a
        // range that covers the host's whole local port range would leave it
        // none, and nothing is made.
        // The ingress node serves 53, 80 and 443 on the address itself, and
        // the host hands them across whatever the range: a listener of the
        // host's own there would never be reached, and nothing is made.
        for (transport, port) in virtax_network::SERVED_HERE {
            if listened(self.address, transport, port)? {
                bail!(
                    "something of the host's own listens on {}:{port} ({}): on a single node the ingress node serves 53, 80 and 443 on the address itself; stop it, or have it listen on another address",
                    self.address,
                    match transport {
                        virtax_network::Transport::Tcp => "tcp",
                        virtax_network::Transport::Udp => "udp",
                    }
                );
            }
        }
        let local = local_range()?;
        let mut kept = ports(&reserved()?);
        kept.extend(ports(&self.public_ports));
        if local_ports_left(&local, &kept) == 0 {
            bail!(
                "the range's ports ({}) cover the host's whole local port range ({}-{}): the host would have no port for its own connections; give the range ports outside it, as 30000-32767",
                shown(&self.public_ports),
                local.start(),
                local.end()
            );
        }
        let namespace = self.namespace.as_str();
        if !there(&format!("/run/netns/{namespace}")) {
            ip(&["netns", "add", namespace])?;
        }
        if !device_here(VETH) {
            ip(&[
                "link", "add", VETH, "type", "veth", "peer", "name", PEER, "netns", namespace,
            ])?;
        }
        let prefix = self.prefix.to_string();
        for at in [self.worker, self.control] {
            ip(&["address", "replace", &format!("{at}/{prefix}"), "dev", VETH])?;
        }
        ip(&["link", "set", VETH, "up"])?;
        let inside = |arguments: &[&str]| {
            let mut all = vec!["-n", namespace];
            all.extend_from_slice(arguments);
            ip(&all)
        };
        inside(&["link", "set", PEER, "address", &hardware(PEER_HARDWARE)])?;
        inside(&[
            "address",
            "replace",
            &format!("{}/{prefix}", self.ingress),
            "dev",
            PEER,
        ])?;
        inside(&["link", "set", PEER, "up"])?;
        inside(&["link", "set", "lo", "up"])?;
        inside(&[
            "address",
            "replace",
            &format!("{}/32", self.address),
            "dev",
            "lo",
        ])?;
        inside(&[
            "route",
            "replace",
            "default",
            "via",
            &self.worker.to_string(),
        ])?;
        // The namespace asks who has the host's end from its own address on
        // the veth: asked from the public address, which the host has too,
        // the host would never answer.
        run(
            "ip",
            &[
                "netns",
                "exec",
                namespace,
                "sysctl",
                "-qw",
                "net.ipv4.conf.all.arp_announce=2",
                &format!("net.ipv4.conf.{PEER}.arp_announce=2"),
                // The edge sends a machine's answers on by the namespace's
                // routes, as the kernel forwards: on an ingress node's host
                // forwarding is on, and in its namespace it must be too.
                "net.ipv4.ip_forward=1",
            ],
        )?;
        std::fs::write("/proc/sys/net/ipv4/ip_forward", "1").context("forwarding on the host")?;
        // What this run adds to the reserved ports, with what an earlier run
        // added that is reserved still: `down` takes out exactly those, and
        // what the operator reserved before stays.
        let before = ports(&reserved()?);
        let mut added: std::collections::BTreeSet<u16> = ports(&self.public_ports)
            .difference(&before)
            .copied()
            .collect();
        added.extend(
            ports(&virtax_network::reserved_by_up(&self.pins))
                .intersection(&before)
                .copied(),
        );
        let mut reserve = before;
        reserve.extend(ports(&self.public_ports));
        write_reserved(&spans_of(&reserve))?;
        let source = virtax_network::masquerade_span(&self.public_ports)
            .context("the range's ports leave the host none to send out from")?;
        nft(&format!(
            "table ip {TABLE} {{\n\
             \tchain out {{ type nat hook postrouting priority srcnat; policy accept; }}\n\
             }}\n\
             flush chain ip {TABLE} out\n\
             add rule ip {TABLE} out oifname \"{card}\" ip saddr {block} meta l4proto {{ tcp, udp }} masquerade to :{low}-{high}\n\
             add rule ip {TABLE} out oifname \"{card}\" ip saddr {block} masquerade\n",
            card = self.card,
            block = self.block(),
            low = source.start(),
            high = source.end(),
        ))?;
        virtax_network::hand_across(&virtax_network::SingleNodeSide {
            pins: self.pins.clone(),
            address: self.address,
            given: self.public_ports.clone(),
            added: spans_of(&added),
            card: self.card.clone(),
            veth: VETH.to_owned(),
            peer: PEER_HARDWARE,
        })?;
        tracing::info!(
            namespace,
            card = self.card,
            address = %self.address,
            worker = %self.worker,
            ingress = %self.ingress,
            control = %self.control,
            "the single node is ready for its three programs"
        );
        Ok(())
    }

    /// Takes back all that `up` made. What is gone already is let be.
    pub fn down(&self) -> anyhow::Result<()> {
        let added = ports(&virtax_network::reserved_by_up(&self.pins));
        virtax_network::take_back(&self.pins)?;
        if device_here(VETH) {
            ip(&["link", "del", VETH])?;
        }
        if there(&format!("/run/netns/{}", self.namespace)) {
            ip(&["netns", "del", &self.namespace])?;
        }
        if nft(&format!("delete table ip {TABLE}\n")).is_err() {
            tracing::debug!("the host's table was gone already");
        }
        let mut reserve = ports(&reserved()?);
        for port in added {
            reserve.remove(&port);
        }
        write_reserved(&spans_of(&reserve))?;
        tracing::info!(
            namespace = self.namespace,
            "the single node's side is taken back"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spans_of_ports_read_and_write_as_the_kernel_lists_them() {
        assert_eq!(span("30000-32767").unwrap(), 30_000..=32_767);
        assert_eq!(span("443").unwrap(), 443..=443);
        assert!(span("0-10").is_err());
        assert!(span("20-10").is_err());
        let joined = ports(&[30_000..=30_002, 30_003..=30_004, 443..=443]);
        assert_eq!(spans_of(&joined), vec![443..=443, 30_000..=30_004]);
    }

    #[test]
    #[expect(
        clippy::single_range_in_vec_init,
        reason = "each list holds the range's spans, one span or more"
    )]
    fn a_range_that_covers_the_hosts_local_ports_leaves_it_none() {
        let local = 32_768..=60_999;
        assert_eq!(local_ports_left(&local, &ports(&[30_000..=32_767])), 28_232);
        assert_eq!(local_ports_left(&local, &ports(&[10_000..=65_535])), 0);
        assert_eq!(
            local_ports_left(&local, &ports(&[32_768..=50_000, 50_001..=60_999])),
            0
        );
        assert_eq!(local_ports_left(&local, &ports(&[32_768..=60_998])), 1);
    }

    #[test]
    fn the_proc_tables_addresses_read_in_the_hosts_byte_order() {
        let loopback = u32::from_ne_bytes([127, 0, 0, 1]);
        assert_eq!(
            listed_address(&format!("{loopback:08X}")),
            Some(Ipv4Addr::LOCALHOST.into())
        );
        assert_eq!(
            listed_address("00000000000000000000000000000000"),
            Some(std::net::Ipv6Addr::UNSPECIFIED.into())
        );
        assert_eq!(listed_address("zz"), None);
    }

    #[test]
    fn the_nodes_block_is_the_one_their_addresses_share() {
        let host = SingleNode {
            namespace: "vx-ingress".into(),
            card: "eth0".into(),
            address: Ipv4Addr::new(203, 0, 113, 10),
            worker: Ipv4Addr::new(10, 255, 255, 249),
            ingress: Ipv4Addr::new(10, 255, 255, 250),
            control: Ipv4Addr::new(10, 255, 255, 251),
            prefix: 29,
            public_ports: Vec::new(),
            pins: PathBuf::from("/sys/fs/bpf/virtax-single-node"),
        };
        assert_eq!(host.block(), "10.255.255.248/29");
    }
}
