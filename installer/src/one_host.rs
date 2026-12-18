//! A cluster file whose nodes are all on one host, a single node: three programs side by side, each with an
//! address of its own on that host, from a small range the installer picks there. The installer tells that the
//! nodes are on one host from the host itself (its machine id), never from their addresses; the file's one
//! address, the host's own, stays where the API is reached from another computer and what the ranges give out.

use std::net::{Ipv4Addr, SocketAddr};

use anyhow::{Context, Result, bail};

use crate::spec::{ClusterSpec, MACHINE_ADDRESSES};

/// The ranges the nodes of a single node take their own addresses from, the first that meets no address and no
/// route of the host.
pub(crate) const RANGES: [Ipv4Addr; 3] = [
    Ipv4Addr::new(10, 255, 255, 248),
    Ipv4Addr::new(172, 31, 255, 248),
    Ipv4Addr::new(192, 168, 255, 248),
];

/// The length of a range's prefix: eight addresses.
pub(crate) const RANGE_PREFIX: u8 = 29;

/// The host's end of the pair the ingress node is set apart behind, which carries the range once it is there.
pub(crate) const HOST_END: &str = "vx-ing";

/// What virtax-single-node.service reads: the arguments of the single node's network, written by `up`.
pub(crate) const SINGLE_NODE_ENV: &str = "/etc/virtax/single-node.env";

/// The pair's far end, in the ingress node's namespace: the card its edge carries the public ports on.
pub(crate) const FAR_END: &str = "vx-ing0";

/// The flags the ingress node of a single node is given beside its edge: its own pins, and the pins of the two
/// programs on the host that hand the public ports across. The second flag's name is the ingress program's (vf-int's
/// pull request B).
pub(crate) const INGRESS_FLAGS: [&str; 4] = [
    "--pins",
    "/sys/fs/bpf/virtax-ingress",
    "--single-node-pins",
    "/sys/fs/bpf/virtax-single-node",
];

/// The flags the worker of a single node is given beside its spans: the pins of the two programs on the host, whose
/// maps it reads so that a machine reaches a port virtax has on the host's own address.
pub(crate) const WORKER_FLAGS: [&str; 2] = ["--single-node-pins", "/sys/fs/bpf/virtax-single-node"];

/// A single node's network, as the installer sets it apart on the host: the host's address and the nodes' range,
/// the card the host's traffic leaves by, and the spans of ports the host's address gives out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SingleNode {
    pub(crate) one: OneHost,
    pub(crate) card: String,
    pub(crate) spans: Vec<(u16, u16)>,
}

impl SingleNode {
    /// /etc/virtax/single-node.env: what virtax-single-node.service gives `virtax-ingress single-node up`.
    pub(crate) fn env(&self) -> String {
        let mut args = vec![
            "--card".to_owned(),
            self.card.clone(),
            "--address".to_owned(),
            self.one.host.to_string(),
            "--worker-at".to_owned(),
            self.one.worker().to_string(),
            "--ingress-at".to_owned(),
            self.one.ingress().to_string(),
            "--control-at".to_owned(),
            self.one.control().to_string(),
            "--prefix".to_owned(),
            RANGE_PREFIX.to_string(),
        ];
        for span in spans_said(&self.spans) {
            args.push("--public-ports".to_owned());
            args.push(span);
        }
        format!("VIRTAX_SINGLE_NODE_ARGS=\"{}\"\n", args.join(" "))
    }
}

/// Each span as the programs take it: LO-HI.
pub(crate) fn spans_said(spans: &[(u16, u16)]) -> Vec<String> {
    spans
        .iter()
        .map(|(from, to)| format!("{from}-{to}"))
        .collect()
}

/// The spans of ports the file's ports ranges give out of the host's address: each range of use "ports" whose
/// blocks hold it, by its `only`, or every port when it says none.
pub(crate) fn spans(spec: &ClusterSpec, host: Ipv4Addr) -> Vec<(u16, u16)> {
    let mut spans = Vec::new();
    for range in &spec.cluster.ranges {
        if range.get("use").and_then(toml::Value::as_str) != Some("ports") {
            continue;
        }
        let holds = range
            .get("blocks")
            .and_then(toml::Value::as_array)
            .is_some_and(|blocks| {
                blocks
                    .iter()
                    .filter_map(toml::Value::as_str)
                    .filter_map(Prefix::parse)
                    .any(|block| block.contains(host))
            });
        if !holds {
            continue;
        }
        match range.get("only").and_then(toml::Value::as_array) {
            None => spans.push((1, u16::MAX)),
            Some(only) => {
                for span in only {
                    let bound = |key: &str| {
                        span.get(key)
                            .and_then(toml::Value::as_integer)
                            .and_then(|port| u16::try_from(port).ok())
                    };
                    if let (Some(from), Some(to)) = (bound("from"), bound("to")) {
                        spans.push((from, to));
                    }
                }
            }
        }
    }
    spans
}

/// The name of a range for ports holding the host's address that says no `only`, and so would give out every port.
pub(crate) fn unbounded_ports(spec: &ClusterSpec, host: Ipv4Addr) -> Option<String> {
    spec.cluster.ranges.iter().find_map(|range| {
        let ports = range.get("use").and_then(toml::Value::as_str) == Some("ports");
        let holds = range
            .get("blocks")
            .and_then(toml::Value::as_array)
            .is_some_and(|blocks| {
                blocks
                    .iter()
                    .filter_map(toml::Value::as_str)
                    .filter_map(Prefix::parse)
                    .any(|block| block.contains(host))
            });
        (ports && holds && range.get("only").is_none()).then(|| {
            range
                .get("name")
                .and_then(toml::Value::as_str)
                .unwrap_or("of the host's address")
                .to_owned()
        })
    })
}

/// What the host listens on, as `ss -Hlnp` says for tcp (`---` before udp): each socket's address, port, protocol
/// and program.
pub(crate) fn listening(said: &str) -> Vec<(String, u16, &'static str, String)> {
    let (tcp, udp) = said.split_once("\n---\n").unwrap_or((said, ""));
    let mut sockets = Vec::new();
    for (protocol, text) in [("tcp", tcp), ("udp", udp)] {
        for line in text.lines() {
            let words: Vec<&str> = line.split_whitespace().collect();
            let Some(local) = words.get(3) else {
                continue;
            };
            let Some((address, port)) = local.rsplit_once(':') else {
                continue;
            };
            let Ok(port) = port.parse::<u16>() else {
                continue;
            };
            let address = address
                .trim_start_matches('[')
                .split(['%', ']'])
                .next()
                .unwrap_or("")
                .to_owned();
            let program = words
                .iter()
                .find_map(|word| word.strip_prefix("users:((\""))
                .and_then(|rest| rest.split('"').next())
                .unwrap_or("the kernel")
                .to_owned();
            sockets.push((address, port, protocol, program));
        }
    }
    sockets
}

/// Whether a socket ss shows at `address` holds the host's IPv4 address `host`: one bound to it, to 0.0.0.0, or to
/// every address of both families (`*`). One bound to `[::]` alone is IPv6's only, and holds no IPv4 port.
fn holds_the_address(address: &str, host: &str) -> bool {
    [host, "0.0.0.0", "*"].contains(&address)
}

/// The host's own sockets that a span would take: listening on the host's address, or on every address, at a port
/// the spans give out. A single node's own programs listen at addresses of their own and are never among them.
pub(crate) fn taken_ports(
    sockets: &[(String, u16, &'static str, String)],
    spans: &[(u16, u16)],
    host: Ipv4Addr,
) -> Vec<String> {
    let host = host.to_string();
    sockets
        .iter()
        .filter(|(address, port, _, _)| {
            holds_the_address(address, &host)
                && spans.iter().any(|(from, to)| (*from..=*to).contains(port))
        })
        .map(|(address, port, protocol, program)| {
            format!("{program} on {address}:{port}/{protocol}")
        })
        .collect()
}

/// The ports of the host's address the ingress node of a single node takes for itself, beside the spans: 80 and 443
/// when a range for hosts holds the address, and 53 (TCP and UDP) when the file gives the ingress node the address to
/// answer DNS on. Each with its protocol and what it is for.
pub(crate) fn ingress_own_ports(
    spec: &ClusterSpec,
    host: Ipv4Addr,
) -> Vec<(u16, &'static str, &'static str)> {
    let mut own = Vec::new();
    let hosts = spec.cluster.ranges.iter().any(|range| {
        range.get("use").and_then(toml::Value::as_str) == Some("hosts")
            && range
                .get("blocks")
                .and_then(toml::Value::as_array)
                .is_some_and(|blocks| {
                    blocks
                        .iter()
                        .filter_map(toml::Value::as_str)
                        .filter_map(Prefix::parse)
                        .any(|block| block.contains(host))
                })
    });
    if hosts {
        own.extend([(80, "tcp", "hosts"), (443, "tcp", "hosts")]);
    }
    let dns = spec
        .ingress
        .iter()
        .filter_map(|node| node.dns.as_ref())
        .any(|dns| {
            dns.address
                .parse::<Ipv4Addr>()
                .is_ok_and(|address| address == host)
        });
    if dns {
        own.extend([(53, "tcp", "DNS"), (53, "udp", "DNS")]);
    }
    own
}

/// The host's own sockets on the host's address, or on every address, at a port and protocol the ingress node is to
/// take for itself.
pub(crate) fn taken_own_ports(
    sockets: &[(String, u16, &'static str, String)],
    own: &[(u16, &'static str, &'static str)],
    host: Ipv4Addr,
) -> Vec<String> {
    let host = host.to_string();
    sockets
        .iter()
        .filter(|(address, port, protocol, _)| {
            holds_the_address(address, &host)
                && own.iter().any(|(wanted, wanted_protocol, _)| {
                    wanted == port && wanted_protocol == protocol
                })
        })
        .map(|(address, port, protocol, program)| {
            format!("{program} on {address}:{port}/{protocol}")
        })
        .collect()
}

/// Whether the host keeps a port of its local port range `local` for its own connections out once `spans` are
/// kept from it.
pub(crate) fn leaves_local_ports(local: (u16, u16), spans: &[(u16, u16)]) -> bool {
    (local.0..=local.1).any(|port| !spans.iter().any(|(from, to)| (*from..=*to).contains(&port)))
}

/// A block of IPv4 addresses: its first address and its prefix's length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Prefix {
    first: u32,
    length: u8,
}

impl Prefix {
    pub(crate) fn new(address: Ipv4Addr, length: u8) -> Self {
        let mask = mask(length);
        Self {
            first: u32::from(address) & mask,
            length,
        }
    }

    pub(crate) fn parse(text: &str) -> Option<Self> {
        let (address, length) = text.split_once('/').unwrap_or((text, "32"));
        let length: u8 = length.parse().ok().filter(|length| *length <= 32)?;
        Some(Self::new(address.parse().ok()?, length))
    }

    fn last(self) -> u32 {
        self.first | !mask(self.length)
    }

    pub(crate) fn meets(self, other: Self) -> bool {
        self.first <= other.last() && other.first <= self.last()
    }

    pub(crate) fn contains(self, address: Ipv4Addr) -> bool {
        self.meets(Self::new(address, 32))
    }
}

impl std::fmt::Display for Prefix {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}/{}", Ipv4Addr::from(self.first), self.length)
    }
}

fn mask(length: u8) -> u32 {
    u32::MAX.checked_shl(32 - u32::from(length)).unwrap_or(0)
}

/// What the host has that a range must not meet: its addresses and its routes, each with the device it is on.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Seen {
    pub(crate) addresses: Vec<(Prefix, String)>,
    pub(crate) routes: Vec<(Prefix, String)>,
}

/// What `ip -o -4 addr show`, a line `---`, then `ip -4 route show table all` print on the host, read: a default
/// route meets every range and is left out, as is a route with no device.
pub(crate) fn seen(text: &str) -> Seen {
    let (addresses, routes) = text.split_once("\n---\n").unwrap_or((text, ""));
    let mut seen = Seen::default();
    for line in addresses.lines() {
        let words: Vec<&str> = line.split_whitespace().collect();
        let (Some(device), Some(at)) = (
            words.get(1),
            words
                .iter()
                .position(|word| *word == "inet")
                .and_then(|at| words.get(at + 1)),
        ) else {
            continue;
        };
        if let Some(prefix) = Prefix::parse(at) {
            seen.addresses.push((prefix, (*device).to_owned()));
        }
    }
    const KINDS: [&str; 10] = [
        "unicast",
        "local",
        "broadcast",
        "multicast",
        "anycast",
        "blackhole",
        "unreachable",
        "prohibit",
        "throw",
        "nat",
    ];
    for line in routes.lines() {
        let mut words = line.split_whitespace().peekable();
        if words.peek().is_some_and(|word| KINDS.contains(word)) {
            words.next();
        }
        let Some(to) = words.next() else {
            continue;
        };
        if to == "default" {
            continue;
        }
        let rest: Vec<&str> = words.collect();
        let device = rest
            .iter()
            .position(|word| *word == "dev")
            .and_then(|at| rest.get(at + 1))
            .map(|device| (*device).to_owned())
            .unwrap_or_default();
        if let Some(prefix) = Prefix::parse(to) {
            seen.routes.push((prefix, device));
        }
    }
    seen
}

/// The range for the nodes' own addresses on a host that has `seen`, beside the machines' `machines`: the one the
/// host's end of the pair already carries, the installer's own from a run before, else the first of [`RANGES`]
/// that meets no address and no route of the host and not the machines' addresses. None free: why each is not.
pub(crate) fn pick(
    seen: &Seen,
    cluster: &[(Prefix, String)],
) -> std::result::Result<Prefix, Vec<String>> {
    let ranges = RANGES.map(|first| Prefix::new(first, RANGE_PREFIX));
    if let Some(ours) = ranges.into_iter().find(|range| {
        seen.addresses
            .iter()
            .any(|(at, device)| device == HOST_END && range.contains(Ipv4Addr::from(at.first)))
    }) {
        return Ok(ours);
    }
    let mut why = Vec::new();
    for range in ranges {
        let met = seen
            .addresses
            .iter()
            .find(|(at, _)| range.meets(*at))
            .map(|(at, device)| format!("{range} meets the host's address {at} on {device}"))
            .or_else(|| {
                seen.routes
                    .iter()
                    .find(|(to, _)| range.meets(*to))
                    .map(|(to, device)| match device.is_empty() {
                        true => format!("{range} meets the host's route to {to}"),
                        false => format!("{range} meets the host's route to {to} on {device}"),
                    })
            })
            .or_else(|| {
                cluster
                    .iter()
                    .find(|(block, _)| range.meets(*block))
                    .map(|(block, what)| format!("{range} meets {what} {block}"))
            });
        match met {
            None => return Ok(range),
            Some(met) => why.push(met),
        }
    }
    Err(why)
}

/// A single node's host: its own address, the file's, and the range its nodes take their own addresses from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OneHost {
    pub(crate) host: Ipv4Addr,
    pub(crate) range: Prefix,
}

impl OneHost {
    fn nth(self, n: u32) -> Ipv4Addr {
        Ipv4Addr::from(self.range.first + n)
    }

    /// The worker's own address: the range's first, on the host's end of the pair.
    pub(crate) fn worker(self) -> Ipv4Addr {
        self.nth(1)
    }

    /// The ingress node's own address: the range's second, at the far end, set apart.
    pub(crate) fn ingress(self) -> Ipv4Addr {
        self.nth(2)
    }

    /// The control node's own address: the range's third, on the host's end of the pair.
    pub(crate) fn control(self) -> Ipv4Addr {
        self.nth(3)
    }
}

/// The host's one address a single node's file says: every node's `at` as written, which must be one IPv4 address.
pub(crate) fn host_address(spec: &ClusterSpec) -> Result<Ipv4Addr> {
    let said: Vec<(&str, String)> = spec
        .control
        .iter()
        .map(|node| (node.name.as_str(), node.at.clone()))
        .chain(
            spec.worker
                .iter()
                .map(|node| (node.name.as_str(), node.at.to_string())),
        )
        .chain(
            spec.ingress
                .iter()
                .map(|node| (node.name.as_str(), node.at.clone())),
        )
        .collect();
    let Some((_, first)) = said.first() else {
        bail!("a cluster file with no node is no single node");
    };
    if let Some((name, other)) = said.iter().find(|(_, at)| at != first) {
        bail!(
            "the nodes of this file are all on one host but do not say one address: '{}' says {first} and '{name}' says {other}; a single node says the host's own address once, as cluster.at, and the installer gives each node an address of its own",
            said[0].0
        );
    }
    first.parse().with_context(|| {
        format!("a single node's address, {first}, is not an IPv4 address: it is the host's own")
    })
}

/// Puts each node of a single node at its own address on the host, listening there; and the control node's API,
/// unless the file says where, at the host's own address too, so that it is reached from another computer. The
/// ingress node is set apart, its edge on the pair's far end; the worker is given the spans of public ports.
pub(crate) fn place(spec: &mut ClusterSpec, one: OneHost) -> Result<()> {
    let Some(card) = spec.worker.first().and_then(|node| node.outside.clone()) else {
        bail!(
            "a single node needs the worker's outside: the card the host's own traffic leaves by, which the machines' and the public ports' answers leave by too (say it once as [cluster.worker] outside)"
        );
    };
    let spans = spans(spec, one.host);
    if let Some(unbounded) = unbounded_ports(spec, one.host) {
        bail!(
            "the range for ports '{unbounded}' on the host's address says no only, so it would give out every port of the address, the host's own ssh server among them: a single node's range for ports names the ports it gives out, such as only = [{{ from = 30000, to = 32767 }}]"
        );
    }
    if let Some(control) = spec.control.first() {
        let api = control
            .api_listen
            .map_or(virtax_control_api::PORT, |at| at.port());
        let console = control.console_listen.map_or(7480, |at| at.port());
        for (what, port) in [("the API's", api), ("the console's", console)] {
            if let Some((from, to)) = spans
                .iter()
                .find(|(from, to)| (*from..=*to).contains(&port))
            {
                bail!(
                    "the range for ports gives out {from}-{to} of the host's address, which holds {what} port {port}: give out ports apart from it"
                );
            }
        }
    }
    for node in &mut spec.control {
        node.at = one.control().to_string();
        node.listen = Some(one.control().into());
        node.api_listen
            .get_or_insert(SocketAddr::new(one.host.into(), virtax_control_api::PORT));
    }
    for node in &mut spec.worker {
        node.at = one.worker();
        node.listen = Some(one.worker().into());
        node.public_ports = spans_said(&spans);
        node.single_node = true;
    }
    for node in &mut spec.ingress {
        node.at = one.ingress().to_string();
        node.listen = Some(one.ingress().into());
        node.edge = vec![FAR_END.to_owned()];
        node.set_apart = true;
    }
    spec.single_node = Some(SingleNode { one, card, spans });
    Ok(())
}

/// The cluster's own blocks a range must not meet: the machines' addresses and every range's blocks.
pub(crate) fn cluster_blocks(spec: &ClusterSpec) -> Result<Vec<(Prefix, String)>> {
    let addresses = spec
        .cluster
        .addresses
        .as_deref()
        .unwrap_or(MACHINE_ADDRESSES);
    let machines = Prefix::parse(addresses).with_context(|| {
        format!("cluster.addresses ({addresses:?}) is not a block of IPv4 addresses")
    })?;
    let mut blocks = vec![(machines, "the machines' addresses".to_owned())];
    for range in &spec.cluster.ranges {
        let name = range
            .get("name")
            .and_then(toml::Value::as_str)
            .unwrap_or("a range");
        for block in range
            .get("blocks")
            .and_then(toml::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(toml::Value::as_str)
            .filter_map(Prefix::parse)
        {
            blocks.push((block, format!("the cluster's range {name}")));
        }
    }
    Ok(blocks)
}

/// What the host is asked of the firewalls already on it: ufw's state, the policy of iptables' FORWARD chain, and
/// whether Docker's own chain for rules of the host's is there.
pub(crate) const FIREWALL_LOOK: &str = "echo \"ufw $(sudo -n ufw status 2>/dev/null | head -n 1)\"; echo \"forward $(sudo -n iptables -S FORWARD 2>/dev/null | head -n 1)\"; echo \"docker-user $(sudo -n iptables -S DOCKER-USER 2>/dev/null | head -n 1)\"; echo \"firewalld $(sudo -n firewall-cmd --state 2>/dev/null)\"";

/// What a single node's host's firewalls would do to it, in words, from what [`FIREWALL_LOOK`] said: each a warning
/// with what to add. Nothing of the firewalls is changed.
pub(crate) fn firewall_warnings(said: &str, spans: &[(u16, u16)], machines: &str) -> Vec<String> {
    let line = |key: &str| {
        said.lines()
            .find_map(|line| line.strip_prefix(&format!("{key} ")))
            .unwrap_or("")
            .trim()
            .to_owned()
    };
    let mut warnings = Vec::new();
    if line("ufw") == "Status: active" {
        let ports: Vec<String> = spans
            .iter()
            .map(|(from, to)| match from == to {
                true => from.to_string(),
                false => format!("{from}:{to}"),
            })
            .collect();
        let mut rules = vec![
            "ufw allow 7400/tcp".to_owned(),
            "ufw allow 80/tcp".to_owned(),
            "ufw allow 443/tcp".to_owned(),
        ];
        for ports in &ports {
            rules.push(format!("ufw allow {ports}/tcp"));
            rules.push(format!("ufw allow {ports}/udp"));
        }
        rules.extend([
            format!("ufw allow in on {HOST_END}"),
            format!("ufw allow from {machines}"),
            format!("ufw route allow in on {HOST_END}"),
            format!("ufw route allow out on {HOST_END}"),
            format!("ufw route allow from {machines}"),
            format!("ufw route allow to {machines}"),
        ]);
        warnings.push(format!(
            "ufw is on: with its defaults it drops, with no word, the API's callers, what reaches the public ports and hosts, and what machines send out; allow them: {}",
            rules.join("; ")
        ));
    }
    if line("firewalld") == "running" {
        let mut ports = vec![
            "--add-port=7400/tcp".to_owned(),
            "--add-port=80/tcp".to_owned(),
            "--add-port=443/tcp".to_owned(),
        ];
        for (from, to) in spans {
            let span = match from == to {
                true => from.to_string(),
                false => format!("{from}-{to}"),
            };
            ports.push(format!("--add-port={span}/tcp"));
            ports.push(format!("--add-port={span}/udp"));
        }
        warnings.push(format!(
            "firewalld runs: its zone for the host's card lets in only the services it names, so it drops, with no word, the API's callers, what reaches the public ports and hosts, and what machines send out; let them: firewall-cmd --permanent {}; firewall-cmd --permanent --zone=trusted --add-interface={HOST_END}; firewall-cmd --permanent --zone=trusted --add-source={machines}; firewall-cmd --reload",
            ports.join(" ")
        ));
    }
    if line("forward") == "-P FORWARD DROP" {
        let (chain, whose) = match line("docker-user").is_empty() {
            false => ("DOCKER-USER", "Docker's chain for the host's own rules"),
            true => ("FORWARD", "the FORWARD chain"),
        };
        warnings.push(format!(
            "the host forwards nothing unless a rule lets it (iptables' FORWARD policy is DROP, as Docker or ufw sets it), so machines reach nothing outside; let them, in {whose}: iptables -I {chain} -s {machines} -j ACCEPT; iptables -I {chain} -d {machines} -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT. Rules added so are gone at the host's next start unless kept (iptables-persistent, or the firewall's own files)"
        ));
    }
    warnings
}

/// The host's local port range as /proc/sys/net/ipv4/ip_local_port_range says it: two ports.
pub(crate) fn local_port_range(said: &str) -> Option<(u16, u16)> {
    let mut ports = said.split_whitespace().map(str::parse::<u16>);
    match (ports.next(), ports.next(), ports.next()) {
        (Some(Ok(from)), Some(Ok(to)), None) if from <= to => Some((from, to)),
        _ => None,
    }
}

/// What each host of the file is given of a single node's network, once per host as ssh reaches it: on a single node
/// its host the set-up's arguments, on any other cluster every host none (the file removed).
pub(crate) fn single_node_files(spec: &ClusterSpec) -> Vec<(String, Option<String>)> {
    let mut targets: Vec<&str> = nodes(spec).into_iter().map(|(_, _, ssh)| ssh).collect();
    targets.sort_unstable();
    targets.dedup();
    match &spec.single_node {
        Some(single) => targets
            .into_iter()
            .map(|target| (target.to_owned(), Some(single.env())))
            .collect(),
        None => targets
            .into_iter()
            .map(|target| (target.to_owned(), None))
            .collect(),
    }
}

/// The nodes of the file, how each is reached: kind, name, ssh.
fn nodes(spec: &ClusterSpec) -> Vec<(&'static str, &str, &str)> {
    spec.control
        .iter()
        .map(|node| ("control", node.name.as_str(), node.ssh.as_str()))
        .chain(
            spec.worker
                .iter()
                .map(|node| ("worker", node.name.as_str(), node.ssh.as_str())),
        )
        .chain(
            spec.ingress
                .iter()
                .map(|node| ("ingress", node.name.as_str(), node.ssh.as_str())),
        )
        .collect()
}

/// Whether the nodes, by what each one's host says it is (its machine id and the id of the boot it runs, as
/// preflight reads it), are all on one host: more than one node, every one on a host that said who it is.
pub(crate) fn all_on_one(hosts: &[&str]) -> bool {
    hosts.len() > 1
        && hosts[0].starts_with("machine ")
        && hosts.iter().all(|host| *host == hosts[0])
}

/// When every node is on one host, as `hosts` (each node's host, as preflight read it) say, asks that host for its
/// local port range, addresses and routes and picks the range its nodes take their own addresses from, or refuses
/// the host, naming each range and what it meets.
pub(crate) async fn look(
    spec: &ClusterSpec,
    hosts: &std::collections::BTreeMap<String, String>,
) -> Result<Option<OneHost>> {
    let nodes = nodes(spec);
    let said: Vec<&str> = nodes
        .iter()
        .map(|(_, name, _)| hosts.get(*name).map_or("", String::as_str))
        .collect();
    if !all_on_one(&said) {
        return Ok(None);
    }
    let host = host_address(spec)?;
    let (_, _, ssh) = nodes[0];
    let said = crate::ssh::run(
        ssh,
        "cat /proc/sys/net/ipv4/ip_local_port_range && ip -o -4 addr show && echo --- && ip -4 route show table all",
    )
    .await
    .with_context(|| format!("failed to read the addresses and routes of the host at {ssh}"))?;
    let (local, said_rest) = said.stdout.split_once('\n').unwrap_or((&said.stdout, ""));
    let local = local_port_range(local).with_context(|| {
        format!("the host at {ssh} says its local port range as {local:?}, which is not two ports")
    })?;
    let spans = spans(spec, host);
    if !leaves_local_ports(local, &spans) {
        bail!(
            "the ports range gives out {} of the host's address, which covers the whole of the host's local port range, {}-{}: the host would have no port left for a connection of its own out. Give out ports below the local range (30000-32767 is the custom) or above it",
            spans_said(&spans).join(", "),
            local.0,
            local.1
        );
    }
    let said_sockets = crate::ssh::run(ssh, "sudo -n ss -Htlnp && echo --- && sudo -n ss -Hulnp")
        .await
        .with_context(|| format!("failed to read what the host at {ssh} listens on"))?;
    let sockets = listening(&said_sockets.stdout);
    let own = ingress_own_ports(spec, host);
    let taken = taken_own_ports(&sockets, &own, host);
    if !taken.is_empty() {
        bail!(
            "the ingress node is to take {} of the host's address, where the host itself listens: {}; stop that program listening there, or leave out what gives the ingress node the port",
            own.iter()
                .map(|(port, protocol, what)| format!("{port}/{protocol} ({what})"))
                .collect::<Vec<_>>()
                .join(", "),
            taken.join(", ")
        );
    }
    let taken = taken_ports(&sockets, &spans, host);
    if !taken.is_empty() {
        bail!(
            "the range for ports gives out {} of the host's address, where the host itself listens: {}; give out ports apart from them, or the ingress node would be handed what is the host's",
            spans_said(&spans).join(", "),
            taken.join(", ")
        );
    }
    let firewalls = crate::ssh::run(ssh, FIREWALL_LOOK)
        .await
        .with_context(|| format!("failed to read the firewalls of the host at {ssh}"))?;
    let machines = spec
        .cluster
        .addresses
        .as_deref()
        .unwrap_or(MACHINE_ADDRESSES);
    for warning in firewall_warnings(&firewalls.stdout, &spans, machines) {
        println!("  warning: {ssh}: {warning}");
    }
    match pick(&seen(said_rest), &cluster_blocks(spec)?) {
        Ok(range) => Ok(Some(OneHost { host, range })),
        Err(why) => bail!(
            "the host at {ssh} has no range free for its nodes' own addresses, so it cannot be a single node:\n  {}",
            why.join("\n  ")
        ),
    }
}
