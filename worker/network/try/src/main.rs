use std::net::Ipv4Addr;
use std::path::PathBuf;

use anyhow::Context;
use aya::programs::{SchedClassifier, TcAttachType};
use clap::{Parser, Subcommand};
use serde::Deserialize;
use virtax_network::{
    Action, Block, CardName, Edge, Egress, HostKind, HostRoute, NetRoute, Network, NetworkId,
    Outside, Place, Ports, Position, Protocol, PublicRoute, ReplyRoute, Routes, Rule, Settings,
    TapName, Target, Transport,
};

#[derive(Parser)]
struct Arguments {
    #[arg(long)]
    host: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Tap { name: String, address: Ipv4Addr },
    Untap { name: String },
    Apply,
    Seen,
    Remove,
    Attached,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Host {
    addresses: String,
    gateway: Ipv4Addr,
    this: Ipv4Addr,
    underlay: Ipv4Addr,
    mtu: u16,
    #[serde(default)]
    name_servers: Vec<Ipv4Addr>,
    outside: Option<String>,
    edge: Option<String>,
    #[serde(default)]
    nets: Vec<Net>,
    #[serde(default)]
    hosts: Vec<Other>,
    #[serde(default)]
    services: Vec<Ipv4Addr>,
    #[serde(default)]
    replies: Vec<Reply>,
    #[serde(default)]
    public: Vec<Port>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Port {
    address: Ipv4Addr,
    port: u16,
    protocol: Carried,
    to: Aim,
    from: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Aim {
    address: Ipv4Addr,
    port: u16,
}

#[derive(Deserialize)]
struct Net {
    address: Ipv4Addr,
    network: String,
    #[serde(flatten)]
    place: Where,
    #[serde(default)]
    egress: Leave,
    at: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Where {
    Here(String),
    On(Ipv4Addr),
}

#[derive(Deserialize, Default)]
#[serde(untagged)]
enum Leave {
    #[default]
    #[serde(skip)]
    Unsaid,
    Everything(bool),
    Rules(Vec<Judge>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Judge {
    action: Verdict,
    to: String,
    protocol: Option<Carried>,
    #[serde(default)]
    ports: Vec<(u16, u16)>,
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum Verdict {
    Allow,
    Deny,
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum Carried {
    Tcp,
    Udp,
    Icmp,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Other {
    address: Ipv4Addr,
    underlay: Ipv4Addr,
    kind: Kind,
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Worker,
    Ingress,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    address: Ipv4Addr,
    protocol: Carried,
    port: u16,
    ingress: Ipv4Addr,
}

fn settings(host: &Host) -> anyhow::Result<Settings> {
    Ok(Settings {
        addresses: host.addresses.parse()?,
        gateway: host.gateway,
        this: host.this,
        mtu: host.mtu,
        name_servers: host.name_servers.clone(),
        underlay: host.underlay,
        pins: PathBuf::from(virtax_network::PIN_DIRECTORY),
        outside: host
            .outside
            .as_deref()
            .map(|card| {
                card.parse::<CardName>().map(|card| Outside {
                    card,
                    source_ports: None,
                })
            })
            .transpose()?,
        edges: host
            .edge
            .as_deref()
            .map(|card| card.parse::<CardName>().map(|card| Edge { card }))
            .transpose()?
            .into_iter()
            .collect(),
        answered_from: Vec::new(),
        largest_segments: Vec::new(),
        endpoint: None,
        single_node: None,
    })
}

fn transport(protocol: Carried) -> anyhow::Result<Transport> {
    match protocol {
        Carried::Tcp => Ok(Transport::Tcp),
        Carried::Udp => Ok(Transport::Udp),
        Carried::Icmp => anyhow::bail!("a public port is tcp or udp"),
    }
}

fn block(written: &str) -> anyhow::Result<Block> {
    let (address, prefix) = written.split_once('/').unwrap_or((written, "32"));
    Ok(Block::new(address.parse()?, prefix.parse()?)?)
}

fn egress(leave: &Leave) -> anyhow::Result<Egress> {
    Ok(match leave {
        Leave::Unsaid | Leave::Everything(true) => Egress::Everything,
        Leave::Everything(false) => Egress::Nothing,
        Leave::Rules(rules) => Egress::Rules(
            rules
                .iter()
                .map(|rule| {
                    Ok(Rule {
                        action: match rule.action {
                            Verdict::Allow => Action::Allow,
                            Verdict::Deny => Action::Deny,
                        },
                        to: block(&rule.to)?,
                        protocol: rule.protocol.map(|protocol| match protocol {
                            Carried::Tcp => Protocol::Tcp,
                            Carried::Udp => Protocol::Udp,
                            Carried::Icmp => Protocol::Icmp,
                        }),
                        ports: rule
                            .ports
                            .iter()
                            .map(|&(from, to)| Ports::new(from, to))
                            .collect::<Result<_, _>>()?,
                    })
                })
                .collect::<anyhow::Result<_>>()?,
        ),
    })
}

fn routes(host: &Host) -> anyhow::Result<Routes> {
    Ok(Routes {
        nets: host
            .nets
            .iter()
            .map(|net| {
                Ok(NetRoute {
                    scope: virtax_network::Scope::Cluster,
                    owner: String::new(),
                    name: String::new(),
                    address: net.address,
                    network: NetworkId::new(net.network.clone()),
                    place: match &net.place {
                        Where::Here(tap) => Place::Here { tap: tap.parse()? },
                        Where::On(worker) => Place::On { worker: *worker },
                    },
                    egress: egress(&net.egress)?,
                    at: Position(net.at),
                })
            })
            .collect::<anyhow::Result<_>>()?,
        hosts: host
            .hosts
            .iter()
            .map(|other| HostRoute {
                address: other.address,
                underlay: other.underlay,
                kind: match other.kind {
                    Kind::Worker => HostKind::Worker,
                    Kind::Ingress => HostKind::Ingress,
                },
            })
            .collect(),
        services: host.services.clone(),
        nodes: Vec::new(),
        replies: host
            .replies
            .iter()
            .map(|reply| {
                Ok(ReplyRoute {
                    address: reply.address,
                    protocol: transport(reply.protocol)?,
                    port: reply.port,
                    ingress: reply.ingress,
                })
            })
            .collect::<anyhow::Result<_>>()?,
        public: host
            .public
            .iter()
            .map(|port| {
                Ok(PublicRoute {
                    address: port.address,
                    port: port.port,
                    protocol: transport(port.protocol)?,
                    to: Target {
                        address: port.to.address,
                        port: port.to.port,
                    },
                    from: port
                        .from
                        .as_ref()
                        .map(|blocks| blocks.iter().map(|written| block(written)).collect())
                        .transpose()?,
                })
            })
            .collect::<anyhow::Result<_>>()?,
        connected: Vec::new(),
    })
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_env("VIRTAX_LOG"))
        .with_writer(std::io::stderr)
        .init();
    let arguments = Arguments::parse();
    let host: Host = serde_json::from_slice(
        &std::fs::read(&arguments.host)
            .with_context(|| format!("reading {}", arguments.host.display()))?,
    )?;
    if matches!(arguments.command, Command::Attached) {
        return attached();
    }
    let mut network = Network::open(settings(&host)?)?;
    match arguments.command {
        Command::Tap { name, address } => {
            let index = network.tap(
                &name.parse::<TapName>()?,
                virtax_network::Scope::Cluster,
                address,
            )?;
            println!("{name} {index}");
        }
        Command::Untap { name } => network.untap(&name.parse::<TapName>()?)?,
        Command::Apply => network.apply(&routes(&host)?)?,
        Command::Seen => {
            for (_, address, since) in network.seen()? {
                println!("{address} {:.1}s", since.as_secs_f64());
            }
        }
        Command::Remove => network.remove()?,
        Command::Attached => {}
    }
    Ok(())
}

fn attached() -> anyhow::Result<()> {
    let mut devices = std::fs::read_dir("/sys/class/net")?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect::<anyhow::Result<Vec<_>>>()?;
    devices.sort();
    for device in devices {
        let name = std::ffi::CString::new(device.clone())?;
        for (side, kind) in [
            ("ingress", TcAttachType::Ingress),
            ("egress", TcAttachType::Egress),
        ] {
            let Ok((_, programs)) = SchedClassifier::query_tcx(name.as_c_str(), kind) else {
                continue;
            };
            for program in programs {
                println!("{device} {side}: {}", program.name_as_str().unwrap_or("?"));
            }
        }
    }
    Ok(())
}
