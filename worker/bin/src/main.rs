mod away;
mod cluster;
mod config;
mod console;
mod control;
mod dns;
mod ending;
mod inside;
mod link;
mod local;
#[cfg(test)]
mod machines_held;
mod maker;
mod measure;
mod memory;
mod metered;
mod names;
mod net;
mod peers;
mod progress;
mod reach;
mod real;
mod reported;
mod resolved;
mod room;
mod services;
mod speaker;
mod state;
mod triggers;
mod vmm;
mod waiting;
mod work;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::Context;
use clap::{Args, Parser, Subcommand};
use virtax_cluster::{Configuration, Learner, Node, Worker, ports};

mod proto {
    tonic::include_proto!("virtax.worker");

    pub const METHODS: &[(&str, &[&str])] = include!(concat!(env!("OUT_DIR"), "/methods.rs"));
}

use proto::workers_server::WorkersServer;

use crate::cluster::Local;
use crate::control::{Answer, Awaited, Request};
use crate::names::*;
use crate::state::{Boot, Disk, Image, Net, Phase, Shape, State, Stretch, Wanted};

const VMMS: &str = "/run/virtax/vmm";
const COMMAND_LINE: &str = "console=ttyS0 root=/dev/vda rw panic=-1";
const HELD: &str = "/var/lib/virtax/worker/held.json";
const TAPS: &str = "vx";
const MIB: u64 = 1 << 20;

#[derive(Parser)]
#[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
struct Flags {
    #[command(subcommand)]
    started: Option<Started>,
    #[command(flatten)]
    node: NodeFlags,
}

#[derive(Subcommand)]
enum Started {
    /// Serve a single Linux host with file-backed machines and private networks.
    Local(local::Flags),
    Storage(StorageFlags),
    /// Speak for this host's endpoint in a fabric, as a process of its own beside the worker
    Speaker(SpeakerFlags),
    Want(WantFlags),
    Type(TypeFlags),
    /// Read a configuration as a start does, and say "ok" or why it cannot be used, with none of its values
    CheckConfig(CheckConfigFlags),
    /// Ask this host's speaker what it has seen, as one line of JSON: {"as":...,"endpoint":"...","links":[{"link":"...","up":true}],"held":[{"link":"...","seconds":N}],"connected":[{"network":"...","learned":N,"announced":N}]}; it exits 0 when the speaker answers, 1 when it does not
    SpeakerSeen(SpeakerSeenFlags),
    /// Ask the storage server what it serves and follows now, as one line of JSON: {"warm":[...],"followed":[...],"attached":[...]}; it exits 0 when it serves and follows nothing, 3 when it does, 1 when the storage server does not answer
    Serving(ServingFlags),
}

#[derive(Args)]
struct SpeakerSeenFlags {
    #[arg(long, default_value = virtax_fabric::run::SOCKET)]
    at: PathBuf,
}

#[derive(Args)]
struct ServingFlags {
    #[arg(long, default_value = virtax_storage::BLOCKS)]
    blocks: PathBuf,
}

#[derive(Args)]
struct CheckConfigFlags {
    #[arg(long)]
    config: PathBuf,
    /// Which program's configuration the file is: the worker's (--config) or the storage server's (storage --config, and the worker's --pools)
    #[arg(long = "as", value_enum, default_value_t = ReadAs::Worker)]
    read_as: ReadAs,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum ReadAs {
    Worker,
    Storage,
}

#[derive(Args)]
struct TypeFlags {
    #[arg(long, default_value = "127.0.0.1")]
    at: String,
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long, default_value_t = 60)]
    seconds: u64,
    machine: String,
    #[arg(trailing_var_arg = true, required = true)]
    command: Vec<String>,
}

#[derive(Args)]
struct NodeFlags {
    #[arg(long, required = true)]
    config: Option<PathBuf>,
    #[arg(long, default_value = virtax_storage::LINK)]
    link: PathBuf,
    #[arg(long, default_value = VMMS)]
    vmms: PathBuf,
    #[arg(long)]
    vmm: Option<PathBuf>,
    #[arg(long, default_value = virtax_storage::BLOCKS)]
    blocks: PathBuf,
    #[arg(long)]
    record: Option<PathBuf>,
    #[arg(long, value_parser = stretch)]
    stretch: Vec<Stretch>,
    #[arg(long)]
    kernel: Option<PathBuf>,
    #[arg(long)]
    firmware: Option<PathBuf>,
    #[arg(long, default_value = COMMAND_LINE)]
    command_line: String,
    #[arg(long)]
    pools: Option<PathBuf>,
    #[arg(long, requires = "library")]
    assets: Option<PathBuf>,
    #[arg(long)]
    network: bool,
    #[arg(long)]
    vmm_assets: Option<PathBuf>,
    #[arg(long)]
    outside: Option<String>,
    /// A span of ports the outside card's address gives out as a single
    /// node's range, as 30000-32767 or one port; once for each. What leaves
    /// by the card takes its source ports outside them.
    #[arg(long = "public-ports", requires = "outside")]
    public_ports: Vec<String>,
    /// A single node's pins, as `virtax-ingress single-node up` pinned them:
    /// a machine here reaches a port the ingress node has on the host's
    /// public address as a caller from outside does.
    #[arg(long)]
    single_node_pins: Option<PathBuf>,
    #[arg(long, requires = "assets")]
    library: Option<String>,
    #[arg(long)]
    scratch: Option<PathBuf>,
    #[arg(long, default_value = control::AT)]
    control: PathBuf,
    #[arg(long, default_value = HELD)]
    held: PathBuf,
    #[arg(long, default_value = TAPS)]
    taps: String,
}

#[derive(Args)]
struct StorageFlags {
    #[arg(long)]
    config: PathBuf,
    #[arg(long, default_value = virtax_storage::BLOCKS)]
    blocks: PathBuf,
    #[arg(long, default_value = virtax_storage::LINK)]
    link: PathBuf,
}

#[derive(Args)]
struct SpeakerFlags {
    #[arg(long)]
    config: PathBuf,
    #[arg(long, default_value = virtax_fabric::run::SOCKET)]
    at: PathBuf,
    #[arg(long, default_value = virtax_fabric::run::PINS)]
    pins: PathBuf,
}

#[derive(Args)]
struct WantFlags {
    #[arg(long, default_value = control::AT)]
    at: PathBuf,
    #[command(subcommand)]
    want: Want,
}

#[derive(Subcommand)]
enum Want {
    Volume {
        volume: VolumeName,
        #[arg(long)]
        size_mib: u64,
        #[arg(long)]
        over: Vec<LayerName>,
    },
    MakeEmpty {
        volume: VolumeName,
        #[arg(long)]
        size_mib: u64,
    },
    MakeImage {
        volume: VolumeName,
        image: String,
        #[arg(long)]
        size_mib: u64,
    },
    MakeUrl {
        volume: VolumeName,
        url: String,
    },
    Create {
        machine: MachineId,
        #[arg(long, value_parser = disk)]
        disk: Vec<Disk>,
        #[arg(long, default_value = "root")]
        boot: BlockName,
        #[arg(long, default_value_t = 2)]
        cpus: u32,
        #[arg(long, default_value_t = 512)]
        memory_mib: u64,
        #[arg(long, value_parser = net)]
        net: Vec<Net>,
        #[arg(long)]
        kernel: PathBuf,
        #[arg(long, default_value = "")]
        command_line: String,
    },
    Start {
        machine: MachineId,
    },
    Stop {
        machine: MachineId,
    },
    Pause {
        machine: MachineId,
    },
    Resume {
        machine: MachineId,
    },
    Hibernate {
        machine: MachineId,
    },
    Wake {
        machine: MachineId,
    },
    Capture {
        machine: MachineId,
        point: PointId,
    },
    CarryOn {
        point: PointId,
        machine: MachineId,
    },
    Remove {
        machine: MachineId,
    },
    Until {
        #[command(subcommand)]
        on: Until,
        #[arg(long, global = true, default_value_t = 300)]
        seconds: u64,
    },
    Show,
}

#[derive(Subcommand)]
enum Until {
    Phase { machine: MachineId, phase: Phase },
    Ready { point: PointId },
    Gone { machine: MachineId },
    Made { volume: VolumeName },
}

fn disk(text: &str) -> Result<Disk, String> {
    let (name, volume) = text
        .split_once('=')
        .ok_or_else(|| format!("a disk is BLOCK=VOLUME, not {text:?}"))?;
    Ok(Disk {
        name: name.into(),
        volume: volume.into(),
    })
}

fn stretch(text: &str) -> Result<Stretch, String> {
    let mut parts = text.split(':');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(on), Some(from), Some(to), None) => Ok(Stretch {
            on: on.into(),
            from: from
                .parse()
                .map_err(|_| format!("{from:?} is not a number of bytes"))?,
            to: to
                .parse()
                .map_err(|_| format!("{to:?} is not a number of bytes"))?,
        }),
        _ => Err(format!("a stretch is POOL:FROM:TO in bytes, not {text:?}")),
    }
}

fn net(text: &str) -> Result<Net, String> {
    let (name, address) = text
        .split_once('=')
        .ok_or_else(|| format!("a net is NAME=ADDRESS, not {text:?}"))?;
    Ok(Net {
        name: name.into(),
        address: address.to_owned(),
        scope: None,
    })
}

impl From<Want> for Request {
    fn from(want: Want) -> Self {
        let wanted = |machine, phase| Request::Want { machine, phase };
        match want {
            Want::Volume {
                volume,
                size_mib,
                over,
            } => Request::Volume {
                volume,
                size: size_mib * MIB,
                over,
            },
            Want::MakeEmpty { volume, size_mib } => Request::Make {
                volume,
                wanted: Wanted::Empty {
                    size: size_mib * MIB,
                },
            },
            Want::MakeImage {
                volume,
                image,
                size_mib,
            } => Request::Make {
                volume,
                wanted: Wanted::Image(Image {
                    image,
                    size: size_mib * MIB,
                    credentials: None,
                }),
            },
            Want::MakeUrl { volume, url } => Request::Make {
                volume,
                wanted: Wanted::Url { url },
            },
            Want::Create {
                machine,
                disk,
                boot,
                cpus,
                memory_mib,
                net,
                kernel,
                command_line,
            } => Request::Create {
                machine,
                shape: Shape {
                    cpus,
                    memory: memory_mib * MIB,
                    boot,
                    nets: net,
                },
                boot: Boot::Kernel {
                    kernel,
                    command_line,
                    assets: None,
                },
                disks: disk,
            },
            Want::Start { machine } | Want::Resume { machine } | Want::Wake { machine } => {
                wanted(machine, Phase::Running)
            }
            Want::Stop { machine } => wanted(machine, Phase::Stopped),
            Want::Pause { machine } => wanted(machine, Phase::Paused),
            Want::Hibernate { machine } => wanted(machine, Phase::Hibernated),
            Want::Capture { machine, point } => Request::Capture { machine, point },
            Want::CarryOn { point, machine } => Request::CarryOn { point, machine },
            Want::Remove { machine } => Request::Remove { machine },
            Want::Until { on, seconds } => Request::Wait {
                on: match on {
                    Until::Phase { machine, phase } => Awaited::Phase { machine, phase },
                    Until::Ready { point } => Awaited::Ready { point },
                    Until::Gone { machine } => Awaited::Gone { machine },
                    Until::Made { volume } => Awaited::Made { volume },
                },
                seconds,
            },
            Want::Show => Request::Show,
        }
    }
}

/// What the storage server serves and follows, printed as one line of
/// JSON; 0 when nothing, 3 when something, 1 when it does not answer.
async fn speaker_seen(flags: &SpeakerSeenFlags) -> ExitCode {
    let answered = async {
        let mut speaker = virtax_fabric::service::proto::speaker_client::SpeakerClient::new(
            virtax_program::unix_channel(&flags.at),
        );
        anyhow::Ok(
            speaker
                .seen(virtax_fabric::service::proto::SeenRequest {})
                .await?
                .into_inner(),
        )
    }
    .await;
    match answered {
        Ok(seen) => {
            let endpoint = seen.endpoint.unwrap_or_default();
            let links: Vec<_> = endpoint
                .links
                .iter()
                .map(|link| serde_json::json!({"link": link.link, "up": link.up}))
                .collect();
            let held: Vec<_> = seen
                .held
                .iter()
                .map(|held| serde_json::json!({"link": held.link, "seconds": held.seconds}))
                .collect();
            let connected: Vec<_> = seen
                .connected
                .iter()
                .map(|network| {
                    serde_json::json!({
                        "network": network.network,
                        "learned": network.learned,
                        "announced": network.announced,
                    })
                })
                .collect();
            println!(
                "{}",
                serde_json::json!({
                    "as": endpoint.r#as,
                    "endpoint": endpoint.endpoint,
                    "links": links,
                    "held": held,
                    "connected": connected,
                })
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!(
                "the speaker at {} does not answer: {error:#}",
                flags.at.display()
            );
            ExitCode::FAILURE
        }
    }
}

async fn serving(flags: &ServingFlags) -> ExitCode {
    let answered = async {
        let mut storage = virtax_storage::storage_client::StorageClient::new(
            virtax_program::unix_channel(&flags.blocks),
        );
        anyhow::Ok(
            storage
                .serving(virtax_storage::ServingRequest {})
                .await?
                .into_inner(),
        )
    }
    .await;
    match answered {
        Ok(serving) => {
            println!(
                "{}",
                serde_json::json!({
                    "warm": serving.warm,
                    "followed": serving.followed,
                    "attached": serving.attached,
                })
            );
            match serving.warm.is_empty()
                && serving.followed.is_empty()
                && serving.attached.is_empty()
            {
                true => ExitCode::SUCCESS,
                false => ExitCode::from(3),
            }
        }
        Err(error) => {
            eprintln!(
                "the storage server at {} does not answer: {error:#}",
                flags.blocks.display()
            );
            ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let flags = Flags::parse();
    let ran = match (flags.started, flags.node) {
        (Some(Started::Local(flags)), _) => {
            virtax_program::logs();
            local::serve(flags).await
        }
        (Some(Started::Storage(storage)), _) => return storage_server(storage).await,
        (Some(Started::Speaker(flags)), _) => return speaker(flags).await,
        (Some(Started::CheckConfig(flags)), _) => return check_config(&flags),
        (Some(Started::Serving(flags)), _) => return serving(&flags).await,
        (Some(Started::SpeakerSeen(flags)), _) => return speaker_seen(&flags).await,
        (Some(Started::Want(want)), _) => {
            virtax_program::logs();
            if let Err(error) = ending::within(ending::STOPPING_AT_MOST) {
                tracing::error!("listening for the signals to stop: {error}");
                return ExitCode::FAILURE;
            }
            ask(want).await
        }
        (Some(Started::Type(flags)), _) => {
            virtax_program::logs();
            if let Err(error) = ending::within(ending::STOPPING_AT_MOST) {
                tracing::error!("listening for the signals to stop: {error}");
                return ExitCode::FAILURE;
            }
            typed(flags).await
        }
        (None, node) => return run(node).await,
    };
    match ran {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!("{error:#}");
            ExitCode::FAILURE
        }
    }
}

fn check_config(flags: &CheckConfigFlags) -> ExitCode {
    match flags.read_as {
        ReadAs::Worker => virtax_program::checked::config_checked(
            Configuration::load_worker(&flags.config).map(drop),
        ),
        ReadAs::Storage => virtax_program::checked::config_checked(
            virtax_storage::Config::load(&flags.config).map(drop),
        ),
    }
}

async fn typed(flags: TypeFlags) -> anyhow::Result<()> {
    let key = match &flags.config {
        Some(config) => Configuration::load_worker(config)?.common.node_key,
        None => None,
    };
    let lines = console::typed(
        &flags.at,
        virtax_cluster::proof::NodeProof::new(key.as_ref()).carry(),
        &flags.machine,
        &flags.command.join(" "),
        std::time::Duration::from_secs(flags.seconds),
    )
    .await?;
    lines
        .iter()
        .for_each(|line| println!("{}: {line}", flags.machine));
    Ok(())
}

fn refused(error: impl std::fmt::Display) -> ExitCode {
    eprintln!("error: {error:#}");
    ExitCode::FAILURE
}

async fn storage_server(flags: StorageFlags) -> ExitCode {
    let config = match virtax_storage::Config::load(&flags.config) {
        Ok(config) => config,
        Err(error) => return refused(anyhow::Error::from(error)),
    };
    if let Err(error) = virtax_host_module::known_abi() {
        return refused(error);
    }
    let telemetry = match virtax_program::telemetry::init(
        virtax_program::telemetry::Service::Storage,
        Some(config.node.as_str()),
        config.telemetry.as_ref(),
    ) {
        Ok(telemetry) => telemetry,
        Err(error) => return refused(anyhow::Error::from(error)),
    };
    let ran = async {
        ending::within(config.stopping_at_most())
            .map_err(|error| anyhow::anyhow!("listening for the signals to stop: {error}"))?;
        let stop = virtax_program::stop_on_signals()?;
        let sockets = virtax_storage::Sockets {
            blocks: flags.blocks,
            link: flags.link,
        };
        let memory: Arc<dyn virtax_storage::memory::Module> =
            match virtax_storage::memory::files::Files::selected()? {
                Some(files) => Arc::new(files),
                None => virtax_storage::memory::module(),
            };
        virtax_storage::serve(config, memory, &sockets, stop).await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    telemetry.ended(ran)
}

async fn speaker(flags: SpeakerFlags) -> ExitCode {
    let seen = match virtax_cluster::Configuration::telemetry_only(&flags.config) {
        Ok(seen) => seen,
        Err(error) => return refused(anyhow::Error::from(error)),
    };
    let telemetry = match virtax_program::telemetry::init(
        virtax_program::telemetry::Service::Speaker,
        Some(seen.node.as_str()),
        seen.telemetry.as_ref(),
    ) {
        Ok(telemetry) => telemetry,
        Err(error) => return refused(anyhow::Error::from(error)),
    };
    let ran = async {
        let stop = virtax_program::stop_on_signals()?;
        virtax_fabric::run::run(&flags.config, &flags.at, &flags.pins, stop).await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    telemetry.ended(ran)
}

async fn ask(flags: WantFlags) -> anyhow::Result<()> {
    match control::ask(&flags.at, &flags.want.into()).await? {
        Answer::Done(lines) => {
            lines.iter().for_each(|line| println!("{line}"));
            Ok(())
        }
        Answer::Failed(reason) => Err(anyhow::anyhow!(reason)),
    }
}

fn maker(
    node: &NodeName,
    own: &virtax_cluster::Own,
    pools: Option<&std::path::Path>,
    scratch: Option<PathBuf>,
    reach: Arc<dyn Fn() -> virtax_images::Public + Send + Sync>,
) -> anyhow::Result<Option<Arc<dyn maker::Maker>>> {
    let Some(pools) = pools else {
        return Ok(None);
    };
    let config = virtax_storage::Config::load(pools)?;
    Ok(Some(Arc::new(maker::Images {
        node: node.clone(),
        pools: virtax_images::open_pools(&config.pools)?,
        scratch: scratch.unwrap_or_else(|| own.keep.join("worker").join("scratch")),
        reach,
    })))
}

fn network(
    flags: &NodeFlags,
    own: &virtax_cluster::Own,
    addresses: &str,
    answered_from: &[String],
    endpoint: Option<&virtax_cluster::configuration::Endpoint>,
) -> anyhow::Result<virtax_network::Network> {
    let underlay: std::net::Ipv4Addr = own.at.as_str().parse().with_context(|| {
        format!(
            "the node is at {}, which is no IPv4 address",
            own.at.as_str()
        )
    })?;
    let public_ports = flags
        .public_ports
        .iter()
        .map(|span| {
            virtax_network::port_span(span)
                .with_context(|| format!("--public-ports {span} is no span of ports"))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let source_ports = match public_ports.is_empty() {
        true => None,
        false => Some(
            virtax_network::masquerade_span(&public_ports)
                .context("--public-ports leave the outside card no port to send from")?,
        ),
    };
    let outside = match &flags.outside {
        Some(card) => Some(virtax_network::Outside {
            card: card.parse()?,
            source_ports,
        }),
        None => None,
    };
    let addresses: virtax_network::Block = addresses.parse()?;
    let gateway = net::gateway(addresses);
    Ok(virtax_network::Network::open(virtax_network::Settings {
        addresses,
        gateway,
        this: underlay,
        mtu: net::MTU,
        name_servers: vec![gateway],
        underlay,
        pins: PathBuf::from(virtax_network::PIN_DIRECTORY),
        outside,
        edges: Vec::new(),
        answered_from: answered_from_worker(answered_from)?,
        largest_segments: Vec::new(),
        endpoint: endpoint.map(fabric_endpoint).transpose()?,
        single_node: flags.single_node_pins.clone(),
    })?)
}

/// This host's endpoint as the packet programs take it: its address, the
/// hardware address it writes as the sender into what it wraps for the
/// fabric, and its links.
fn fabric_endpoint(
    endpoint: &virtax_cluster::configuration::Endpoint,
) -> anyhow::Result<virtax_network::Endpoint> {
    Ok(virtax_network::Endpoint {
        address: endpoint.address,
        router: virtax_fabric_maps::router_address(endpoint.address.octets()),
        links: endpoint
            .links
            .iter()
            .map(|link| link.as_str().parse())
            .collect::<Result<_, _>>()?,
    })
}

/// The IPv4 blocks among `blocks`, the blocks of the ranges whose answers
/// leave from the worker.
fn answered_from_worker(
    blocks: &[String],
) -> Result<Vec<virtax_network::Block>, virtax_network::Error> {
    let mut v4 = Vec::with_capacity(blocks.len());
    for block in blocks {
        v4.extend(virtax_network::Block::v4(block)?);
    }
    Ok(v4)
}

fn vmm_program(given: Option<PathBuf>) -> anyhow::Result<PathBuf> {
    match given {
        Some(program) => Ok(program),
        None => Ok(std::env::current_exe()?
            .parent()
            .context("the worker's program is in no directory")?
            .join("virtax-vmm")),
    }
}

const GUEST_SERVICES: &str = "services/guest";
const HOST_SERVICES: &str = "services/host";
const HOST_SERVICE_PIDS: &str = "services/host-pids";

async fn run(flags: NodeFlags) -> ExitCode {
    let loaded = flags
        .config
        .clone()
        .context("the node's configuration")
        .and_then(|config| Ok(Configuration::load_worker(&config)?));
    let configuration = match loaded {
        Ok(loaded) => loaded,
        Err(error) => return refused(error),
    };
    let endpoint = match configuration.evpn() {
        Ok(endpoint) => endpoint,
        Err(error) => return refused(error),
    };
    let Configuration { common, own } = configuration;
    if let Err(error) = virtax_host_module::known_abi() {
        return refused(error);
    }
    let telemetry = match virtax_program::telemetry::init(
        virtax_program::telemetry::Service::Worker,
        Some(own.name.as_str()),
        common.telemetry.as_ref(),
    ) {
        Ok(telemetry) => telemetry,
        Err(error) => return refused(anyhow::Error::from(error)),
    };
    let vmm_telemetry = telemetry.vmm_forwarder();
    let ran = async {
        ending::within(ending::STOPPING_AT_MOST)
            .map_err(|error| anyhow::anyhow!("listening for the signals to stop: {error}"))?;
        tracing::debug!(go = %virtax_images::go_version(), "image converter linked in");
        let stop = virtax_program::stop_on_signals()?;
        run_loaded(flags, common, own, endpoint, vmm_telemetry, stop).await
    }
    .await;
    telemetry.ended(ran)
}

/// A span of the common configuration in seconds, which must be a positive
/// number of seconds when given.
fn seconds(
    given: Option<virtax_cluster::configuration::Span>,
    name: &str,
) -> anyhow::Result<Option<std::time::Duration>> {
    given
        .map(|virtax_cluster::configuration::Span(seconds)| {
            std::time::Duration::try_from_secs_f64(seconds)
                .ok()
                .filter(|span| !span.is_zero())
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "[common] {name} = {seconds} is not a positive number of seconds"
                    )
                })
        })
        .transpose()
}

async fn run_loaded(
    flags: NodeFlags,
    common: virtax_cluster::Common,
    own: virtax_cluster::Own,
    endpoint: Option<virtax_cluster::configuration::Endpoint>,
    vmm_telemetry: Option<virtax_program::telemetry::VmmForwarder>,
    stop: tokio_util::sync::CancellationToken,
) -> anyhow::Result<()> {
    let name = NodeName::from(own.name.as_str());
    let addresses = common.addresses.clone();
    let answered_from: Vec<String> = common
        .answered_from_worker()
        .map(|block| block.as_str().to_owned())
        .collect();
    let kek = common.kek.clone();
    let node = Node::Learner(Learner::Worker(Worker {
        name: own.name.clone(),
        at: own.at.clone(),
    }));
    match flags.record.clone() {
        Some(record) => {
            let nodes = virtax_cluster::Cluster::new(node, common)?;
            let local = Arc::new(Local::open(name, record, || {
                State::new(virtax_storage::engine::SEGMENT, Vec::new())
            })?);
            let control = control::serve(local.clone(), flags.control.clone(), stop.clone());
            let serving = serve(local, None, &nodes, &own, flags, vmm_telemetry, stop);
            tokio::try_join!(control, serving)?;
        }
        None => {
            let kernel = flags
                .kernel
                .clone()
                .context("a worker of the cluster is given --kernel")?;
            let real = real::Real::start(
                node,
                common,
                &own.keep.join("worker"),
                flags.stretch.clone(),
                real::Fitted {
                    kernel,
                    command_line: flags.command_line.clone(),
                    firmware: flags.firmware.clone(),
                    inside: flags
                        .assets
                        .clone()
                        .zip(flags.library.clone())
                        .map(|(assets, library)| real::Inside { assets, library }),
                    kek: kek.clone(),
                },
            )
            .await?;
            real.overcommits(own.overcommit);
            let network = match flags.network {
                true => Some(Networked {
                    said: endpoint.as_ref().map(|configured| {
                        let (said, saying) = tokio::sync::watch::channel(None);
                        real.speaks(saying, configured.clone());
                        said
                    }),
                    network: Arc::new(std::sync::Mutex::new(network(
                        &flags,
                        &own,
                        addresses.as_str(),
                        &answered_from,
                        endpoint.as_ref(),
                    )?)),
                }),
                false => None,
            };
            let nodes = real.clone();
            let served = serve(
                real,
                network,
                nodes.cluster(),
                &own,
                flags,
                vmm_telemetry,
                stop,
            )
            .await;
            nodes.cluster().stop().await;
            served?;
        }
    }
    Ok(())
}

/// The worker's network, and, when its host has an endpoint, where what its
/// speaker says is kept for the worker's reports.
struct Networked {
    network: Arc<std::sync::Mutex<virtax_network::Network>>,
    said: Option<tokio::sync::watch::Sender<Option<speaker::Said>>>,
}

async fn serve<C: cluster::Cluster>(
    cluster: Arc<C>,
    networked: Option<Networked>,
    nodes: &virtax_cluster::Cluster,
    own: &virtax_cluster::Own,
    flags: NodeFlags,
    vmm_telemetry: Option<virtax_program::telemetry::VmmForwarder>,
    stop: tokio_util::sync::CancellationToken,
) -> anyhow::Result<()> {
    use tower::Layer;
    let (network, speaks) = match networked {
        Some(Networked { network, said }) => (Some(network), said),
        None => (None, None),
    };
    let proof = virtax_cluster::proof::NodeProof::new(nodes.common().node_key.as_ref());
    let sockets = work::Sockets::default();
    let landing = work::Landing::default();
    let runs = work::runs::Runs::default();
    let (peers, asked) = peers::peers();
    let peers = match virtax_vmm::vm::arch::Shown::here() {
        Ok(here) => {
            tracing::info!(
                %here,
                "what this host's processors can show a machine is read from its KVM once, now: a KVM loaded again with other parameters is seen only when this worker is started again"
            );
            peers.processors(here)
        }
        Err(error) => {
            tracing::warn!(
                error = format!("{error:#}"),
                "what this host's processors can show a machine is not known: a machine moving here is only found unable to run here when it is restored"
            );
            peers
        }
    };
    let showing = peers.showing();
    let workers = {
        let peers_layer = virtax_program::telemetry::grpc::GrpcServerLayer::new(
            virtax_program::telemetry::grpc::GrpcTrust::Internal,
            proto::METHODS,
            virtax_program::telemetry::grpc::always_traced,
        );
        let reach_layer = virtax_program::telemetry::grpc::GrpcServerLayer::new(
            virtax_program::telemetry::grpc::GrpcTrust::Internal,
            proto::METHODS,
            virtax_program::telemetry::grpc::metrics_only,
        );
        tokio::spawn(virtax_program::serve_tcp_watched(
            virtax_program::server()
                .add_service(
                    peers_layer.layer(WorkersServer::with_interceptor(peers, proof.check())),
                )
                .add_service(reach_layer.layer(reach::reach(
                    sockets.clone(),
                    landing.clone(),
                    runs.clone(),
                    proof.check(),
                ))),
            SocketAddr::new(own.listen, ports::WORKERS),
            stop.clone(),
        ))
    };
    tokio::spawn(room::tend(cluster.clone(), stop.clone()));
    {
        let cluster = cluster.clone();
        waiting::report_with(move |machine, why| {
            cluster.register(state::Change::Waiting {
                machine: machine.clone(),
                why,
            });
        });
    }
    let hosts = Arc::new(services::host::Hosts {
        root: own.keep.join(HOST_SERVICES),
        pids: own.keep.join(HOST_SERVICE_PIDS),
        fetch: Arc::new(services::Registry),
        users: Arc::new(services::host::System),
        secret: {
            let cluster = cluster.clone();
            Arc::new(move |store: &str, name: &str| cluster.secret(store, name))
        },
        answering: Some(services::hosted::Answering {
            who: {
                let cluster = cluster.clone();
                Arc::new(move |address: &str| cluster.placed_at(address))
            },
            sockets: sockets.clone(),
        }),
    });
    hosts.keep(&nodes.common().host_services, &stop);
    let guests = services::Guests::default();
    guests.keep(
        &own.keep.join(GUEST_SERVICES),
        &nodes.common().guest_services,
        Arc::new(services::Registry),
        &stop,
    );
    let replica_layer = virtax_program::telemetry::grpc::GrpcServerLayer::new(
        virtax_program::telemetry::grpc::GrpcTrust::Excluded,
        virtax_cluster::proto::METHODS,
        virtax_program::telemetry::grpc::metrics_only,
    );
    let replica = tokio::spawn(virtax_program::serve_tcp(
        virtax_program::server().add_service(replica_layer.layer(nodes.replica())),
        SocketAddr::new(own.listen, ports::REPLICA),
        stop.clone(),
    ));
    let made = {
        let (node, own, pools, scratch) = (
            cluster.node().clone(),
            own.clone(),
            flags.pools.clone(),
            flags.scratch.clone(),
        );
        let (repository, common) = (Arc::clone(nodes.repository()), nodes.common().clone());
        let reach: Arc<dyn Fn() -> virtax_images::Public + Send + Sync> =
            Arc::new(move || maker::public_reach(&repository.agreed().1, &common));
        tokio::task::spawn_blocking(move || maker(&node, &own, pools.as_deref(), scratch, reach))
            .await??
    };
    let link = link::Link::open(flags.link, cluster.clone());
    let heard = link.heard.clone();
    let paths = config::Paths {
        vmm: vmm_program(flags.vmm)?,
        vmms: flags.vmms,
        blocks: flags.blocks,
        held: flags.held,
        taps: flags.taps,
    };
    let processes = Arc::new(vmm::Program {
        program: paths.vmm.clone(),
        blocks: paths.blocks.clone(),
        assets: flags.vmm_assets.clone(),
    });
    let gateway = net::gateway(nodes.common().addresses.as_str().parse()?);
    let names = network.is_some().then(|| {
        let upstream = net::name_servers(&nodes.common().name_servers)
            .into_iter()
            .map(|server| SocketAddr::new(server.into(), dns::PORT))
            .collect();
        dns::serve(
            gateway,
            speaks.is_some().then(|| virtax_network::DEVICE.to_owned()),
            upstream,
            cluster.clone(),
            stop.clone(),
        )
    });
    let move_reader = own.move_reader()?;
    let move_self_check = own.move_self_check()?;
    let files = virtax_storage::memory::files::Files::selected()?;
    let putting_away = match &own.put_away {
        Some(_) if files.is_some() => anyhow::bail!("put_away requires the Virtax host module"),
        Some(put_away) => {
            anyhow::ensure!(
                virtax_host_module::copies_outside_locks()
                    .context("the host module's parameters do not read")?,
                "[own] put_away is set and the loaded host module holds its locks while it copies to the worker: a move, a capture and a hibernation read memory put away only through a module that copies outside its locks"
            );
            away::settle(put_away, measure::host_memory())?;
            true
        }
        None => {
            if files.is_none() {
                away::stop_if_unused();
            }
            false
        }
    };
    let move_still = seconds(nodes.common().move_still, "move_still")?;
    let move_still_at_most = seconds(nodes.common().move_still_at_most, "move_still_at_most")?;
    if let (Some(still), Some(at_most)) = (move_still, move_still_at_most) {
        anyhow::ensure!(
            still <= at_most,
            "[common] move_still ({} s) is longer than move_still_at_most ({} s)",
            still.as_secs_f64(),
            at_most.as_secs_f64()
        );
    }
    let worker = work::Worker::new(work::Parts {
        cluster: cluster.clone(),
        link,
        memory: match files {
            Some(files) => {
                tracing::info!(directory = %files.directory().display(), "using filesystem-backed worker memory");
                Arc::new(memory::files::FileMemory::open(files)?)
            }
            None => Arc::new(memory::Module::new(move_reader, move_self_check, putting_away)),
        },
        processes,
        paths,
        spare: usize::try_from(own.worker().spare)?,
        sockets: sockets.clone(),
        maker: made,
        network,
        nets: inside::Nets {
            gateway,
            largest: net::MTU,
        },
    })?
    .with_guests(guests)
    .with_longest(usize::try_from(own.longest())?)
    .with_move_way(own.move_way)
    .with_stills(move_still, move_still_at_most)
    .with_landing(landing)
    .with_runs(runs)
    .with_move_connections(own.move_connections)
    .with_library(
        flags
            .assets
            .as_deref()
            .zip(flags.library.as_deref())
            .map(|(assets, name)| services::library::Library::in_assets(assets, name)),
    )
    .with_vmm_telemetry(vmm_telemetry)
    .with_showing(showing);
    let worker = match speaks {
        Some(said) => {
            let (told, telling) = tokio::sync::watch::channel(None);
            let (answered, announced) = tokio::sync::watch::channel(speaker::Told::new());
            tokio::spawn(speaker::tell(
                PathBuf::from(virtax_fabric::run::SOCKET),
                telling,
                answered,
                said,
                stop.clone(),
            ));
            worker.with_speaker(told, announced)
        }
        None => worker,
    };
    let worker = worker.answering(asked);
    tokio::try_join!(
        async { replica.await?.map_err(anyhow::Error::from) },
        async { workers.await?.map_err(anyhow::Error::from) },
        worker.work(stop.clone()),
        async { measure::on_own_thread(cluster.clone(), stop.clone(), putting_away, heard).await },
        async {
            if let Some(names) = names {
                names.await;
            }
            anyhow::Ok(())
        },
    )?;
    Ok(())
}
