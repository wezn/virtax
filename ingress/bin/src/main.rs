use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
struct Flags {
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    node: NodeFlags,
}

#[derive(Subcommand)]
enum Command {
    /// Read a configuration as the ingress node's start does, and say "ok" or why it cannot be used, with none of its values
    CheckConfig {
        #[arg(long)]
        config: PathBuf,
    },
    /// Make a single node's host ready for its three programs, or take back what that made
    SingleNode {
        #[command(subcommand)]
        action: SingleNodeAction,
    },
}

#[derive(Subcommand)]
enum SingleNodeAction {
    /// Make the ingress node's namespace, its veth, the nodes' addresses and the host's programs; what is there is kept.
    ///
    /// The host hands across only ports in the --public-ports spans, and 53, 80 and 443, which the ingress node serves itself:
    /// nothing of the host's may listen on those three on the address, or nothing is made. A port the cluster gives out
    /// anywhere else stays the host's. A fragment after the first carries no port and stays the host's: such a datagram
    /// to a port in the set is lost, as it is at an ingress node of its own.
    Up(SingleNodeFlags),
    /// Take back all that `up` made
    Down(SingleNodeFlags),
}

#[derive(clap::Args)]
struct SingleNodeFlags {
    /// The network namespace the ingress node runs in
    #[arg(long, default_value = "vx-ingress")]
    namespace: String,
    /// The card the public address is on
    #[arg(long)]
    card: String,
    /// The host's public address: the cluster's range
    #[arg(long)]
    address: std::net::Ipv4Addr,
    /// The worker's address on the host's end of the veth
    #[arg(long)]
    worker_at: std::net::Ipv4Addr,
    /// The ingress node's address, on its end of the veth
    #[arg(long)]
    ingress_at: std::net::Ipv4Addr,
    /// Control's address on the host's end of the veth
    #[arg(long)]
    control_at: std::net::Ipv4Addr,
    /// The length of the nodes' block's prefix
    #[arg(long, default_value_t = 29)]
    prefix: u8,
    /// A span of ports the range gives out, as 30000-32767 or one port; once for each
    #[arg(long = "public-ports")]
    public_ports: Vec<String>,
    /// Where the single node's programs pin their links and maps
    #[arg(long, default_value = virtax_network::SINGLE_NODE_PIN_DIRECTORY)]
    pins: PathBuf,
}

#[derive(clap::Args)]
struct NodeFlags {
    #[arg(long, required = true)]
    config: Option<PathBuf>,
    #[arg(long)]
    state: Option<PathBuf>,
    #[arg(long)]
    fake_init: Option<PathBuf>,
    #[arg(long)]
    edge: Vec<String>,
    /// Where the packet programs pin their maps and links, an absolute path.
    /// Beside a worker on one host the ingress node needs a directory of its
    /// own, and a network namespace of its own too: the devices
    /// (virtax-net-tun, virtax-net0) and the outside table are named alike.
    #[arg(long, default_value = virtax_network::PIN_DIRECTORY)]
    pins: PathBuf,
    /// A single node's pins, as `single-node up` pinned them: this node
    /// keeps their set of ports from inside its namespace.
    #[arg(long)]
    single_node_pins: Option<PathBuf>,
}

fn single_node(action: SingleNodeAction) -> ExitCode {
    let (up, flags) = match action {
        SingleNodeAction::Up(flags) => (true, flags),
        SingleNodeAction::Down(flags) => (false, flags),
    };
    let done = flags
        .public_ports
        .iter()
        .map(|span| virtax_ingress::single_node::span(span))
        .collect::<anyhow::Result<Vec<_>>>()
        .and_then(|public_ports| {
            let single_node = virtax_ingress::single_node::SingleNode {
                namespace: flags.namespace,
                card: flags.card,
                address: flags.address,
                worker: flags.worker_at,
                ingress: flags.ingress_at,
                control: flags.control_at,
                prefix: flags.prefix,
                public_ports,
                pins: flags.pins,
            };
            match up {
                true => single_node.up(),
                false => single_node.down(),
            }
        });
    match done {
        Ok(()) => {
            println!(
                "{}",
                match up {
                    true => "the single node is ready for its three programs",
                    false => "the single node's side is taken back",
                }
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let flags = Flags::parse();
    match flags.command {
        Some(Command::CheckConfig { config }) => {
            return virtax_program::checked::config_checked(
                virtax_ingress::configuration::Configuration::load(&config).map(drop),
            );
        }
        Some(Command::SingleNode { action }) => return single_node(action),
        None => {}
    }
    let NodeFlags {
        config,
        state,
        fake_init,
        edge,
        pins,
        single_node_pins,
    } = flags.node;
    if !pins.is_absolute() {
        eprintln!(
            "error: --pins {} is no absolute path: a unit runs from /, so name the directory in full",
            pins.display()
        );
        return ExitCode::from(2);
    }
    let Some(config) = config else {
        eprintln!("error: --config names the ingress node's configuration");
        return ExitCode::from(2);
    };
    let loaded = match virtax_ingress::configuration::Configuration::load(&config) {
        Ok(loaded) => loaded,
        Err(error) => {
            eprintln!("error: {:#}", anyhow::Error::from(error));
            return ExitCode::FAILURE;
        }
    };
    let telemetry = match virtax_program::telemetry::init(
        virtax_program::telemetry::Service::Ingress,
        Some(loaded.cluster.own.name.as_str()),
        loaded.cluster.common.telemetry.as_ref(),
    ) {
        Ok(telemetry) => telemetry,
        Err(error) => {
            eprintln!("error: {:#}", anyhow::Error::from(error));
            return ExitCode::FAILURE;
        }
    };
    let ran = virtax_ingress::run(virtax_ingress::Flags {
        config,
        state,
        fake_init,
        edge,
        pins,
        single_node_pins,
    })
    .await;
    telemetry.ended(ran)
}
