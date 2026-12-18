#[cfg(test)]
mod answers_tests;
#[cfg(test)]
mod api_listen_tests;
#[cfg(test)]
mod apt_tests;
mod cluster_part;
#[cfg(test)]
mod cluster_part_tests;
mod control_api;
#[cfg(any(test, feature = "try"))]
mod endpoint;
#[cfg(test)]
mod endpoint_host_tests;
#[cfg(test)]
mod endpoint_tests;
mod failure;
#[cfg(test)]
mod follows_tests;
#[cfg(test)]
mod join_tests;
#[cfg(test)]
mod kernels_tests;
#[cfg(test)]
mod license_tests;
#[cfg(test)]
mod module_load_tests;
#[cfg(test)]
mod module_source_tests;
#[cfg(test)]
mod nowhere_tests;
mod one_host;
#[cfg(test)]
mod one_host_tests;
#[cfg(test)]
mod reconcile_tests;
#[cfg(test)]
mod refusals_tests;
mod render;
#[cfg(test)]
mod single_node_tests;
mod spec;
mod ssh;
mod state;
#[cfg(test)]
mod stubs;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod units_tests;
mod up;
#[cfg(test)]
mod whole_tests;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};

const EXAMPLE_CLUSTER: &str = include_str!("../cluster.example.toml");
const EXAMPLE_SINGLE_NODE: &str = include_str!("../single-node.example.toml");

/// Which cluster file a person starts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum Starter {
    /// One host that is the control node, the worker and the ingress node at once
    SingleNode,
    /// Nodes on hosts of their own with a shared pool on an NVMe over TCP target
    Cluster,
}

impl Starter {
    fn text(self) -> &'static str {
        match self {
            Starter::SingleNode => EXAMPLE_SINGLE_NODE,
            Starter::Cluster => EXAMPLE_CLUSTER,
        }
    }
}

/// What the installer asks when it is not told which starter to write.
const STARTERS: &str = "Which cluster file do you want to start from?\n  1. A single node (try Virtax quickly)\n  2. A full cluster (multi-node deployment for production-like workloads)\n";

const ROOT_AFTER_HELP: &str = "\
Quickstart:
  1. Generate a documented starter config:
       virtax-install init
  2. Edit cluster.toml with your hosts and NVMe-oF storage.
  3. Validate locally without touching any servers:
       virtax-install up cluster.toml --dry-run
  4. Provision or update the cluster (idempotent):
       virtax-install up cluster.toml

Requirements:
  - Target hosts: Linux with systemd, all matching the release (x86_64 or arm64)
  - Access: non-interactive SSH (~/.ssh/config, ssh-agent, ProxyJump) and passwordless sudo
  - Workers: /dev/kvm, NVMe-oF storage (a file pool only in a cluster of one worker), and a
    generic kernel of 6.17 or later with 4 KiB pages and matching headers for DKMS
    (some cloud flavours lack what the module needs)

State & Releases:
  - Generated cluster secrets (kek, node-key, default CA, operator api-key) are saved in
    .virtax-state/ next to cluster.toml (mode 0700/0600; keep out of git).
  - Prebuilt server and guest bundles default to https://storage.googleapis.com/virtax-releases.";

const UP_AFTER_HELP: &str = "\
Rollout sequence:
  1. Validate cluster.toml and every rendered Virtax node config locally.
  2. Preflight all hosts over SSH in parallel (OS, arch, sudo, KVM, worker kernel match).
  3. Converge control nodes (skipping nodes that are already up to date) and mint an operator API key.
  4. Tunnel to the Raft leader over SSH (works with private-network control planes).
  5. Add and join new workers first (waiting until healthy), then upgrade existing workers that
     changed one by one (draining VMs off each worker before updating worker, storage, or kmod,
     then undraining), then drain and remove workers deleted from cluster.toml. A worker with
     machines and no other worker to take them is refused at once: stop or hibernate them first.
  6. Converge ingress nodes (joining new ones, skipping unchanged ones, and removing deleted ones).

Re-running `up` is safe and idempotent: unchanged nodes are not restarted, upgraded workers are
drained first, added nodes are joined, and removed nodes are drained and left cleanly.";

#[derive(Parser)]
#[command(
    name = "virtax-install",
    about = "Install and configure a Virtax cluster on Debian-based servers over SSH",
    after_help = ROOT_AFTER_HELP
)]
struct Flags {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Write a documented starter cluster.toml template
    Init {
        /// Destination file path
        #[arg(default_value = "cluster.toml")]
        path: PathBuf,
        /// Overwrite an existing file
        #[arg(long)]
        force: bool,
        /// Which starter to write, single-node or cluster, without being asked
        #[arg(long, value_enum)]
        example: Option<Starter>,
    },
    /// Install or converge a Virtax cluster from cluster.toml (idempotent)
    #[command(after_help = UP_AFTER_HELP)]
    Up {
        /// Path to the cluster specification TOML file
        cluster: PathBuf,
        /// Directory for generated cluster secrets and operator API key (defaults to .virtax-state/ beside cluster.toml)
        #[arg(long)]
        state: Option<PathBuf>,
        /// Validate cluster.toml, initialize state, and render node configs without touching remote hosts
        #[arg(long)]
        dry_run: bool,
        /// Seconds to wait for each worker to finish draining before failing
        #[arg(long, default_value_t = 600)]
        drain_timeout: u64,
        /// License to install in the cluster, as the text boxd sent (virtax-lic1_...)
        #[arg(long)]
        license: Option<String>,
    },
    /// The test cluster's tool alone (installer/try/endpoint): bring one worker's host to its endpoint in an EVPN fabric,
    /// or take it back, with none of the rest of an install. Not in a release's virtax-install
    #[cfg(feature = "try")]
    #[command(subcommand)]
    Endpoint(EndpointAction),
}

#[cfg(feature = "try")]
#[derive(Subcommand)]
enum EndpointAction {
    /// Refuse the host as `up` does before anything changes, then bring it to the endpoint: the endpoint address, the
    /// links, the host's two settings, the udev rule and the marks for its network managers
    Up {
        /// The host, as ssh reaches it
        #[arg(long)]
        ssh: String,
        /// The node's address on the network the nodes share, an IPv4 address
        #[arg(long)]
        at: std::net::Ipv4Addr,
        /// This host's AS number in the fabric
        #[arg(long = "as")]
        number: i64,
        /// This host's endpoint address in the fabric
        #[arg(long)]
        endpoint: String,
        /// A card cabled to a switch of the fabric and to nothing else; give it once for each
        #[arg(long = "link", required = true)]
        links: Vec<String>,
        /// The addresses the cluster gives machines (10.64.0.0/10 unless given)
        #[arg(long)]
        addresses: Option<String>,
        /// Say every change and how `endpoint down` takes it back, and make none
        #[arg(long)]
        dry_run: bool,
    },
    /// Take the host back from its endpoint: the address off, everything written for it removed, the links left up
    Down {
        /// The host, as ssh reaches it
        #[arg(long)]
        ssh: String,
        /// Say every change and make none
        #[arg(long)]
        dry_run: bool,
    },
}

/// The starter `example` names; else, with a terminal on standard input, the one the person chooses, asked again
/// until they answer 1 or 2; else, with no terminal to ask on, the full cluster's, the file `init` always wrote.
fn chosen_starter(
    example: Option<Starter>,
    terminal: bool,
    answers: &mut dyn std::io::BufRead,
    asked: &mut dyn std::io::Write,
) -> Result<Starter> {
    if let Some(starter) = example {
        return Ok(starter);
    }
    if !terminal {
        return Ok(Starter::Cluster);
    }
    loop {
        asked.write_all(STARTERS.as_bytes())?;
        asked.write_all(b"> ")?;
        asked.flush()?;
        let mut line = String::new();
        if answers.read_line(&mut line)? == 0 {
            return Err(failure::Failure::NotChosen {
                offered: vec!["single-node", "cluster"],
            }
            .into());
        }
        match line.trim() {
            "1" => return Ok(Starter::SingleNode),
            "2" => return Ok(Starter::Cluster),
            _ => {}
        }
    }
}

pub fn write_starter_config(path: &Path, force: bool) -> Result<()> {
    write_starter(path, force, Starter::Cluster)
}

/// Writes `starter` at `path`, after the file that is there was looked for.
fn init(
    path: &Path,
    force: bool,
    example: Option<Starter>,
    terminal: bool,
    answers: &mut dyn std::io::BufRead,
    asked: &mut dyn std::io::Write,
) -> Result<Starter> {
    refuse_a_file_there(path, force)?;
    let starter = chosen_starter(example, terminal, answers, asked)?;
    write_starter(path, force, starter)?;
    Ok(starter)
}

fn refuse_a_file_there(path: &Path, force: bool) -> Result<()> {
    if path.exists() && !force {
        bail!(
            "{} already exists (pass --force to overwrite)",
            path.display()
        );
    }
    Ok(())
}

fn write_starter(path: &Path, force: bool, starter: Starter) -> Result<()> {
    refuse_a_file_there(path, force)?;
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    std::fs::write(path, starter.text())
        .with_context(|| format!("failed to write {}", path.display()))?;
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    virtax_program::logs();
    let _ = rustls::crypto::ring::default_provider().install_default();

    let flags = Flags::parse();
    let result = match flags.command {
        Command::Init {
            path,
            force,
            example,
        } => {
            use std::io::IsTerminal as _;
            let terminal = std::io::stdin().is_terminal();
            init(
                &path,
                force,
                example,
                terminal,
                &mut std::io::stdin().lock(),
                &mut std::io::stdout(),
            )
            .map(|starter| {
                println!("Wrote starter cluster config to {}", path.display());
                println!(
                    "{}\n  virtax-install up {} --dry-run",
                    match starter {
                        Starter::SingleNode => "Edit it with your host, then run:",
                        Starter::Cluster =>
                            "Edit it with your hosts and NVMe-oF storage, then run:",
                    },
                    path.display()
                );
            })
        }
        Command::Up {
            cluster,
            state,
            dry_run,
            drain_timeout,
            license,
        } => {
            up::run(
                &cluster,
                state.as_deref(),
                dry_run,
                std::time::Duration::from_secs(drain_timeout),
                license.as_deref(),
            )
            .await
        }
        #[cfg(feature = "try")]
        Command::Endpoint(EndpointAction::Up {
            ssh,
            at,
            number,
            endpoint,
            links,
            addresses,
            dry_run,
        }) => {
            endpoint::up(
                &endpoint::Given {
                    ssh,
                    at,
                    number,
                    endpoint,
                    links,
                    addresses,
                },
                dry_run,
            )
            .await
        }
        #[cfg(feature = "try")]
        Command::Endpoint(EndpointAction::Down { ssh, dry_run }) => {
            endpoint::down(&ssh, dry_run).await
        }
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => match error.downcast_ref::<failure::Failure>() {
            Some(failure) => {
                eprint!("{}", failure.problem(failure::styled()));
                ExitCode::from(failure.exit())
            }
            None => {
                tracing::error!("{error:#}");
                ExitCode::FAILURE
            }
        },
    }
}
