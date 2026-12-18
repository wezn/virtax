use std::collections::BTreeMap;
use std::io;
use std::net::Ipv4Addr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nix::sys::stat::{Mode, umask};
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, interval};
use tokio_util::sync::CancellationToken;

use crate::config::{EndpointAddress, Link, Node, NotAnEndpoint, Written, fits};
use crate::host::{Advertised, Advertisements, HostCards, KernelTable, LazyEndpoints, LazyLearned};
use crate::link::{self, Carried, LinkEvent};
use crate::netlink;
use crate::reconcile::{Gate, Reconciler};
use crate::service::{Service, proto::speaker_server::SpeakerServer};
use crate::session::{Ended, Forwarding, HoldTime, Restart, Settings};
use crate::speaker::{Core, Pending, Record};
use crate::wire::{Own, RouterAddress};

pub const SOCKET: &str = "/run/virtax/speaker/speaker.sock";
/// Where the worker's loader and the speaker pin the maps they share: one
/// place, named once.
pub const PINS: &str = virtax_network_maps::PIN_DIRECTORY;
const RECORD: &str = "speaker.json";
const HOLD: HoldTime = match HoldTime::new(9) {
    Some(hold) => hold,
    None => panic!("a hold time of at least three seconds"),
};
const MOST_ROUTES: usize = 100_000;

#[derive(Debug, thiserror::Error)]
pub enum Begin {
    #[error("cannot read {}: {source}", path.display())]
    Unreadable { path: PathBuf, source: io::Error },
    #[error("{} is not a configuration the speaker can read: {why}", path.display())]
    NotAConfiguration { path: PathBuf, why: String },
    #[error(
        "the node's address {0} is not an IPv4 address: the cluster's configuration takes no name there, and neither does the speaker"
    )]
    NodeNotAnAddress(String),
    #[error("the configuration gives this worker's host no endpoint in a fabric")]
    NoEndpoint,
    #[error(transparent)]
    NotAnEndpoint(#[from] NotAnEndpoint),
    #[error(
        "the endpoint address {0} is on none of the host's cards: whoever installs the cluster puts it there"
    )]
    EndpointNotOnHost(EndpointAddress),
    #[error("the link {0} is not up: whoever installs the cluster brings it up")]
    LinkDown(Link),
    #[error(
        "the link {link} would take {} from its switch's router advertisements: whoever installs the cluster sets each of those to 0 on it before it comes up",
        list(taken)
    )]
    TakesAdvertised { link: Link, taken: Vec<Advertised> },
    #[error("the host cannot be read: {0}")]
    Host(io::Error),
    #[error("the routes it left cannot be read back: {0}")]
    ReadBack(io::Error),
    #[error("cannot serve at {}: {why}", at.display())]
    Serve { at: PathBuf, why: String },
}

fn list(taken: &[Advertised]) -> String {
    taken
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Debug, Deserialize)]
struct View {
    #[serde(default)]
    common: CommonView,
    own: OwnView,
}

#[derive(Debug, Default, Deserialize)]
struct CommonView {
    addresses: Option<String>,
}

#[derive(Debug, Deserialize)]
struct OwnView {
    at: String,
    keep: Option<PathBuf>,
    evpn: Option<Written>,
}

/// The node's address as the cluster's configuration judges it: an IPv4
/// address, never a name looked up (the cluster refuses one as
/// NodeNotAnAddress).
fn node_address(at: &str) -> Option<Ipv4Addr> {
    at.parse().ok()
}

/// # Errors
///
/// When the speaker cannot begin: the configuration describes no endpoint this
/// host can have, or the host lacks what the endpoint needs.
pub async fn run(
    configuration: &Path,
    socket: &Path,
    pins: &Path,
    stop: CancellationToken,
) -> Result<(), Begin> {
    let text = std::fs::read_to_string(configuration).map_err(|source| Begin::Unreadable {
        path: configuration.to_owned(),
        source,
    })?;
    let view: View = toml::from_str(&text).map_err(|error| Begin::NotAConfiguration {
        path: configuration.to_owned(),
        why: error.to_string(),
    })?;
    let addresses = view
        .common
        .addresses
        .as_deref()
        .unwrap_or(virtax_fabric_endpoint::MACHINES);
    let machines = virtax_fabric_endpoint::Block::parse(addresses).ok_or_else(|| {
        Begin::NotAConfiguration {
            path: configuration.to_owned(),
            why: format!("addresses: {addresses} is not an IPv4 block"),
        }
    })?;
    let node = Node {
        address: Some(
            node_address(&view.own.at)
                .ok_or_else(|| Begin::NodeNotAnAddress(view.own.at.clone()))?,
        ),
        machines,
    };
    let written = view.own.evpn.ok_or(Begin::NoEndpoint)?;
    let cards = HostCards::read().map_err(Begin::Host)?;
    let config = fits(&written, node, &cards)?;
    if !cards.holds(config.endpoint().get()) {
        return Err(Begin::EndpointNotOnHost(config.endpoint()));
    }
    if let Some(down) = config.links().iter().find(|link| !cards.is_up(link)) {
        return Err(Begin::LinkDown(down.clone()));
    }
    for link in config.links() {
        let taken = Advertisements::of(link).map_err(Begin::Host)?.taken();
        if !taken.is_empty() {
            return Err(Begin::TakesAdvertised {
                link: link.clone(),
                taken: taken.into_iter().collect(),
            });
        }
    }
    let endpoint = config.endpoint();
    let own = Own {
        as_number: config.as_number(),
        endpoint,
        router: RouterAddress::new(virtax_fabric_maps::router_address(endpoint.get().octets())),
    };
    let table = KernelTable::open(endpoint).map_err(Begin::Host)?;
    let reconciler = Reconciler::new(
        table,
        LazyLearned::new(pins.to_owned()),
        LazyEndpoints::new(pins.to_owned()),
    )
    .map_err(Begin::ReadBack)?;
    let found = reconciler.found_from_before();
    let gate = Gate::new(found, Instant::now());
    let record_path = view
        .own
        .keep
        .clone()
        .unwrap_or_else(|| PathBuf::from("/var/lib/virtax"))
        .join(RECORD);
    let settings = Settings {
        as_number: own.as_number,
        router_id: endpoint.get(),
        hold: HOLD,
        restart: match (found, record_path.exists()) {
            (true, _) => Restart::Restarted(Forwarding::Kept),
            (false, true) => Restart::Restarted(Forwarding::Lost),
            (false, false) => Restart::Fresh,
        },
        most_routes: MOST_ROUTES,
    };
    tracing::info!(%endpoint, as_number = %own.as_number, kept_from_before = found, "the speaker begins");

    let (events, mut events_in) = mpsc::unbounded_channel();
    let by_name: Arc<Mutex<BTreeMap<String, mpsc::UnboundedSender<Carried>>>> = Arc::default();
    let mut links = Links::default();
    let start = |links: &mut Links, link: &Link| {
        let (to_link, from_core) = mpsc::unbounded_channel();
        if let Ok(mut by_name) = by_name.lock() {
            by_name.insert(link.to_string(), to_link.clone());
        }
        links.spawn(
            link.clone(),
            link::run(link.clone(), settings, true, from_core, events.clone()),
        );
        to_link
    };
    let carried: BTreeMap<Link, mpsc::UnboundedSender<Carried>> = config
        .links()
        .iter()
        .map(|link| (link.clone(), start(&mut links, link)))
        .collect();
    let followed = Arc::clone(&by_name);
    let watched = netlink::watch_links(move |carrier| {
        let to_link = followed
            .lock()
            .ok()
            .and_then(|by_name| by_name.get(carrier.name.as_deref()?).cloned());
        if let Some(link) = to_link {
            let _ = link.send(Carried::Carrier(carrier.up));
        }
    });
    if let Err(error) = watched {
        tracing::warn!(%error, "the links' carrier is not followed: a link that loses it is found by its session and its check");
    }

    let record = Record::load(record_path);
    let states: BTreeMap<Link, (u32, bool)> = netlink::Netlink::open()
        .map(|mut netlink| {
            config
                .links()
                .iter()
                .filter_map(|link| Some((link.clone(), netlink.link_state(link.as_str()).ok()??)))
                .collect()
        })
        .unwrap_or_default();
    let mut core = Core::new(&config, own, carried, record, reconciler, gate, &states);
    core.reconcile();

    let (requests, mut requests_in) = mpsc::unbounded_channel();
    umask(Mode::from_bits_truncate(0o077));
    if let Some(directory) = socket.parent() {
        std::fs::create_dir_all(directory)
            .and_then(|()| {
                std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))
            })
            .map_err(|error| Begin::Serve {
                at: socket.to_owned(),
                why: error.to_string(),
            })?;
    }
    let router = virtax_program::server().add_service(SpeakerServer::new(Service::new(
        requests,
        own.as_number,
        endpoint,
    )));
    let serving = {
        let at = socket.to_owned();
        let stop = stop.clone();
        tokio::spawn(async move { virtax_program::serve_unix(router, &at, stop).await })
    };

    let mut tick = interval(Duration::from_secs(1));
    let mut socket_mode_set = false;
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            Some(link) = links.ended() => {
                tracing::error!(%link, "the link's task ended: its session is taken as down and the link is begun again");
                core.link(&link, LinkEvent::Down(Ended::Closed));
                let to_link = start(&mut links, &link);
                core.carried_to(&link, to_link);
            }
            Some((link, event)) = events_in.recv() => core.link(&link, event),
            Some(request) = requests_in.recv() => {
                if let Some(Pending { sent, answer }) = core.request(request) {
                    tokio::spawn(async move {
                        for one in sent {
                            let _ = one.await;
                        }
                        answer();
                    });
                }
            }
            _ = tick.tick() => {
                if !socket_mode_set && socket.exists() {
                    socket_mode_set = true;
                    if let Err(error) = std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600)) {
                        tracing::warn!(at = %socket.display(), %error, "the socket's mode was not set");
                    }
                }
                core.reconcile();
            }
        }
    }
    match serving.await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(Begin::Serve {
            at: socket.to_owned(),
            why: error.to_string(),
        }),
        Err(error) => Err(Begin::Serve {
            at: socket.to_owned(),
            why: error.to_string(),
        }),
    }
}

/// The links' tasks, each run until it ends or panics, when it is said which.
#[derive(Default)]
struct Links {
    tasks: JoinSet<()>,
    ids: BTreeMap<tokio::task::Id, Link>,
}

impl Links {
    fn spawn(&mut self, link: Link, task: impl Future<Output = ()> + Send + 'static) {
        let handle = self.tasks.spawn(task);
        self.ids.insert(handle.id(), link);
    }

    async fn ended(&mut self) -> Option<Link> {
        let ended = self.tasks.join_next_with_id().await?;
        let id = match &ended {
            Ok((id, ())) => *id,
            Err(error) => error.id(),
        };
        self.ids.remove(&id)
    }
}

#[cfg(test)]
#[path = "run_tests.rs"]
mod tests;
