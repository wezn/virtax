use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::PathBuf;

use crate::codec::Message;
use ipnet::Ipv4Net;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::config::{EvpnConfig, Link};
use crate::link::{Carried, LinkEvent};
use crate::reconcile::{Applied, FarEndpoints, Gate, Learned, Reconciler, Table};
use crate::rib::{LinkSession, Network, Rib};
use crate::session::RESTART_TIME;
use crate::wire::{
    Family, Mark, Own, Prefix, RouteTarget, Targets, Vni, announce, announce_endpoint, end_of_rib,
    withdraw,
};

const READ_AGAIN: std::time::Duration = std::time::Duration::from_secs(10);
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NetworkId(String);

impl NetworkId {
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
}

impl fmt::Display for NetworkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Connected {
    pub network: NetworkId,
    pub vni: Vni,
    pub import: BTreeSet<RouteTarget>,
    pub export: Targets,
    pub range: Ipv4Net,
    pub nets: BTreeSet<Ipv4Addr>,
}

/// Why the speaker answers a request without doing it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    /// The speaker was not told of this network.
    NotTold(NetworkId),
    /// What it announces could not be recorded: it changed nothing, so that the
    /// record never lags what the switches hold, and the worker asks again.
    NotRecorded(String),
    /// A net's address outside its network's range.
    OutsideRange {
        network: NetworkId,
        address: Ipv4Addr,
        range: Ipv4Net,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkState {
    pub link: Link,
    pub up: bool,
    pub passed_over: usize,
    /// How long its session has been up without a break, while it is.
    pub held: Option<std::time::Duration>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seen {
    pub links: Vec<LinkState>,
    pub connected: Vec<(NetworkId, usize, usize)>,
}

#[derive(Debug)]
pub enum Request {
    Know(Vec<Connected>, oneshot::Sender<Result<usize, Refused>>),
    Connect(Connected, oneshot::Sender<Result<NetworkId, Refused>>),
    Disconnect(NetworkId, oneshot::Sender<Result<NetworkId, Refused>>),
    Hold(
        NetworkId,
        Ipv4Addr,
        oneshot::Sender<Result<Ipv4Addr, Refused>>,
    ),
    Release(
        NetworkId,
        Ipv4Addr,
        oneshot::Sender<Result<Ipv4Addr, Refused>>,
    ),
    Seen(oneshot::Sender<Seen>),
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Kept {
    networks: Vec<KeptNetwork>,
}

#[derive(Debug, Serialize, Deserialize)]
struct KeptNetwork {
    network: NetworkId,
    mark: u16,
    vni: u32,
    import: Vec<String>,
    export: Vec<String>,
    range: Ipv4Net,
    nets: Vec<Ipv4Addr>,
}

/// How the record was found when the speaker began.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Found {
    Read,
    Missing,
    SetAside,
}

#[derive(Debug)]
pub struct Record {
    path: PathBuf,
    networks: BTreeMap<NetworkId, (Mark, Connected)>,
    found: Found,
}

fn kept_network(kept: KeptNetwork) -> Option<(NetworkId, (Mark, Connected))> {
    let targets = |texts: &[String]| -> Option<BTreeSet<RouteTarget>> {
        texts.iter().map(|text| text.parse().ok()).collect()
    };
    let connected = Connected {
        network: kept.network.clone(),
        vni: Vni::new(kept.vni).ok()?,
        import: targets(&kept.import)?,
        export: Targets::new(targets(&kept.export)?).ok()?,
        range: kept.range,
        nets: kept.nets.into_iter().collect(),
    };
    Some((kept.network, (Mark::new(kept.mark), connected)))
}

fn read_back(bytes: &[u8]) -> Option<BTreeMap<NetworkId, (Mark, Connected)>> {
    let kept: Kept = serde_json::from_slice(bytes).ok()?;
    kept.networks.into_iter().map(kept_network).collect()
}

fn set_aside_path(path: &std::path::Path) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_nanos())
        .unwrap_or(0);
    (0u32..)
        .map(|again| path.with_extension(format!("set-aside-{nanos}-{again}")))
        .find(|aside| !aside.exists())
        .unwrap_or_else(|| path.with_extension(format!("set-aside-{nanos}")))
}

impl Record {
    /// What the speaker announced before it began this time. A record that cannot
    /// be read is set aside beside it, never taken as empty.
    #[must_use]
    pub fn load(path: PathBuf) -> Self {
        let read = match std::fs::read(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Self {
                    path,
                    networks: BTreeMap::new(),
                    found: Found::Missing,
                };
            }
            Err(error) => Err(error.to_string()),
            Ok(bytes) => read_back(&bytes).ok_or_else(|| "not a record of this build".to_owned()),
        };
        match read {
            Ok(networks) => Self {
                path,
                networks,
                found: Found::Read,
            },
            Err(why) => {
                let aside = set_aside_path(&path);
                let moved = std::fs::rename(&path, &aside);
                tracing::error!(
                    path = %path.display(),
                    aside = %aside.display(),
                    moved = moved.is_ok(),
                    %why,
                    "the record of what the speaker announces cannot be read: it is set aside, and nothing is announced for any network until the worker says which it has"
                );
                Self {
                    path,
                    networks: BTreeMap::new(),
                    found: Found::SetAside,
                }
            }
        }
    }

    #[must_use]
    pub const fn found(&self) -> Found {
        self.found
    }

    fn write(&self, bytes: &[u8]) -> std::io::Result<()> {
        use std::io::Write;
        let fresh = self.path.with_extension("fresh");
        let mut file = std::fs::File::create(&fresh)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(&fresh, &self.path)?;
        // Once renamed, the record is the new one for any start that follows; a
        // directory that cannot be synced leaves only a power loss in doubt, which
        // may bring back the record before, whole. So the change is recorded, and
        // the answer says so.
        if let Some(directory) = self.path.parent()
            && let Err(error) = std::fs::File::open(directory).and_then(|opened| opened.sync_all())
        {
            tracing::warn!(path = %self.path.display(), %error, "the record's directory was not synced: a power loss now may bring back the record before");
        }
        Ok(())
    }

    fn save(&self) -> std::io::Result<()> {
        let kept = Kept {
            networks: self
                .networks
                .values()
                .map(|(mark, connected)| KeptNetwork {
                    network: connected.network.clone(),
                    mark: mark.get(),
                    vni: connected.vni.get(),
                    import: connected.import.iter().map(ToString::to_string).collect(),
                    export: connected
                        .export
                        .get()
                        .iter()
                        .map(ToString::to_string)
                        .collect(),
                    range: connected.range,
                    nets: connected.nets.iter().copied().collect(),
                })
                .collect(),
        };
        serde_json::to_vec_pretty(&kept)
            .map_err(std::io::Error::other)
            .and_then(|bytes| self.write(&bytes))
    }

    fn mark_for(&self, network: &NetworkId) -> Option<Mark> {
        if let Some((mark, _)) = self.networks.get(network) {
            return Some(*mark);
        }
        let used: BTreeSet<u16> = self.networks.values().map(|(mark, _)| mark.get()).collect();
        (1..=u16::MAX)
            .find(|number| !used.contains(number))
            .map(Mark::new)
    }

    fn put(&mut self, connected: Connected) {
        let Some(mark) = self.mark_for(&connected.network) else {
            tracing::error!(network = %connected.network, "every mark is given: this network is not announced");
            return;
        };
        self.networks
            .insert(connected.network.clone(), (mark, connected));
    }

    #[must_use]
    pub fn prefixes(&self) -> BTreeSet<Prefix> {
        self.networks
            .values()
            .filter(|(_, connected)| !connected.nets.is_empty())
            .flat_map(|(mark, connected)| {
                std::iter::once(connected.range)
                    .chain(connected.nets.iter().map(|address| Ipv4Net::from(*address)))
                    .map(|block| Prefix {
                        mark: *mark,
                        vni: connected.vni,
                        block,
                        targets: connected.export.clone(),
                    })
            })
            .collect()
    }

    fn networks(&self) -> Vec<Network> {
        self.networks
            .values()
            .map(|(_, connected)| Network {
                vni: connected.vni,
                import: connected.import.clone(),
                range: connected.range,
            })
            .collect()
    }
}

/// Whether the EVPN End-of-RIB is held until the worker's know: when the record
/// was set aside, or is missing while the host holds routes of the speaker's own,
/// so that a switch never drops what it kept on an End-of-RIB that announced nothing.
const fn withholds(found: Found, found_from_before: bool) -> bool {
    match found {
        Found::SetAside => true,
        Found::Missing => found_from_before,
        Found::Read => false,
    }
}

/// The answer to a request once what it changed is sent, or its refusal at once.
fn answered<T: Send + 'static>(
    sent: Result<Vec<oneshot::Receiver<()>>, Refused>,
    answer: oneshot::Sender<Result<T, Refused>>,
    done: T,
) -> Option<Pending> {
    match sent {
        Ok(sent) => Some(Pending {
            sent,
            answer: Box::new(move || {
                let _ = answer.send(Ok(done));
            }),
        }),
        Err(refused) => {
            let _ = answer.send(Err(refused));
            None
        }
    }
}

pub struct Pending {
    pub sent: Vec<oneshot::Receiver<()>>,
    pub answer: Box<dyn FnOnce() + Send>,
}

pub struct Core<T, L, F> {
    own: Own,
    links: Vec<Link>,
    carried: BTreeMap<Link, mpsc::UnboundedSender<Carried>>,
    up: BTreeMap<Link, Ipv6Addr>,
    /// Since when each link's session has been up without a break.
    up_since: BTreeMap<Link, Instant>,
    indexes: BTreeMap<Link, u32>,
    record: Record,
    rib: Rib,
    reconciler: Reconciler<T, L, F>,
    gate: Gate,
    read_at: Option<Instant>,
    withheld: Option<Instant>,
}

impl<T: Table, L: Learned, F: FarEndpoints> Core<T, L, F> {
    /// `states` gives each link's index and carrier as begin found them; a link
    /// not in it starts with neither.
    pub fn new(
        config: &EvpnConfig,
        own: Own,
        carried: BTreeMap<Link, mpsc::UnboundedSender<Carried>>,
        record: Record,
        reconciler: Reconciler<T, L, F>,
        gate: Gate,
        states: &BTreeMap<Link, (u32, bool)>,
    ) -> Self {
        let indexes: BTreeMap<Link, u32> = states
            .iter()
            .map(|(link, (index, _))| (link.clone(), *index))
            .collect();
        let rib = Rib::new(
            config.endpoint(),
            config.links().iter().map(|link| {
                let (index, carrier) = states.get(link).copied().unwrap_or((0, false));
                (link.clone(), index, carrier)
            }),
        );
        let withheld = withholds(record.found(), reconciler.found_from_before())
            .then(|| Instant::now() + std::time::Duration::from_secs(u64::from(RESTART_TIME)));
        Self {
            own,
            links: config.links().to_vec(),
            carried,
            up: BTreeMap::new(),
            up_since: BTreeMap::new(),
            indexes,
            rib,
            reconciler,
            withheld,
            record,
            gate,
            read_at: None,
        }
    }

    fn send(&self, link: &Link, messages: Vec<Message>, sent: Option<oneshot::Sender<()>>) {
        if let Some(carried) = self.carried.get(link) {
            let _ = carried.send(Carried::Send(messages, sent));
        }
    }

    fn everything(&self, link: &Link, own_link_local: Ipv6Addr) {
        let prefixes: Vec<Prefix> = self.record.prefixes().into_iter().collect();
        let mut messages = vec![announce_endpoint(self.own, own_link_local)];
        messages.extend(announce(self.own, &prefixes));
        messages.push(end_of_rib(Family::Ipv4));
        if self.withheld.is_none() {
            messages.push(end_of_rib(Family::Evpn));
        }
        self.send(link, messages, None);
    }

    fn end_withholding(&mut self) {
        if self.withheld.take().is_some() {
            let links: Vec<Link> = self.up.keys().cloned().collect();
            for link in links {
                self.send(&link, vec![end_of_rib(Family::Evpn)], None);
            }
        }
    }

    /// Records what the speaker now announces, then tells the switches what
    /// changed. A record that cannot be written puts the speaker back as it was
    /// (`kept`) and tells the switches nothing: what they hold never runs ahead of
    /// the record, which a restart reads as whole.
    fn told(
        &mut self,
        before: &BTreeSet<Prefix>,
        kept: BTreeMap<NetworkId, (Mark, Connected)>,
    ) -> Result<Vec<oneshot::Receiver<()>>, Refused> {
        if let Err(error) = self.record.save() {
            tracing::error!(path = %self.record.path.display(), %error, "what the speaker announces could not be recorded: nothing of it changed, and the worker is answered so");
            self.record.networks = kept;
            return Err(Refused::NotRecorded(error.to_string()));
        }
        let after = self.record.prefixes();
        let keyed = |prefixes: &BTreeSet<Prefix>| -> BTreeMap<(Mark, Ipv4Net), Prefix> {
            prefixes
                .iter()
                .map(|prefix| ((prefix.mark, prefix.block), prefix.clone()))
                .collect()
        };
        let (was, is) = (keyed(before), keyed(&after));
        let gone: Vec<Prefix> = was
            .iter()
            .filter(|(key, _)| !is.contains_key(key))
            .map(|(_, prefix)| prefix.clone())
            .collect();
        let new: Vec<Prefix> = is
            .iter()
            .filter(|(key, prefix)| was.get(key) != Some(prefix))
            .map(|(_, prefix)| prefix.clone())
            .collect();
        if gone.is_empty() && new.is_empty() {
            return Ok(vec![]);
        }
        let mut messages = withdraw(self.own.endpoint, &gone);
        messages.extend(announce(self.own, &new));
        let links: Vec<Link> = self.up.keys().cloned().collect();
        let mut sent_on = Vec::with_capacity(links.len());
        for link in links {
            let (sent, waiting) = oneshot::channel();
            self.send(&link, messages.clone(), Some(sent));
            sent_on.push(waiting);
        }
        self.reconcile();
        Ok(sent_on)
    }

    pub fn reconcile(&mut self) {
        let now = Instant::now();
        if self.withheld.is_some_and(|until| now >= until) {
            self.end_withholding();
        }
        if self.read_at.is_none_or(|at| now >= at + READ_AGAIN) {
            if let Err(error) = self.reconciler.refresh() {
                tracing::warn!(%error, "the host's routes and learned map could not be read again");
            }
            self.read_at = Some(now);
        }
        self.reconciler.renew();
        let wanted = self.rib.wanted(&self.record.networks());
        let removing = self.gate.removing(now, self.rib.all_said());
        let applied = self
            .reconciler
            .apply(&wanted, removing, &self.rib.carrying());
        if applied != Applied::default() {
            tracing::debug!(
                put = applied.put,
                taken = applied.taken,
                failed = applied.failed,
                crowded = applied.crowded,
                "the host made equal to what was heard"
            );
        }
    }

    pub fn link(&mut self, link: &Link, event: LinkEvent) {
        match event {
            LinkEvent::Up { agreed, own, index } => {
                tracing::info!(%link, peer = %agreed.peer_as, "a session is up");
                self.up.insert(link.clone(), own);
                self.up_since.insert(link.clone(), Instant::now());
                self.indexes.insert(link.clone(), index);
                self.rib.session(link, index, LinkSession::Up);
                self.everything(link, own);
            }
            LinkEvent::Refresh => {
                if let Some(own) = self.up.get(link).copied() {
                    self.everything(link, own);
                }
            }
            LinkEvent::Heard(heard) => {
                if let Some(index) = self.index(link) {
                    self.rib.heard(link, index, heard);
                }
            }
            LinkEvent::Down(ended) => {
                tracing::info!(%link, ?ended, "a session ended; it is begun again");
                self.up.remove(link);
                self.up_since.remove(link);
                self.read_at = None;
                if let Some(index) = self.index(link) {
                    self.rib.session(link, index, LinkSession::Down);
                }
            }
            LinkEvent::Carrier(up) => {
                self.read_at = None;
                if let Some(index) = self.index(link) {
                    self.rib.carrier(link, index, up);
                }
            }
            LinkEvent::Checked(change) => {
                let up = match change {
                    crate::bfd::Change::Up => Some(true),
                    crate::bfd::Change::Down(why) => why.is_path_failure().then_some(false),
                };
                if let (Some(index), Some(up)) = (self.index(link), up) {
                    self.rib.checked(link, index, up);
                }
            }
        }
        self.reconcile();
    }

    /// The link's task began again: what is carried to it goes on the new channel.
    pub fn carried_to(&mut self, link: &Link, carried: mpsc::UnboundedSender<Carried>) {
        self.carried.insert(link.clone(), carried);
    }

    fn index(&self, link: &Link) -> Option<u32> {
        self.indexes.get(link).copied()
    }

    pub fn request(&mut self, request: Request) -> Option<Pending> {
        let before = self.record.prefixes();
        let kept = self.record.networks.clone();
        match request {
            Request::Know(connected, answer) => {
                let count = connected.len();
                let told: BTreeSet<NetworkId> =
                    connected.iter().map(|one| one.network.clone()).collect();
                self.record
                    .networks
                    .retain(|network, _| told.contains(network));
                for one in connected {
                    self.record.put(one);
                }
                let sent = self.told(&before, kept);
                if sent.is_ok() {
                    self.end_withholding();
                }
                answered(sent, answer, count)
            }
            Request::Connect(connected, answer) => {
                let network = connected.network.clone();
                self.record.put(connected);
                let sent = self.told(&before, kept);
                answered(sent, answer, network)
            }
            Request::Disconnect(network, answer) => {
                if self.record.networks.remove(&network).is_none() {
                    let _ = answer.send(Err(Refused::NotTold(network)));
                    return None;
                }
                let sent = self.told(&before, kept);
                answered(sent, answer, network)
            }
            Request::Hold(network, address, answer) => {
                let Some((_, connected)) = self.record.networks.get_mut(&network) else {
                    let _ = answer.send(Err(Refused::NotTold(network)));
                    return None;
                };
                if !connected.range.contains(&address) {
                    let range = connected.range;
                    let _ = answer.send(Err(Refused::OutsideRange {
                        network,
                        address,
                        range,
                    }));
                    return None;
                }
                connected.nets.insert(address);
                let sent = self.told(&before, kept);
                answered(sent, answer, address)
            }
            Request::Release(network, address, answer) => {
                let Some((_, connected)) = self.record.networks.get_mut(&network) else {
                    let _ = answer.send(Err(Refused::NotTold(network)));
                    return None;
                };
                connected.nets.remove(&address);
                let sent = self.told(&before, kept);
                answered(sent, answer, address)
            }
            Request::Seen(answer) => {
                let _ = answer.send(self.seen());
                None
            }
        }
    }

    #[must_use]
    pub fn seen(&self) -> Seen {
        let links = self
            .links
            .iter()
            .map(|link| LinkState {
                link: link.clone(),
                up: self.up.contains_key(link),
                passed_over: self.rib.passed_over(link),
                held: self.up_since.get(link).map(Instant::elapsed),
            })
            .collect();
        let connected = self
            .record
            .networks
            .values()
            .map(|(_, connected)| {
                let network = Network {
                    vni: connected.vni,
                    import: connected.import.clone(),
                    range: connected.range,
                };
                let learned = self.rib.wanted(&[network]).learned.len();
                let announced = if connected.nets.is_empty() {
                    0
                } else {
                    connected.nets.len() + 1
                };
                (connected.network.clone(), learned, announced)
            })
            .collect();
        Seen { links, connected }
    }
}

#[cfg(test)]
#[path = "speaker_tests.rs"]
mod tests;
