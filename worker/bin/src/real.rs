use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;
use virtax_cluster::proto::{self as cluster, ChainLayer, chain_layer, segment, stored_layer_name};
use virtax_cluster::state::{
    ByHidden, Carried, Images, Makings, Points, PoolSizes, Pools, ReportedUpTo,
    Taken as PointsTaken,
};
use virtax_cluster::{Common, Usage};
use virtax_machine::proto::{self as model, device};

use crate::cluster::Cluster;
use crate::names::*;
use crate::reported::{self, Reporting};
use crate::state::{
    self, AnyLayer, Boot, Change, Disk, Kept, Layer, LayerIs, Machine, MemoryLayer, Most, Net,
    Phase, Placed, Places, Point, Refused, Region, Shape, Source, State, Step, Stretch, Taken,
    Volume,
};

/// How many of this worker's reports may be on their way before the writes of
/// disks that exist already wait for more room: at tonight's peak a worker
/// granted 44 places a second while the cluster agreed reports at about 25 a
/// second, so 500 is some 20 seconds behind. Beyond it, more of a disk's
/// pushes only make the pile longer; what a machine waits on (memory, a
/// point's state, a disk being made) never waits for it.
pub(crate) const PILE: usize = 500;

/// How often a report proposed at once is tried before it is given up.
const NOW_TRIES: u32 = 20;
const AGAIN: Duration = Duration::from_secs(1);
/// How long one control node may take to answer a usage report sent to
/// several: a control node that does not answer at all holds up no other.
const USAGE_PATIENCE: Duration = Duration::from_secs(2);
const BOOT: &str = "boot";

#[derive(Debug, Clone)]
pub struct Fitted {
    pub kernel: PathBuf,
    pub command_line: String,
    pub firmware: Option<PathBuf>,
    pub inside: Option<Inside>,
    pub kek: Option<virtax_cluster::configuration::SecretKey>,
}

struct Stores<'a> {
    kek: Option<&'a virtax_cluster::configuration::SecretKey>,
    stores: &'a virtax_cluster::state::Table<virtax_cluster::state::Stores>,
}

impl Stores<'_> {
    fn sealed(&self, store: &str) -> Option<&cluster::KeptStore> {
        self.stores.get(&store.to_owned())
    }
}

impl crate::inside::Secrets for Stores<'_> {
    fn secret(&self, secret: &model::SecretRef) -> Option<Vec<u8>> {
        let sealed = self.sealed(&secret.store)?.sealed.get(&secret.name)?;
        virtax_cluster::kek::open(self.kek?, sealed).ok()
    }

    fn store(&self, store: &str) -> Vec<(String, Vec<u8>)> {
        let (Some(kek), Some(kept)) = (self.kek, self.sealed(store)) else {
            return Vec::new();
        };
        kept.sealed
            .iter()
            .filter_map(|(name, sealed)| {
                Some((name.clone(), virtax_cluster::kek::open(kek, sealed).ok()?))
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
pub struct Inside {
    pub assets: PathBuf,
    pub library: String,
}

impl Fitted {
    fn boot(&self, kind: i32) -> Boot {
        match (model::Kind::try_from(kind), &self.inside, &self.firmware) {
            (Ok(model::Kind::Efi), _, Some(firmware)) => Boot::Firmware {
                firmware: firmware.clone(),
            },
            (Ok(model::Kind::Oci), Some(inside), _) => Boot::Kernel {
                kernel: self.kernel.clone(),
                command_line: format!(
                    "console=ttyS0 quiet panic=-1 root=/dev/pmem0 rootfstype=erofs rootflags=dax ro init=/init/root -- --library {}",
                    inside.library
                ),
                assets: Some(inside.assets.clone()),
            },
            _ => Boot::Kernel {
                kernel: self.kernel.clone(),
                command_line: self.command_line.clone(),
                assets: None,
            },
        }
    }
}

pub struct Real {
    proof: virtax_cluster::proof::NodeProof,
    node: NodeName,
    /// This program's incarnation, which stamps each of its reports: above
    /// the last the cluster applied for this worker, as its keep had it at
    /// start, whatever the clock says.
    incarnation: u64,
    /// Whether it was said that the cluster has a later incarnation of this
    /// worker than this program's.
    outrun_said: Arc<std::sync::atomic::AtomicBool>,
    cluster: Arc<virtax_cluster::Cluster>,
    stretches: Vec<Stretch>,
    fitted: Fitted,
    changed: watch::Sender<u64>,
    reports: tokio::sync::mpsc::UnboundedSender<Queue>,
    switching: Arc<std::sync::atomic::AtomicBool>,
    /// Whether a batch of this worker's reports is being proposed right now.
    proposing: Arc<std::sync::atomic::AtomicBool>,
    granting: tokio::sync::Mutex<()>,
    /// Held across a loan's grants: one loan at a time.
    lending: tokio::sync::Mutex<()>,
    granted: Mutex<Granted>,
    usage: Mutex<BTreeMap<String, Nodes>>,
    overcommit: std::sync::OnceLock<virtax_cluster::Overcommit>,
    /// What the host's speaker says, and the endpoint as configured, on a
    /// worker whose host has one.
    speaks: std::sync::OnceLock<(
        tokio::sync::watch::Receiver<Option<crate::speaker::Said>>,
        virtax_cluster::configuration::Endpoint,
    )>,
    flag_ignored: std::sync::atomic::AtomicBool,
    triggers: Option<crate::triggers::Triggers>,
    /// The addresses of the nodes whose address is a host name.
    resolved: Arc<crate::resolved::Resolved>,
    sizes: Mutex<BTreeMap<String, u64>>,
    views: Views,
    agreed_views: Views,
    free: Mutex<Option<Arc<Free>>>,
    #[cfg_attr(not(test), allow(dead_code))]
    held_back: Arc<std::sync::atomic::AtomicBool>,
    /// For tests: the next grant's first proposal is made and its answer lost.
    #[cfg(test)]
    unknown_once: std::sync::atomic::AtomicBool,
    /// For tests: grants wait here before they are proposed.
    #[cfg(test)]
    grants_held: Mutex<Option<Arc<tokio::sync::Notify>>>,
    /// For tests: grants the cluster agreed wait here before they are answered.
    #[cfg(test)]
    answers_held: Mutex<Option<Arc<tokio::sync::Notify>>>,
    /// For tests: the next grant the cluster agrees is left unsure, as when
    /// every answer to its proposals was lost.
    #[cfg(test)]
    unsure_once: std::sync::atomic::AtomicBool,
}

/// A grant being made: its place is among [`Granted::making`] until this is
/// dropped, however the grant ends.
struct Making<'a> {
    granted: &'a Mutex<Granted>,
    layer: AnyLayer,
    place: (PoolVolumeName, u64),
}

impl Drop for Making<'_> {
    fn drop(&mut self) {
        let mut granted = self
            .granted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(places) = granted.making.get_mut(&self.layer) {
            places.remove(&self.place);
            if places.is_empty() {
                granted.making.remove(&self.layer);
            }
        }
    }
}

/// The worker's view last made, and the state of the cluster it was made of.
/// The agreed state as the cluster crate holds it, with the pool's places
/// read through its interface.
type Agreed = virtax_cluster::state::State;

/// The agreed state `rest` with these images, disks being made and
/// reported stamps, each in its order.
#[cfg(test)]
pub(crate) fn with_rows(
    rest: cluster::State,
    images: Vec<cluster::ImageLayer>,
    making: Vec<cluster::Making>,
    reported: Vec<cluster::ReportsUpTo>,
) -> Agreed {
    let mut agreed = Agreed::from(rest);
    for making in making {
        let Ok(_) = agreed.put::<Makings>(making);
    }
    for image in images {
        let Ok(_) = agreed.put::<Images>(image);
    }
    for stamp in reported {
        let Ok(_) = agreed.put::<ReportedUpTo>(stamp);
    }
    agreed
}

type Views = Mutex<Option<view::Follower>>;

/// What a grant needs of one agreed state, made once for it and only from
/// it: the worker's view of it, the places the agreed state holds, and those
/// together with every place the view has something in.
struct Free {
    agreed: Arc<Agreed>,
    view: Arc<State>,
    taken: Places,
    free: u64,
}

/// The places this worker granted that the agreed state does not hold yet,
/// and the agreed state they were last checked against.
#[derive(Default)]
struct Granted {
    places: Places,
    /// The places given to the storage server (their grants agreed), by the
    /// layer they were granted to: never a place picked and not agreed yet.
    to: BTreeMap<AnyLayer, Vec<(PoolVolumeName, u64)>>,
    /// The places picked for a layer whose grant the cluster may or may not
    /// have made: kept out of the free places, never given until the agreed
    /// state holds one for its layer, and then given at that layer's next ask.
    unsure: BTreeMap<AnyLayer, Vec<(PoolVolumeName, u64)>>,
    /// The places picked for a layer whose grant is being made now, from the
    /// pick until the grant is answered, refused or left unsure.
    making: BTreeMap<AnyLayer, BTreeSet<(PoolVolumeName, u64)>>,
    checked: Option<Arc<Agreed>>,
    /// Only to be fast: how many of `places` are free in the agreed state
    /// checked against, and the position every place below which is taken
    /// in it or granted. Both are asserted against what they are made from
    /// at every grant in debug builds.
    unagreed: u64,
    from: usize,
}

/// What became of a grant proposed to the cluster.
enum Fate {
    Agreed,
    Refused(String),
    /// An answer was lost on some try: the cluster may or may not have made it.
    Unsure(String),
}

/// The places `agreed`, with this worker's own reports on their way (`own`)
/// on top, holds by `node` for `layer` that are neither `named` nor in
/// `making`: a place whose give-back is on its way is not among them, so it
/// is never given back twice, and a place whose grant is on its way is.
/// Nothing is merged or copied: one walk of the agreed places.
fn held_unnamed(
    agreed: &Agreed,
    own: &[cluster::Change],
    node: &NodeName,
    layer: &cluster::StoredLayerName,
    named: &[(PoolVolumeName, u64)],
    making: &BTreeSet<(PoolVolumeName, u64)>,
) -> Vec<(PoolVolumeName, u64)> {
    use cluster::reported::Reported as R;
    let mut held: BTreeSet<(PoolVolumeName, u64)> = agreed
        .segments()
        .held_by(&node.0, layer)
        .map(|segment| (PoolVolumeName::from(segment.on.as_str()), segment.at))
        .collect();
    for change in own {
        let Some(cluster::change::Change::Reported(reported)) = &change.change else {
            continue;
        };
        match &reported.reported {
            Some(R::GivenBack(given))
                if given.node == node.0 && given.layer.as_ref() == Some(layer) =>
            {
                for segment in &given.segments {
                    held.remove(&(PoolVolumeName::from(segment.on.as_str()), segment.at));
                }
                for (on, at) in virtax_cluster::state::runs::places_of(&given.runs) {
                    held.remove(&(PoolVolumeName::from(on), at));
                }
            }
            Some(R::Granted(granted))
                if granted.by == node.0 && granted.to.as_ref() == Some(layer) =>
            {
                for segment in granted.granted.iter().chain(&granted.also) {
                    held.insert((PoolVolumeName::from(segment.on.as_str()), segment.at));
                }
                for (on, at) in virtax_cluster::state::runs::places_of(&granted.runs) {
                    held.insert((PoolVolumeName::from(on), at));
                }
            }
            _ => {}
        }
    }
    for place in named {
        held.remove(place);
    }
    held.into_iter()
        .filter(|place| !making.contains(place))
        .collect()
}

/// The places of `pieces` that some listing of `agreed` holds or seals: the
/// places listed in them read, no other of the pool.
/// How long answering a storage server's ask for room may take before it is
/// said: the free places counted again from the agreed state, or not.
const ROOM_COUNTED_SAID: std::time::Duration = std::time::Duration::from_millis(1);

fn say_room_counted(took: std::time::Duration, counted: bool) {
    if took > ROOM_COUNTED_SAID {
        tracing::info!(
            took_us = took.as_micros(),
            counted,
            "the pool's room for a storage server took long to answer"
        );
    }
}

fn held_places(agreed: &Agreed, pieces: &[Stretch]) -> Places {
    let mut held = Places::default();
    for piece in pieces {
        for at in agreed
            .segments()
            .taken_in(&piece.on.0, piece.from, piece.to)
        {
            held.insert(piece.on.clone(), at);
        }
    }
    held
}

/// What a worker tells the control nodes of itself: its usage, its size, how
/// far its memory may be promised, and its build.
fn usage_request(
    node: &NodeName,
    usage: &Usage,
    overcommit: virtax_cluster::Overcommit,
    stretches: &[Stretch],
    sizes: &BTreeMap<String, u64>,
) -> cluster::UsageRequest {
    cluster::UsageRequest {
        from: node.0.clone(),
        usage: Some(cluster::Usage {
            endpoint: None,
            networks: Vec::new(),
            load: usage.load,
            cpu: usage.cpu,
            memory: usage.memory,
            cpus: usage.cpus,
            memory_total: usage.memory_total,
            memory_in_use: usage.memory_in_use,
            memory_reclaimable: usage.memory_reclaimable,
            overcommit: Some(overcommit.proto()),
            memory_put_away: usage.memory_put_away,
            put_away_room: usage.put_away_room,
            pool: stretches
                .iter()
                .map(|stretch| cluster::PoolStretch {
                    pool: stretch.on.0.clone(),
                    from: stretch.from,
                    to: stretch.to,
                })
                .collect(),
            segment: virtax_storage::engine::SEGMENT,
            volumes: sizes
                .iter()
                .map(|(pool, size)| (pool.clone(), *size))
                .map(|(pool, size)| cluster::PoolSeen { pool, size })
                .collect(),
            disk: usage.disk,
            disk_used: usage.disk_used,
            disk_unpushed: usage.disk_unpushed,
            disk_cached: usage.disk_cached,
        }),
        build: virtax_cluster::BUILD.to_owned(),
        held: None,
        applies: Some(virtax_cluster::APPLIES),
    }
}

type Nodes = virtax_cluster::proto::nodes_client::NodesClient<
    tonic::service::interceptor::InterceptedService<
        tonic::transport::Channel,
        virtax_cluster::proof::Carry,
    >,
>;

impl Real {
    /// `reported` as the agreed rules have it said, from the agreed state.
    fn said(&self, reported: cluster::Reported) -> cluster::Reported {
        let (_, agreed) = self.cluster.repository().agreed();
        reported::said_as_changed(&agreed, &self.node.0, reported)
    }

    /// How far this worker lets placement promise its memory, which it says
    /// with every usage report; set once, from its own configuration.
    pub fn overcommits(&self, overcommit: virtax_cluster::Overcommit) {
        let _ = self.overcommit.set(overcommit);
    }

    /// Has every usage report carry what the host's speaker says of its
    /// endpoint; set once, on a worker whose host has one.
    pub fn speaks(
        &self,
        said: tokio::sync::watch::Receiver<Option<crate::speaker::Said>>,
        configured: virtax_cluster::configuration::Endpoint,
    ) {
        let _ = self.speaks.set((said, configured));
    }

    /// The client this worker sends its usage to `control` with: made once
    /// per control node and kept.
    fn usage_client(&self, control: &virtax_cluster::Control) -> Option<Nodes> {
        let mut clients = self
            .usage
            .lock()
            .expect("the usage clients are not poisoned");
        if let Some(client) = clients.get(control.name.as_str()) {
            return Some(client.clone());
        }
        let Ok(channel) =
            virtax_program::tcp_channel(control.at.as_str(), virtax_cluster::ports::NODES)
        else {
            tracing::warn!(control = %control.name.as_str(), "the control node's address is unusable");
            return None;
        };
        let client = virtax_cluster::proto::nodes_client::NodesClient::with_interceptor(
            channel,
            self.proof.carry(),
        );
        clients.insert(control.name.as_str().to_owned(), client.clone());
        Some(client)
    }

    fn overcommit(&self) -> virtax_cluster::Overcommit {
        self.overcommit.get().copied().unwrap_or_default()
    }

    pub async fn start(
        node: virtax_cluster::Node,
        common: Common,
        keep: &Path,
        stretches: Vec<Stretch>,
        fitted: Fitted,
    ) -> anyhow::Result<Arc<Self>> {
        let name = NodeName::from(node.name().as_str());
        let proof = virtax_cluster::proof::NodeProof::new(common.node_key.as_ref());
        if common.controls.is_empty() {
            anyhow::bail!("the configuration names no control node");
        }
        let cluster = Arc::new(virtax_cluster::Cluster::start(node, common, keep).await?);
        let triggers = cluster
            .repository()
            .subscribe()
            .map(crate::triggers::Triggers::new);
        let changed = watch::Sender::new(0);
        let (reports, queued) = tokio::sync::mpsc::unbounded_channel();
        let held_back = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let switching = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let proposing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let clock = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| {
                u64::try_from(since.as_nanos()).unwrap_or(u64::MAX)
            });
        let last = last_incarnation(&cluster.repository().agreed().1, &name);
        let incarnation = incarnation_after(clock, last);
        if incarnation != clock {
            tracing::warn!(
                clock,
                last = ?last,
                incarnation,
                "this worker's clock stands behind the last start of it the cluster applied: its incarnation follows that one instead, so that its reports are not taken for older ones"
            );
        }
        let outrun_said = Arc::new(std::sync::atomic::AtomicBool::new(false));
        tokio::spawn(report_in_order(
            Arc::clone(&cluster),
            name.clone(),
            incarnation,
            Arc::clone(&outrun_said),
            changed.clone(),
            queued,
            Arc::clone(&held_back),
            Arc::clone(&switching),
            Arc::clone(&proposing),
        ));
        let real = Arc::new(Self {
            node: name,
            incarnation,
            outrun_said,
            cluster,
            stretches,
            fitted,
            changed,
            reports,
            switching,
            proposing,
            granting: tokio::sync::Mutex::new(()),
            lending: tokio::sync::Mutex::new(()),
            granted: Mutex::new(Granted::default()),
            usage: Mutex::new(BTreeMap::new()),
            overcommit: std::sync::OnceLock::new(),
            speaks: std::sync::OnceLock::new(),
            flag_ignored: std::sync::atomic::AtomicBool::new(false),
            sizes: Mutex::new(BTreeMap::new()),
            views: Mutex::new(None),
            agreed_views: Mutex::new(None),
            free: Mutex::new(None),
            held_back,
            #[cfg(test)]
            unknown_once: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            grants_held: Mutex::new(None),
            #[cfg(test)]
            answers_held: Mutex::new(None),
            #[cfg(test)]
            unsure_once: std::sync::atomic::AtomicBool::new(false),
            proof: proof.clone(),
            triggers,
            resolved: Arc::default(),
        });
        {
            let changed = real.changed.clone();
            tokio::spawn(Arc::clone(&real.resolved).keep(
                crate::resolved::resolve,
                crate::resolved::EVERY,
                crate::resolved::AT_MOST,
                move || changed.send_modify(|generation| *generation += 1),
            ));
        }
        if let Some(mut moves) = real.cluster.repository().moves() {
            let changed = real.changed.clone();
            tokio::spawn(async move {
                while moves.moved().await.is_some() {
                    changed.send_modify(|generation| *generation += 1);
                }
            });
        }
        Ok(real)
    }

    pub fn cluster(&self) -> &virtax_cluster::Cluster {
        &self.cluster
    }

    /// The worker's view of `of`, made once for each state of the cluster and
    /// shared by every caller until the state moves on: followed from the
    /// view made before by what the changes since touched, when `lineage`
    /// leads from it, and made whole otherwise.
    fn view_of(
        &self,
        made: &Views,
        of: Arc<Agreed>,
        lineage: &virtax_cluster::lineage::Lineage,
    ) -> Arc<State> {
        let mut made = made
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let finish =
            |agreed: &Agreed, state: &mut State, making: &BTreeMap<VolumeName, state::Making>| {
                self.finish(agreed, state, making);
            };
        if let Some(follower) = made.as_mut() {
            if Arc::ptr_eq(follower.of(), &of) {
                return follower.view();
            }
            if let Some(since) = lineage.since(follower.version())
                && follower.follow(
                    Arc::clone(&of),
                    lineage.version,
                    &since,
                    &self.fitted,
                    &finish,
                )
            {
                return follower.view();
            }
        }
        let follower = view::Follower::whole(of, lineage.version, &self.fitted, &finish);
        let view = follower.view();
        *made = Some(follower);
        view
    }

    /// For tests: the next grant's first proposal is made and its answer lost.
    #[cfg(test)]
    pub fn lose_the_next_grant_s_answer(&self) {
        self.unknown_once
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// For tests: grants wait before they are proposed until `held` is
    /// notified, or go on at once with none.
    #[cfg(test)]
    pub fn hold_grants(&self, held: Option<Arc<tokio::sync::Notify>>) {
        *self.grants_held.lock().expect("a test's hold") = held;
    }

    /// For tests: grants the cluster agreed wait before they are answered
    /// until `held` is notified, or go on at once with none.
    #[cfg(test)]
    pub fn hold_answers(&self, held: Option<Arc<tokio::sync::Notify>>) {
        *self.answers_held.lock().expect("a test's hold") = held;
    }

    /// For tests: the next grant the cluster agrees is left unsure and not
    /// given, as when every answer to its proposals was lost.
    #[cfg(test)]
    pub fn leave_the_next_grant_unsure(&self) {
        self.unsure_once
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Holds this worker's reports back from the cluster, as when agreement
    /// lags: they stay registered and wait, in order, until let go.
    #[cfg(test)]
    pub fn hold_reports_back(&self, held: bool) {
        self.held_back
            .store(held, std::sync::atomic::Ordering::Relaxed);
    }

    /// Waits while more than [`PILE`] of this worker's reports are on their
    /// way, before a disk that exists already is granted one more place.
    async fn while_reports_pile_up(&self, layer: &AnyLayer) {
        let repository = self.cluster.repository();
        if repository.pending() <= PILE {
            return;
        }
        let started = std::time::Instant::now();
        let pending = repository.pending();
        tracing::info!(%layer, pending, "a disk's writes wait while this worker's reports pile up");
        let mut changes = self.changed.subscribe();
        while repository.pending() > PILE {
            let _ = tokio::time::timeout(Duration::from_millis(100), changes.changed()).await;
        }
        tracing::info!(%layer, waited_ms = started.elapsed().as_millis(), "a disk's writes go on");
    }

    /// What a grant needs of the agreed state as it is now, made once for
    /// each agreed state however many grants read it.
    fn free(&self) -> Arc<Free> {
        self.free_counted().0
    }

    /// The free places as [`Self::free`] has them, and whether they were
    /// counted again from the agreed state for this call.
    fn free_counted(&self) -> (Arc<Free>, bool) {
        let (_, agreed, lineage) = self.cluster.repository().agreed_followed();
        let mut free = self
            .free
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(made) = free.as_ref()
            && Arc::ptr_eq(&made.agreed, &agreed)
        {
            return (Arc::clone(made), false);
        }
        let view = self.view_of(&self.agreed_views, Arc::clone(&agreed), &lineage);
        let held = held_places(&agreed, view.pieces_of(&self.node));
        let mut taken = view.places_used();
        for (on, ats) in &held.0 {
            for at in ats {
                taken.insert(on.clone(), *at);
            }
        }
        let free_count = view.free_places(&self.node, &|on, at| taken.holds(on, at));
        let made = Arc::new(Free {
            agreed,
            view,
            taken,
            free: free_count,
        });
        *free = Some(Arc::clone(&made));
        (made, true)
    }

    /// What the worker's view takes from this worker beside `agreed`: the
    /// stretches it was started with, and the disks being made, `making`,
    /// when it is the one that makes them.
    fn finish(
        &self,
        agreed: &Agreed,
        state: &mut State,
        making: &BTreeMap<VolumeName, state::Making>,
    ) {
        state.pools = started_with(&self.stretches, state, &self.node);
        if state.handed.contains_key(&self.node)
            && !self.stretches.is_empty()
            && !self
                .flag_ignored
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            tracing::info!(
                "the cluster records this worker's pieces of the pool; the stretches it was started with are not used"
            );
        }
        let first_worker = agreed
            .table::<virtax_cluster::state::Members>()
            .scan(..)
            .filter(|member| virtax_cluster::state::is_worker(member))
            .take(1);
        state.making = match maker(first_worker) == Some(self.node.0.as_str()) {
            true => making
                .iter()
                .map(|(volume, making)| {
                    (
                        volume.clone(),
                        state::Making {
                            on: self.node.clone(),
                            step: making.step.clone(),
                        },
                    )
                })
                .collect(),
            false => BTreeMap::new(),
        };
    }

    fn propose(&self, reported: cluster::Reported) {
        let change = cluster::Change {
            change: Some(cluster::change::Change::Reported(reported.clone())),
        };
        self.cluster.repository().register(change.clone());
        self.changed.send_modify(|generation| *generation += 1);
        let queued = Queued {
            reported,
            registered: vec![change],
            done: None,
            trace: virtax_program::telemetry::propagate::current_trace_context(),
        };
        if self.reports.send(Queue::Report(Box::new(queued))).is_err() {
            tracing::error!("the worker's reports are no longer proposed");
        }
    }
}

/// The switch as the cluster takes it: after the report of this worker
/// stamped `incarnation` and `sequence`, which it expects applied.
fn switch_wire(switch: &crate::state::Switch, incarnation: u64, sequence: u64) -> cluster::Switch {
    cluster::Switch {
        machine: switch.machine.0.clone(),
        from: switch.from.0.clone(),
        to: switch.to.0.clone(),
        volumes: switch
            .volumes
            .iter()
            .map(|released| cluster::switch::Volume {
                volume: released.volume.0.clone(),
                live: released.live.0.clone(),
                end: released.end,
                sequence: released.sequence,
                held: released
                    .held
                    .iter()
                    .map(|(on, at)| cluster::Segment {
                        on: on.0.clone(),
                        at: *at,
                        ..Default::default()
                    })
                    .collect(),
            })
            .collect(),
        incarnation,
        sequence,
    }
}

/// What the worker's reports in order are handed: a report, or a barrier
/// that is answered once every report handed before it is decided, with the
/// incarnation and sequence of the last one, and from then on holds every
/// later report back until the switch it was asked for is decided.
enum Queue {
    Report(Box<Queued>),
    Barrier(tokio::sync::oneshot::Sender<(u64, u64)>),
}

struct Queued {
    reported: cluster::Reported,
    registered: Vec<cluster::Change>,
    done: Option<tokio::sync::oneshot::Sender<Decided>>,
    trace: Option<virtax_program::TraceContext>,
}

/// How a report someone waits for was decided, and the cluster's own answer
/// to it when it gave one.
type Decided = (Result<(), String>, Option<virtax_cluster::apply::Outcome>);

fn stamped(
    reported: &cluster::Reported,
    by: &NodeName,
    incarnation: u64,
    sequence: u64,
) -> cluster::Change {
    cluster::Change {
        change: Some(cluster::change::Change::Reported(cluster::Reported {
            by: by.0.clone(),
            incarnation,
            sequence,
            ..reported.clone()
        })),
    }
}

/// How many queued reports go to the cluster in one proposal.
const BATCH: usize = 64;
/// The most bytes of reports one cluster change carries: well under what a
/// node takes in one message (4 MiB), so that every learner can be sent it.
const BATCH_BYTES: usize = 1 << 20;
const _: () = assert!(BATCH_BYTES < virtax_cluster::LARGEST_CHANGE);
/// The most segments one report of segments given back names: a give-back
/// of more goes as several reports.
const GIVEN_BACK_PIECE: usize = 4096;

#[cfg(test)]
#[path = "real_batch_tests.rs"]
mod report_batch_tests;

/// The next reports to send as one change, in their order: at most [`BATCH`]
/// of them and [`BATCH_BYTES`] together, and always the first however large.
fn batch_of(pending: &mut std::collections::VecDeque<Queued>) -> Vec<Queued> {
    let mut bytes = 0;
    let mut taken = 0;
    for report in pending.iter().take(BATCH) {
        let size = prost::Message::encoded_len(&report.reported);
        if taken > 0 && bytes + size > BATCH_BYTES {
            break;
        }
        bytes += size;
        taken += 1;
    }
    pending.drain(..taken).collect()
}

/// How many places one set of grants carries at most.
const SET: usize = 64;

/// The grant `queued` reports, when nothing waits for its answer.
fn grant(queued: &Queued) -> Option<&cluster::reported::Granted> {
    match &queued.reported.reported {
        Some(cluster::reported::Reported::Granted(granted)) if queued.done.is_none() => {
            Some(granted)
        }
        _ => None,
    }
}

/// Where in `pending` a single grant joins a set: a waiting grant to the
/// same layer by the same worker, with nothing but grants after it, and room
/// left in it.
fn set_for(
    pending: &std::collections::VecDeque<Queued>,
    granted: &cluster::reported::Granted,
) -> Option<usize> {
    for (at, waiting) in pending.iter().enumerate().rev() {
        let set = grant(waiting)?;
        if set.to == granted.to
            && set.by == granted.by
            && set.also.len() + 1 < SET
            && waiting.registered.len() == set.also.len() + 1
        {
            return Some(at);
        }
    }
    None
}

/// Puts `next` last in `pending`, or, when it is a single grant, into the set
/// of grants to the same layer that waits for it there: the cluster agrees
/// the set as it would agree its grants one by one.
fn enqueue(pending: &mut std::collections::VecDeque<Queued>, next: Queued) {
    let joins = grant(&next)
        .filter(|granted| granted.also.is_empty() && next.registered.len() == 1)
        .and_then(|granted| Some((set_for(pending, granted)?, granted.granted.clone()?)));
    let Some((at, place)) = joins else {
        pending.push_back(next);
        return;
    };
    let waiting = &mut pending[at];
    if let Some(cluster::reported::Reported::Granted(set)) = &mut waiting.reported.reported {
        set.also.push(place);
        waiting.registered.extend(next.registered);
    }
}

/// A set of grants the cluster refused, as the grants it was made of, so
/// that every free place is still agreed and only a taken one is refused.
fn split(set: Queued) -> Vec<Queued> {
    set.registered
        .into_iter()
        .filter_map(|change| match &change.change {
            Some(cluster::change::Change::Reported(reported)) => Some(Queued {
                reported: reported.clone(),
                registered: vec![change],
                done: None,
                trace: set.trace.clone(),
            }),
            _ => None,
        })
        .collect()
}

/// Proposes `reports`, stamped in order: one alone as it is, several as one
/// change the cluster applies one after another. Answers what each came to,
/// in the same order.
/// The cluster refused a change for its size, or for a key too long that a
/// row it makes would have: it is never proposed again as it is.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TooLarge(virtax_cluster::NotProposed);

/// How a report this worker waits for is answered when the cluster agreed it
/// but this worker is held up, so that its own view will never show it: the
/// change happened, and nothing may be decided from the view.
pub const AGREED_WHILE_HELD: &str =
    "the cluster agreed it, and this worker's view will not show it";

async fn propose_in_order(
    proposer: &virtax_cluster::proposer::Proposer,
    repository: &virtax_cluster::repository::Repository,
    stamped: Vec<cluster::Reported>,
    trace: Option<virtax_program::TraceContext>,
) -> Result<
    (
        Vec<Option<virtax_cluster::apply::Outcome>>,
        Option<virtax_cluster::Held>,
    ),
    TooLarge,
> {
    let count = stamped.len();
    let mut stamped = stamped;
    stamped
        .iter_mut()
        .for_each(virtax_cluster::state::runs::by_runs);
    let change = match <[cluster::Reported; 1]>::try_from(stamped) {
        Ok([one]) => cluster::change::Change::Reported(one),
        Err(many) => cluster::change::Change::ReportedMany(cluster::ReportedMany { reports: many }),
    };
    let change = cluster::Change {
        change: Some(change),
    };
    let mut held = None;
    let (at, outcome) = loop {
        match proposer.propose_traced(change.clone(), trace.clone()).await {
            Ok((at, outcome)) => {
                if let Err(error) = repository.reached(at).await {
                    tracing::warn!(
                        at = at.0,
                        count,
                        "the cluster answered these reports, and this worker's view will not show them: {error}"
                    );
                    held = Some(error);
                }
                break (at, outcome);
            }
            Err(
                refused @ (virtax_cluster::NotProposed::TooLarge { .. }
                | virtax_cluster::NotProposed::KeyTooLong { .. }),
            ) => {
                return Err(TooLarge(refused));
            }
            Err(error) => {
                tracing::debug!(%error, count, "proposing again");
                tokio::time::sleep(AGAIN).await;
            }
        }
    };
    let outcomes = match count {
        1 => vec![outcome],
        _ => each_outcome(outcome.as_ref(), count),
    };
    if held.is_some()
        && outcomes
            .iter()
            .flatten()
            .any(virtax_cluster::told::is_repeated)
    {
        tracing::error!(
            at = at.0,
            count,
            "the cluster took these reports before and does not know what they came to, and this worker's view is held up: they wait, and nothing after them is sent, until the view shows them"
        );
        held = held_until_reached(repository, at).await;
    }
    Ok((outcomes, held))
}

/// Waits until this worker's view shows `at`, however long its view is held
/// up: what is decided from it after is decided from a view that has the
/// change. Answers how the view is held up when it can never get there.
async fn held_until_reached(
    repository: &virtax_cluster::repository::Repository,
    at: virtax_cluster::Position,
) -> Option<virtax_cluster::Held> {
    loop {
        let error = repository.reached(at).await.err()?;
        let Some(mut held) = repository.watch_held() else {
            return Some(error);
        };
        if held.wait_for(Option::is_none).await.is_err() {
            return Some(error);
        }
    }
}

/// What a report this worker, `me`, made and the cluster answered as taken
/// before, `outcome`, came to, judged from `agreed`, which shows it:
/// - a set of grants was refused when this worker does not hold all its
///   places for its layer;
/// - a move was refused only when the machine is still here and still on its
///   way to the worker it moved to, as no applied move ever leaves it: the
///   machine is resumed here only when the agreed state has it here for this
///   very move, and anywhere else this worker lets its copy go;
/// - an image's digest was refused when the disk is still being made and has
///   no digest, or another one.
///
/// Any other outcome is as the cluster answered.
fn judged(
    agreed: &Agreed,
    me: &str,
    reported: &cluster::Reported,
    outcome: virtax_cluster::apply::Outcome,
) -> virtax_cluster::apply::Outcome {
    use virtax_cluster::apply::{Answer, Outcome, Refusal};
    if !virtax_cluster::told::is_repeated(&outcome) {
        return outcome;
    }
    let came = match &reported.reported {
        Some(cluster::reported::Reported::Granted(granted)) => {
            let held = |place: &cluster::Segment| {
                agreed
                    .segments()
                    .holds(&place.on, place.at, &granted.by, granted.to.as_ref())
            };
            granted.granted.iter().chain(&granted.also).all(held)
                && virtax_cluster::state::runs::places_of(&granted.runs).all(|(on, at)| {
                    agreed
                        .segments()
                        .holds(on, at, &granted.by, granted.to.as_ref())
                })
        }
        Some(cluster::reported::Reported::Moved(moved)) => !agreed
            .table::<virtax_cluster::state::Machines>()
            .get(&moved.machine)
            .is_some_and(|machine| {
                machine.on.as_deref() == Some(me)
                    && machine.moving.as_deref() == Some(moved.to.as_str())
            }),
        Some(cluster::reported::Reported::Resolved(resolved)) => agreed
            .table::<Makings>()
            .get(&resolved.disk)
            .is_none_or(|making| making.digest == resolved.digest),
        _ => {
            tracing::warn!(
                ?reported,
                "the cluster took this report before and no longer knows what it came to: it is taken as done"
            );
            return outcome;
        }
    };
    match came {
        true => Outcome::Done(Answer {
            type_name: String::from("virtax.cluster.Noted"),
            bytes: Vec::new(),
        }),
        false => Outcome::Refused(Refusal {
            code: tonic::Code::FailedPrecondition as i32,
            reason: String::from(
                "the cluster took this report before, and its state shows it was refused",
            ),
            detail_type: String::new(),
            detail: Vec::new(),
        }),
    }
}

/// What goes again of a change the cluster refused for its size: a batch as
/// its two halves, one report of segments given back as its two halves; any
/// other single report is said and dropped, since it can never be sent.
fn smaller(mut batch: Vec<Queued>, refused: TooLarge) -> Vec<Queued> {
    if batch.len() > 1 {
        let rest = batch.split_off(batch.len() / 2);
        tracing::warn!(
            reports = batch.len() + rest.len(),
            refused = %refused.0,
            "the cluster refused a change of reports: it goes again as two"
        );
        batch.extend(rest);
        return batch;
    }
    let Some(report) = batch.pop() else {
        return Vec::new();
    };
    match &report.reported.reported {
        Some(cluster::reported::Reported::GivenBack(given)) if given.segments.len() > 1 => {
            tracing::warn!(
                segments = given.segments.len(),
                refused = %refused.0,
                "the cluster refused a report of segments given back: it goes again in two parts"
            );
            let half = given.segments.len() / 2;
            [
                given.segments[..half].to_vec(),
                given.segments[half..].to_vec(),
            ]
            .into_iter()
            .map(|segments| {
                let mut part = given.clone();
                part.segments = segments;
                let reported = cluster::Reported {
                    reported: Some(cluster::reported::Reported::GivenBack(part)),
                    ..report.reported.clone()
                };
                Queued {
                    registered: vec![cluster::Change {
                        change: Some(cluster::change::Change::Reported(reported.clone())),
                    }],
                    reported,
                    done: None,
                    trace: report.trace.clone(),
                }
            })
            .collect()
        }
        _ => {
            tracing::error!(report = ?report.reported, refused = %refused.0, "the cluster refused a report, and it cannot be said in parts: it is dropped");
            if let Some(done) = report.done {
                let _ = done.send((Err(refused.0.to_string()), None));
            }
            Vec::new()
        }
    }
}

/// What each report of a batch came to, from the batch's own answer.
fn each_outcome(
    outcome: Option<&virtax_cluster::apply::Outcome>,
    count: usize,
) -> Vec<Option<virtax_cluster::apply::Outcome>> {
    use cluster::report_outcomes::outcome::Outcome as One;
    use prost::Message as _;
    use virtax_cluster::apply::{Answer, Outcome, Refusal};
    let told = match outcome {
        Some(Outcome::Done(answer)) => {
            cluster::ReportOutcomes::decode(answer.bytes.as_slice()).ok()
        }
        _ => None,
    };
    let Some(told) = told.filter(|told| told.outcomes.len() == count) else {
        return vec![outcome.cloned(); count];
    };
    told.outcomes
        .into_iter()
        .map(|each| match each.outcome {
            Some(One::Answered(answered)) => Some(Outcome::Done(Answer {
                type_name: answered.type_name,
                bytes: answered.bytes,
            })),
            Some(One::Refused(refused)) => Some(Outcome::Refused(Refusal {
                code: refused.code,
                reason: refused.reason,
                detail_type: refused.detail_type,
                detail: refused.detail,
            })),
            None => None,
        })
        .collect()
}

/// The last incarnation of `node` the cluster has applied a report of, as
/// `state` has it.
fn last_incarnation(state: &Agreed, node: &NodeName) -> Option<u64> {
    state
        .table::<ReportedUpTo>()
        .told(&node.0)
        .map(|(incarnation, _)| incarnation)
}

/// A program's incarnation: its clock, or past the `last` the cluster
/// applied for its worker when the clock stands behind it (stepped back
/// across a restart), so that the leader never takes its reports for an
/// earlier program's and drops them.
pub(crate) fn incarnation_after(clock: u64, last: Option<u64>) -> u64 {
    last.map_or(clock, |last| clock.max(last.saturating_add(1)))
}

/// Why this program reports nothing more, when the cluster has applied a
/// report of a later incarnation of its worker than its own: its keep did
/// not know that one at start (a keep made anew, its clock behind), or
/// another program of this worker runs. Its reports would be taken for
/// older ones and dropped for ever, so it sends none, says so loudly once,
/// and is held up until it is started again.
fn outrun(
    state: &Agreed,
    node: &NodeName,
    incarnation: u64,
    said: &std::sync::atomic::AtomicBool,
) -> Option<String> {
    let last = last_incarnation(state, node).filter(|last| *last > incarnation)?;
    let why = format!(
        "the cluster has a later start of this worker (incarnation {last}) than this program's ({incarnation}): its reports would be taken for older ones and dropped, so it reports nothing until it is started again"
    );
    if !said.swap(true, std::sync::atomic::Ordering::SeqCst) {
        tracing::error!(last, incarnation, "{why}");
    }
    Some(why)
}

#[expect(
    clippy::too_many_arguments,
    reason = "the parts one queue of reports is proposed with"
)]
async fn report_in_order(
    cluster: Arc<virtax_cluster::Cluster>,
    by: NodeName,
    incarnation: u64,
    outrun_said: Arc<std::sync::atomic::AtomicBool>,
    changed: watch::Sender<u64>,
    mut queued: tokio::sync::mpsc::UnboundedReceiver<Queue>,
    held_back: Arc<std::sync::atomic::AtomicBool>,
    switching: Arc<std::sync::atomic::AtomicBool>,
    proposing: Arc<std::sync::atomic::AtomicBool>,
) {
    let mut sequence: u64 = 0;
    let repository = Arc::clone(cluster.repository());
    let proposer = Arc::clone(cluster.proposer());
    let mut pending: std::collections::VecDeque<Queued> = std::collections::VecDeque::new();
    let mut barrier: Option<tokio::sync::oneshot::Sender<(u64, u64)>> = None;
    loop {
        if pending.is_empty() {
            if let Some(answer) = barrier.take() {
                switching.store(true, std::sync::atomic::Ordering::SeqCst);
                if answer.send((incarnation, sequence)).is_err() {
                    switching.store(false, std::sync::atomic::Ordering::SeqCst);
                }
            }
            match queued.recv().await {
                Some(Queue::Report(first)) => {
                    coalesce(&mut pending, *first, &|change| repository.forget(change));
                }
                Some(Queue::Barrier(answer)) => {
                    barrier = Some(answer);
                    continue;
                }
                None => return,
            }
        }
        while pending.len() < BATCH && barrier.is_none() {
            match queued.try_recv() {
                Ok(Queue::Report(next)) => {
                    coalesce(&mut pending, *next, &|change| repository.forget(change));
                }
                Ok(Queue::Barrier(answer)) => barrier = Some(answer),
                Err(_) => break,
            }
        }
        while held_back.load(std::sync::atomic::Ordering::Relaxed)
            || switching.load(std::sync::atomic::Ordering::SeqCst)
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        while outrun(&repository.agreed().1, &by, incarnation, &outrun_said).is_some() {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let batch = batch_of(&mut pending);
        let stamped: Vec<cluster::Reported> = batch
            .iter()
            .map(|report| {
                sequence += 1;
                match stamped(&report.reported, &by, incarnation, sequence).change {
                    Some(cluster::change::Change::Reported(reported)) => reported,
                    _ => unreachable!("a stamped report is a report"),
                }
            })
            .collect();
        let trace = batch.first().and_then(|report| report.trace.clone());
        proposing.store(true, std::sync::atomic::Ordering::SeqCst);
        let proposed = propose_in_order(&proposer, &repository, stamped, trace).await;
        proposing.store(false, std::sync::atomic::Ordering::SeqCst);
        let (outcomes, held) = match proposed {
            Ok(proposed) => proposed,
            Err(refused) => {
                for again in smaller(batch, refused).into_iter().rev() {
                    pending.push_front(again);
                }
                continue;
            }
        };
        let mut follows = Vec::new();
        let agreed = repository.agreed().1;
        for (report, outcome) in batch.into_iter().zip(outcomes) {
            let outcome = outcome.map(|outcome| judged(&agreed, &by.0, &report.reported, outcome));
            if matches!(outcome, Some(virtax_cluster::apply::Outcome::Refused(_)))
                && report.registered.len() > 1
                && grant(&report).is_some()
            {
                tracing::info!(
                    places = report.registered.len(),
                    "a set of grants was refused: its grants go again one by one"
                );
                follows.extend(split(report));
                continue;
            }
            if let Some(virtax_cluster::apply::Outcome::Refused(refusal)) = outcome.as_ref()
                && let Some(cluster::reported::Reported::Granted(granted)) =
                    &report.reported.reported
            {
                refused_grant(&repository.agreed().1, granted, &refusal.reason);
            }
            tracing::debug!(?outcome, "the cluster took a report");
            for registered in &report.registered {
                repository.forget(registered);
            }
            changed.send_modify(|generation| *generation += 1);
            let unordered = cluster::Change {
                change: Some(cluster::change::Change::Reported(report.reported.clone())),
            };
            if let Some(follow) = after_refusal(&unordered, outcome.as_ref()) {
                tracing::warn!(refused = ?unordered, then = ?follow, "the cluster refused a report");
                repository.register(follow.clone());
                changed.send_modify(|generation| *generation += 1);
                if let Some(cluster::change::Change::Reported(reported)) = follow.change.clone() {
                    follows.push(Queued {
                        reported,
                        registered: vec![follow],
                        done: None,
                        trace: report.trace.clone(),
                    });
                }
            }
            if let Some(done) = report.done {
                let decided = match (&outcome, &held) {
                    (Some(virtax_cluster::apply::Outcome::Refused(refusal)), _) => {
                        Err(refusal.reason.clone())
                    }
                    (Some(virtax_cluster::apply::Outcome::Done(_)) | None, None) => Ok(()),
                    (Some(virtax_cluster::apply::Outcome::Done(_)) | None, Some(held)) => {
                        Err(format!("{AGREED_WHILE_HELD}: {held}"))
                    }
                };
                let _ = done.send((decided, outcome));
            }
        }
        for follow in follows.into_iter().rev() {
            pending.push_front(follow);
        }
    }
}

/// What a report waiting to be sent says it is the latest of: a machine's
/// words on why it waits, or a disk's. A newer one of these says all the
/// cluster keeps of it, so it takes the place of an older one still waiting.
#[derive(PartialEq, Eq)]
enum Latest<'a> {
    Waiting(&'a str),
    DiskWaiting(&'a str),
}

fn latest(reported: &cluster::Reported) -> Option<Latest<'_>> {
    match reported.reported.as_ref()? {
        cluster::reported::Reported::Waiting(waiting) => Some(Latest::Waiting(&waiting.machine)),
        cluster::reported::Reported::DiskWaiting(waiting) => {
            Some(Latest::DiskWaiting(&waiting.disk))
        }
        _ => None,
    }
}

/// Adds `report` to the reports waiting to be sent, `waiting`, in their
/// order, except where it can only change what an older one still waiting
/// would have said:
/// - a machine's or a disk's newer words on why it waits take the place of
///   its older ones, where those were;
/// - that a layer is gone from this worker cancels, with it, that it was here,
///   when the cluster was never sent that it was here.
///
/// A report someone waits on the answer to is never replaced, and every
/// other kind keeps its place. What is no longer sent is forgotten.
fn coalesce(
    waiting: &mut std::collections::VecDeque<Queued>,
    report: Queued,
    forget: &dyn Fn(&cluster::Change),
) {
    let alone = |queued: &Queued| queued.done.is_none();
    if alone(&report)
        && let Some(newer) = latest(&report.reported)
        && let Some(older) = waiting
            .iter_mut()
            .find(|queued| alone(queued) && latest(&queued.reported).as_ref() == Some(&newer))
    {
        for registered in &older.registered {
            forget(registered);
        }
        *older = report;
        return;
    }
    if alone(&report)
        && let Some(cluster::reported::Reported::Gone(gone)) = report.reported.reported.as_ref()
        && let Some(at) = waiting.iter().position(|queued| {
            alone(queued)
                && matches!(
                    queued.reported.reported.as_ref(),
                    Some(cluster::reported::Reported::Here(here))
                        if here.here == gone.gone && here.on == gone.on
                )
        })
    {
        for registered in waiting
            .remove(at)
            .map(|here| here.registered)
            .unwrap_or_default()
            .iter()
            .chain(report.registered.iter())
        {
            forget(registered);
        }
        return;
    }
    enqueue(waiting, report);
}

/// The worker that makes the disks still to be made: the one with the
/// lowest name among the workers that are members of the cluster, whatever
/// their health. A worker called dead keeps making what it began; the making
/// passes to another worker only once it has left the cluster, so that no
/// two workers ever make the same disk.
fn maker<'a>(members: impl IntoIterator<Item = &'a cluster::Member>) -> Option<&'a str> {
    members
        .into_iter()
        .filter_map(|member| match member.node.as_ref()?.kind.as_ref()? {
            cluster::learner::Kind::Worker(worker) => Some(worker.name.as_str()),
            cluster::learner::Kind::Ingress(_) => None,
        })
        .min()
}

/// Brings `granted` up to the agreed state `free` was made of, once for each
/// agreed state: what that state holds leaves it.
fn checked_against(granted: &mut Granted, free: &Free) {
    if granted
        .checked
        .as_ref()
        .is_some_and(|checked| Arc::ptr_eq(checked, &free.agreed))
    {
        return;
    }
    keep_until_agreed(&mut granted.places, &free.agreed);
    let places = &granted.places;
    granted.to.retain(|_, layer| {
        layer.retain(|(on, at)| places.holds(on, *at));
        !layer.is_empty()
    });
    granted.checked = Some(Arc::clone(&free.agreed));
    let places = &granted.places;
    granted.unagreed = places
        .0
        .iter()
        .flat_map(|(on, ats)| ats.iter().map(move |at| (on, *at)))
        .filter(|(on, at)| !free.taken.holds(on, *at))
        .count() as u64;
    granted.from = 0;
}

/// Drops from `granted` every place the agreed state holds, and only those:
/// a place this worker granted is no longer its own to watch once the cluster
/// has agreed it, and never before.
fn keep_until_agreed(granted: &mut Places, agreed: &Agreed) {
    let places = agreed.segments();
    granted.retain(|on, at| !places.is_taken(&on.0, at));
}

/// A place in the pool this worker granted, and its storage server may have
/// written, that the cluster refused: said as an error, with what holds the
/// place, and as the reason the machine the layer belongs to waits.
fn refused_grant(agreed: &Agreed, granted: &cluster::reported::Granted, why: &str) {
    let Some(place) = granted.granted.as_ref() else {
        return;
    };
    let layer = granted
        .to
        .as_ref()
        .and_then(|layer| layer.name.as_ref())
        .map(|name| match name {
            stored_layer_name::Name::Disk(name) => format!("disk layer {name}"),
            stored_layer_name::Name::Memory(name) => format!("memory layer {name}"),
            stored_layer_name::Name::State(point) => format!("the state of point {point}"),
        })
        .unwrap_or_else(|| String::from("a layer it does not name"));
    let holder = agreed
        .segments()
        .at(&place.on, place.at)
        .and_then(|(_, segment)| segment.r#use.as_ref())
        .map(|held| match held {
            segment::Use::Held(held) => format!(
                "held by {} for {:?}",
                held.by,
                held.layer.as_ref().and_then(|layer| layer.name.as_ref())
            ),
            segment::Use::Sealed(sealed) => format!(
                "sealed for {:?}",
                sealed.layer.as_ref().and_then(|layer| layer.name.as_ref())
            ),
            segment::Use::Free(_) => String::from("free"),
        })
        .unwrap_or_else(|| String::from("not known to the cluster"));
    tracing::error!(
        layer,
        on = place.on,
        at = place.at,
        holder,
        why,
        "the cluster refused a place in the pool this worker granted: what was written there is not safe"
    );
    let machines: Vec<String> = match granted.to.as_ref().and_then(|layer| layer.name.as_ref()) {
        Some(stored_layer_name::Name::Disk(name)) => {
            let disks: Vec<&str> = agreed
                .table::<virtax_cluster::state::Volumes>()
                .by::<virtax_cluster::state::VolumeByLayer>(name.clone()..=name.clone())
                .map(|volume| volume.name.as_str())
                .collect();
            agreed
                .table::<virtax_cluster::state::Machines>()
                .in_order()
                .filter(|machine| {
                    machine
                        .shape
                        .iter()
                        .flat_map(|shape| &shape.devices)
                        .any(|device| {
                            matches!(&device.kind, Some(device::Kind::Block(block)) if disks.contains(&block.disk.as_str()))
                        })
                })
                .map(|machine| machine.id.clone())
                .collect()
        }
        Some(stored_layer_name::Name::Memory(name) | stored_layer_name::Name::State(name)) => name
            .split_once('.')
            .map(|(machine, _)| vec![machine.to_owned()])
            .unwrap_or_default(),
        None => Vec::new(),
    };
    for machine in machines {
        crate::waiting::says(
            &MachineId::from(machine.as_str()),
            crate::waiting::Source::Pool,
            format!(
                "the cluster refused place {}:{} in the pool for {layer} ({holder}): {why}; what was written there is not safe",
                place.on, place.at
            ),
        );
    }
}

fn after_refusal(
    change: &cluster::Change,
    outcome: Option<&virtax_cluster::apply::Outcome>,
) -> Option<cluster::Change> {
    use cluster::reported::Reported as R;
    let Some(virtax_cluster::apply::Outcome::Refused(refusal)) = outcome else {
        return None;
    };
    let Some(cluster::change::Change::Reported(cluster::Reported {
        reported: Some(R::Resolved(resolved)),
        ..
    })) = &change.change
    else {
        return None;
    };
    Some(cluster::Change {
        change: Some(cluster::change::Change::Reported(cluster::Reported {
            reported: Some(R::Failed(cluster::reported::Failed {
                failed: resolved.disk.clone(),
                why: format!(
                    "the cluster refused the image's digest {}: {}",
                    resolved.digest, refusal.reason
                ),
            })),
            ..Default::default()
        })),
    })
}

impl Real {
    /// Proposes `reported` at once, outside this worker's reports in order, and
    /// waits until the cluster has taken or refused it: an ask for room must not
    /// wait behind the grants it is asked for.
    async fn report_now(&self, reported: cluster::Reported) -> Result<(), String> {
        let change = cluster::Change {
            change: Some(cluster::change::Change::Reported(cluster::Reported {
                by: String::new(),
                ..reported
            })),
        };
        let proposer = Arc::clone(self.cluster.proposer());
        let mut tries = 0;
        let (outcome, held) = loop {
            match proposer.propose(change.clone()).await {
                Ok((at, outcome)) => {
                    break (outcome, self.cluster.repository().reached(at).await.err());
                }
                Err(error) if tries < NOW_TRIES => {
                    tries += 1;
                    tracing::debug!(%error, "proposing again");
                    tokio::time::sleep(AGAIN).await;
                }
                Err(error) => return Err(format!("the cluster did not take it: {error}")),
            }
        };
        self.changed.send_modify(|generation| *generation += 1);
        match (outcome, held) {
            (Some(virtax_cluster::apply::Outcome::Refused(refusal)), _) => Err(refusal.reason),
            (Some(virtax_cluster::apply::Outcome::Done(_)) | None, None) => Ok(()),
            (Some(virtax_cluster::apply::Outcome::Done(_)) | None, Some(held)) => {
                Err(format!("{AGREED_WHILE_HELD}: {held}"))
            }
        }
    }

    /// Proposes a grant at once, past this worker's reports on their way, and
    /// says whether the cluster agreed it, refused it, or may or may not have
    /// made it (an answer was lost on any try): a grant is proposed again on a
    /// failed try, and a try whose answer was lost may have been agreed.
    async fn propose_grant(&self, reported: cluster::Reported) -> Fate {
        let change = cluster::Change {
            change: Some(cluster::change::Change::Reported(cluster::Reported {
                by: String::new(),
                ..reported
            })),
        };
        let proposer = Arc::clone(self.cluster.proposer());
        let mut tries = 0;
        let mut unknown = false;
        #[cfg(test)]
        {
            let held = self.grants_held.lock().expect("a test's hold").clone();
            if let Some(held) = held {
                held.notified().await;
            }
        }
        #[cfg(test)]
        if self
            .unknown_once
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            let _ = proposer.propose(change.clone()).await;
            unknown = true;
        }
        loop {
            match proposer.propose(change.clone()).await {
                Ok((at, outcome)) => {
                    let _ = self.cluster.repository().reached(at).await;
                    self.changed.send_modify(|generation| *generation += 1);
                    return match outcome {
                        Some(virtax_cluster::apply::Outcome::Refused(refusal)) if unknown => {
                            Fate::Unsure(refusal.reason)
                        }
                        Some(virtax_cluster::apply::Outcome::Refused(refusal)) => {
                            Fate::Refused(refusal.reason)
                        }
                        Some(virtax_cluster::apply::Outcome::Done(_)) | None => Fate::Agreed,
                    };
                }
                Err(error) => {
                    unknown |= matches!(error, virtax_cluster::NotProposed::Unknown(_));
                    let last = tries >= NOW_TRIES
                        || matches!(
                            error,
                            virtax_cluster::NotProposed::TooLarge { .. }
                                | virtax_cluster::NotProposed::KeyTooLong { .. }
                        );
                    if last {
                        let why = format!("the cluster did not take it: {error}");
                        return match unknown {
                            true => Fate::Unsure(why),
                            false => Fate::Refused(why),
                        };
                    }
                    tries += 1;
                    tracing::debug!(%error, "proposing a grant again");
                    tokio::time::sleep(AGAIN).await;
                }
            }
        }
    }

    /// Whether the agreed state holds `placed` for `layer`, by this worker.
    fn agreed_holds(&self, placed: &Placed, layer: &AnyLayer) -> bool {
        let Some(stored) = reported::layer(layer) else {
            return false;
        };
        let (_, agreed) = self.cluster.repository().agreed();
        agreed
            .segments()
            .holds(&placed.on.0, placed.at, &self.node.0, Some(&stored))
    }

    /// Gives `placed`, whose grant to `layer` the cluster agreed: from now on
    /// it is answered to the storage server as the layer's.
    fn answered(&self, placed: &Placed, layer: &AnyLayer) {
        let mut granted = self.granted.lock().expect("the grants are not poisoned");
        granted
            .to
            .entry(layer.clone())
            .or_default()
            .push((placed.on.clone(), placed.at));
    }

    /// Keeps `placed` out of the free places while its grant to `layer` may
    /// or may not have been made.
    fn unsure(&self, placed: &Placed, layer: &AnyLayer) {
        let mut granted = self.granted.lock().expect("the grants are not poisoned");
        granted
            .unsure
            .entry(layer.clone())
            .or_default()
            .push((placed.on.clone(), placed.at));
    }

    /// A place picked for `layer` earlier whose grant was not known to be
    /// agreed and that the agreed state now holds for it: given from now on.
    fn unsure_now_agreed(&self, layer: &AnyLayer) -> Option<Placed> {
        let unsure: Vec<(PoolVolumeName, u64)> = {
            let granted = self.granted.lock().expect("the grants are not poisoned");
            granted.unsure.get(layer).cloned().unwrap_or_default()
        };
        let found = unsure.into_iter().find(|(on, at)| {
            self.agreed_holds(
                &Placed {
                    on: on.clone(),
                    at: *at,
                    by: self.node.clone(),
                },
                layer,
            )
        })?;
        let placed = Placed {
            on: found.0.clone(),
            at: found.1,
            by: self.node.clone(),
        };
        {
            let mut granted = self.granted.lock().expect("the grants are not poisoned");
            if let Some(places) = granted.unsure.get_mut(layer) {
                places.retain(|place| *place != found);
            }
            granted.unsure.retain(|_, places| !places.is_empty());
        }
        self.answered(&placed, layer);
        Some(placed)
    }

    /// Takes back a place this worker granted to `layer` whose grant the
    /// cluster did not agree: it is never given, and may be granted again.
    fn not_granted(&self, placed: &Placed, layer: &AnyLayer) {
        let mut granted = self.granted.lock().expect("the grants are not poisoned");
        granted
            .places
            .retain(|on, at| !(*on == placed.on && at == placed.at));
        if let Some(places) = granted.to.get_mut(layer) {
            places.retain(|(on, at)| !(*on == placed.on && *at == placed.at));
        }
        granted.to.retain(|_, places| !places.is_empty());
        granted.checked = None;
    }

    /// Proposes `reported` and waits until the cluster has taken or refused it.
    async fn report_and_wait(&self, reported: cluster::Reported) -> Result<(), String> {
        self.report_and_wait_answered(reported).await.0
    }

    /// Proposes `reported` and waits until the cluster has taken or refused
    /// it: how it was decided, and the cluster's own answer.
    async fn report_and_wait_answered(&self, reported: cluster::Reported) -> Decided {
        let (done, decided) = tokio::sync::oneshot::channel();
        let sent = self
            .reports
            .send(Queue::Report(Box::new(Queued {
                reported,
                registered: Vec::new(),
                done: Some(done),
                trace: virtax_program::telemetry::propagate::current_trace_context(),
            })))
            .map_err(|_| String::from("the worker's reports are no longer proposed"));
        if let Err(error) = sent {
            return (Err(error), None);
        }
        decided.await.unwrap_or_else(|_| {
            (
                Err(String::from(
                    "the worker's reports stopped before this one was decided",
                )),
                None,
            )
        })
    }
}

/// Where the cluster has `machine` as its answer to a change about it says:
/// the machine as it was left, or that there is no such machine.
fn answered_placement(
    outcome: &virtax_cluster::apply::Outcome,
    machine: &MachineId,
) -> Option<crate::cluster::Placement> {
    use virtax_cluster::apply::Outcome;
    match outcome {
        Outcome::Done(answer) => {
            let placed = answer.decode::<cluster::Placed>().ok()?;
            (placed.id == machine.0).then(|| crate::cluster::Placement::On {
                on: placed.on.map(NodeName::from),
                moving: placed.moving.map(NodeName::from),
            })
        }
        Outcome::Refused(refusal) => {
            (refusal.detail_type == NO_SUCH_MACHINE).then_some(crate::cluster::Placement::Gone)
        }
    }
}

/// The name of the cluster's refusal of a change about a machine it does not
/// have.
const NO_SUCH_MACHINE: &str = "virtax.machine.NoSuchMachine";

impl Real {
    /// A grant; `lending`, a place lent to a live layer at a short pool, may
    /// come out of what is kept for what is new.
    async fn grant_as(&self, layer: &AnyLayer, lending: bool) -> Result<Placed, Refused> {
        if let Some(placed) = self.unsure_now_agreed(layer) {
            tracing::info!(%layer, on = %placed.on, at = placed.at, "a place whose grant was not known to be agreed is held for the layer: it is given now");
            return Ok(placed);
        }
        if self.agreed().writes_of_an_existing_disk(layer) {
            self.while_reports_pile_up(layer).await;
        }
        let turn = self.granting.lock().await;
        // A place is free for a grant only if the AGREED state does not hold
        // it and this worker has not granted it. A place this worker granted
        // is kept here until the agreed state holds it, never because a
        // report on its way holds it: the agreed state only moves on, so from
        // then on every view holds it until its give-back is agreed, and only
        // then may it be granted again. Reports on their way are not read at
        // all: a give-back not agreed yet only keeps its place from being
        // granted again a little longer.
        if let AnyLayer::State(point) = layer
            && !self.agreed().points.contains_key(point)
            && !self.state().points.contains_key(point)
        {
            return Err(Refused::NoSuchPoint(point.clone()));
        }
        let placed = {
            let mut granted = self.granted.lock().expect("the grants are not poisoned");
            let granted = &mut *granted;
            // Read only under this lock: the agreed state only moves on, so
            // whoever holds the lock never checks the grants against a state
            // older than one they were checked against before. Checked
            // against an older one, a place this worker granted and the newer
            // state holds would be neither in `granted` nor held in the older
            // state's free places, and could be granted again.
            let free = self.free();
            checked_against(granted, &free);
            let places = &granted.places;
            let taken =
                |on: &PoolVolumeName, at: u64| free.taken.holds(on, at) || places.holds(on, at);
            let left = free.free.saturating_sub(granted.unagreed);
            let found = free
                .view
                .place_for(layer, &self.node, granted.from, left, &taken, lending);
            #[cfg(debug_assertions)]
            {
                let derived = free.view.free_places(&self.node, &taken);
                assert_eq!(left, derived, "the free places counted are the free places");
                let lowest = free
                    .view
                    .place_for(layer, &self.node, 0, derived, &taken, lending);
                assert_eq!(
                    found.as_ref().map(|(place, _)| place),
                    lowest.as_ref().map(|(place, _)| place),
                    "the place granted is the lowest free place"
                );
            }
            let ((on, at), position) = found?;
            granted.places.insert(on.clone(), at);
            granted.unagreed += 1;
            granted.from = position + 1;
            granted
                .making
                .entry(layer.clone())
                .or_default()
                .insert((on.clone(), at));
            Placed {
                on,
                at,
                by: self.node.clone(),
            }
        };
        let _making = Making {
            granted: &self.granted,
            layer: layer.clone(),
            place: (placed.on.clone(), placed.at),
        };
        drop(turn);
        match reported::granted(&placed, layer) {
            Reporting::Reported(reported) => {
                // Answered only once the cluster agreed it: a worker stopped
                // before that has given its storage server nothing, so nothing
                // is ever written to a place the cluster has as free. Proposed
                // at once, past this worker's reports on their way, so that what
                // a machine waits on never waits behind them.
                let fate = self.propose_grant(reported).await;
                #[cfg(test)]
                let left_unsure = self
                    .unsure_once
                    .swap(false, std::sync::atomic::Ordering::AcqRel);
                #[cfg(test)]
                let fate = match left_unsure {
                    true => Fate::Unsure(String::from("every answer was lost, for a test")),
                    false => fate,
                };
                #[cfg(not(test))]
                let left_unsure = false;
                let unsure = matches!(fate, Fate::Unsure(_));
                let why = match fate {
                    Fate::Agreed => None,
                    Fate::Refused(why) | Fate::Unsure(why) => Some(why),
                };
                if let Some(why) = why
                    && (left_unsure || !self.agreed_holds(&placed, layer))
                {
                    match unsure {
                        true => {
                            self.unsure(&placed, layer);
                            tracing::warn!(%layer, on = %placed.on, at = placed.at, %why, "the cluster may or may not have agreed a grant: the place is kept out of the free places, and given if the cluster turns out to hold it for the layer");
                        }
                        false => {
                            self.not_granted(&placed, layer);
                            tracing::warn!(%layer, on = %placed.on, at = placed.at, %why, "a grant the cluster did not agree is not given");
                        }
                    }
                    return Err(Refused::Wrong(format!(
                        "the cluster did not agree the grant of {}:{}: {why}",
                        placed.on, placed.at
                    )));
                }
            }
            Reporting::Lacking(what) => tracing::warn!(what, "a grant the cluster cannot hold"),
            Reporting::Unreported => {}
        }
        #[cfg(test)]
        {
            let held = self.answers_held.lock().expect("a test's hold").clone();
            if let Some(held) = held {
                held.notified().await;
            }
        }
        self.answered(&placed, layer);
        Ok(placed)
    }
}

impl Cluster for Real {
    async fn decide(&self, change: Change) -> Result<(), String> {
        let Reporting::Reported(reported) = reported::reporting(&change) else {
            return Err(format!("the cluster has no change for {change:?}"));
        };
        self.report_and_wait(self.said(reported)).await
    }

    fn held(&self) -> Option<String> {
        self.cluster.repository().held().or_else(|| {
            outrun(
                &self.cluster.repository().agreed().1,
                &self.node,
                self.incarnation,
                &self.outrun_said,
            )
        })
    }

    async fn decide_placing(
        &self,
        change: Change,
        machine: &MachineId,
    ) -> (Result<(), String>, Option<crate::cluster::Placement>) {
        let Reporting::Reported(reported) = reported::reporting(&change) else {
            return (
                Err(format!("the cluster has no change for {change:?}")),
                None,
            );
        };
        let (decided, outcome) = self.report_and_wait_answered(self.said(reported)).await;
        let decided = match decided {
            Err(why) if why.starts_with(AGREED_WHILE_HELD) => Ok(()),
            decided => decided,
        };
        let placement = match outcome
            .as_ref()
            .and_then(|outcome| answered_placement(outcome, machine))
        {
            Some(placement) => Some(placement),
            None if self.held().is_none() => {
                Some(crate::cluster::Placement::in_state(&self.state(), machine))
            }
            None => None,
        };
        (decided, placement)
    }

    async fn switch(
        &self,
        switch: crate::state::Switch,
        by: std::time::Instant,
    ) -> Result<u64, crate::cluster::Unswitched> {
        use crate::cluster::Unswitched;
        struct LetGo<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for LetGo<'_> {
            fn drop(&mut self) {
                self.0.store(false, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let _let_go = LetGo(&self.switching);
        let (answer, settled) = tokio::sync::oneshot::channel();
        let in_flight = self.proposing.load(std::sync::atomic::Ordering::SeqCst);
        self.reports.send(Queue::Barrier(answer)).map_err(|_| {
            Unswitched::NotProposed(String::from("the worker's reports are no longer proposed"))
        })?;
        let settling = std::time::Instant::now();
        let (stamped_incarnation, stamped_sequence) = tokio::time::timeout_at(by.into(), settled)
            .await
            .map_err(|_| {
                Unswitched::NotProposed(String::from(
                    "the reports this worker made before it are not decided in time",
                ))
            })?
            .map_err(|_| {
                Unswitched::NotProposed(String::from(
                    "the worker's reports stopped before the switch",
                ))
            })?;
        let settled_us = settling.elapsed().as_micros();
        let (incarnation, sequence) = self.agreed_reports();
        tracing::info!(
            settled_us,
            in_flight,
            stamped_incarnation,
            stamped_sequence,
            incarnation,
            sequence,
            "every report before the switch is decided; the switch names the last the cluster applied"
        );
        let change = cluster::Change {
            change: Some(cluster::change::Change::Switch(switch_wire(
                &switch,
                incarnation,
                sequence,
            ))),
        };
        let proposer = Arc::clone(self.cluster.proposer());
        let proposing = std::time::Instant::now();
        let machine = crate::names::MachineId::from(switch.machine.0.as_str());
        let mut said: Option<std::time::Instant> = None;
        let (at, outcome) = loop {
            match proposer.propose(change.clone()).await {
                Ok(proposed) => break proposed,
                Err(virtax_cluster::NotProposed::TooLarge { size, most }) => {
                    return Err(Unswitched::NotProposed(format!(
                        "the switch is {size} bytes, over the {most} a change may be"
                    )));
                }
                Err(refused @ virtax_cluster::NotProposed::KeyTooLong { .. }) => {
                    return Err(Unswitched::NotProposed(refused.to_string()));
                }
                Err(error) => {
                    let past = std::time::Instant::now() >= by;
                    if past && said.is_none_or(|said| said.elapsed() >= Duration::from_secs(1)) {
                        said = Some(std::time::Instant::now());
                        tracing::warn!(id = %machine, %error, held_ms = proposing.elapsed().as_millis(), "the machine is held still for its switch, which control does not take: it is proposed again until control answers");
                        crate::waiting::says(
                            &machine,
                            crate::waiting::Source::Moved,
                            format!(
                                "held still for a move to {}: control does not answer ({error})",
                                switch.to
                            ),
                        );
                    } else {
                        tracing::debug!(%error, "the switch is proposed again");
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            }
        };
        if said.is_some() {
            crate::waiting::over(&machine, crate::waiting::Source::Moved);
        }
        let propose_us = proposing.elapsed().as_micros();
        let reaching = std::time::Instant::now();
        if let Err(held) = self.cluster.repository().reached(at).await {
            tracing::warn!(
                at = at.0,
                "the switch is decided by control's answer alone: {held}"
            );
        }
        let reached_us = reaching.elapsed().as_micros();
        self.changed.send_modify(|generation| *generation += 1);
        match outcome {
            Some(virtax_cluster::apply::Outcome::Refused(refusal)) => {
                let why =
                    <cluster::NotSwitched as prost::Message>::decode(refusal.detail.as_slice())
                        .map(|not| not.why)
                        .unwrap_or_default();
                tracing::warn!(
                    settled_us,
                    in_flight,
                    propose_us,
                    reached_us,
                    at = at.0,
                    why,
                    "the switch is refused by the cluster"
                );
                Err(Unswitched::Refused(match why.is_empty() {
                    true => refusal.reason,
                    false => format!("{}: {why}", refusal.reason),
                }))
            }
            Some(virtax_cluster::apply::Outcome::Done(_)) | None => {
                tracing::info!(
                    settled_us,
                    in_flight,
                    propose_us,
                    reached_us,
                    at = at.0,
                    "the switch is agreed: the reports before it decided, control's answer, and this worker's own view of it"
                );
                Ok(at.0)
            }
        }
    }

    fn sizes(&self, told: BTreeMap<String, u64>) {
        let mut sizes = self.sizes.lock().expect("the sizes are not poisoned");
        for (pool, size) in told {
            let known = sizes.entry(pool).or_insert(0);
            *known = (*known).max(size);
        }
    }

    async fn room(&self) -> Result<(), String> {
        self.report_now(cluster::Reported {
            reported: Some(cluster::reported::Reported::RoomWanted(
                cluster::reported::RoomWanted {
                    node: self.node.0.clone(),
                },
            )),
            ..Default::default()
        })
        .await
    }

    async fn give_back(&self, piece: Stretch) -> Result<(), String> {
        self.report_now(cluster::Reported {
            reported: Some(cluster::reported::Reported::RoomGiven(
                cluster::reported::RoomGiven {
                    node: self.node.0.clone(),
                    piece: Some(cluster::PoolStretch {
                        pool: piece.on.0.clone(),
                        from: piece.from,
                        to: piece.to,
                    }),
                },
            )),
            ..Default::default()
        })
        .await
    }

    fn node(&self) -> &NodeName {
        &self.node
    }

    fn state(&self) -> Arc<State> {
        let (light, lineage) = self.cluster.repository().merged_light_followed();
        self.view_of(&self.views, light, &lineage)
    }

    fn memory_layer(&self, layer: &MemoryLayerName) -> Option<crate::cluster::MemoryFacts> {
        let light = self.cluster.repository().merged_light();
        light
            .table::<virtax_cluster::state::Layers>()
            .get(&virtax_cluster::state::LayerKey::Memory(layer.to_string()))
            .map(|stored| crate::cluster::MemoryFacts {
                whole: stored.whole,
                here: stored
                    .here
                    .iter()
                    .map(|node| node.as_str().into())
                    .collect(),
            })
    }

    fn point_facts(&self, point: &PointId) -> Option<crate::cluster::PointFacts> {
        facts_of(&self.cluster.repository().merged_light(), point)
    }

    fn placed_where(&self, id: &MachineId) -> Option<(Option<NodeName>, Phase)> {
        let light = self.cluster.repository().merged_light();
        light
            .table::<virtax_cluster::state::Machines>()
            .get(&id.0)
            .map(|placed| {
                (
                    placed.on.as_deref().map(NodeName::from),
                    phase(placed.phase),
                )
            })
    }

    fn granted_to(&self, layer: &AnyLayer) -> Vec<Placed> {
        let granted = self.granted.lock().expect("the grants are not poisoned");
        granted.to.get(layer).map_or_else(Vec::new, |places| {
            places
                .iter()
                .filter(|(on, at)| granted.places.holds(on, *at))
                .map(|(on, at)| Placed {
                    on: on.clone(),
                    at: *at,
                    by: self.node.clone(),
                })
                .collect()
        })
    }

    fn unnamed(
        &self,
        layer: &LayerName,
        named: &[(PoolVolumeName, u64)],
    ) -> Vec<(PoolVolumeName, u64)> {
        let any = AnyLayer::Disk(layer.clone());
        let Some(stored) = reported::layer(&any) else {
            return Vec::new();
        };
        // The agreed state is read first and the grants being made after it:
        // a grant of the layer the agreed state holds was picked before, so
        // it is among `making` until it is answered.
        let (agreed, own) = self.cluster.repository().agreed_and_own();
        let making = self
            .granted
            .lock()
            .expect("the grants are not poisoned")
            .making
            .get(&any)
            .cloned()
            .unwrap_or_default();
        held_unnamed(&agreed, &own, &self.node, &stored, named, &making)
    }

    fn agreed(&self) -> Arc<State> {
        let (_, agreed, lineage) = self.cluster.repository().agreed_followed();
        self.view_of(&self.agreed_views, agreed, &lineage)
    }

    async fn caught_up(&self) {
        let mut changes = self.changed.subscribe();
        while self.agreed_reports().0 != self.incarnation && self.held().is_none() {
            let _ = tokio::time::timeout(Duration::from_millis(100), changes.changed()).await;
        }
    }

    async fn follows(&self) {
        let mut changes = self.changed.subscribe();
        while self.agreed_reports().0 != self.incarnation || self.held().is_some() {
            let _ = tokio::time::timeout(Duration::from_millis(100), changes.changed()).await;
        }
    }

    fn follows_now(&self) -> bool {
        self.agreed_reports().0 == self.incarnation && self.held().is_none()
    }

    fn own_report_pending(&self, thing: &AnyLayer) -> bool {
        let (_, own) = self.cluster.repository().agreed_and_own();
        reports_whole_or_kept(&own, thing)
    }

    fn agreed_reports(&self) -> (u64, u64) {
        let (_, agreed) = self.cluster.repository().agreed();
        agreed
            .table::<ReportedUpTo>()
            .told(&self.node.0)
            .unwrap_or((0, 0))
    }

    fn granted(&self) -> Places {
        let mut granted = self.granted.lock().expect("the grants are not poisoned");
        let free = self.free();
        checked_against(&mut granted, &free);
        granted.places.clone()
    }

    fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn position(&self) -> u64 {
        self.cluster.repository().agreed().0.0
    }

    fn generation(&self) -> u64 {
        *self.changed.borrow()
    }

    fn register(&self, change: Change) {
        if let Change::GivenBack {
            layer,
            segments,
            by,
        } = &change
            && segments.len() > GIVEN_BACK_PIECE
        {
            for piece in segments.chunks(GIVEN_BACK_PIECE) {
                self.register(Change::GivenBack {
                    layer: layer.clone(),
                    segments: piece.to_vec(),
                    by: by.clone(),
                });
            }
            return;
        }
        if let Change::GivenBack {
            layer,
            segments,
            by,
        } = &change
            && *by == self.node
        {
            // A place given back is never given to the storage server after,
            // even if it was left unsure.
            let mut granted = self.granted.lock().expect("the grants are not poisoned");
            if let Some(places) = granted.unsure.get_mut(layer) {
                places.retain(|place| !segments.contains(place));
            }
            granted.unsure.retain(|_, places| !places.is_empty());
        }
        match reported::reporting(&change) {
            Reporting::Reported(reported) => self.propose(self.said(reported)),
            Reporting::Lacking(what) => {
                tracing::warn!(
                    what,
                    ?change,
                    "the cluster has no change for this; it is lost"
                )
            }
            Reporting::Unreported => {}
        }
    }

    async fn lend(&self, layer: &AnyLayer, count: u32, returns: u32) -> Vec<Placed> {
        if !crate::state::may_lend(
            self.agreed().writes_of_an_existing_disk(layer),
            count,
            returns,
        ) {
            tracing::warn!(%layer, count, returns, "a loan is not lent: a layer is lent at most what it gives back");
            return Vec::new();
        }
        // One loan at a time: two layers lent a part each would hold what is
        // kept against each other.
        let _lending = self.lending.lock().await;
        let mut lent = Vec::new();
        for _ in 0..count {
            match self.grant_as(layer, true).await {
                Ok(placed) => lent.push(placed),
                Err(refused) => {
                    tracing::warn!(%layer, count, lent = lent.len(), %refused, "a loan is lent in part: the storage server gives it back");
                    break;
                }
            }
        }
        if lent.len() == count as usize {
            tracing::info!(%layer, count, returns, "segments are lent to a live layer at a short pool, to be given back once it has pushed and checkpointed");
        }
        lent
    }

    async fn grant(&self, layer: &AnyLayer) -> Result<Placed, Refused> {
        self.grant_as(layer, false).await
    }

    async fn pool_room(&self) -> Option<(u64, u64)> {
        let began = std::time::Instant::now();
        let (free, counted) = self.free_counted();
        say_room_counted(began.elapsed(), counted);
        let unagreed = self
            .granted
            .lock()
            .map(|granted| granted.unagreed)
            .unwrap_or(0);
        let left = free.free.saturating_sub(unagreed) + free.view.unhanded();
        Some((left, free.view.kept(&self.node)))
    }

    fn worker_at(&self, worker: &NodeName) -> Option<std::net::Ipv4Addr> {
        self.cluster
            .repository()
            .merged()
            .table::<virtax_cluster::state::Members>()
            .get(&worker.0)
            .and_then(|member| match member.node.as_ref()?.kind.as_ref()? {
                cluster::learner::Kind::Worker(found) => found.at.parse().ok(),
                cluster::learner::Kind::Ingress(_) => None,
            })
    }

    fn peer(&self, worker: &NodeName) -> Option<crate::peers::Client> {
        let at = self.worker_at(worker)?;
        let channel =
            virtax_program::watched_tcp_channel(&at.to_string(), virtax_cluster::ports::WORKERS)
                .ok()?;
        let traced = virtax_program::telemetry::grpc::traced_channel(
            channel,
            crate::proto::METHODS,
            virtax_program::telemetry::grpc::always_traced,
        );
        Some(
            crate::proto::workers_client::WorkersClient::with_interceptor(
                traced,
                self.proof.carry(),
            ),
        )
    }

    async fn runs_there(&self, worker: &NodeName, machine: &MachineId) -> Option<bool> {
        let at = self.worker_at(worker)?;
        let channel =
            virtax_program::watched_tcp_channel(&at.to_string(), virtax_cluster::ports::WORKERS)
                .ok()?;
        let mut reach =
            crate::proto::reach_client::ReachClient::with_interceptor(channel, self.proof.carry());
        let answered = tokio::time::timeout(
            Duration::from_secs(10),
            reach.runs(crate::proto::RunsRequest {
                machine: machine.0.clone(),
                at: Some(self.position()),
                keep: false,
            }),
        )
        .await;
        match answered {
            Ok(Ok(answer)) => answer.into_inner().runs,
            Ok(Err(status)) => {
                tracing::warn!(%machine, %worker, "the worker it moved to does not say whether it runs it: {}", status.message());
                None
            }
            Err(_) => {
                tracing::warn!(%machine, %worker, "the worker it moved to does not say within 10 s whether it runs it");
                None
            }
        }
    }

    async fn bring_back(
        &self,
        machine: &MachineId,
        to: &NodeName,
    ) -> Result<(), crate::cluster::Unbrought> {
        use crate::cluster::Unbrought;
        let change = cluster::Change {
            change: Some(cluster::change::Change::BringBack(cluster::BringBack {
                machine: machine.0.clone(),
                from: self.node().0.clone(),
                to: to.0.clone(),
            })),
        };
        let proposer = Arc::clone(self.cluster.proposer());
        let (at, outcome) = proposer
            .propose(change)
            .await
            .map_err(|error| Unbrought::Refused(format!("the cluster did not take it: {error}")))?;
        if let Err(held) = self.cluster.repository().reached(at).await {
            tracing::warn!(%machine, at = at.0, "the machine's back is decided by control's answer alone: {held}");
        }
        self.changed.send_modify(|generation| *generation += 1);
        match outcome {
            Some(virtax_cluster::apply::Outcome::Done(_)) => Ok(()),
            Some(virtax_cluster::apply::Outcome::Refused(refusal)) => {
                Err(match refusal.detail_type.as_str() {
                    "virtax.cluster.RunsThere" => Unbrought::RunsThere,
                    "virtax.cluster.NotArriving" => Unbrought::NotArriving,
                    _ => Unbrought::Refused(refusal.reason),
                })
            }
            None => Err(Unbrought::Refused(String::from(
                "the cluster did not say how it decided",
            ))),
        }
    }

    async fn triggered(
        &self,
        of: &crate::triggers::Subject,
        through: u64,
    ) -> Option<crate::triggers::Triggered> {
        self.triggers.as_ref()?.take(of, through).await
    }

    async fn keep_triggers(
        &self,
        through: u64,
        relevant: &(dyn Fn(&crate::triggers::Subject) -> bool + Sync),
    ) {
        if let Some(triggers) = &self.triggers {
            triggers.keep(through, relevant).await;
        }
    }

    fn routes(&self, tap: &dyn Fn(&str, &str) -> String) -> Option<virtax_network::Routes> {
        let (at, agreed) = self.cluster.repository().agreed();
        let _ = agreed;
        let state = self.cluster.repository().merged();
        let mut routes = crate::net::routes(&state, at.0, &self.node, tap);
        let common = self.cluster.common();
        routes.services = common
            .host_services
            .iter()
            .filter_map(|service| service.at.as_str().parse().ok())
            .collect();
        routes.nodes.extend(crate::net::other_nodes(
            &state,
            common.controls.iter().map(|control| control.at.as_str()),
            &self.resolved,
        ));
        Some(routes)
    }

    fn connected(&self) -> crate::speaker::Told {
        crate::net::told(&self.cluster.repository().merged())
    }

    fn placed_at(&self, address: &str) -> Option<cluster::Placed> {
        placed_at(&self.cluster.repository().merged(), &self.node, address)
    }

    fn secret(&self, store: &str, name: &str) -> Option<Vec<u8>> {
        let state = self.cluster.repository().merged();
        let stores = Stores {
            kek: self.fitted.kek.as_ref(),
            stores: state.table::<virtax_cluster::state::Stores>(),
        };
        crate::inside::Secrets::secret(
            &stores,
            &model::SecretRef {
                store: store.to_owned(),
                name: name.to_owned(),
            },
        )
    }

    fn directory(&self) -> crate::dns::Directory {
        crate::dns::Directory::new(&self.cluster.repository().merged(), &self.node().0)
    }

    async fn usage(&self, usage: Usage) {
        let sizes = self
            .sizes
            .lock()
            .expect("the sizes are not poisoned")
            .clone();
        let mut request = usage_request(
            &self.node,
            &usage,
            self.overcommit(),
            &self.stretches,
            &sizes,
        );
        request.held = self.cluster.repository().said_held();
        if let (Some((said, configured)), Some(usage)) = (self.speaks.get(), request.usage.as_mut())
        {
            let (endpoint, networks) = crate::speaker::reported(said.borrow().as_ref(), configured);
            usage.endpoint = endpoint;
            usage.networks = networks;
        }
        let controls = match self.cluster.leader() {
            Some(leader) => vec![leader.clone()],
            None => self.cluster.controls().to_vec(),
        };
        let mut sending = tokio::task::JoinSet::new();
        for control in controls {
            let Some(mut client) = self.usage_client(&control) else {
                continue;
            };
            let request = request.clone();
            sending.spawn(async move {
                match tokio::time::timeout(USAGE_PATIENCE, client.usage(request)).await {
                    Ok(Ok(_)) => {
                        tracing::debug!(control = %control.name.as_str(), "the usage was taken")
                    }
                    Ok(Err(status)) => {
                        tracing::warn!(%status, control = %control.name.as_str(), "the usage was not taken")
                    }
                    Err(_) => {
                        tracing::warn!(control = %control.name.as_str(), "the control node did not take the usage in time")
                    }
                }
            });
        }
        sending.join_all().await;
        tracing::debug!(?usage, "the usage is sent");
    }
}

fn phase(value: i32) -> Phase {
    match model::Phase::try_from(value) {
        Ok(model::Phase::Running) => Phase::Running,
        Ok(model::Phase::Paused) => Phase::Paused,
        Ok(model::Phase::Hibernated) => Phase::Hibernated,
        Ok(model::Phase::Stopped) | Err(_) => Phase::Stopped,
    }
}

fn shape(shape: Option<&model::Shape>) -> (Shape, Vec<Disk>) {
    let devices = shape
        .map(|shape| shape.devices.as_slice())
        .unwrap_or_default();
    let disks: Vec<Disk> = devices
        .iter()
        .filter_map(|device| match &device.kind {
            Some(device::Kind::Block(block)) => Some(block),
            Some(device::Kind::Net(_)) | None => None,
        })
        .enumerate()
        .map(|(index, block)| Disk {
            name: match index {
                0 => BlockName::from(BOOT),
                _ => block.name.as_str().into(),
            },
            volume: block.disk.as_str().into(),
        })
        .collect();
    let nets = devices
        .iter()
        .filter_map(|device| match &device.kind {
            Some(device::Kind::Net(net)) => Some(Net {
                name: net.name.as_str().into(),
                address: net.address.clone().unwrap_or_default(),
                scope: net.scope,
            }),
            Some(device::Kind::Block(_)) | None => None,
        })
        .collect();
    (
        Shape {
            cpus: shape.map_or(1, |shape| shape.cpus),
            memory: shape.map_or(0, |shape| shape.memory),
            boot: disks
                .first()
                .map_or_else(|| BlockName::from("root"), |disk| disk.name.clone()),
            nets,
        },
        disks,
    )
}

/// Whether one of `own`, this node's changes on their way, reports that
/// `thing` (a layer, or a point's state) is whole or kept.
fn reports_whole_or_kept(own: &[cluster::Change], thing: &AnyLayer) -> bool {
    use cluster::reported::Reported as R;
    own.iter().any(|change| match &change.change {
        Some(cluster::change::Change::Reported(reported)) => match &reported.reported {
            Some(R::Whole(layer)) => layer_name(Some(layer)).as_ref() == Some(thing),
            Some(R::Kept(point)) => *thing == AnyLayer::State(point.as_str().into()),
            _ => false,
        },
        _ => false,
    })
}

fn layer_name(name: Option<&cluster::StoredLayerName>) -> Option<AnyLayer> {
    match name?.name.as_ref()? {
        stored_layer_name::Name::Disk(name) => Some(AnyLayer::Disk(name.as_str().into())),
        stored_layer_name::Name::Memory(name) => Some(AnyLayer::Memory(name.as_str().into())),
        stored_layer_name::Name::State(point) => Some(AnyLayer::State(point.as_str().into())),
    }
}

fn chain(chain: &[ChainLayer]) -> (Vec<LayerName>, Option<LayerName>) {
    let frozen = chain
        .iter()
        .filter(|layer| layer.is() == chain_layer::Is::Frozen)
        .map(|layer| LayerName::from(layer.layer.as_str()))
        .collect();
    let live = chain
        .iter()
        .find(|layer| layer.is() == chain_layer::Is::Live)
        .map(|layer| LayerName::from(layer.layer.as_str()));
    (frozen, live)
}

fn region(region: &cluster::MemoryRegion) -> Region {
    Region {
        at: region.at,
        size: region.size,
        layers: region
            .layers
            .iter()
            .map(|layer| layer.as_str().into())
            .collect(),
    }
}

fn before(state: &State, layer: &LayerName, image: Option<&cluster::ImageLayer>) -> state::Before {
    use prost::Message;
    let Some(found) = state.layers.get(layer) else {
        return state::Before::Nothing;
    };
    match (
        found.is_whole(),
        found.segments.is_empty(),
        image.filter(|image| image.made),
    ) {
        (false, true, _) => state::Before::Nothing,
        (false, false, _) => state::Before::Half,
        (true, _, Some(image)) => state::Before::Whole {
            size: image.size,
            says: image.says.as_ref().map(Message::encode_to_vec),
        },
        (true, _, None) => state::Before::Unsized,
    }
}

fn image_step(
    agreed: &Agreed,
    state: &State,
    making: &cluster::Making,
    image: state::Image,
) -> Step {
    if making.digest.is_empty() {
        return Step::Resolve(image);
    }
    let Some(found) = agreed.table::<Images>().get(&making.digest) else {
        return Step::Fail(format!(
            "the cluster keeps no layer for the image's digest {}",
            making.digest
        ));
    };
    if found.maker != making.disk {
        let maker_is_made = agreed
            .table::<Makings>()
            .get(&found.maker)
            .is_some_and(|other| other.digest == making.digest);
        return match maker_is_made {
            true => Step::Wait,
            false if found.maker.is_empty() => Step::Fail(format!(
                "no disk makes the layer {} of the image's digest {}",
                found.layer, making.digest
            )),
            false => Step::Fail(format!(
                "disk {} was to make the layer {} of the image's digest {} and is no longer being made",
                found.maker, found.layer, making.digest
            )),
        };
    }
    let layer = LayerName::from(found.layer.as_str());
    Step::Make {
        before: before(state, &layer, Some(found)),
        source: Source::Image {
            image,
            digest: making.digest.as_str().into(),
        },
        layer,
    }
}

fn credentials_of(
    credentials: &cluster::ImageCredentials,
    secrets: &Stores<'_>,
) -> Option<state::Credentials> {
    use crate::inside::Secrets;
    let password = match credentials.password.as_ref()? {
        cluster::image_credentials::Password::Sealed(sealed) => {
            virtax_cluster::kek::open(secrets.kek?, sealed).ok()?
        }
        cluster::image_credentials::Password::Secret(secret) => secrets.secret(secret)?,
    };
    Some(state::Credentials {
        username: credentials.username.clone(),
        password: String::from_utf8(password).ok()?,
    })
}

fn begin(placed: &cluster::Placed, secrets: &Stores<'_>) -> Option<Vec<u8>> {
    let shape = placed.shape.as_ref()?;
    if model::Kind::try_from(shape.kind) != Ok(model::Kind::Oci) {
        return None;
    }
    let inside = placed.inside.as_ref()?;
    let mounts = shape
        .devices
        .iter()
        .filter_map(|device| match &device.kind {
            Some(device::Kind::Block(block)) => Some(block),
            Some(device::Kind::Net(_)) | None => None,
        })
        .skip(1)
        .filter_map(|block| {
            Some(virtax_init_proto::init::Mount {
                block: block.name.clone(),
                at: block.mount_at.clone()?,
            })
        })
        .collect();
    Some(crate::inside::begin(
        &placed.id,
        &placed.name,
        inside,
        mounts,
        secrets,
    ))
}

/// The stretches a worker was started with, to grant in before the cluster
/// records any pieces for it, without any place the cluster has handed to
/// another worker.
fn started_with(stretches: &[Stretch], state: &State, node: &NodeName) -> Vec<Stretch> {
    stretches
        .iter()
        .filter(|stretch| {
            !state
                .handed
                .iter()
                .filter(|(other, _)| *other != node)
                .flat_map(|(_, pieces)| pieces)
                .any(|piece| {
                    piece.on == stretch.on && piece.from < stretch.to && stretch.from < piece.to
                })
        })
        .cloned()
        .collect()
}

/// What the cluster's view `light` says of `point`: whether it knows it, and
/// then whether it was taken and kept, through the point it carries.
fn facts_of(light: &Agreed, point: &PointId) -> Option<crate::cluster::PointFacts> {
    let carried = light.table::<Carried>().get(&point.0.to_string());
    let carrier = carried.map_or(point.0.as_str(), |row| row.hidden.as_str());
    let taken = light.table::<PointsTaken>().get(&String::from(carrier));
    let known = taken.is_some() || light.table::<Points>().get(&point.0).is_some();
    known.then(|| crate::cluster::PointFacts {
        taken: taken.is_some_and(|taken| taken.taken.is_some()),
        kept_in_pool: taken.is_some_and(|taken| taken.kept),
    })
}

/// The first machine made, on `node`, with a net at `address`.
fn placed_at(state: &Agreed, node: &NodeName, address: &str) -> Option<cluster::Placed> {
    let wanted: std::net::IpAddr = address.parse().ok()?;
    state
        .table::<virtax_cluster::state::Machines>()
        .by_in_order::<virtax_cluster::state::MachineOn>(node.0.clone()..=node.0.clone())
        .find(|placed| {
            placed.on.as_deref() == Some(node.0.as_str())
                && placed
                    .shape
                    .iter()
                    .flat_map(|shape| &shape.devices)
                    .any(|device| {
                        matches!(&device.kind, Some(device::Kind::Net(net))
                        if net.address.as_deref().and_then(|at| at.parse().ok()) == Some(wanted))
                    })
        })
        .cloned()
}

fn volume_of(volume: &cluster::Volume) -> Volume {
    let (frozen, live) = chain(&volume.chain);
    Volume {
        size: volume.size,
        frozen,
        live,
        open: volume.open.as_deref().map(NodeName::from),
        held: volume.held.as_deref().map(NodeName::from),
        left: volume.left.as_ref().map(|left| crate::state::LiveLeft {
            layer: LayerName::from(left.layer.as_str()),
            end: left.end,
            sequence: left.sequence,
        }),
    }
}

/// The regions of memory a taken point and a region row name, each layer
/// with the size of the region it is in.
fn region_sizes(region: Region) -> impl Iterator<Item = (MemoryLayerName, u64)> {
    let size = region.size;
    region.layers.into_iter().map(move |layer| (layer, size))
}

fn memory_region(found: &cluster::MachineRegion) -> Region {
    Region {
        at: found.at,
        size: found.size,
        layers: found
            .layers
            .iter()
            .map(|layer| layer.as_str().into())
            .collect(),
    }
}

/// The place a listing gives, with the layer it is held or sealed for;
/// none for a free place.
fn taken_place(segment: &cluster::Segment) -> Option<(Placed, Option<AnyLayer>)> {
    let (by, layer) = match &segment.r#use {
        Some(segment::Use::Held(held)) => (held.by.as_str(), held.layer.as_ref()),
        Some(segment::Use::Sealed(sealed)) => ("", sealed.layer.as_ref()),
        Some(segment::Use::Free(_)) | None => return None,
    };
    Some((
        Placed {
            on: segment.on.as_str().into(),
            at: segment.at,
            by: by.into(),
        },
        layer_name(layer),
    ))
}

fn machine_of(
    agreed: &Agreed,
    placed: &cluster::Placed,
    fitted: &Fitted,
    secrets: &Stores<'_>,
) -> Machine {
    let (shape, disks) = shape(placed.shape.as_ref());
    Machine {
        shape,
        most: placed
            .shape
            .as_ref()
            .and_then(|shape| shape.most.as_ref())
            .map(|most| Most {
                cpus: most.cpus,
                memory: most.memory,
            }),
        boot: fitted.boot(placed.shape.as_ref().map_or(0, |shape| shape.kind)),
        disks,
        on: placed.on.as_deref().map(NodeName::from),
        phase: phase(placed.phase),
        wanted: phase(placed.wanted),
        from: placed.from.as_deref().map(PointId::from),
        moving: placed.moving.as_deref().map(NodeName::from),
        gently: placed.gently.map(Duration::from_secs),
        held_still_at_most: placed.held_still_at_most.map(Duration::from_millis),
        arriving: placed
            .arriving
            .as_ref()
            .map(|arriving| NodeName::from(arriving.from.as_str())),
        begin: begin(placed, secrets),
        regions: agreed
            .table::<virtax_cluster::state::Regions>()
            .of_machine(&placed.id)
            .map(memory_region)
            .collect(),
    }
}

fn made_of(found: &cluster::Taken) -> Taken {
    Taken {
        on: NodeName::from(""),
        state: state::Saved(Vec::new()),
        memory: found.memory.iter().map(region).collect(),
        disks: found
            .disks
            .iter()
            .map(|disk| Disk {
                name: disk.name.as_str().into(),
                volume: disk.volume.as_str().into(),
            })
            .collect(),
    }
}

/// The point whose taking carries `point`'s, or `point` itself.
fn carrier_of(agreed: &Agreed, point: &str) -> String {
    agreed
        .table::<Carried>()
        .get(&point.to_owned())
        .map_or_else(|| point.to_owned(), |row| row.hidden.clone())
}

/// A point the cluster lists, without its places.
fn listed_point(agreed: &Agreed, point: &model::Point, fitted: &Fitted) -> Point {
    let found = agreed
        .table::<PointsTaken>()
        .get(&carrier_of(agreed, &point.id));
    let (shape, _) = shape(point.shape.as_ref());
    Point {
        of: point.of.as_str().into(),
        kept: Kept::ForCallers,
        shape,
        boot: fitted.boot(point.shape.as_ref().map_or(0, |shape| shape.kind)),
        taken: found.and_then(|found| found.taken.as_ref()).map(made_of),
        kept_in_pool: found.is_some_and(|found| found.kept),
        segments: Vec::new(),
        ready: point.ready,
        failed: point.failed.is_some(),
        disks: point
            .disks
            .iter()
            .map(|disk| Disk {
                name: disk.name.as_str().into(),
                volume: disk.disk.as_str().into(),
            })
            .collect(),
    }
}

/// The machine a taken point the cluster does not list was taken of, by its
/// name or else by the point's.
fn taken_of(found: &cluster::PointTaken) -> &str {
    match found.machine.as_str() {
        "" => found
            .point
            .split_once('.')
            .map_or("", |(machine, _)| machine),
        machine => machine,
    }
}

/// A taken point the cluster does not list, of the machine `tied` started
/// from it, or else of the machine it was taken of; none when neither is
/// there. Without its places.
fn taken_point(
    agreed: &Agreed,
    found: &cluster::PointTaken,
    tied: Option<&cluster::Placed>,
    fitted: &Fitted,
) -> Option<Point> {
    let (placed, kept) = match tied {
        Some(placed) => (placed, Kept::ForTheMachineAlone),
        None => (
            agreed
                .table::<virtax_cluster::state::Machines>()
                .get(&String::from(taken_of(found)))?,
            Kept::WhileMoving,
        ),
    };
    let (shape, _) = shape(placed.shape.as_ref());
    Some(Point {
        of: placed.id.as_str().into(),
        kept,
        shape,
        boot: fitted.boot(placed.shape.as_ref().map_or(0, |shape| shape.kind)),
        taken: found.taken.as_ref().map(made_of),
        kept_in_pool: found.kept,
        segments: Vec::new(),
        ready: found.kept,
        failed: false,
        disks: Vec::new(),
    })
}

/// The disks being made, as the cluster's makings and `state`'s volumes and
/// layers say, for no worker yet.
fn makings_of(
    agreed: &Agreed,
    state: &State,
    secrets: &Stores<'_>,
) -> BTreeMap<VolumeName, state::Making> {
    let mut makings = BTreeMap::new();
    for making in agreed.table::<Makings>().in_order() {
        let Some(from) = &making.from else {
            continue;
        };
        let volume = VolumeName::from(making.disk.as_str());
        let made_of = |source: Source| {
            let layer = state
                .volumes
                .get(&volume)
                .and_then(|found| found.frozen.first().or(found.live.as_ref()))?
                .clone();
            Some(Step::Make {
                before: before(state, &layer, None),
                source,
                layer,
            })
        };
        let step = match from {
            cluster::making::From::Image(image) => Some(image_step(
                agreed,
                state,
                making,
                state::Image {
                    image: image.clone(),
                    size: agreed
                        .table::<virtax_cluster::state::Disks>()
                        .get(&making.disk)
                        .map_or(0, |disk| disk.size),
                    credentials: making
                        .credentials
                        .as_ref()
                        .and_then(|credentials| credentials_of(credentials, secrets)),
                },
            )),
            cluster::making::From::Url(url) => made_of(Source::Url { url: url.clone() }),
            cluster::making::From::Empty(size) => made_of(Source::Empty { size: *size }),
        };
        if let Some(step) = step {
            makings.insert(
                volume,
                state::Making {
                    on: NodeName::from(""),
                    step,
                },
            );
        }
    }
    makings
}

fn stretches_of(row: &virtax_cluster::state::Pool) -> Vec<Stretch> {
    row.pool()
        .stretches
        .iter()
        .map(|stretch| Stretch {
            on: PoolVolumeName::from(stretch.pool.as_str()),
            from: stretch.from,
            to: stretch.to,
        })
        .collect()
}

pub fn from_cluster(agreed: &Agreed, fitted: &Fitted) -> State {
    let mut state = State::new(virtax_storage::engine::SEGMENT, Vec::new());
    state.handed = agreed
        .table::<Pools>()
        .in_order()
        .map(|row| (NodeName::from(row.node.as_str()), stretches_of(row)))
        .collect();
    state.sizes = agreed
        .table::<PoolSizes>()
        .in_order()
        .map(|row| (PoolVolumeName::from(row.volume.as_str()), row.size))
        .collect();
    let secrets = Stores {
        kek: fitted.kek.as_ref(),
        stores: agreed.table::<virtax_cluster::state::Stores>(),
    };
    for volume in agreed.table::<virtax_cluster::state::Volumes>().in_order() {
        let found = volume_of(volume);
        for layer in &found.frozen {
            state.layers.insert(
                layer.clone(),
                Layer {
                    is: LayerIs::Frozen { whole: false },
                    segments: Vec::new(),
                },
            );
        }
        if let Some(layer) = &found.live {
            state.layers.insert(
                layer.clone(),
                Layer {
                    is: LayerIs::Live { pushed: 0 },
                    segments: Vec::new(),
                },
            );
        }
        state.volumes.insert(volume.name.as_str().into(), found);
    }
    let sizes: BTreeMap<MemoryLayerName, u64> = agreed
        .table::<PointsTaken>()
        .in_order()
        .filter_map(|taken| taken.taken.as_ref())
        .flat_map(|taken| taken.memory.iter().map(region))
        .chain(
            agreed
                .table::<virtax_cluster::state::Regions>()
                .in_order()
                .map(|row| memory_region(&row.region)),
        )
        .flat_map(region_sizes)
        .collect();
    for stored in agreed.table::<virtax_cluster::state::Layers>().in_order() {
        match layer_name(stored.layer.as_ref()) {
            Some(AnyLayer::Disk(name)) => {
                let entry = state.layers.entry(name).or_insert_with(|| Layer {
                    is: LayerIs::Frozen { whole: false },
                    segments: Vec::new(),
                });
                if stored.whole {
                    entry.is = LayerIs::Frozen { whole: true };
                }
            }
            Some(AnyLayer::Memory(name)) => {
                let size = sizes.get(&name).copied().unwrap_or(0);
                state.memory.insert(
                    name,
                    MemoryLayer {
                        size,
                        segments: Vec::new(),
                        whole: stored.whole,
                        here: stored
                            .here
                            .iter()
                            .map(|node| node.as_str().into())
                            .collect(),
                    },
                );
            }
            Some(AnyLayer::State(_)) | None => {}
        }
    }
    let mut states: Vec<(PointId, Placed)> = Vec::new();
    let places = agreed.segments();
    for (position, segment) in places.taken_listings() {
        if places.at(&segment.on, segment.at).map(|(first, _)| first) != Some(position) {
            continue;
        }
        let Some((placed, layer)) = taken_place(segment) else {
            continue;
        };
        state.occupied.insert((placed.on.clone(), placed.at));
        match layer {
            Some(AnyLayer::Disk(name)) => {
                state
                    .layers
                    .entry(name)
                    .or_insert_with(|| Layer {
                        is: LayerIs::Frozen { whole: false },
                        segments: Vec::new(),
                    })
                    .segments
                    .push(placed);
            }
            Some(AnyLayer::Memory(name)) => {
                state.memory_placed.insert(name.clone());
                if let Some(found) = state.memory.get_mut(&name) {
                    found.segments.push(placed);
                }
            }
            Some(AnyLayer::State(point)) => states.push((point, placed)),
            None => {}
        }
    }
    for placed in agreed.table::<virtax_cluster::state::Machines>().in_order() {
        state.machines.insert(
            placed.id.as_str().into(),
            machine_of(agreed, placed, fitted, &secrets),
        );
    }
    for point in agreed.table::<Points>().in_order() {
        state.points.insert(
            point.id.as_str().into(),
            listed_point(agreed, point, fitted),
        );
    }
    for found in agreed.table::<PointsTaken>().in_order() {
        if state
            .points
            .contains_key(&PointId::from(found.point.as_str()))
        {
            continue;
        }
        let tied = agreed
            .in_taken_order::<virtax_cluster::state::Machines>(
                agreed
                    .table::<virtax_cluster::state::Machines>()
                    .by_in_order::<virtax_cluster::state::MachineFrom>(
                        found.point.clone()..=found.point.clone(),
                    ),
            )
            .into_iter()
            .next();
        if let Some(point) = taken_point(agreed, found, tied, fitted) {
            state.points.insert(found.point.as_str().into(), point);
        }
    }
    for (point, placed) in states {
        state.stated.insert(point.clone());
        let hidden = point.to_string();
        let carrying = agreed
            .table::<Carried>()
            .on::<ByHidden>(&hidden)
            .map(|row| PointId::from(row.point.as_str()));
        for each in std::iter::once(point.clone()).chain(carrying) {
            if let Some(found) = state.points.get_mut(&each) {
                found.segments.push(placed.clone());
            }
        }
    }
    state.images = agreed
        .table::<Images>()
        .in_order()
        .map(|image| image.layer.as_str().into())
        .collect();
    state.making = makings_of(agreed, &state, &secrets);
    state
}

#[path = "real_view.rs"]
mod view;

#[cfg(test)]
mod batch_tests;

#[cfg(test)]
#[path = "real_usage_tests.rs"]
mod usage_tests;

#[cfg(test)]
#[path = "real_leader_tests.rs"]
mod leader_tests;

#[cfg(test)]
#[path = "real_secret_tests.rs"]
mod secret_tests;

#[cfg(test)]
#[path = "real_judged_tests.rs"]
mod judged_tests;

#[cfg(test)]
#[path = "real_unnamed_tests.rs"]
mod unnamed_tests;

#[cfg(test)]
#[path = "real_held_tests.rs"]
mod held_tests;

#[cfg(test)]
#[allow(deprecated, reason = "tests build and read agreed states whole")]
mod tests {

    #[test]
    fn a_programs_incarnation_is_its_clock_unless_the_cluster_has_a_later_start_of_its_worker() {
        assert_eq!(
            super::incarnation_after(500, None),
            500,
            "a worker the cluster never heard of"
        );
        assert_eq!(
            super::incarnation_after(500, Some(400)),
            500,
            "a normal start: the clock past the last start"
        );
        assert_eq!(
            super::incarnation_after(500, Some(900)),
            901,
            "a clock stepped back across the restart: past the last start the cluster applied"
        );
        assert_eq!(super::incarnation_after(500, Some(u64::MAX)), u64::MAX);
    }

    #[test]
    fn a_program_outrun_by_a_later_start_of_its_worker_says_why_once_and_reports_nothing() {
        let state = with_rows(
            cluster::State::default(),
            Vec::new(),
            Vec::new(),
            vec![cluster::ReportsUpTo {
                node: String::from("worker-0"),
                incarnation: 900,
                sequence: 4,
            }],
        );
        let said = std::sync::atomic::AtomicBool::new(false);
        let node = NodeName::from("worker-0");
        assert!(super::outrun(&state, &node, 901, &said).is_none());
        assert!(super::outrun(&state, &node, 900, &said).is_none());
        assert!(super::outrun(&state, &NodeName::from("worker-1"), 1, &said).is_none());
        let why = super::outrun(&state, &node, 500, &said).expect("outrun");
        assert!(why.contains("900") && why.contains("500"), "{why}");
        assert!(said.load(std::sync::atomic::Ordering::SeqCst), "said once");
    }
    use super::*;

    /// `agreed` with what was taken of points put in its order.
    fn taken_in(mut agreed: Agreed, taken: Vec<cluster::PointTaken>) -> Agreed {
        for taken in taken {
            let Ok(_) = agreed.put::<PointsTaken>(taken);
        }
        agreed
    }

    #[test]
    fn a_granted_place_stays_this_worker_s_to_watch_until_the_agreed_state_holds_it() {
        let place = (PoolVolumeName::from("storage-1"), 64 << 20);
        let mut granted = Places::default();
        granted.insert(place.0.clone(), place.1);
        let mut agreed = Agreed::default();
        keep_until_agreed(&mut granted, &agreed);
        assert!(
            granted.holds(&place.0, place.1),
            "a report on its way, or one agreed and not yet seen, keeps it"
        );
        let mut held = cluster::Segment {
            on: "storage-1".into(),
            at: 64 << 20,
            r#use: Some(segment::Use::Held(segment::Held {
                by: "worker-0".into(),
                layer: None,
                ..Default::default()
            })),
        };
        agreed = Agreed::from_ordered(agreed.rest(), [held.clone()]);
        keep_until_agreed(&mut granted, &agreed);
        assert!(
            !granted.holds(&place.0, place.1),
            "the agreed state holds it from now on"
        );
        held.r#use = Some(segment::Use::Free(segment::Free {}));
        agreed = Agreed::from_ordered(agreed.rest(), [held]);
        keep_until_agreed(&mut granted, &agreed);
        assert!(
            !granted.holds(&place.0, place.1),
            "given back and agreed: it may be granted again"
        );
    }

    #[test]
    fn a_worker_uses_its_started_stretches_only_where_the_cluster_handed_no_one_else_room() {
        let piece = crate::state::PIECE;
        let stretch = |from: u64, to: u64| cluster::PoolStretch {
            pool: "pool".into(),
            from,
            to,
        };
        let mut agreed = Agreed::default();
        let _ = agreed.put::<Pools>(virtax_cluster::state::Pool::new(
            "worker-b".into(),
            cluster::WorkerPool {
                stretches: vec![stretch(0, piece)],
                segment: virtax_storage::engine::SEGMENT,
            },
        ));
        let _ = agreed.put::<PoolSizes>(virtax_cluster::state::PoolSize::new(
            "pool".into(),
            4 * piece,
        ));
        let state = from_cluster(&agreed, &fitted());
        assert_eq!(state.sizes[&PoolVolumeName::from("pool")], 4 * piece);
        assert_eq!(
            state.unhanded(),
            3 * piece / virtax_storage::engine::SEGMENT
        );
        let worker_a = NodeName::from("worker-a");
        let started = [
            Stretch {
                on: "pool".into(),
                from: 0,
                to: 2 * piece,
            },
            Stretch {
                on: "pool".into(),
                from: 2 * piece,
                to: 4 * piece,
            },
        ];
        assert_eq!(
            started_with(&started, &state, &worker_a),
            [started[1].clone()],
            "a stale stretch never claims room handed to another worker"
        );
        let mut recorded = state.clone();
        recorded.pools = started_with(&started, &state, &worker_a);
        recorded
            .handed
            .insert(worker_a.clone(), vec![started[1].clone()]);
        assert_eq!(
            recorded.pieces_of(&worker_a),
            [started[1].clone()],
            "once the cluster records its pieces, they are what it uses"
        );
    }

    /// A cluster as large as a busy worker sees: `machines` machines with a
    /// disk of three layers each, and `segments` segments spread over them.
    pub(crate) fn busy_cluster(machines: usize, segments: usize) -> Agreed {
        let mut state = Agreed::default();
        for index in 0..machines {
            let disk = format!("dsk_{index:04}");
            let layers = [
                format!("img_{index:04}"),
                format!("lyr_{index:04}_a"),
                format!("lyr_{index:04}_b"),
            ];
            let Ok(_) = state.put::<virtax_cluster::state::Volumes>(cluster::Volume {
                name: disk.clone(),
                size: 10 << 30,
                chain: vec![
                    ChainLayer {
                        layer: layers[0].clone(),
                        is: chain_layer::Is::Frozen.into(),
                    },
                    ChainLayer {
                        layer: layers[1].clone(),
                        is: chain_layer::Is::Frozen.into(),
                    },
                    ChainLayer {
                        layer: layers[2].clone(),
                        is: chain_layer::Is::Live.into(),
                    },
                ],
                open: Some(format!("worker-{}", index % 2)),
                ..Default::default()
            });
            for layer in &layers[..2] {
                let Ok(_) = state.put::<virtax_cluster::state::Layers>(cluster::StoredLayer {
                    layer: disk_name(layer),
                    whole: true,
                    here: Vec::new(),
                });
            }
            crate::machines_held::put(
                &mut state,
                cluster::Placed {
                    id: format!("mch_{index:04}"),
                    on: Some(format!("worker-{}", index % 2)),
                    phase: model::Phase::Running.into(),
                    wanted: model::Phase::Running.into(),
                    shape: Some(model::Shape {
                        cpus: 2,
                        memory: 2 << 30,
                        kind: model::Kind::Oci.into(),
                        devices: vec![model::Device {
                            kind: Some(device::Kind::Block(model::BlockDevice {
                                name: "root".into(),
                                disk: disk.clone(),
                                mount_at: None,
                            })),
                        }],
                        ..Default::default()
                    }),
                    inside: Some(model::Inside {
                        run: Some(model::Run {
                            command: vec!["/bin/true".into()],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            );
        }
        let places = (0..segments).map(|index| {
            let machine = index % machines.max(1);
            let layer = format!("lyr_{machine:04}_{}", ["a", "b"][index % 2]);
            cluster::Segment {
                on: format!("storage-{}", index % 2),
                at: (index as u64) << 26,
                r#use: Some(segment::Use::Held(segment::Held {
                    by: format!("worker-{}", machine % 2),
                    layer: disk_name(&layer),
                    ..Default::default()
                })),
            }
        });
        state.list_places_anew(places);
        state
    }

    #[test]
    fn a_busy_cluster_s_view_is_made_once_for_each_change_however_many_machines_look() {
        const MACHINES: usize = 50;
        const CHANGES: usize = 10;
        let fitted = fitted();
        let mut agreed = busy_cluster(MACHINES, 5000);
        let made = Mutex::new(None);
        let builds = std::sync::atomic::AtomicUsize::new(0);
        let once = std::time::Instant::now();
        drop(from_cluster(&agreed, &fitted));
        let one_build = once.elapsed();
        let started = std::time::Instant::now();
        for change in 0..CHANGES {
            let mut places: Vec<cluster::Segment> = agreed.segments().iter().cloned().collect();
            places[change].at += 1 << 40;
            agreed.list_places_anew(places);
            let state = Arc::new(agreed.clone());
            for _ in 0..MACHINES {
                let mut made = made.lock().unwrap();
                if !made
                    .as_ref()
                    .is_some_and(|follower: &view::Follower| Arc::ptr_eq(follower.of(), &state))
                {
                    builds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    *made = Some(view::Follower::whole(
                        Arc::clone(&state),
                        virtax_cluster::lineage::Lineage::alone().version,
                        &fitted,
                        &|_, _, _| {},
                    ));
                }
                let view = made.as_ref().unwrap().view();
                assert_eq!(view.machines.len(), MACHINES);
            }
            assert_eq!(
                builds.load(std::sync::atomic::Ordering::SeqCst),
                change + 1,
                "{MACHINES} machines looking at change {change} share one view of it"
            );
        }
        println!(
            "virtax-try: {CHANGES} changes, {MACHINES} machines looking at each: {:?} a change; one build of the view {one_build:?}",
            started.elapsed() / CHANGES as u32
        );
    }

    #[test]
    #[ignore = "prints how long each part of building a worker's view takes"]
    fn what_a_worker_s_view_of_a_busy_cluster_costs() {
        let agreed = busy_cluster(50, 5000);
        let fitted = fitted();
        let time = |what: &str, mut work: Box<dyn FnMut()>| {
            let started = std::time::Instant::now();
            for _ in 0..20 {
                work();
            }
            println!("virtax-try: {what}: {:?} each", started.elapsed() / 20);
        };
        time(
            "the cluster state cloned",
            Box::new(|| drop(std::hint::black_box(agreed.clone()))),
        );
        time(
            "the worker's view built",
            Box::new(|| drop(std::hint::black_box(from_cluster(&agreed, &fitted)))),
        );
        let view = from_cluster(&agreed, &fitted);
        time(
            "the worker's view cloned",
            Box::new(|| drop(std::hint::black_box(view.clone()))),
        );
        let granted = |at: u64| cluster::Change {
            change: Some(cluster::change::Change::Reported(cluster::Reported {
                reported: Some(cluster::reported::Reported::Granted(
                    cluster::reported::Granted {
                        runs: Vec::new(),
                        granted: Some(cluster::Segment {
                            on: "storage-0".into(),
                            at,
                            r#use: None,
                        }),
                        to: disk_name("lyr_0000_b"),
                        by: "worker-0".into(),
                        also: Vec::new(),
                    },
                )),
                ..Default::default()
            })),
        };
        let pending: Vec<cluster::Change> = (0..100)
            .map(|index| granted((1 << 40) + (index << 26)))
            .collect();
        time(
            "100 pending reports applied",
            Box::new(|| {
                let mut state = agreed.clone();
                for change in &pending {
                    let _ = virtax_cluster::apply::apply_to(&mut state, change.clone());
                }
                drop(std::hint::black_box(state));
            }),
        );
    }

    /// `agreed` with `volumes` and `layers` put, each in its order.
    fn agreed_of(
        mut agreed: Agreed,
        volumes: Vec<cluster::Volume>,
        layers: Vec<cluster::StoredLayer>,
    ) -> Agreed {
        for volume in volumes {
            let Ok(_) = agreed.put::<virtax_cluster::state::Volumes>(volume);
        }
        for layer in layers {
            let Ok(_) = agreed.put::<virtax_cluster::state::Layers>(layer);
        }
        agreed
    }

    fn disk_name(name: &str) -> Option<cluster::StoredLayerName> {
        Some(cluster::StoredLayerName {
            name: Some(stored_layer_name::Name::Disk(name.into())),
        })
    }

    #[test]
    fn the_cluster_state_reads_as_the_worker_state() {
        let agreed = agreed_of(
            with_rows(
                cluster::State {
                    ..Default::default()
                },
                Vec::new(),
                vec![cluster::Making {
                    disk: "dsk_a".into(),
                    from: Some(cluster::making::From::Image("alpine".into())),
                    credentials: None,
                    digest: String::new(),
                }],
                Vec::new(),
            )
            .with_places(vec![cluster::Segment {
                on: "storage-1".into(),
                at: 0,
                r#use: Some(segment::Use::Sealed(segment::Sealed {
                    layer: disk_name("image"),
                })),
            }]),
            vec![cluster::Volume {
                name: "dsk_a".into(),
                size: 64 << 20,
                chain: vec![
                    ChainLayer {
                        layer: "image".into(),
                        is: chain_layer::Is::Frozen.into(),
                    },
                    ChainLayer {
                        layer: "live".into(),
                        is: chain_layer::Is::Live.into(),
                    },
                ],
                open: None,
                held: None,
                left: None,
            }],
            vec![cluster::StoredLayer {
                layer: disk_name("image"),
                whole: true,
                here: Vec::new(),
            }],
        );
        let mut agreed = agreed;
        for (id, size) in [("dsk_z", 1 << 20), ("dsk_a", 3 << 30)] {
            let Ok(_) = agreed.put::<virtax_cluster::state::Disks>(model::Disk {
                id: id.into(),
                size,
                ..Default::default()
            });
        }
        crate::machines_held::put(
            &mut agreed,
            cluster::Placed {
                id: "mch_a".into(),
                on: Some("worker-0".into()),
                phase: model::Phase::Stopped.into(),
                wanted: model::Phase::Running.into(),
                shape: Some(model::Shape {
                    cpus: 2,
                    memory: 256 << 20,
                    kind: model::Kind::Oci.into(),
                    devices: vec![
                        model::Device {
                            kind: Some(device::Kind::Block(model::BlockDevice {
                                name: "root".into(),
                                disk: "dsk_a".into(),
                                mount_at: None,
                            })),
                        },
                        model::Device {
                            kind: Some(device::Kind::Net(model::NetDevice {
                                scope: None,
                                name: "eth0".into(),
                                network: "net_a".into(),
                                address: Some("10.64.0.2".into()),
                                egress: None,
                                names: Vec::new(),
                            })),
                        },
                    ],
                    ..Default::default()
                }),
                inside: Some(model::Inside {
                    run: Some(model::Run {
                        command: vec!["/bin/true".into()],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        let fitted = Fitted {
            kernel: "/kernel".into(),
            command_line: "plain".into(),
            firmware: None,
            inside: Some(Inside {
                assets: "/assets".into(),
                library: "init-1".into(),
            }),
            kek: None,
        };
        let state = from_cluster(&agreed, &fitted);
        let volume = &state.volumes[&VolumeName::from("dsk_a")];
        assert_eq!(volume.frozen, vec![LayerName::from("image")]);
        assert_eq!(volume.live, Some(LayerName::from("live")));
        let image = &state.layers[&LayerName::from("image")];
        assert!(image.is_whole());
        assert_eq!(image.segments.len(), 1);
        let machine = &state.machines[&MachineId::from("mch_a")];
        assert_eq!(machine.on, Some(NodeName::from("worker-0")));
        assert_eq!(
            (machine.phase, machine.wanted),
            (Phase::Stopped, Phase::Running)
        );
        assert_eq!(machine.disks[0].name, BlockName::from("boot"));
        assert_eq!(machine.shape.nets[0].address, "10.64.0.2");
        assert!(matches!(
            &machine.boot,
            Boot::Kernel { command_line, assets, .. }
                if command_line.ends_with("--library init-1") && *assets == Some(PathBuf::from("/assets"))
        ));
        assert!(machine.begin.is_some());
        assert_eq!(
            state.making[&VolumeName::from("dsk_a")].step,
            Step::Resolve(state::Image {
                image: "alpine".into(),
                size: 3 << 30,
                credentials: None,
            })
        );
    }

    /// A layer live in one volume's chain and frozen in another's is what
    /// the volume the cluster lists last says: d-b, listed first, has it
    /// live; d-a, listed after it though its name comes first, has it
    /// frozen under a live layer of its own.
    fn shared_live(first: &str, then: &str) -> Agreed {
        let link = |layer: &str, is: chain_layer::Is| ChainLayer {
            layer: layer.into(),
            is: is.into(),
        };
        let volume = |name: &str| cluster::Volume {
            name: name.into(),
            size: 64 << 20,
            chain: match name {
                "d-b" => vec![link("shared", chain_layer::Is::Live)],
                _ => vec![
                    link("shared", chain_layer::Is::Frozen),
                    link("own", chain_layer::Is::Live),
                ],
            },
            ..Default::default()
        };
        agreed_of(
            Agreed::default(),
            vec![volume(first), volume(then)],
            Vec::new(),
        )
    }

    #[test]
    fn a_layer_two_volumes_name_is_as_the_volume_listed_last_has_it_not_the_last_by_name() {
        let fitted = fitted();
        let state = from_cluster(&shared_live("d-b", "d-a"), &fitted);
        assert_eq!(
            state.layers[&LayerName::from("shared")].is,
            LayerIs::Frozen { whole: false },
            "d-a is listed last"
        );
        assert_eq!(
            state.volumes.len(),
            2,
            "the volumes of the table, not of the rest"
        );
        let state = from_cluster(&shared_live("d-a", "d-b"), &fitted);
        assert_eq!(
            state.layers[&LayerName::from("shared")].is,
            LayerIs::Live { pushed: 0 },
            "d-b is listed last"
        );
    }

    #[test]
    fn a_pending_whole_or_kept_is_known_by_what_it_reports_and_nothing_else() {
        use cluster::reported::Reported as R;
        let report = |reported: R| cluster::Change {
            change: Some(cluster::change::Change::Reported(cluster::Reported {
                reported: Some(reported),
                ..Default::default()
            })),
        };
        let own = vec![
            report(R::Whole(cluster::StoredLayerName {
                name: Some(stored_layer_name::Name::Disk("lyr_a".into())),
            })),
            report(R::Whole(cluster::StoredLayerName {
                name: Some(stored_layer_name::Name::Memory("mem_a".into())),
            })),
            report(R::Kept("pnt_a".into())),
            report(R::Frozen(cluster::reported::Frozen {
                frozen: "dsk_a".into(),
                live: "lyr_b".into(),
            })),
        ];
        for thing in [
            AnyLayer::Disk("lyr_a".into()),
            AnyLayer::Memory("mem_a".into()),
            AnyLayer::State("pnt_a".into()),
        ] {
            assert!(reports_whole_or_kept(&own, &thing), "{thing} is pending");
        }
        for thing in [
            AnyLayer::Disk("lyr_b".into()),
            AnyLayer::Disk("mem_a".into()),
            AnyLayer::State("lyr_a".into()),
            AnyLayer::Memory("pnt_a".into()),
        ] {
            assert!(!reports_whole_or_kept(&own, &thing), "{thing} is not");
        }
    }

    fn fitted() -> Fitted {
        Fitted {
            kernel: "/kernel".into(),
            command_line: String::new(),
            firmware: None,
            inside: None,
            kek: None,
        }
    }

    #[test]
    fn an_efi_machine_boots_by_the_firmware_when_the_worker_has_one() {
        let with = Fitted {
            firmware: Some("/firmware.fd".into()),
            ..fitted()
        };
        assert_eq!(
            with.boot(model::Kind::Efi.into()),
            Boot::Firmware {
                firmware: "/firmware.fd".into()
            }
        );
        assert!(matches!(
            with.boot(model::Kind::Oci.into()),
            Boot::Kernel { .. }
        ));
        assert!(matches!(
            fitted().boot(model::Kind::Efi.into()),
            Boot::Kernel { .. }
        ));
    }

    #[test]
    fn an_oci_machine_boots_quietly_from_its_assets_with_its_library() {
        let with = Fitted {
            inside: Some(Inside {
                assets: "/assets".into(),
                library: "0123abcd".into(),
            }),
            ..fitted()
        };
        assert_eq!(
            with.boot(model::Kind::Oci.into()),
            Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: "console=ttyS0 quiet panic=-1 root=/dev/pmem0 rootfstype=erofs rootflags=dax ro init=/init/root -- --library 0123abcd".into(),
                assets: Some("/assets".into()),
            }
        );
    }

    fn image_volume(name: &str, layer: &str) -> cluster::Volume {
        cluster::Volume {
            name: name.into(),
            size: 0,
            chain: vec![
                ChainLayer {
                    layer: layer.into(),
                    is: chain_layer::Is::Frozen.into(),
                },
                ChainLayer {
                    layer: format!("{name}-live"),
                    is: chain_layer::Is::Live.into(),
                },
            ],
            open: None,
            held: None,
            left: None,
        }
    }

    fn sealed(at: u64, layer: &str) -> cluster::Segment {
        cluster::Segment {
            on: "storage-1".into(),
            at,
            r#use: Some(segment::Use::Sealed(segment::Sealed {
                layer: disk_name(layer),
            })),
        }
    }

    /// The cluster's view held as tables, out of key order: a point the view
    /// holds as a point, a hidden one it holds only as taken (through the
    /// point that carries it), and one it holds not at all.
    fn held_points() -> Agreed {
        let mut agreed = taken_in(
            Agreed::from(cluster::State {
                ..Default::default()
            }),
            vec![
                cluster::PointTaken {
                    point: "mch_a.hidden".into(),
                    taken: Some(cluster::Taken::default()),
                    kept: true,
                    ..Default::default()
                },
                cluster::PointTaken {
                    point: "pnt_c".into(),
                    ..Default::default()
                },
            ],
        );
        for id in ["pnt_c", "pnt_a"] {
            let Ok(_) = agreed.put::<Points>(model::Point {
                id: id.into(),
                of: "mch_a".into(),
                ready: id == "pnt_a",
                ..Default::default()
            });
        }
        let Ok(_) = agreed.put::<Carried>(virtax_cluster::state::CarriedPoint::new(
            "pnt_b".to_owned(),
            "mch_a.hidden".to_owned(),
        ));
        agreed
    }

    #[test]
    fn what_the_view_says_of_a_point_is_read_from_its_points_and_what_was_taken() {
        let agreed = held_points();
        let facts = |point: &str| facts_of(&agreed, &PointId::from(point));
        assert_eq!(
            facts("pnt_a"),
            Some(crate::cluster::PointFacts {
                taken: false,
                kept_in_pool: false,
            })
        );
        assert_eq!(
            facts("pnt_b"),
            Some(crate::cluster::PointFacts {
                taken: true,
                kept_in_pool: true,
            }),
            "known through the hidden point it carries"
        );
        assert_eq!(
            facts("pnt_c"),
            Some(crate::cluster::PointFacts {
                taken: false,
                kept_in_pool: false,
            })
        );
        assert_eq!(facts("pnt_none"), None);
    }

    #[test]
    fn the_worker_s_points_are_the_points_the_view_holds() {
        let state = from_cluster(&held_points(), &fitted());
        let ready: Vec<(&str, bool)> = ["pnt_a", "pnt_c"]
            .iter()
            .map(|id| (*id, state.points[&PointId::from(*id)].ready))
            .collect();
        assert_eq!(ready, [("pnt_a", true), ("pnt_c", false)]);
    }

    /// A memory layer that two rows of what was taken name with other sizes
    /// has the size of the last row in the order the state holds them: at
    /// rules 5, by key.
    #[test]
    fn a_memory_layer_named_twice_has_the_size_the_last_row_held_gives() {
        let row = |point: &str, size: u64| cluster::PointTaken {
            point: point.into(),
            taken: Some(cluster::Taken {
                memory: vec![cluster::MemoryRegion {
                    at: 0,
                    size,
                    layers: vec!["mem_x".into()],
                }],
                disks: Vec::new(),
            }),
            ..Default::default()
        };
        let agreed = taken_in(
            agreed_of(
                Agreed::from(cluster::State {
                    rules: 5,
                    ..Default::default()
                }),
                Vec::new(),
                vec![cluster::StoredLayer {
                    layer: Some(cluster::StoredLayerName {
                        name: Some(stored_layer_name::Name::Memory("mem_x".into())),
                    }),
                    ..Default::default()
                }],
            ),
            vec![row("pnt_b", 10 << 20), row("pnt_a", 20 << 20)],
        );
        let state = from_cluster(&agreed, &fitted());
        assert_eq!(state.memory[&MemoryLayerName::from("mem_x")].size, 10 << 20);
    }

    #[test]
    fn a_point_s_state_keeps_its_segments_and_takes_more() {
        let state_of = |point: &str| {
            Some(cluster::StoredLayerName {
                name: Some(stored_layer_name::Name::State(point.into())),
            })
        };
        let mut agreed = taken_in(
            Agreed::from_ordered(
                cluster::State {
                    ..Default::default()
                },
                vec![cluster::Segment {
                    on: "storage-1".into(),
                    at: 0,
                    r#use: Some(segment::Use::Sealed(segment::Sealed {
                        layer: state_of("pnt_a"),
                    })),
                }],
            ),
            vec![cluster::PointTaken {
                point: "pnt_a".into(),
                kept: true,
                ..Default::default()
            }],
        );
        crate::machines_held::put(
            &mut agreed,
            cluster::Placed {
                id: "mch_a".into(),
                from: Some("pnt_a".into()),
                ..Default::default()
            },
        );
        let mut state = from_cluster(&agreed, &fitted());
        let point = PointId::from("pnt_a");
        assert_eq!(state.state_segments(&point).unwrap().len(), 1);
        state.pools = vec![Stretch {
            on: "storage-1".into(),
            from: 0,
            to: 4 * state.segment,
        }];
        let placed = state
            .grant(&AnyLayer::State(point.clone()), &NodeName::from("worker-1"))
            .unwrap();
        assert_ne!(placed.at, 0);
        assert_eq!(state.state_segments(&point).unwrap().len(), 2);
    }

    fn with_regions(
        mut agreed: Agreed,
        regions: impl IntoIterator<Item = (&'static str, u64, u64, u64, &'static str)>,
    ) -> Agreed {
        for (machine, ordinal, at, size, layer) in regions {
            let Ok(_) =
                agreed.put::<virtax_cluster::state::Regions>(virtax_cluster::state::Region {
                    ordinal,
                    region: cluster::MachineRegion {
                        machine: machine.into(),
                        at,
                        size,
                        layers: vec![layer.into()],
                    },
                });
        }
        agreed
    }

    fn memory_layer(name: &str) -> cluster::StoredLayer {
        cluster::StoredLayer {
            layer: Some(cluster::StoredLayerName {
                name: Some(stored_layer_name::Name::Memory(name.into())),
            }),
            whole: true,
            here: Vec::new(),
        }
    }

    #[test]
    fn a_memory_layer_a_machine_s_region_names_has_the_region_s_size() {
        let agreed = with_regions(
            agreed_of(
                crate::machines_held::with(
                    cluster::State {
                        ..Default::default()
                    },
                    vec![cluster::Placed {
                        id: "mch_a".into(),
                        ..Default::default()
                    }],
                ),
                Vec::new(),
                vec![memory_layer("mem_a"), memory_layer("mem_b")],
            ),
            [
                ("mch_a", 0, 0, 1 << 30, "mem_a"),
                ("mch_a", 1, 1 << 30, 1 << 29, "mem_b"),
            ],
        );
        let state = from_cluster(&agreed, &fitted());
        assert_eq!(state.memory[&MemoryLayerName::from("mem_a")].size, 1 << 30);
        assert_eq!(state.memory[&MemoryLayerName::from("mem_b")].size, 1 << 29);
    }

    #[test]
    fn each_machine_here_has_only_its_own_regions_in_their_order() {
        let agreed = with_regions(
            crate::machines_held::with(
                cluster::State {
                    ..Default::default()
                },
                vec![
                    cluster::Placed {
                        id: "mch_a".into(),
                        ..Default::default()
                    },
                    cluster::Placed {
                        id: "mch_b".into(),
                        ..Default::default()
                    },
                ],
            ),
            [
                ("mch_b", 0, 0, 1 << 20, "mem_b0"),
                ("mch_a", 0, 1 << 30, 1 << 20, "mem_a0"),
                ("mch_a", 1, 0, 1 << 21, "mem_a1"),
            ],
        );
        let state = from_cluster(&agreed, &fitted());
        let regions = |machine: &str| -> Vec<(u64, u64, Vec<MemoryLayerName>)> {
            state.machines[&MachineId::from(machine)]
                .regions
                .iter()
                .map(|region| (region.at, region.size, region.layers.clone()))
                .collect()
        };
        assert_eq!(
            regions("mch_a"),
            [
                (1 << 30, 1 << 20, vec![MemoryLayerName::from("mem_a0")]),
                (0, 1 << 21, vec![MemoryLayerName::from("mem_a1")]),
            ]
        );
        assert_eq!(
            regions("mch_b"),
            [(0, 1 << 20, vec![MemoryLayerName::from("mem_b0")])]
        );
    }

    #[test]
    fn a_point_a_move_took_is_known_here_so_that_its_state_can_be_kept() {
        let mut agreed = taken_in(
            Agreed::from(cluster::State {
                ..Default::default()
            }),
            vec![
                cluster::PointTaken {
                    point: "mch_a.18ed".into(),
                    ..Default::default()
                },
                cluster::PointTaken {
                    point: "mch_gone.18ed".into(),
                    ..Default::default()
                },
            ],
        );
        crate::machines_held::put(
            &mut agreed,
            cluster::Placed {
                id: "mch_a".into(),
                ..Default::default()
            },
        );
        let state = from_cluster(&agreed, &fitted());
        let moving = &state.points[&PointId::from("mch_a.18ed")];
        assert_eq!(moving.of, MachineId::from("mch_a"));
        assert_eq!(moving.kept, Kept::WhileMoving);
        assert!(state.state_segments(&PointId::from("mch_a.18ed")).is_ok());
        assert!(
            !state.points.contains_key(&PointId::from("mch_gone.18ed")),
            "a point of no machine the cluster has is not known here"
        );
    }

    #[test]
    fn a_hidden_point_is_tied_to_the_first_machine_made_that_carries_on_from_it() {
        let from = |id: &str| cluster::Placed {
            id: id.into(),
            from: Some("pnt_a".into()),
            ..Default::default()
        };
        let agreed = taken_in(
            crate::machines_held::with(
                cluster::State {
                    ..Default::default()
                },
                vec![from("mch_z"), from("mch_a")],
            ),
            vec![cluster::PointTaken {
                point: "pnt_a".into(),
                ..Default::default()
            }],
        );
        let state = from_cluster(&agreed, &fitted());
        let tied = &state.points[&PointId::from("pnt_a")];
        assert_eq!(
            tied.of,
            MachineId::from("mch_z"),
            "made first, not the lowest id"
        );
        assert_eq!(tied.kept, Kept::ForTheMachineAlone);
    }

    #[test]
    fn the_machine_at_an_address_here_is_the_first_by_key_with_a_net_at_it() {
        let at = |id: &str, on: &str, address: &str| cluster::Placed {
            id: id.into(),
            on: Some(on.into()),
            shape: Some(model::Shape {
                devices: vec![model::Device {
                    kind: Some(device::Kind::Net(model::NetDevice {
                        name: "eth0".into(),
                        address: Some(address.into()),
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            }),
            ..Default::default()
        };
        let agreed = crate::machines_held::with(
            cluster::State {
                rules: 5,
                ..Default::default()
            },
            vec![
                at("mch_x", "worker-1", "10.64.0.9"),
                at("mch_z", "worker-0", "10.64.0.9"),
                at("mch_a", "worker-0", "10.64.0.9"),
            ],
        );
        let here = NodeName::from("worker-0");
        assert_eq!(
            super::placed_at(&agreed, &here, "10.64.0.9").map(|placed| placed.id),
            Some(String::from("mch_a")),
            "on this worker, the first by key"
        );
        assert_eq!(super::placed_at(&agreed, &here, "10.64.0.8"), None);
    }

    #[test]
    fn a_segment_the_cluster_holds_for_something_gone_is_never_granted_again() {
        let held = |at: u64, point: &str| cluster::Segment {
            on: "storage-1".into(),
            at,
            r#use: Some(segment::Use::Held(segment::Held {
                by: "worker-1".into(),
                layer: Some(cluster::StoredLayerName {
                    name: Some(stored_layer_name::Name::State(point.into())),
                }),
                ..Default::default()
            })),
        };
        let machine = cluster::Placed {
            id: "mch_a".into(),
            from: Some("pnt_a".into()),
            ..Default::default()
        };
        let mut agreed = taken_in(
            Agreed::from(cluster::State {
                ..Default::default()
            }),
            vec![cluster::PointTaken {
                point: "pnt_a".into(),
                ..Default::default()
            }],
        );
        crate::machines_held::put(&mut agreed, machine.clone());
        let segment = from_cluster(&agreed, &fitted()).segment;
        let taken = agreed.table::<PointsTaken>().in_order().cloned().collect();
        let mut agreed = taken_in(
            Agreed::from_ordered(
                cluster::State {
                    ..agreed.into_rest()
                },
                vec![held(0, "pnt_gone"), held(segment, "pnt_a")],
            ),
            taken,
        );
        crate::machines_held::put(&mut agreed, machine);
        let mut state = from_cluster(&agreed, &fitted());
        state.pools = vec![Stretch {
            on: "storage-1".into(),
            from: 0,
            to: 3 * segment,
        }];
        let placed = state
            .grant(
                &AnyLayer::State("pnt_a".into()),
                &NodeName::from("worker-1"),
            )
            .unwrap();
        assert_eq!(placed.at, 2 * segment);
        assert!(matches!(
            state.grant(
                &AnyLayer::State("pnt_a".into()),
                &NodeName::from("worker-1")
            ),
            Err(Refused::PoolFull)
        ));
    }

    #[test]
    fn a_report_is_proposed_with_who_sent_it_and_its_place_in_their_order() {
        let reported = cluster::Reported {
            reported: Some(cluster::reported::Reported::Kept("pnt_a".into())),
            ..Default::default()
        };
        let Some(cluster::change::Change::Reported(sent)) =
            stamped(&reported, &NodeName::from("worker-1"), 1_700, 42).change
        else {
            panic!("a report");
        };
        assert_eq!(
            (sent.by.as_str(), sent.incarnation, sent.sequence),
            ("worker-1", 1_700, 42)
        );
        assert_eq!(sent.reported, reported.reported);
    }

    #[test]
    fn a_segment_listed_twice_is_answered_once() {
        let agreed = agreed_of(
            Agreed::from_ordered(
                cluster::State {
                    ..Default::default()
                },
                vec![sealed(0, "image"), sealed(64, "image"), sealed(0, "image")],
            ),
            vec![image_volume("dsk_a", "image")],
            vec![cluster::StoredLayer {
                layer: disk_name("image"),
                whole: true,
                here: Vec::new(),
            }],
        );
        let state = from_cluster(&agreed, &fitted());
        let (_, segments) = state.volume(&VolumeName::from("dsk_a")).unwrap();
        assert_eq!(segments.len(), 2);
    }

    const DIGEST: &str = "sha256:a3ed95caeb02ffe68cdd9fd84406680ae93d633cb16422d00e8a7c22955b46d4";

    fn from_image(disk: &str, digest: &str) -> cluster::Making {
        cluster::Making {
            disk: disk.into(),
            from: Some(cluster::making::From::Image("alpine".into())),
            credentials: None,
            digest: digest.into(),
        }
    }

    fn image_layer(layer: &str, maker: &str) -> cluster::ImageLayer {
        cluster::ImageLayer {
            digest: DIGEST.into(),
            generation: 1,
            layer: layer.into(),
            maker: maker.into(),
            ..Default::default()
        }
    }

    fn only_live(name: &str) -> cluster::Volume {
        cluster::Volume {
            name: name.into(),
            size: 0,
            chain: vec![ChainLayer {
                layer: format!("{name}-live"),
                is: chain_layer::Is::Live.into(),
            }],
            open: None,
            held: None,
            left: None,
        }
    }

    fn alpine() -> state::Image {
        state::Image {
            image: "alpine".into(),
            size: 0,
            credentials: None,
        }
    }

    fn worker_member(
        name: &str,
        health: cluster::Health,
        membership: cluster::Membership,
    ) -> cluster::Member {
        cluster::Member {
            node: Some(cluster::Learner {
                kind: Some(cluster::learner::Kind::Worker(cluster::Worker {
                    name: name.to_owned(),
                    at: String::new(),
                })),
            }),
            membership: membership.into(),
            health: health.into(),
            ..Default::default()
        }
    }

    #[test]
    fn the_maker_stays_the_maker_when_it_is_called_dead_and_changes_only_once_it_has_left() {
        use cluster::{Health, Membership};
        let mut members = vec![
            worker_member("worker-1", Health::Alive, Membership::Serving),
            worker_member("worker-0", Health::Alive, Membership::Serving),
        ];
        assert_eq!(maker(&members), Some("worker-0"));
        members[1].health = Health::Dead.into();
        assert_eq!(
            maker(&members),
            Some("worker-0"),
            "a worker called dead keeps the making it began"
        );
        members[1].membership = Membership::Draining.into();
        assert_eq!(maker(&members), Some("worker-0"), "so does one draining");
        members.remove(1);
        assert_eq!(
            maker(&members),
            Some("worker-1"),
            "the making passes on once the maker has left"
        );
        members.push(cluster::Member {
            node: Some(cluster::Learner {
                kind: Some(cluster::learner::Kind::Ingress(Default::default())),
            }),
            ..Default::default()
        });
        assert_eq!(
            maker(&members),
            Some("worker-1"),
            "an ingress node never makes"
        );
    }

    #[test]
    fn an_unresolved_disk_is_resolved_the_maker_makes_by_the_digest_and_the_others_wait() {
        let agreed = agreed_of(
            with_rows(
                cluster::State {
                    ..Default::default()
                },
                vec![image_layer("image-a3ed-1", "dsk_maker")],
                vec![
                    from_image("dsk_new", ""),
                    from_image("dsk_maker", DIGEST),
                    from_image("dsk_waiting", DIGEST),
                ],
                Vec::new(),
            ),
            vec![
                only_live("dsk_new"),
                image_volume("dsk_maker", "image-a3ed-1"),
                image_volume("dsk_waiting", "image-a3ed-1"),
            ],
            Vec::new(),
        );

        let state = from_cluster(&agreed, &fitted());

        let step = |disk: &str| state.making[&VolumeName::from(disk)].step.clone();
        assert_eq!(step("dsk_new"), Step::Resolve(alpine()));
        assert_eq!(
            step("dsk_maker"),
            Step::Make {
                source: Source::Image {
                    image: alpine(),
                    digest: DIGEST.into(),
                },
                layer: "image-a3ed-1".into(),
                before: state::Before::Nothing,
            }
        );
        assert_eq!(step("dsk_waiting"), Step::Wait);
        assert_eq!(state.images, [LayerName::from("image-a3ed-1")].into());
    }

    #[test]
    fn a_resolved_disk_whose_image_layer_nobody_makes_fails_with_a_reason() {
        let agreed = agreed_of(
            with_rows(
                cluster::State {
                    ..Default::default()
                },
                vec![image_layer("image-a3ed-1", "dsk_removed")],
                vec![
                    from_image("dsk_orphan", DIGEST),
                    from_image("dsk_lost", "sha256:b4fe"),
                ],
                Vec::new(),
            ),
            vec![
                image_volume("dsk_orphan", "image-a3ed-1"),
                image_volume("dsk_lost", "image-b4fe-1"),
            ],
            Vec::new(),
        );

        let state = from_cluster(&agreed, &fitted());

        let step = |disk: &str| state.making[&VolumeName::from(disk)].step.clone();
        assert!(matches!(step("dsk_orphan"), Step::Fail(why) if why.contains("dsk_removed")));
        assert!(matches!(step("dsk_lost"), Step::Fail(why) if why.contains("no layer")));
    }

    #[test]
    fn what_was_made_before_is_read_from_the_image_layers_in_the_state() {
        let says = model::ImageSays {
            image: "alpine".into(),
            args: vec!["/bin/sh".into()],
            ..Default::default()
        };
        let made = cluster::ImageLayer {
            made: true,
            size: 11 << 30,
            says: Some(says.clone()),
            ..image_layer("image-made-1", "dsk_made")
        };
        let held = |at: u64, layer: &str| cluster::Segment {
            on: "storage-1".into(),
            at,
            r#use: Some(segment::Use::Held(segment::Held {
                by: "worker-0".into(),
                layer: disk_name(layer),
                ..Default::default()
            })),
        };
        let whole = |layer: &str| cluster::StoredLayer {
            layer: disk_name(layer),
            whole: true,
            here: Vec::new(),
        };
        let agreed = agreed_of(
            with_rows(
                cluster::State {
                    ..Default::default()
                },
                vec![
                    made,
                    cluster::ImageLayer {
                        digest: "sha256:unsized".into(),
                        ..image_layer("image-unsized-1", "dsk_unsized")
                    },
                    cluster::ImageLayer {
                        digest: "sha256:half".into(),
                        ..image_layer("image-half-1", "dsk_half")
                    },
                ],
                vec![
                    from_image("dsk_made", DIGEST),
                    from_image("dsk_unsized", "sha256:unsized"),
                    from_image("dsk_half", "sha256:half"),
                ],
                Vec::new(),
            )
            .with_places(vec![
                sealed(0, "image-made-1"),
                sealed(64, "image-unsized-1"),
                held(128, "image-half-1"),
            ]),
            vec![
                image_volume("dsk_made", "image-made-1"),
                image_volume("dsk_unsized", "image-unsized-1"),
                image_volume("dsk_half", "image-half-1"),
            ],
            vec![whole("image-made-1"), whole("image-unsized-1")],
        );

        let state = from_cluster(&agreed, &fitted());

        let before = |disk: &str| match &state.making[&VolumeName::from(disk)].step {
            Step::Make { before, .. } => before.clone(),
            other => panic!("{disk} is {other:?}"),
        };
        assert_eq!(
            before("dsk_made"),
            state::Before::Whole {
                size: 11 << 30,
                says: Some(prost::Message::encode_to_vec(&says)),
            }
        );
        assert_eq!(before("dsk_unsized"), state::Before::Unsized);
        assert_eq!(before("dsk_half"), state::Before::Half);
    }

    #[test]
    fn a_refused_digest_fails_its_disk_with_the_refusal_and_nothing_else_is_followed_up() {
        use cluster::reported::Reported as R;
        use virtax_cluster::apply::{Answer, Outcome, Refusal};
        let reported = |reported: R| cluster::Change {
            change: Some(cluster::change::Change::Reported(cluster::Reported {
                reported: Some(reported),
                ..Default::default()
            })),
        };
        let resolved = reported(R::Resolved(cluster::reported::Resolved {
            disk: "dsk_a".into(),
            digest: "sha256:ab".into(),
        }));
        let refused = Outcome::Refused(Refusal {
            code: tonic::Code::InvalidArgument as i32,
            reason: "malformed: an image digest, such as sha256:<64 hex digits>".into(),
            detail_type: String::new(),
            detail: Vec::new(),
        });
        let done = Outcome::Done(Answer {
            type_name: String::new(),
            bytes: Vec::new(),
        });

        assert_eq!(
            after_refusal(&resolved, Some(&refused)),
            Some(reported(R::Failed(cluster::reported::Failed {
                failed: "dsk_a".into(),
                why: "the cluster refused the image's digest sha256:ab: malformed: an image digest, such as sha256:<64 hex digits>".into(),
            })))
        );
        assert_eq!(after_refusal(&resolved, Some(&done)), None);
        assert_eq!(after_refusal(&resolved, None), None);
        let failed = reported(R::Failed(cluster::reported::Failed {
            failed: "dsk_a".into(),
            why: "gone".into(),
        }));
        assert_eq!(after_refusal(&failed, Some(&refused)), None);
    }

    #[test]
    fn a_worker_says_the_overcommit_ratio_its_own_configuration_gives_and_two_unless_given() {
        let own = |line: &str| -> anyhow::Result<virtax_cluster::Overcommit> {
            let configuration: virtax_cluster::Configuration = toml::from_str(&format!(
                r#"
                [common]
                controls = [{{ name = "ctl-0", at = "127.0.0.1" }}]
                kek = "a test kek"
                node_key = "a test node key"

                [own]
                name = "worker-0"
                at = "127.0.0.1"
                {line}
                "#
            ))?;
            Ok(configuration.own.overcommit)
        };
        let said = |overcommit| {
            usage_request(
                &NodeName::from("worker-0"),
                &Usage {
                    load: 0.0,
                    cpu: 0.0,
                    memory: 0.0,
                    cpus: 8,
                    memory_total: 32 << 30,
                    memory_in_use: None,
                    memory_reclaimable: None,
                    memory_put_away: None,
                    put_away_room: None,
                    disk: None,
                    disk_used: None,
                    disk_unpushed: None,
                    disk_cached: None,
                },
                overcommit,
                &[],
                &BTreeMap::new(),
            )
            .usage
            .and_then(|usage| usage.overcommit)
            .and_then(|overcommit| overcommit.most)
        };
        use cluster::overcommit::Most;
        assert_eq!(
            said(own("overcommit = 4.0").unwrap()),
            Some(Most::Times(4.0))
        );
        assert_eq!(said(own("overcommit = 4").unwrap()), Some(Most::Times(4.0)));
        assert_eq!(said(own("").unwrap()), Some(Most::Times(2.0)));
        assert_eq!(
            said(own("overcommit = \"disabled\"").unwrap()),
            Some(Most::Disabled(true))
        );
        assert!(own("overcommit = 0.5").is_err(), "below 1 refuses to start");
        assert!(
            own("overcommit = \"off\"").is_err(),
            "another word refuses to start"
        );
    }

    #[test]
    fn every_usage_report_carries_the_workers_stretches_of_the_pool_and_the_segment_size() {
        let usage = usage_request(
            &NodeName::from("worker-0"),
            &Usage {
                load: 0.0,
                cpu: 0.0,
                memory: 0.0,
                cpus: 8,
                memory_total: 32 << 30,
                memory_in_use: None,
                memory_reclaimable: None,
                memory_put_away: None,
                put_away_room: None,
                disk: None,
                disk_used: None,
                disk_unpushed: None,
                disk_cached: None,
            },
            virtax_cluster::Overcommit::default(),
            &[Stretch {
                on: "storage-2".into(),
                from: 0,
                to: 4 << 40,
            }],
            &BTreeMap::from([("storage-2".to_owned(), 8 << 40)]),
        )
        .usage
        .expect("a usage");
        assert_eq!(
            usage.pool,
            [cluster::PoolStretch {
                pool: "storage-2".into(),
                from: 0,
                to: 4 << 40,
            }]
        );
        assert_eq!(usage.segment, virtax_storage::engine::SEGMENT);
        assert_eq!(
            usage.volumes,
            [cluster::PoolSeen {
                pool: "storage-2".into(),
                size: 8 << 40,
            }],
            "each worker says the sizes its own storage server told it"
        );
    }

    #[tokio::test]
    async fn a_worker_s_usage_reaches_the_control_node_with_its_name_and_key() {
        let [_, b, c, _] = virtax_program::testing::loopback().octets();
        let at = std::net::Ipv4Addr::new(127, b, c, 201);
        let configuration: virtax_cluster::Configuration = toml::from_str(&format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{at}" }}]
            kek = "a test kek"
            node_key = "a test node key"

            [own]
            name = "worker-0"
            at = "127.0.0.1"
            "#
        ))
        .unwrap();
        let control = virtax_cluster::Cluster::new(
            virtax_cluster::Node::Control(configuration.common.controls[0].clone()),
            configuration.common.clone(),
        )
        .unwrap();
        let usages = control.usage().clone();
        let stop = tokio_util::sync::CancellationToken::new();
        let serving = {
            let (nodes, stop) = (control.nodes(), stop.clone());
            tokio::spawn(async move {
                virtax_program::serve_tcp(
                    tonic::transport::Server::builder().add_service(nodes),
                    std::net::SocketAddr::new(at.into(), virtax_cluster::ports::NODES),
                    stop,
                )
                .await
            })
        };
        let keep = tempfile::tempdir().unwrap();
        let real = Real::start(
            virtax_cluster::Node::Learner(virtax_cluster::Learner::Worker(
                virtax_cluster::Worker {
                    name: configuration.own.name.clone(),
                    at: configuration.own.at.clone(),
                },
            )),
            configuration.common.clone(),
            keep.path(),
            Vec::new(),
            fitted(),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        real.usage(Usage {
            load: 0.5,
            cpu: 0.25,
            memory: 0.75,
            cpus: 8,
            memory_total: 32 << 30,
            memory_in_use: Some(24 << 30),
            memory_reclaimable: Some(600 << 30),
            memory_put_away: Some(3 << 30),
            put_away_room: Some(61 << 30),
            disk: Some(900 << 30),
            disk_used: Some(300 << 30),
            disk_unpushed: Some(2 << 30),
            disk_cached: Some(200 << 30),
        })
        .await;
        let sent = usages.lock().unwrap().get("worker-0").copied();
        assert_eq!(
            sent,
            Some(Usage {
                load: 0.5,
                cpu: 0.25,
                memory: 0.75,
                cpus: 8,
                memory_total: 32 << 30,
                memory_in_use: Some(24 << 30),
                memory_reclaimable: Some(600 << 30),
                memory_put_away: Some(3 << 30),
                put_away_room: Some(61 << 30),
                disk: Some(900 << 30),
                disk_used: Some(300 << 30),
                disk_unpushed: Some(2 << 30),
                disk_cached: Some(200 << 30),
            })
        );
        stop.cancel();
        let _ = serving.await;
    }

    #[tokio::test]
    async fn a_worker_says_what_its_build_applies_to_the_control_node_as_it_starts() {
        let [_, b, c, _] = virtax_program::testing::loopback().octets();
        let at = std::net::Ipv4Addr::new(127, b, c, 202);
        let configuration: virtax_cluster::Configuration = toml::from_str(&format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{at}" }}]
            kek = "a test kek"
            node_key = "a test node key"

            [own]
            name = "worker-0"
            at = "127.0.0.1"
            "#
        ))
        .unwrap();
        let control = Arc::new(
            virtax_cluster::Cluster::new(
                virtax_cluster::Node::Control(configuration.common.controls[0].clone()),
                configuration.common.clone(),
            )
            .unwrap(),
        );
        let stop = tokio_util::sync::CancellationToken::new();
        let serving = {
            let (nodes, stop) = (control.nodes(), stop.clone());
            tokio::spawn(async move {
                virtax_program::serve_tcp(
                    tonic::transport::Server::builder().add_service(nodes),
                    std::net::SocketAddr::new(at.into(), virtax_cluster::ports::NODES),
                    stop,
                )
                .await
            })
        };
        let keep = tempfile::tempdir().unwrap();
        let real = Real::start(
            virtax_cluster::Node::Learner(virtax_cluster::Learner::Worker(
                virtax_cluster::Worker {
                    name: configuration.own.name.clone(),
                    at: configuration.own.at.clone(),
                },
            )),
            configuration.common.clone(),
            keep.path(),
            Vec::new(),
            fitted(),
        )
        .await
        .unwrap();
        let measuring = tokio::spawn(crate::measure::on_own_thread(
            real,
            stop.clone(),
            false,
            Arc::default(),
        ));
        let began = std::time::Instant::now();
        while control.applies_said("worker-0").is_none() && began.elapsed() < Duration::from_secs(3)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            control.applies_said("worker-0"),
            Some(virtax_cluster::APPLIES),
            "the control node hears what the worker's build applies within a moment of its start, not {} s after",
            crate::measure::EVERY.as_secs()
        );
        let told = control.usage().lock().unwrap().get("worker-0").copied();
        assert_eq!(told.map(|usage| usage.cpu), Some(0.0));
        stop.cancel();
        measuring.await.unwrap().unwrap();
        let _ = serving.await;
    }

    fn queued(reported: cluster::reported::Reported) -> Queued {
        let reported = cluster::Reported {
            reported: Some(reported),
            ..Default::default()
        };
        Queued {
            registered: vec![cluster::Change {
                change: Some(cluster::change::Change::Reported(reported.clone())),
            }],
            reported,
            done: None,
            trace: None,
        }
    }

    fn waiting_words(machine: &str, why: &str) -> Queued {
        queued(cluster::reported::Reported::Waiting(
            cluster::reported::Waiting {
                machine: machine.into(),
                why: Some(why.into()),
            },
        ))
    }

    fn disk_words(disk: &str, why: &str) -> Queued {
        queued(cluster::reported::Reported::DiskWaiting(
            cluster::reported::DiskWaiting {
                disk: disk.into(),
                why: Some(why.into()),
            },
        ))
    }

    fn here(layer: &str) -> Queued {
        queued(cluster::reported::Reported::Here(cluster::reported::Here {
            here: layer.into(),
            on: "worker-0".into(),
        }))
    }

    fn gone(layer: &str) -> Queued {
        queued(cluster::reported::Reported::Gone(cluster::reported::Gone {
            gone: layer.into(),
            on: "worker-0".into(),
        }))
    }

    fn transition(machine: &str) -> Queued {
        queued(cluster::reported::Reported::Transition(
            cluster::Transition {
                machine: machine.into(),
                to: model::Phase::Running.into(),
                on: "worker-0".into(),
            },
        ))
    }

    fn regions(machine: &str, layer: &str) -> Queued {
        queued(cluster::reported::Reported::Regions(cluster::Regions {
            machine: machine.into(),
            are: vec![cluster::MemoryRegion {
                at: 0,
                size: 1 << 30,
                layers: vec![layer.into()],
            }],
            ..Default::default()
        }))
    }

    /// Coalesces `reports` in their order, and says what is left to send and
    /// how many were forgotten.
    fn coalesced(reports: Vec<Queued>) -> (Vec<cluster::Reported>, usize) {
        let forgotten = std::cell::Cell::new(0);
        let mut waiting = std::collections::VecDeque::new();
        for report in reports {
            coalesce(&mut waiting, report, &|_| {
                forgotten.set(forgotten.get() + 1)
            });
        }
        (
            waiting.into_iter().map(|queued| queued.reported).collect(),
            forgotten.get(),
        )
    }

    #[test]
    fn a_machine_s_newer_words_take_the_place_of_its_older_ones_still_waiting() {
        let (left, forgotten) = coalesced(vec![
            waiting_words("mch_a", "first"),
            transition("mch_b"),
            waiting_words("mch_b", "other"),
            waiting_words("mch_a", "latest"),
        ]);
        assert_eq!(
            left,
            vec![
                waiting_words("mch_a", "latest").reported,
                transition("mch_b").reported,
                waiting_words("mch_b", "other").reported,
            ]
        );
        assert_eq!(forgotten, 1);
    }

    #[test]
    fn a_disk_s_newer_words_take_the_place_of_its_older_ones_still_waiting() {
        let (left, forgotten) = coalesced(vec![
            disk_words("dsk_a", "first"),
            disk_words("dsk_b", "other"),
            disk_words("dsk_a", "latest"),
        ]);
        assert_eq!(
            left,
            vec![
                disk_words("dsk_a", "latest").reported,
                disk_words("dsk_b", "other").reported,
            ]
        );
        assert_eq!(forgotten, 1);
    }

    #[test]
    fn a_layer_gone_before_its_being_here_was_sent_cancels_both() {
        let (left, forgotten) = coalesced(vec![here("lyr_a"), transition("mch_a"), gone("lyr_a")]);
        assert_eq!(left, vec![transition("mch_a").reported]);
        assert_eq!(forgotten, 2);
        let (left, forgotten) = coalesced(vec![here("lyr_b"), gone("lyr_a")]);
        assert_eq!(
            left,
            vec![here("lyr_b").reported, gone("lyr_a").reported],
            "a gone of another layer, or one whose here was sent already, is sent"
        );
        assert_eq!(forgotten, 0);
    }

    #[test]
    fn regions_facts_and_what_someone_waits_on_keep_their_place() {
        let (left, forgotten) = coalesced(vec![
            regions("mch_a", "lyr_1"),
            transition("mch_a"),
            regions("mch_a", "lyr_2"),
            transition("mch_a"),
        ]);
        assert_eq!(left.len(), 4, "every one is sent, in its order");
        assert_eq!(forgotten, 0);
        let (answer, _) = tokio::sync::oneshot::channel();
        let awaited = Queued {
            done: Some(answer),
            ..waiting_words("mch_a", "someone waits on this")
        };
        let (left, forgotten) = coalesced(vec![awaited, waiting_words("mch_a", "later")]);
        assert_eq!(left.len(), 2, "what someone waits on is not replaced");
        assert_eq!(forgotten, 0);
    }
}

#[cfg(test)]
mod room_said_tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    #[derive(Clone, Default)]
    struct Kept(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Kept {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Kept {
        type Writer = Kept;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// An answer to a storage server's ask for room says how long it took
    /// and whether the free places were counted again, only when it took
    /// over a millisecond.
    #[test]
    fn a_long_answer_for_room_says_how_long_and_whether_it_counted_again() {
        let kept = Kept::default();
        let _logs = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(kept.clone())
                .finish(),
        );
        super::say_room_counted(Duration::from_micros(400), true);
        assert!(
            kept.0.lock().unwrap().is_empty(),
            "a quick answer says nothing"
        );
        super::say_room_counted(Duration::from_millis(3), true);
        let logged = String::from_utf8(kept.0.lock().unwrap().clone()).unwrap();
        assert!(
            logged.contains("took_us=3000") && logged.contains("counted=true"),
            "{logged}"
        );
    }
}
