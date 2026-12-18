use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, anyhow, bail};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use virtax_machine::proto as machine;
use virtax_vmm as vmm;

use crate::cluster::Cluster;
use crate::config::Paths;
use crate::link::{Heard, Link, LocalLayer, Order, SeenFile};
use crate::maker::{ClusterHooks, Maker, Readability};
use crate::memory::{Memory, Outcome, Received};
use crate::names::*;
use crate::state::{
    Before, Boot, Change, Disk, Image, Kept, Machine, Phase, Point, Region, Saved, Source, State,
    Step, Taken,
};
use crate::vmm::{Orders, Processes};
use crate::waiting;

const TICK: Duration = Duration::from_secs(5);
const ASKING: Duration = Duration::from_secs(2);
const FREEZING: Duration = Duration::from_secs(30);
/// How long a capture, a hibernation or a move through a point waits, before
/// it holds the machine, for the storage server to say what it writes each
/// of the machine's disks to, as it does to a worker that opens the link.
pub(crate) const TOLD_WARM: Duration = Duration::from_secs(10);
const SAVING: Duration = Duration::from_secs(600);
const BRINGING: Duration = Duration::from_secs(600);
const LETTING_GO: Duration = Duration::from_secs(10);
const WARMING: Duration = Duration::from_secs(120);
const DROPPING: Duration = Duration::from_secs(60);
/// How long letting disks go waits for the storage server to say, on a new
/// link, whether it holds a volume until it is resumed.
const SERVER_SAYS: Duration = Duration::from_secs(10);
/// How long a moved machine's run waits for it to run here.
const RUNNING_HERE: Duration = Duration::from_secs(10);
/// How long a worker a machine's pages come to waits for the layers the
/// pool has of its memory to be brought before it makes its regions.
/// How long a moved machine's carry-on is kept for its run's answer to tell.
const ARRIVALS: Duration = Duration::from_secs(60);
/// The longest a carry-on waits for the first word of the vmm kept for a
/// coming machine being built ahead; a decision taken while it is still
/// being built is that it failed.
const FIRST_WORD: Duration = Duration::from_secs(2);
/// The longest one call building the vmm kept for a coming machine ahead
/// may take: only against a vmm that never answers, since the time a build
/// takes follows the length of the machine's assets and the host's load,
/// and no carry-on waits for it.
const BUILDING_AHEAD: Duration = Duration::from_secs(30);
const RECEIVING: Duration = Duration::from_secs(60);
/// How long a call of a round's pages may bring no chunk before it fails,
/// saying so.
#[cfg(not(test))]
const CHUNK_BOUND: Duration = Duration::from_secs(10);
#[cfg(test)]
const CHUNK_BOUND: Duration = Duration::from_secs(2);
/// How long a worker a machine is handed over to waits for its view to have
/// the machine's point kept, to bring its state ahead of the agreed move.
const FETCHING_AHEAD: Duration = Duration::from_secs(10);
/// How long a worker getting ready for a move waits for the assets of the
/// machine from the worker it moves from: well within the second the rounds
/// wait for the vmm built ahead once they would end, for the tens of
/// megabytes an image is.
const FETCHING_ASSETS: Duration = Duration::from_secs(5);
/// The most a machine's assets brought from another worker may be: an image
/// is around a hundred megabytes, holes included.
const FETCHED_MOST: u64 = 1 << 30;
const FETCHING_PREFIX: &str = ".fetched.";
const FETCHING: Duration = Duration::from_secs(120);
const KNOWING: Duration = Duration::from_secs(30);
/// How long work waits for this worker's view of the cluster to show what
/// another worker, or this one a moment ago, put in the pool: a point's state
/// kept, a layer of memory whole. Below that it is a wait, said in the
/// machine's reason, not a failure.
const HANDED: Duration = Duration::from_secs(60);
#[cfg(not(test))]
const STATE_AGAIN: Duration = Duration::from_secs(30);
#[cfg(test)]
const STATE_AGAIN: Duration = Duration::from_secs(3);
const LOCAL_EVERY: Duration = Duration::from_secs(60);
const STILL_AFTER: Duration = Duration::from_secs(10);
/// The longest a machine may be held still for a move, when neither the move
/// nor the common configuration says.
const STILL_AT_MOST: Duration = Duration::from_secs(1);
/// How many of its last switches a worker counts on for the rest of the next.
const SWITCH_RESTS: usize = 8;
/// The longest rest a worker reads back before it knows its configuration's
/// stillAtMost, which then drops any longer.
const STILL_AT_MOST_KEPT: Duration = Duration::from_secs(10);
/// The longest a stop waits for the work that holds a machine still, whatever
/// span a move asked for: below the 60 s a worker's installed unit gives its
/// program to stop.
const STOP_WAITS_AT_MOST: Duration = Duration::from_secs(40);
/// How long a move asks again a worker it moves to that cannot be reached,
/// as one that is starting up, before the move is called off.
const REACHING: Duration = Duration::from_secs(5);
/// The longest the worker a machine moves to may take to say it expects it,
/// the layers it brings from the pool for it included.
#[cfg(not(test))]
const EXPECTING: Duration = Duration::from_secs(120);
#[cfg(test)]
const EXPECTING: Duration = Duration::from_secs(5);
/// The longest the worker a machine moved to may take to answer that it runs
/// it; past it, it runs it once its view shows the move.
const TELLING_RUN: Duration = Duration::from_secs(10);
/// The longest the first part of a coming machine's last waits for its
/// other parts to be laid.
#[cfg(not(test))]
const LAST_PARTS: Duration = Duration::from_secs(30);
#[cfg(test)]
const LAST_PARTS: Duration = Duration::from_secs(2);
/// How long a move's own work asks the worker its machine moved to to run
/// it, before it leaves the machine, held still with all of it, as the still
/// copy that every pass goes on asking for until that worker runs it.
#[cfg(not(test))]
pub(super) const MOVING_ON: Duration = Duration::from_secs(120);
/// How many times a move sends its machine again to a worker that lost what
/// was sent.
pub(super) const SENT_AGAIN_AT_MOST: u32 = 2;
/// How long after its switch is agreed a machine the worker it moved to does
/// not run is asked back, once that worker says it does not run it.
#[cfg(not(test))]
pub(super) const BACK_AFTER: Duration = Duration::from_secs(5);
#[cfg(test)]
pub(super) const BACK_AFTER: Duration = Duration::from_secs(1);
#[cfg(test)]
pub(super) const MOVING_ON: Duration = Duration::from_secs(2);
/// What the source says in a machine's waiting while it keeps the still copy
/// of a machine that moved and has not run where it moved to.
fn not_run_there(to: &NodeName, why: &str) -> String {
    format!(
        "it moved to {to}, which has not run it yet: this worker keeps it held still, with all of it, until {to} says it runs ({why})"
    )
}
/// The longest a move's rounds go on for its disks to be ready for the
/// switch, before it switches through a point instead.
const DISKS_READY: Duration = Duration::from_secs(60);
/// How long the rounds wait before another round while only the disks, or
/// the vmm the other worker builds ahead, hold the switch back.
const SWITCH_AGAIN: Duration = Duration::from_millis(20);
/// The longest a move's rounds go on, once they would end, for the other
/// worker to say it has built its vmm ahead, while the machine runs: past
/// that it switches through a point.
const PREPARED_WAIT: Duration = Duration::from_secs(1);
/// How long a freeze ordered for a volume open here is left to its answer
/// before the state's live layer is ordered again.
const FREEZE_ANSWERED_WITHIN: Duration = Duration::from_secs(5);
/// How long a freeze the storage server refused waits before it is ordered
/// again.
#[cfg(not(test))]
const FREEZE_REFUSED_AGAIN: Duration = Duration::from_secs(30);
#[cfg(test)]
const FREEZE_REFUSED_AGAIN: Duration = Duration::from_secs(2);

/// The longest a move's rounds go on, once they would end, for this worker's
/// view to have each of the machine's volumes open here: a view behind the
/// cluster catches up within it. Past it the switch would be refused, and the
/// move is called off before the machine is held still.
#[cfg(not(test))]
const OPEN_WAIT: Duration = Duration::from_secs(5);
#[cfg(test)]
const OPEN_WAIT: Duration = Duration::from_secs(1);
/// How often, and how many times, a machine running here whose view has one
/// of its volumes open elsewhere or nowhere has its phase reported again, so
/// that the cluster opens its volumes here as a transition does.
const HEALING_EVERY: Duration = Duration::from_secs(10);
const HEALING_TRIES: u32 = 5;
const ASK_WAITED: Duration = Duration::from_millis(250);
const LEFT_BEHIND: Duration = Duration::from_secs(3600);
/// How long a machine whose work failed waits before it is tried again,
/// after its first, second and later failures in a row. A machine with no
/// vmm here, which failed to start or wake, is left as it is after
/// [`TRIES`] failures, until what is wanted of it changes.
#[cfg(not(test))]
const AGAIN_AFTER: [Duration; 3] = [
    Duration::from_secs(5),
    Duration::from_secs(30),
    Duration::from_secs(120),
];
#[cfg(test)]
const AGAIN_AFTER: [Duration; 3] = [
    Duration::from_millis(100),
    Duration::from_millis(200),
    Duration::from_millis(400),
];
const TRIES: u32 = 4;
/// How long the storage server may say nothing at all while work waits on
/// its orders, before they are taken as lost and ordered again; a save of
/// memory says nothing until its layer is whole, so it is given longer.
/// After [`SILENCES`] of them in a row the work fails.
#[cfg(not(test))]
const SILENCE: Duration = Duration::from_secs(60);
#[cfg(not(test))]
const SILENCE_SAVING: Duration = Duration::from_secs(300);
#[cfg(test)]
const SILENCE: Duration = Duration::from_millis(300);
#[cfg(test)]
const SILENCE_SAVING: Duration = Duration::from_millis(300);
const SILENCES: u32 = 3;

/// How long a machine's disks wait for this worker's view to catch up before
/// the machine says so.
const VIEW_SAID_AFTER: Duration = Duration::from_secs(30);

/// How many layers a region of a machine's memory may have before it is
/// made shorter, when the worker's configuration does not say.
const LONGEST: usize = 8;

/// How long a machine whose layers could not be merged is left before the
/// merge is tried again.
const MERGE_AGAIN: Duration = Duration::from_secs(60);

/// The layers under a region of `id` that a merge takes: from the lowest
/// that only this machine has and that is whole in the pool, up while the
/// next one is so too; nothing when no two such lie one on the other.
fn mergeable(state: &State, id: &MachineId, under: &[MemoryLayerName]) -> Vec<MemoryLayerName> {
    let elsewhere: BTreeSet<&MemoryLayerName> = state
        .points
        .values()
        .filter_map(|point| point.taken.as_ref())
        .flat_map(|taken| taken.memory.iter().flat_map(|region| &region.layers))
        .chain(
            state
                .machines
                .iter()
                .filter(|(other, _)| *other != id)
                .flat_map(|(_, machine)| machine.regions.iter().flat_map(|region| &region.layers)),
        )
        .collect();
    let alone = |layer: &MemoryLayerName| {
        !elsewhere.contains(layer) && state.memory.get(layer).is_some_and(|found| found.whole)
    };
    under
        .split(|layer| !alone(layer))
        .find(|run| run.len() >= 2)
        .map(<[MemoryLayerName]>::to_vec)
        .unwrap_or_default()
}

/// How long a wait goes on before the machine's waiting reason says how far
/// it has got.
#[cfg(not(test))]
const SAYING_AFTER: Duration = Duration::from_secs(5);
#[cfg(test)]
const SAYING_AFTER: Duration = Duration::from_millis(200);

/// What `work` comes to. Once it has taken longer than [`SAYING_AFTER`], the
/// machine's waiting reason is what `say` gives, refreshed every second, and
/// it is cleared once the work is done.
async fn saying<T>(id: &MachineId, work: impl Future<Output = T>, say: impl Fn() -> String) -> T {
    tokio::pin!(work);
    let mut said = false;
    let mut next = tokio::time::Instant::now() + SAYING_AFTER;
    loop {
        tokio::select! {
            done = &mut work => {
                if said {
                    waiting::over(id, waiting::Source::Worker);
                }
                return done;
            }
            () = tokio::time::sleep_until(next) => {
                waiting::says(id, waiting::Source::Worker, say());
                said = true;
                next += Duration::from_secs(1);
            }
        }
    }
}

fn gib(bytes: u64) -> String {
    format!("{:.1}", bytes as f64 / f64::from(1u32 << 30))
}

/// How far a save of `layers` into the pool has got, and of how much: as
/// far as the storage server says each save has come, all of a layer once it
/// is whole, and nothing yet of one it has said nothing of.
fn saved(
    state: &State,
    memory: &dyn Memory,
    saving: &BTreeMap<MemoryLayerName, crate::link::Saving>,
    layers: &[MemoryLayerName],
) -> (u64, u64) {
    layers.iter().fold((0, 0), |(done, all), layer| {
        let held = memory.held(layer).unwrap_or(0);
        match (state.memory.get(layer), saving.get(layer)) {
            (Some(found), _) if found.whole => (done + held, all + held),
            (_, Some(said)) => (done + said.saved.min(said.of), all + said.of),
            _ => (done, all + held),
        }
    })
}

/// How far a bring of `layers` from the pool to `node` has got, and of how
/// much: what the host module holds of each so far, and all of it once the
/// layer is here.
fn brought(
    state: &State,
    memory: &dyn Memory,
    layers: &[MemoryLayerName],
    node: &NodeName,
) -> (u64, u64) {
    layers.iter().fold((0, 0), |(done, all), layer| {
        let size = state.memory.get(layer).map_or(0, |found| found.size);
        let so_far = match state.memory.get(layer) {
            Some(found) if found.here.contains(node) => size,
            _ => memory.held(layer).unwrap_or(0).min(size),
        };
        (done + so_far, all + size)
    })
}

/// How many layers the host module lets a region of memory have under it.
const MOST_LAYERS: usize = 64;

/// A freeze of a machine's memory in words: the host module refuses one
/// more layer under a region that has as many as it may have with no room
/// (ENOSPC), and that is said as what it is, never as an OS error.
fn freeze_failed(error: anyhow::Error) -> anyhow::Error {
    let too_deep = error.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::raw_os_error)
            == Some(libc::ENOSPC)
    });
    match too_deep {
        true => anyhow!(
            "its memory on this worker has {MOST_LAYERS} layers, as many as a region may have, and cannot be frozen once more"
        ),
        false => error.context("its memory on this worker cannot be frozen"),
    }
}

/// The storage server refused an order that work waited on.
#[derive(Debug, thiserror::Error)]
#[error("the storage server refused it while waiting for {what}: {why}")]
struct Refused {
    what: String,
    why: String,
}

/// How long the storage server may say nothing at all while work waits on
/// its orders: for a save or a bring of memory, which say nothing until the
/// layer is whole in the pool or here, and for anything else.
#[derive(Debug, Clone, Copy)]
pub struct Silences {
    pub any: Duration,
    pub saving: Duration,
}

impl Default for Silences {
    fn default() -> Self {
        Self {
            any: SILENCE,
            saving: SILENCE_SAVING,
        }
    }
}

pub type Sockets = Arc<RwLock<BTreeMap<MachineId, PathBuf>>>;

/// The machines whose last came straight to this worker and that it has not
/// run yet, nor failed to: what is asked of one of them waits for it.
pub type Landing = Arc<Mutex<BTreeSet<MachineId>>>;

/// What a give-up came to: the layers the module forgot, and the ones whose
/// forget it refused or that failed.
#[derive(Debug, Default)]
pub(super) struct GivenUp {
    pub(super) forgotten: BTreeSet<MemoryLayerName>,
    pub(super) refused: BTreeSet<MemoryLayerName>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldRegion {
    pub name: RegionName,
    pub at: u64,
    pub size: u64,
    pub under: Vec<MemoryLayerName>,
    pub own: MemoryLayerName,
    /// Whether the layers recorded may not be all the region stands on: a
    /// worker started again could not ask the host module what its regions
    /// are, and a hold cut before it was kept may have frozen the region
    /// behind the record's back. The region's next move sends the whole of
    /// it; its next freeze that is kept records the module's own answer and
    /// ends this.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unsure: bool,
}

impl HeldRegion {
    fn region(&self) -> Region {
        Region {
            at: self.at,
            size: self.size,
            layers: self
                .under
                .iter()
                .chain(std::iter::once(&self.own))
                .cloned()
                .collect(),
        }
    }
}

/// The whole of each of `regions` that is unsure, as runs of the machine's
/// memory: what a move sends of such a region, whatever layers it stands on.
fn unsure_whole(id: &MachineId, regions: &[HeldRegion]) -> Vec<straight::Run> {
    regions
        .iter()
        .filter(|region| region.unsure)
        .map(|region| {
            tracing::warn!(%id, region = %region.name, bytes = region.size, "a region whose layers the record may not all name is sent whole");
            straight::Run {
                at: region.at,
                len: region.size,
            }
        })
        .collect()
}

/// How a volume is let go here.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LettingGo {
    /// By this order to the storage server.
    By(Order),
    /// Not again: given up so already, or being given up.
    Already,
    /// Not yet: the storage server has not said, on its new link, what it
    /// holds and what it does not serve.
    AwaitsWord,
    /// Never, but by the removal of its machine: a disk the storage server
    /// does not serve.
    Kept,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldMachine {
    pub regions: Vec<HeldRegion>,
    pub taps: Vec<String>,
    #[serde(default)]
    pub volumes: Vec<VolumeName>,
    /// Where this worker let each disk go at the machine's last switch away,
    /// for as long as it holds the disks.
    #[serde(default)]
    pub left: Vec<(VolumeName, crate::state::LiveLeft)>,
    /// The volumes this worker's storage server has served for the machine:
    /// only those can have writes that only a store gone with it had.
    #[serde(default = "Served::by_a_build_before")]
    pub served: Served,
}

/// The volumes of a held machine its storage server served. A held file of a
/// build before keeps none, so every volume of its machines counts as
/// served: the safe side, as a KnownStore of that build named them all.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Served(Option<Vec<VolumeName>>);

impl Default for Served {
    fn default() -> Self {
        Self(Some(Vec::new()))
    }
}

impl Served {
    fn by_a_build_before() -> Self {
        Self(None)
    }

    fn has(&self, volume: &VolumeName) -> bool {
        self.0.as_ref().is_none_or(|served| served.contains(volume))
    }

    /// Adds `volumes`; says whether any was not there.
    fn add(&mut self, volumes: &[VolumeName]) -> bool {
        let Some(served) = self.0.as_mut() else {
            return false;
        };
        let before = served.len();
        for volume in volumes {
            if !served.contains(volume) {
                served.push(volume.clone());
            }
        }
        served.len() != before
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Held(BTreeMap<MachineId, HeldMachine>);

/// The nets of `wanted` with their taps under `taps`, addresses and scopes:
/// what a move, a going back and a redirect carry for each net. A net whose
/// scope names no routed network is left out, and said: it is never moved
/// or pointed anywhere under a scope guessed for it.
pub(crate) fn nets_with_scopes(
    taps: &str,
    id: &MachineId,
    wanted: &Machine,
) -> Vec<(String, std::net::Ipv4Addr, virtax_network::Scope)> {
    wanted
        .shape
        .nets
        .iter()
        .filter_map(|net| {
            let Some(scope) = crate::net::scope_of_net(net) else {
                tracing::warn!(%id, net = %net.name, "a net whose scope names no routed network is neither moved nor pointed");
                return None;
            };
            Some((
                crate::vmm::tap_name(taps, &id.0, &net.name.0),
                net.address.parse().ok()?,
                scope,
            ))
        })
        .collect()
}

impl Held {
    /// Where this worker let go each disk it still holds.
    fn left(&self) -> BTreeMap<VolumeName, crate::state::LiveLeft> {
        self.0
            .values()
            .flat_map(|held| {
                held.left
                    .iter()
                    .filter(|(volume, _)| held.volumes.contains(volume))
                    .cloned()
            })
            .collect()
    }

    /// Takes up the regions held as the host module has them: a hold cut
    /// after its freezes and before what it froze was kept (the worker
    /// stopped meanwhile) leaves each region frozen with a fresh own layer the
    /// record does not name, the own it names now frozen right under it.
    /// Each such region takes the module's own layer, and the one recorded
    /// goes on top of the layers under it, where the freeze put it, unless
    /// they name it already: so that what is read of the machine, given up or
    /// kept stands on the layers it has. It goes there without asking the
    /// module whether it still has it: a failing ask must not leave out the
    /// pages it holds, and a layer that is really gone fails the move that
    /// reads it, which is then called off. A region one freeze apart is the
    /// most a cut hold leaves: every freeze that is kept records the module's
    /// own answer. When the module cannot say what its regions are, every
    /// region held is marked unsure, and its next move sends the whole of it.
    /// Says whether the record changed.
    fn take_up(&mut self, memory: &dyn Memory) -> bool {
        if self.0.values().all(|held| held.regions.is_empty()) {
            return false;
        }
        let listed = match memory.regions() {
            Ok(Some(listed)) => listed.into_iter().collect::<BTreeMap<_, _>>(),
            Ok(None) => {
                tracing::warn!(
                    "the host module cannot list its regions: the regions held are taken up as recorded and marked unsure, so that the next move of each machine sends its whole memory; a move through its rounds could otherwise miss pages a hold cut before it was kept left in a layer the record does not name"
                );
                return self.unsure();
            }
            Err(error) => {
                tracing::error!(
                    "the host module does not list its regions: the regions held are taken up as recorded and marked unsure, so that the next move of each machine sends its whole memory; a move through its rounds could otherwise miss pages a hold cut before it was kept left in a layer the record does not name: {error:#}"
                );
                return self.unsure();
            }
        };
        let mut changed = false;
        for (id, machine) in &mut self.0 {
            for region in &mut machine.regions {
                let Some(own) = listed.get(&region.name) else {
                    // The listing goes page by page and may miss a region made
                    // or removed meanwhile: one it did not name is unsure.
                    if !std::mem::replace(&mut region.unsure, true) {
                        tracing::warn!(%id, region = %region.name, "a region held here is not among those the host module listed: it is taken up as recorded and marked unsure, so that its next move sends the whole of it");
                        changed = true;
                    }
                    continue;
                };
                if *own == region.own {
                    // Its own layer is the one recorded: no freeze came since
                    // the record, which names the layers it stands on.
                    changed |= std::mem::take(&mut region.unsure);
                    continue;
                }
                let recorded = std::mem::replace(&mut region.own, own.clone());
                if !region.under.contains(&recorded) {
                    region.under.push(recorded.clone());
                }
                tracing::warn!(%id, region = %region.name, %recorded, own = %region.own, unsure = region.unsure, "a region held here has an own layer its record did not name, as a hold cut after its freeze leaves it: it is taken up as the host module has it, the own recorded right under it");
                changed = true;
            }
        }
        changed
    }

    /// Marks every region held unsure. Says whether any was not already.
    fn unsure(&mut self) -> bool {
        let mut changed = false;
        for region in self.0.values_mut().flat_map(|held| &mut held.regions) {
            changed |= !std::mem::replace(&mut region.unsure, true);
        }
        changed
    }

    fn load(path: &Path) -> anyhow::Result<Self> {
        match path.exists() {
            true => std::fs::read(path)
                .map_err(anyhow::Error::from)
                .and_then(|read| Ok(serde_json::from_slice(&read)?))
                .with_context(|| {
                    format!(
                        "{} does not read as what this worker holds: it does not start until a person puts that file right",
                        path.display()
                    )
                }),
            false => Ok(Self::default()),
        }
    }
}

struct Running {
    socket: PathBuf,
    orders: Orders,
    phase: Phase,
    has: alter::Has,
    altered: alter::Altered,
    telling: Option<Telling>,
    begun: Arc<AtomicBool>,
    beginning: Arc<crate::metered::Beginning>,
    given: Given,
    after: After,
    library_checked: Arc<AtomicBool>,
    boots: u64,
}

type Given = Arc<Mutex<BTreeSet<String>>>;
type After = Arc<tokio::sync::watch::Sender<Moment>>;

/// Where the moment a machine's guest services are to hear after it started
/// is: none to tell, waiting to be told, or being told. It holds the machine
/// back from showing running only when the machine has guest services.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Moment {
    #[default]
    None,
    Waiting {
        moment: virtax_init_proto::init::Hook,
        since: Instant,
        holds: bool,
    },
    Telling {
        moment: virtax_init_proto::init::Hook,
        holds: bool,
    },
}

impl Moment {
    /// Whether the machine may show running as far as its moment goes: it
    /// has been told, or has waited as long as a capture waits without
    /// beginning to be told, or it has no guest service to hear it.
    fn heard(self) -> bool {
        match self {
            Self::None => true,
            Self::Waiting { since, holds, .. } => {
                !holds || since.elapsed() >= crate::services::hooks::WAIT
            }
            Self::Telling { holds, .. } => !holds,
        }
    }
}

/// Tells the moment waiting in `after`, once: the telling is a task of its
/// own, which a begin task replaced while it waits does not cut short, and
/// a begin task that finds it under way waits for it as the one that began it.
async fn moment_told(machine: &MachineId, after: &After, orders: &Orders) {
    let mut begins = None;
    after.send_if_modified(|now| match *now {
        Moment::Waiting { moment, holds, .. } => {
            *now = Moment::Telling { moment, holds };
            begins = Some(moment);
            true
        }
        Moment::None | Moment::Telling { .. } => false,
    });
    let mut seen = after.subscribe();
    if let Some(moment) = begins {
        use tracing::Instrument;
        let (machine, after, mut orders) = (machine.clone(), Arc::clone(after), orders.clone());
        tokio::spawn(
            async move {
                crate::services::hooks::tell(&machine, &mut orders, moment).await;
                after.send_replace(Moment::None);
            }
            .in_current_span(),
        );
    }
    let _ = seen
        .wait_for(|now| !matches!(now, Moment::Telling { .. }))
        .await;
}

impl Running {
    fn reached(&self, wanted: &Machine) -> bool {
        wanted.begin.is_none()
            || (self.begun.load(Ordering::Acquire) && self.after.borrow().heard())
    }
}

/// The regions a machine on its way here is given while its pages come
/// straight from the worker it moves from: made over the layers the pool
/// brought, mapped into the machine's memory, their own layers holding the
/// pages the rounds sent.
struct Receiving {
    regions: Vec<HeldRegion>,
    /// What building the vmm kept for the machine ahead came to so far.
    prepared: Arc<tokio::sync::watch::Sender<Ahead>>,
    /// The machine's state, once its last came: it is then carried on from
    /// these regions as they are, with this state.
    state: Option<Saved>,
    /// The frozen layers of the worker it moves from whose pages round 0
    /// sent: what the regions' own layers here stand for at the carry-on.
    over: BTreeSet<MemoryLayerName>,
}

/// The vmm kept for a coming machine and what it is to be built ahead as.
struct Building {
    socket: PathBuf,
    request: vmm::PrepareRequest,
    from: NodeName,
    shows: bool,
}

/// What building the vmm kept for a coming machine ahead came to, as one
/// value that its build and the decision of its carry-on change at once.
#[derive(Clone, Debug, Default)]
struct Ahead {
    /// What the last build that ended said of the vmm.
    said: Option<Prepared>,
    /// A build of the vmm is under way.
    building: bool,
    /// What the carry-on does with the vmm is decided: no build starts or
    /// says anything from then on.
    decided: bool,
}

/// Starts a build of the vmm, unless the carry-on decided already.
fn build_starts(ahead: &tokio::sync::watch::Sender<Ahead>) -> bool {
    let mut starts = false;
    ahead.send_if_modified(|ahead| {
        starts = !ahead.decided;
        ahead.building = starts;
        false
    });
    starts
}

/// Says what a build or a fetch came to, unless the carry-on decided
/// already; the build is over either way.
fn build_says(ahead: &tokio::sync::watch::Sender<Ahead>, said: Prepared) {
    ahead.send_if_modified(|ahead| {
        ahead.building = false;
        if ahead.decided {
            return false;
        }
        ahead.said = Some(said);
        true
    });
}

/// Decides what the carry-on does with the vmm: what was said of it, or,
/// while it is being built, that it failed, which ends it and has another
/// vmm take the machine, whatever that build still does to it.
fn decide(ahead: &tokio::sync::watch::Sender<Ahead>) -> Prepared {
    let mut decided = Prepared::Not("its vmm was not built ahead".into());
    ahead.send_if_modified(|ahead| {
        ahead.decided = true;
        if ahead.building {
            decided = Prepared::Failed(
                "its vmm was being built ahead as its carry-on was decided".into(),
            );
        } else if let Some(said) = &ahead.said {
            decided = said.clone();
        }
        false
    });
    decided
}

/// How long taking a moved machine's last waited, in microseconds: for the
/// map of what is received, for the first word of the vmm built ahead, for
/// the machine's receive lock and for the map again; then how long adopting
/// its regions spent making its taps and keeping what the worker holds.
/// What the step line's last_and_prepare_us has beyond them was spent being
/// run at all.
#[derive(Debug, Clone, Copy, Default)]
struct LastWaits {
    map_us: u128,
    first_word_us: u128,
    receive_lock_us: u128,
    map_again_us: u128,
    /// After them, how long taking the regions as its own made its taps and
    /// kept what the worker holds.
    tap_us: u128,
    keep_us: u128,
}

/// What building the vmm kept for a coming machine ahead came to.
fn prepared_by(id: &MachineId, started: Instant, built: anyhow::Result<()>) -> Prepared {
    match built {
        Ok(()) => {
            tracing::info!(%id, took_us = started.elapsed().as_micros(), "the vmm kept for a coming machine is built ahead: only its state is lacking");
            Prepared::Ready
        }
        Err(error) => {
            let unimplemented = error
                .downcast_ref::<tonic::Status>()
                .is_some_and(|status| status.code() == tonic::Code::Unimplemented);
            if unimplemented {
                tracing::info!(%id, "its vmm cannot be built ahead; it is taken and started at its carry-on");
                Prepared::Not("its vmm cannot be built ahead".to_owned())
            } else {
                tracing::warn!(%id, "its vmm is not built ahead; it is taken and started at its carry-on: {error:#}");
                Prepared::Failed(format!("its vmm is not built ahead: {error:#}"))
            }
        }
    }
}

/// A moved machine's carry-on here: when this worker's view showed it moved
/// here, and when it ran, restored into the vmm built ahead or taken.
struct Arrival {
    seen: Instant,
    ran: Instant,
    restored: bool,
}

/// How long a moved machine was still, on this worker's clock alone: from
/// its pause here, `held` ago at Run's answer, to its running there, which
/// that answer says was `ran_ago_us` before it answered.
pub(super) fn still_for(held: Duration, ran_ago_us: u64) -> u64 {
    u64::try_from(held.as_micros())
        .unwrap_or(u64::MAX)
        .saturating_sub(ran_ago_us)
}

/// This worker's own mapping of a coming machine's memory, through which its
/// pages were laid, let go when this is dropped. A machine carried on from
/// what came straight keeps it until it runs here, and it is let go on a
/// thread of its own: unmapping takes time that grows with the pages mapped
/// (about 95 ms for 2 GiB on staging), and is then no part of the switch.
struct Mapped {
    memory: Arc<dyn Memory>,
    name: String,
}

impl Drop for Mapped {
    fn drop(&mut self) {
        let memory = Arc::clone(&self.memory);
        let name = std::mem::take(&mut self.name);
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(move || memory.unmap(&name));
            }
            Err(_) => memory.unmap(&name),
        }
    }
}

/// Microseconds from `from` to `to`, below zero when `to` came first.
fn signed_us(from: Instant, to: Instant) -> i64 {
    let us = |duration: Duration| i64::try_from(duration.as_micros()).unwrap_or(i64::MAX);
    match to.checked_duration_since(from) {
        Some(after) => us(after),
        None => -us(from.duration_since(to)),
    }
}

/// Whether the vmm kept for a coming machine was built ahead for it, so that
/// its carry-on only restores its state into it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Prepared {
    Ready,
    /// The machine is taken and started at its carry-on instead, as before.
    Not(String),
    /// Building it ahead failed part of the way: the machine is taken and
    /// started at its carry-on by another vmm.
    Failed(String),
}

struct Expected {
    from: NodeName,
    /// Which attempt of the move it is expected under; empty when the worker
    /// it moves from did not say.
    attempt: String,
    /// How the machine is built where it runs now, as its vmm there says.
    built: Option<vmm::AsBuilt>,
    nets: Vec<(String, std::net::Ipv4Addr, virtax_network::Scope)>,
    /// The index each tap's device had as the network set it up for it, to
    /// tell at the switch whether it is still that device.
    tap_indexes: BTreeMap<String, u32>,
    vmm: Option<PathBuf>,
    /// The layers of its memory brought here ahead of it, kept for it.
    layers: BTreeSet<MemoryLayerName>,
    /// What carrying its connections here added, undone if it does not come.
    carried: Option<virtax_network::Carried>,
    /// Whether the worker it moves from answers for the assets it sees.
    shows: bool,
}

/// How many parts of a coming machine's last, but its first, are laid, for
/// one attempt of its move.
type PartsLaid = Arc<tokio::sync::watch::Sender<u32>>;

/// The reader a move's rounds read through, and the regions it was made
/// for: the last reads through it only while the machine's regions are
/// still those.
struct KeptReader {
    reader: module_calls::Reader,
    regions: Vec<module_calls::Placed>,
}

/// What a move's rounds leave for the switch.
struct Rounds {
    /// What is left to send with the last.
    left: Vec<straight::Run>,
    /// Whether the other worker said, holding the last round, that a vmm is
    /// built ahead for the machine there.
    prepared: bool,
    /// The telling of the machine's disks to the other worker, and whether
    /// they were ready for the switch when the rounds ended.
    disks: Option<disks::DisksTold>,
    disks_ready: bool,
    /// Why the disks were not ready, when they were not.
    disks_wait: Option<String>,
    /// The rounds' reader, kept to read the last when the last is read
    /// through the same kind of reader: let go of after the hold.
    reader: Option<KeptReader>,
    /// How its connections were carried, when that was done before the
    /// rounds ended.
    carrying: Option<redirect::Carrying>,
    /// When the rounds ended.
    ended: Option<Instant>,
}

impl Rounds {
    fn none() -> Self {
        Self {
            left: Vec::new(),
            prepared: false,
            disks: None,
            disks_ready: false,
            disks_wait: None,
            reader: None,
            carrying: None,
            ended: None,
        }
    }
}

struct Handed {
    frozen: Duration,
    saved: Duration,
    dropped: Duration,
    agreed: Duration,
    held: Duration,
}

struct Telling {
    told: virtax_init_proto::init::BeginRequest,
    answered: Arc<AtomicBool>,
    since: Instant,
    task: tokio::task::AbortHandle,
}

impl Drop for Telling {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub struct Parts<C, P> {
    pub cluster: Arc<C>,
    pub link: Link,
    pub memory: Arc<dyn Memory>,
    pub processes: Arc<P>,
    pub paths: Paths,
    pub spare: usize,
    pub sockets: Sockets,
    pub maker: Option<Arc<dyn Maker>>,
    pub network: Option<Arc<Mutex<virtax_network::Network>>>,
    pub nets: crate::inside::Nets,
}

/// What this worker shares between the work for each of its machines.
struct Shared<C, P> {
    parts: Parts<C, P>,
    held: Mutex<Held>,
    spares: Mutex<Vec<PathBuf>>,
    stocking: AtomicBool,
    saving: Mutex<BTreeSet<MemoryLayerName>>,
    lives: Mutex<BTreeMap<VolumeName, LayerName>>,
    /// When each freeze the state named was last ordered here, by volume
    /// and the live layer it makes.
    freezes_ordered: Mutex<BTreeMap<(VolumeName, LayerName), Instant>>,
    expecting: Mutex<BTreeMap<MachineId, Expected>>,
    /// The moving machines whose packets the worker they move to took when
    /// they were held still: their hand-over sends no connections and
    /// points no nets again.
    redirected: Mutex<BTreeSet<MachineId>>,
    using: Mutex<Using>,
    /// The work of the loop's pass that runs on a blocking thread now, each
    /// at most once at a time.
    in_background: Mutex<BTreeSet<Background>>,
    /// When the host's outside table was last looked at.
    outside_looked: Mutex<Option<Instant>>,
    /// Whether the last look could not read the table back: said once,
    /// until a look reads it again.
    outside_unread: AtomicBool,
    routed: Mutex<Option<virtax_network::Routes>>,
    /// The addresses whose connections are to be forgotten, and where the
    /// network's maps are pinned: both used without the network's lock.
    to_forget: Option<(Arc<Mutex<virtax_network::Marks>>, PathBuf)>,
    /// The network's word that its next pass must apply whatever the
    /// routes, and the names of its taps: both read without its lock.
    network_again: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// The look's word that the next pass free of any move applies
    /// everything: what an apply on every agreed change mended by the way
    /// (a route or an address on the network's device, a map's value with the
    /// right count, a map the look does not count) is put back within a look.
    look_applies: AtomicBool,
    taps_here: Option<Arc<Mutex<BTreeSet<virtax_network::TapName>>>>,
    /// What the host's speaker is to be told, when this host has an endpoint.
    speaker: Option<tokio::sync::watch::Sender<Option<crate::speaker::Told>>>,
    /// What the host's speaker has answered for.
    announced: Option<tokio::sync::watch::Receiver<crate::speaker::Told>>,
    /// The nets of machines announced before the routes place them here.
    early: Mutex<BTreeMap<MachineId, Vec<crate::speaker::Early>>>,
    /// How long a start and a move's getting ready wait for the speaker.
    announcing_at_most: Duration,
    untapped: Mutex<Option<virtax_network::TapName>>,
    called_off: Mutex<BTreeMap<MachineId, PointId>>,
    bringing: Mutex<BTreeMap<MemoryLayerName, Instant>>,
    merge_failed: Mutex<BTreeMap<MachineId, Instant>>,
    receiving: tokio::sync::Mutex<BTreeMap<MachineId, Receiving>>,
    /// When this worker's view showed each machine whose last came straight
    /// as moved here, and when it then ran here, and how: until its run is
    /// answered.
    arrivals: Mutex<BTreeMap<MachineId, Arrival>>,
    /// The machines whose last came here and that have not run here yet:
    /// kept beside held.json across this worker's restarts, so that one whose
    /// switch is agreed is never started from its disks for want of what was
    /// sent, which a restart loses.
    arriving: Mutex<BTreeSet<MachineId>>,
    /// The machines whose last came straight and which are not yet run here,
    /// nor failed to: a move's run is answered only once each has.
    landing: Landing,
    /// Whether this worker has run each machine's guest since it came here,
    /// and the machines it said it does not run: see [`runs`].
    runs: runs::Runs,
    longest: usize,
    move_way: virtax_cluster::configuration::MoveWay,
    /// What a moving machine's switch aims at holding it still for, and the
    /// longest it may be held still for a move, when the move asks for no
    /// span of its own: the common configuration's, else 50 ms and 1 s.
    still: Duration,
    still_at_most: Duration,
    /// The rest of this worker's last switches (all but sending the last),
    /// newest last: what the rounds' end counts on.
    switch_rests: Mutex<std::collections::VecDeque<Duration>>,
    /// The machines a move may have left slowed: letting them run freely
    /// again failed, or their work ended with them slowed. Each machine's
    /// next look asks its vmm again until it answers.
    maybe_slowed: Mutex<BTreeSet<MachineId>>,
    /// This worker's last healthy round 0s' rates into each worker, unslowed:
    /// what a move's round 0 into that worker is judged against.
    recent_rates: Mutex<BTreeMap<NodeName, std::collections::VecDeque<f64>>>,
    move_connections: virtax_cluster::configuration::MoveConnections,
    /// Set once this worker's storage server could not let a disk go as it
    /// is: from then on a move switches the old way, through a point.
    cannot_release: AtomicBool,
    /// The disks followed here for a machine moving here, each with where
    /// the worker it comes from let it go at the switch once it said, until
    /// the disk is opened here or no longer followed. Every order that
    /// follows, stops following, takes over or warms such a disk is given
    /// holding it, as its entry goes in or out: a disk told pushed after its
    /// machine stopped coming is never followed again, and the pass that
    /// ends stray follows never stops one ahead of its take-over or warm.
    coming_disks: Mutex<BTreeMap<VolumeName, disks::Coming>>,
    /// What each worker said, expecting a machine, it takes of a move.
    takes: Mutex<BTreeMap<NodeName, straight::Takes>>,
    /// The client each machine's rounds reach the worker it moves to with,
    /// whose connection its last goes over.
    move_peers: Mutex<BTreeMap<MachineId, Vec<crate::peers::Client>>>,
    /// How many parts of each coming machine's last, but its first, are
    /// laid here: its first part waits for the others before the machine is
    /// ready.
    last_parts: Mutex<BTreeMap<(MachineId, String), PartsLaid>>,
    /// The attempt each coming machine's move is expected under, whose
    /// pages alone are laid here.
    attempts: Mutex<BTreeMap<MachineId, laying::Attempt>>,
    /// Regions made for an earlier attempt's pages that could not be removed
    /// when it was let go, as a chunk was still being written into them;
    /// kept in a file beside `held` and removed once nothing maps them, and
    /// always before the next attempt makes its own under the same name.
    left_over: Mutex<left_over::LeftOvers>,
    /// How many regions this worker has removed from the host module since it
    /// started: a forget the module refused is tried again only after one more
    /// went, since only a region going can make the module allow it.
    regions_removed: std::sync::atomic::AtomicU64,
    /// The layers being forgotten now and the last ones forgotten, for the
    /// names written in the file of what is left over (`add_kept`).
    forgets: Mutex<left_over::Forgets>,
    /// When each machine's refused forgets were last tried.
    refused_tried: Mutex<BTreeMap<MachineId, Instant>>,
    steps: Arc<dyn durable::Steps>,
    /// held.json, written one state at a time, the newest last.
    held_file: Arc<durable::Kept>,
    /// The record of the regions left over, written as held.json is.
    left_over_file: Arc<durable::Kept>,
    /// The held-still window of each machine whose last came here, from its
    /// last until it runs here or its move is forgotten.
    windows: Mutex<BTreeMap<MachineId, durable::Window>>,
    /// One lock for each machine whose pages are being received: making its
    /// regions here, which may wait for an earlier attempt's write or for
    /// layers brought from the pool, holds that machine's lock alone, never
    /// another machine's.
    receives: Mutex<BTreeMap<MachineId, Arc<tokio::sync::Mutex<()>>>>,
    silences: Silences,
    /// The longest a coming machine's assets may take to come from the worker
    /// it moves from: [`FETCHING_ASSETS`] unless a test gives another.
    fetching_assets: Duration,
    /// How long a machine's task lingers after it woke the work, in a test
    /// that makes that moment long on purpose.
    #[cfg(test)]
    after_waking: Duration,
    sent: Mutex<BTreeMap<PointId, Saved>>,
    guests: crate::services::Guests,
    library: Option<crate::services::library::Library>,
    showing: crate::peers::Showing,
    vmm_telemetry: Option<virtax_program::telemetry::VmmForwarder>,
    telemetry_attached: Arc<Mutex<BTreeSet<PathBuf>>>,
    wake: tokio::sync::mpsc::UnboundedSender<()>,
    /// Machines whose failing work is tried again at the next pass, whatever
    /// its pace: one whose memory was sent again here after it could not
    /// start for want of it.
    try_now: Mutex<BTreeSet<MachineId>>,
    /// Closed when this worker's stop begins: from then on it ends no vmm and
    /// holds no machine still anew.
    gate: Arc<stopping::Gate>,
}

pub struct Worker<C, P> {
    shared: Arc<Shared<C, P>>,
    slots: BTreeMap<MachineId, Slot>,
    asks: BTreeMap<MachineId, VecDeque<crate::peers::Asking>>,
    making: Arc<Mutex<BTreeSet<VolumeName>>>,
    unmade: Started,
    captured: BTreeSet<PointId>,
    asked: Option<tokio::sync::mpsc::Receiver<crate::peers::Asking>>,
    asked_local: Instant,
    absent: Option<Absent>,
    woken: tokio::sync::mpsc::UnboundedReceiver<()>,
    /// The vmms found here that did not say what they hold: looked at again
    /// at every pass, and until then no machine without a vmm known here is
    /// started.
    unanswered: BTreeSet<PathBuf>,
    /// The nets of the machines found running at start, whose taps take this
    /// worker's program once the first pass has applied the routes.
    found_running: Option<Vec<(MachineId, Vec<crate::state::Net>)>>,
    /// The still copies of machines that moved away, and what their workers
    /// were asked: see `still_copies`.
    copies: BTreeMap<MachineId, Copy>,
    /// Still copies to send again, each to the worker that lost what was sent
    /// of it, and what it said.
    send_again: BTreeMap<MachineId, (NodeName, String)>,
    /// Still copies ended by a stop, whose workers are still to be told that
    /// they are gone: see `tell_copies_gone`.
    gone_copies: BTreeMap<MachineId, GoneCopy>,
    /// Machines running here whose view has a volume of theirs not open here,
    /// and how often their phase was reported again for it.
    healing: BTreeMap<MachineId, Healing>,
    /// Machines that moved here and run, or are held paused, here while the
    /// view still has them arriving, and how often their phase was told for
    /// it.
    arrived: BTreeMap<MachineId, Healing>,
    /// Why this worker is held up, as its last pass found it, and the
    /// machines it told that they wait for it.
    held: Option<(String, BTreeSet<MachineId>)>,
    #[cfg(test)]
    passes: Arc<std::sync::atomic::AtomicUsize>,
}

/// How many times a machine's phase was reported again so that its volumes
/// are open here, and when it may be again.
struct Healing {
    tries: u32,
    next: Instant,
}

/// The still copy of a machine that moved to `on`.
struct Copy {
    on: NodeName,
    asking: Option<tokio::task::JoinHandle<()>>,
    runs_there: Arc<AtomicBool>,
    /// What the worker it moved to said when it lost what was sent of it
    /// (it started again): the copy is then sent again.
    lost: Arc<Mutex<Option<String>>>,
    /// How many times this copy was sent again.
    sent_again: u32,
    /// The worker it moved to refused to run it, or lost what was sent once
    /// it was sent again as often as it may be: it is asked back.
    refused: Arc<AtomicBool>,
    /// When this copy was first found here.
    found_at: Instant,
    /// The asking for it back under way, and what it came to once over.
    back: Option<tokio::task::JoinHandle<()>>,
    back_said: Arc<Mutex<Option<switch::Back>>>,
    /// How often it was asked back, and when it is asked again.
    back_tries: u32,
    back_next: Option<Instant>,
    /// The cluster was asked to have it back: nothing is sent again.
    asked_back: bool,
}

impl Copy {
    fn new(on: NodeName) -> Self {
        Self {
            on,
            asking: None,
            runs_there: Arc::default(),
            lost: Arc::default(),
            sent_again: 0,
            refused: Arc::default(),
            found_at: Instant::now(),
            back: None,
            back_said: Arc::default(),
            back_tries: 0,
            back_next: None,
            asked_back: false,
        }
    }
}

/// A still copy ended because its machine was stopped: the worker it moved
/// to is told so, as a move forgotten, until it answers.
struct GoneCopy {
    to: NodeName,
    since: Instant,
    telling: Option<tokio::task::JoinHandle<()>>,
    told: Arc<AtomicBool>,
}

/// The name of the first of `nets` on a connected network, if any is.
fn connected_net(nets: &[crate::state::Net]) -> Option<&str> {
    nets.iter()
        .find(|net| net.scope.is_some())
        .map(|net| net.name.0.as_str())
}

/// Whether a pass applies `routes`, and so takes the network's lock: only
/// when they differ from what was last applied by more than the positions
/// every agreed change of the state moves, or when the network says its
/// next pass must (`again`: a move's entry waits, or the links' rules were
/// not written).
fn applies(
    last: Option<&virtax_network::Routes>,
    routes: &virtax_network::Routes,
    again: bool,
) -> bool {
    again || !last.is_some_and(|last| last.same_but_positions(routes))
}

/// How long a machine's start, and a move's getting ready, wait for the
/// host's speaker to announce the machine's nets on connected networks.
const ANNOUNCING_AT_MOST: Duration = Duration::from_secs(30);

/// How long a worker is told that a still copy is gone before it is given up.
const TELLING_GONE: Duration = Duration::from_secs(600);

/// One machine of this worker: its vmm while nothing works on it, what was
/// last seen of it, and the task that works on it, which has its vmm until it
/// ends. One thing at a time is done for a machine.
#[derive(Default)]
struct Slot {
    running: Option<Running>,
    seen: Option<Seen>,
    busy: Option<tokio::task::JoinHandle<Back>>,
    /// Set by the task in `busy` just before it wakes the work, so that the
    /// pass it wakes takes the machine back even while the task's handle does
    /// not yet say it is finished; otherwise that pass would skip the machine
    /// as busy, and what was wanted of it meanwhile would wait for the tick.
    done: Arc<AtomicBool>,
    quiet: Option<u64>,
    trying: Option<Box<Asked>>,
    failing: Option<Failing>,
    stopping: CancellationToken,
}

/// The work for a machine failed, `tries` times in a row, for what was
/// `asked` of it; it is not tried again before `next`.
struct Failing {
    asked: Box<Asked>,
    tries: u32,
    next: Instant,
}

impl Failing {
    fn holds(&self, wanted: &Machine, now: Instant, has_vmm: bool) -> bool {
        asked(wanted) == *self.asked && (now < self.next || (!has_vmm && self.tries >= TRIES))
    }
}

/// What is asked of a machine, without what its work reports of it.
/// What is asked of a machine, without what its work reports of it, and
/// with what init is to begin with read rather than as bytes: the bytes of
/// the same begin differ from one reading of the state to the next, as its
/// maps are encoded in no set order.
#[derive(Debug, Clone, PartialEq)]
struct Asked {
    machine: Machine,
    begin: Option<virtax_init_proto::init::BeginRequest>,
}

fn asked(wanted: &Machine) -> Asked {
    Asked {
        machine: Machine {
            on: None,
            phase: Phase::Stopped,
            regions: Vec::new(),
            begin: None,
            ..wanted.clone()
        },
        begin: wanted.begin.as_deref().and_then(|begin| {
            <virtax_init_proto::init::BeginRequest as prost::Message>::decode(begin).ok()
        }),
    }
}

struct Seen {
    phase: Phase,
    has: alter::Has,
}

/// What a machine's task hands back when it ends.
struct Back {
    running: Option<Running>,
    captured: Vec<PointId>,
    quiet: Option<u64>,
    failed: bool,
}

enum Job {
    Ask(crate::peers::Asking),
    Leave,
    /// The still copy of a machine that moved to `to`, which lost what was
    /// sent of it: sent again, whole.
    SendAgain {
        to: NodeName,
        why: String,
    },
    Reconcile {
        wanted: Box<Machine>,
        captures: Vec<(PointId, Point)>,
    },
}

/// The work for one machine, in a task of its own: what nothing else waits for.
struct Hand<C, P> {
    shared: Arc<Shared<C, P>>,
    running: Option<Running>,
    using: Vec<MemoryLayerName>,
    stopping: CancellationToken,
    at: u64,
    triggered: Option<crate::triggers::Triggered>,
    /// Held from the moment this work holds the machine still to its end.
    still: Option<stopping::Still>,
    /// The attempt of the move this work makes, named to the worker the
    /// machine moves to; empty when it makes no move.
    attempt: String,
    /// How many times this move's rounds were sent again on a fresh
    /// connection after one stalled.
    again: u32,
    /// The machine this work slowed through its vmm, for its move's last
    /// rounds, while it is slowed: it runs freely again on every way out, and
    /// a way out that fails leaves it to the machine's next look.
    slowed: Option<MachineId>,
    /// How many times this move's stalled rounds were sent again, and how
    /// many times its rounds went on fresh connections after a sick round:
    /// each has its own allowance.
    stalls: u32,
    fresh: u32,
}

fn raft_position(triggered: Option<&crate::triggers::Triggered>, at: u64) -> i64 {
    i64::try_from(triggered.map_or(at, |triggered| triggered.at)).unwrap_or(i64::MAX)
}

fn raft_linked(
    span: tracing::Span,
    triggered: Option<&crate::triggers::Triggered>,
) -> tracing::Span {
    if let Some(trace) = triggered.and_then(|triggered| triggered.trace.as_ref()) {
        virtax_program::telemetry::propagate::link_span(&span, Some(trace));
    }
    span
}

impl<C, P> Deref for Hand<C, P> {
    type Target = Shared<C, P>;

    fn deref(&self) -> &Shared<C, P> {
        &self.shared
    }
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Forgets the connections of the addresses that left their machine:
    /// the programs' maps are walked with no lock held, and the network's
    /// lock is taken only for each connection forgotten, which is kept if
    /// its address has an owner again by then.
    fn forget_connections(&self) {
        let (Some(network), Some((marked, pins))) = (&self.parts.network, &self.to_forget) else {
            return;
        };
        // Being walked until this is done: an apply that gives one of them
        // to a machine meanwhile forgets it at once under the lock.
        let addresses = {
            let mut marks = lock(marked);
            let taken = std::mem::take(&mut marks.pending);
            marks.walking.extend(taken.iter().copied());
            taken
        };
        if addresses.is_empty() {
            return;
        }
        let found = match virtax_network::connections_of(pins, &addresses) {
            Ok(found) => found,
            Err(error) => {
                tracing::warn!(
                    ?addresses,
                    "the connections of addresses that left their machine are not read: they are tried again: {error:#}"
                );
                let mut marks = lock(marked);
                for address in &addresses {
                    marks.walking.remove(address);
                    marks.pending.insert(*address);
                }
                return;
            }
        };
        let mut forgotten = 0_usize;
        let mut kept: BTreeSet<std::net::Ipv4Addr> = BTreeSet::new();
        for (map, key) in found {
            let done = network
                .lock()
                .expect("the network is not poisoned")
                .forget_connection(map, key);
            match done {
                Ok(true) => forgotten += 1,
                Ok(false) => {
                    kept.insert(std::net::Ipv4Addr::from(key.machine));
                }
                Err(error) => {
                    tracing::warn!(
                        map,
                        "a connection of an address that left its machine is not forgotten: {error:#}"
                    );
                }
            }
        }
        {
            let mut marks = lock(marked);
            for address in &addresses {
                marks.walking.remove(address);
            }
        }
        tracing::info!(
            ?addresses,
            forgotten,
            ?kept,
            "the connections of addresses that left their machine are forgotten; those of an address a machine has again were forgotten as it took it, and are kept here"
        );
    }

    /// Brings what the speaker is to be told to every connected network, the
    /// nets the routes place here and the early ones.
    fn tell_speaker(&self, routes: &virtax_network::Routes) {
        let Some(speaker) = &self.speaker else {
            return;
        };
        // What is told first replaces everything the speaker announces, so
        // it waits until this worker's view has caught up: until it has
        // applied a report of this program's own, so that everything the
        // cluster agreed before the program started (every connected
        // network, every machine placed here) is in it.
        if speaker.borrow().is_none() && !self.parts.cluster.follows_now() {
            return;
        }
        let connected = self.parts.cluster.connected();
        let wanted = {
            let tapped = |tap: &virtax_network::TapName| self.is_tapped(tap);
            let mut early = lock(&self.early);
            early.retain(|_, nets| crate::speaker::early_stays(nets, routes, &tapped));
            let early: Vec<crate::speaker::Early> = early.values().flatten().cloned().collect();
            crate::speaker::wanted(connected, routes, &tapped, &early)
        };
        speaker.send_if_modified(|told| {
            let changed = told.as_ref() != Some(&wanted);
            if changed {
                *told = Some(wanted);
            }
            changed
        });
    }

    /// Whether the tap `tap` is made here: by the packet programs, or by the
    /// host alone on a worker without them.
    fn is_tapped(&self, tap: &virtax_network::TapName) -> bool {
        match &self.taps_here {
            Some(taps) => lock(taps).contains(tap),
            None => self.parts.processes.has_tap(tap.as_str()),
        }
    }

    /// The routes as the cluster's state has them now.
    fn routes_now(&self) -> Option<virtax_network::Routes> {
        let prefix = self.parts.paths.taps.clone();
        self.parts
            .cluster
            .routes(&|machine, net| crate::vmm::tap_name(&prefix, machine, net))
    }

    /// Tells the speaker now, without waiting for the loop's next pass.
    fn tell_speaker_now(&self) {
        if let Some(routes) = self.routes_now() {
            self.tell_speaker(&routes);
        }
    }

    /// Whether `id`, switched here, was announced as it was expected and the
    /// speaker holds its nets still: then its start builds and tells nothing
    /// again, and takes no network lock while it is held still. While the
    /// speaker is away, what it answered last stands (the fabric keeps what
    /// it was sent until the sessions' hold time runs out): the machine runs
    /// at once, as it would after the 30 s announce() waits for nothing,
    /// and not 30 s later inside its hold.
    fn held_already(&self, id: &MachineId) -> bool {
        let Some(announced) = &self.announced else {
            return false;
        };
        let nets: Option<Vec<(std::net::Ipv4Addr, virtax_network::Scope)>> =
            lock(&self.expecting).get(id).map(|expected| {
                expected
                    .nets
                    .iter()
                    .map(|(_, address, scope)| (*address, *scope))
                    .collect()
            });
        nets.is_some_and(|nets| crate::speaker::held_already(&nets, &announced.borrow()))
    }

    /// Has the speaker announce the nets of `id` that are on a connected
    /// network, wherever the routes place the machine now, and waits at most
    /// [`ANNOUNCING_AT_MOST`] for its answer: whether it answered for every
    /// one of them. A host with no endpoint announces nothing and waits for
    /// nothing.
    async fn announce(&self, id: &MachineId) -> bool {
        let Some(mut announced) = self.announced.clone() else {
            return true;
        };
        let Some(routes) = self.routes_now() else {
            return true;
        };
        let early = crate::speaker::early_of(&id.0, &routes, &|net| {
            crate::vmm::tap_name(&self.parts.paths.taps, &id.0, net)
        });
        if early.is_empty() {
            return true;
        }
        lock(&self.early).insert(id.clone(), early.clone());
        self.tell_speaker(&routes);
        let connected = self.parts.cluster.connected();
        tokio::time::timeout(self.announcing_at_most, async {
            loop {
                if crate::speaker::holds(&announced.borrow_and_update(), &connected, &early) {
                    return;
                }
                if announced.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        })
        .await
        .is_ok()
    }

    /// Refuses a machine with a net on a connected network on a worker whose
    /// host has no endpoint: it runs none, and is not asked to.
    fn may_run_here(&self, id: &MachineId, nets: &[crate::state::Net]) -> anyhow::Result<()> {
        match (self.speaker.is_some(), connected_net(nets)) {
            (false, Some(net)) => bail!(
                "{id} has net {net} on a connected network, and this worker's host has no endpoint in a fabric: it runs no machine of a connected network"
            ),
            _ => Ok(()),
        }
    }

    /// Withdraws what was announced early for `id`: a move called off.
    fn unannounce(&self, id: &MachineId) {
        if lock(&self.early).remove(id).is_some() {
            self.tell_speaker_now();
        }
    }

    /// Compares the host with what the network last applied, and reads the
    /// host's outside table back, at most every [`OUTSIDE_LOOKED_EVERY`]: what the worker wrote is taken under the
    /// network's lock, the host is asked with no lock held, and the lock is
    /// taken again only to write the table again when something else on
    /// the host wiped it, which it says.
    fn look_at_the_host(&self) {
        let Some(network) = &self.parts.network else {
            return;
        };
        {
            let mut looked = lock(&self.outside_looked);
            if looked.is_some_and(|at| at.elapsed() < OUTSIDE_LOOKED_EVERY) {
                return;
            }
            *looked = Some(Instant::now());
        }
        // What a pass that applied everything mended by the way: a map
        // emptied behind the worker, a link's card remade, a device for
        // names gone. Passes apply only what changes, so this look does.
        let drifted = {
            let mut network = network.lock().expect("the network is not poisoned");
            match network.drifted() {
                Ok(Some(why)) => {
                    network.redo();
                    Some(why)
                }
                Ok(None) => None,
                Err(error) => {
                    tracing::warn!(
                        "what the network last applied cannot be compared with the host: {error:#}"
                    );
                    None
                }
            }
        };
        match drifted {
            Some(why) => tracing::warn!(
                why,
                "what the worker last applied is not on the host as it left it: everything is applied again at the next pass"
            ),
            // Until the look compares contents, each look has a pass apply
            // everything, as any agreed change of the cluster did before
            // passes applied only what changed: what something else on the
            // host took away is put back within a look.
            None => self.look_applies.store(true, Ordering::SeqCst),
        }
        let written = network
            .lock()
            .expect("the network is not poisoned")
            .outside_written();
        let Some((card, nets)) = written else {
            return;
        };
        let held = virtax_network::outside_holds(&card, &nets);
        if held.is_ok() && self.outside_unread.swap(false, Ordering::SeqCst) {
            tracing::info!(%card, "the outside card's table is read back again");
        }
        match held {
            Ok(true) => {}
            Ok(false) => {
                let mut network = network.lock().expect("the network is not poisoned");
                // An apply between the copy and the look wrote another set:
                // the look compared the host with what is no longer meant.
                if network.outside_written() != Some((card.clone(), nets.clone())) {
                    return;
                }
                tracing::warn!(%card, nets = nets.len(), "the outside card's table is not on the host as the worker wrote it (something else on the host changed or wiped it): it is written again, and machines reach the outside again");
                if let Err(error) = network.outside_again() {
                    tracing::error!(%card, "the outside card's table cannot be written again: machines do not reach the outside: {error:#}");
                }
            }
            Err(error) => {
                if !self.outside_unread.swap(true, Ordering::SeqCst) {
                    tracing::warn!(%card, "the outside card's table cannot be read back, so a table wiped behind the worker is not found: {error:#}");
                }
            }
        }
    }

    /// The rest of a switch, all but sending its last: what this worker's last
    /// switches took, the median of them, or [`straight::SWITCH_FIXED`] before
    /// it made any.
    fn switch_rest(&self) -> Duration {
        let rests = lock(&self.switch_rests);
        let mut sorted: Vec<Duration> = rests.iter().copied().collect();
        sorted.sort();
        sorted
            .get(sorted.len().saturating_sub(1) / 2)
            .copied()
            .unwrap_or(straight::SWITCH_FIXED)
    }

    /// The median of this worker's last healthy round 0s' rates into `to`.
    fn recent_rate(&self, to: &NodeName) -> Option<f64> {
        let rates = lock(&self.recent_rates);
        let mut sorted: Vec<f64> = rates.get(to)?.iter().copied().collect();
        sorted.sort_by(f64::total_cmp);
        sorted.get(sorted.len().saturating_sub(1) / 2).copied()
    }

    /// Counts one more healthy round 0's rate into `to`.
    fn count_rate(&self, to: &NodeName, rate: f64) {
        let mut rates = lock(&self.recent_rates);
        let kept = rates.entry(to.clone()).or_default();
        kept.push_back(rate);
        while kept.len() > straight::RECENT_RATES {
            kept.pop_front();
        }
    }

    /// Counts one more switch's rest, and keeps the rests beside the held
    /// record, for the first move after this worker starts again. The file is
    /// written in place and not synced: one lost or cut by a power loss is
    /// ignored, the next move counts on the constant rest, and no switch owes
    /// anything to it.
    fn switched(&self, rest: Duration) {
        if rest.is_zero() || rest >= self.still_at_most {
            tracing::warn!(
                rest_us = rest.as_micros(),
                "a switch's rest out of range is not counted"
            );
            return;
        }
        let mut rests = lock(&self.switch_rests);
        rests.push_back(rest);
        while rests.len() > SWITCH_RESTS {
            rests.pop_front();
        }
        let micros: Vec<u64> = rests
            .iter()
            .map(|rest| u64::try_from(rest.as_micros()).unwrap_or(u64::MAX))
            .collect();
        let path = rests_path(&self.parts.paths.held);
        let kept = serde_json::to_vec(&micros)
            .map_err(std::io::Error::other)
            .and_then(|bytes| self.steps.write(&path, &bytes));
        if let Err(error) = kept {
            tracing::warn!(path = %path.display(), "the rests of this worker's switches are not kept: {error}");
        }
    }
}

impl<C, P> Drop for Hand<C, P> {
    fn drop(&mut self) {
        if let Some(id) = self.slowed.take() {
            maybe_slowed(
                &self.shared.maybe_slowed,
                &id,
                "its work ended with it slowed",
            );
        }
        let mut using = lock(&self.shared.using);
        for layer in self.using.drain(..) {
            unmark(&mut using.marks, &layer);
        }
    }
}

/// The layers of memory that tasks here use now, and those being forgotten
/// in the host module now: under one lock, so that a task that comes to use
/// a layer and a forget of it are decided one after the other.
#[derive(Debug, Default)]
struct Using {
    /// How many tasks use each layer (`Hand::uses`).
    marks: BTreeMap<MemoryLayerName, usize>,
    /// How many forgets of each layer run now (`Forgetting`): a task that
    /// comes to use one waits until it is gone, and then brings it.
    forgetting: BTreeMap<MemoryLayerName, usize>,
}

fn unmark(counts: &mut BTreeMap<MemoryLayerName, usize>, layer: &MemoryLayerName) {
    if let Some(count) = counts.get_mut(layer) {
        *count -= 1;
        if *count == 0 {
            counts.remove(layer);
        }
    }
}

/// A forget of a layer under way, marked in `Using` while it lives and
/// unmarked when it ends, however it ends, a panic included.
struct Forgetting<'a> {
    using: &'a Mutex<Using>,
    layer: MemoryLayerName,
}

impl<'a> Forgetting<'a> {
    /// Marks `layer` as being forgotten, unless a task uses it now.
    fn marked(using: &'a Mutex<Using>, layer: &MemoryLayerName) -> Option<Self> {
        let mut now = lock(using);
        if now.marks.contains_key(layer) {
            return None;
        }
        *now.forgetting.entry(layer.clone()).or_default() += 1;
        Some(Self {
            using,
            layer: layer.clone(),
        })
    }
}

impl Drop for Forgetting<'_> {
    fn drop(&mut self) {
        unmark(&mut lock(self.using).forgetting, &self.layer);
    }
}

/// Layers marked as used (as `Hand::uses` marks them) for as long as it
/// lives, by work that has no task of its own.
struct Marked<'a> {
    using: &'a Mutex<Using>,
    layers: Vec<MemoryLayerName>,
}

impl<'a> Marked<'a> {
    fn new(using: &'a Mutex<Using>, layers: impl IntoIterator<Item = MemoryLayerName>) -> Self {
        let layers: Vec<MemoryLayerName> = layers.into_iter().collect();
        let mut now = lock(using);
        for layer in &layers {
            *now.marks.entry(layer.clone()).or_default() += 1;
        }
        Self { using, layers }
    }
}

impl Drop for Marked<'_> {
    fn drop(&mut self) {
        let mut now = lock(self.using);
        for layer in &self.layers {
            unmark(&mut now.marks, layer);
        }
    }
}

/// Runs `work` on a blocking thread and waits for it: what calls the host
/// module to give up a region or a layer frees its pages before it returns,
/// as long as they are many, and must not hold a thread of the runtime that
/// every machine's work shares. A panic goes on in the caller.
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    match tokio::task::spawn_blocking(work).await {
        Ok(done) => done,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        // A blocking task is cancelled only as the runtime shuts down, which
        // drops the task that waits for it as well.
        Err(_) => std::future::pending().await,
    }
}

/// How long bringing a layer waits for its forget before the log says so.
const FORGOTTEN_LONG: Duration = Duration::from_secs(3);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Work of the loop's pass that may call the host module for a long time,
/// done on a blocking thread so that the loop, and every machine's work it
/// hands out, never waits for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Background {
    GiveUpUnused,
    SweepLeftOver,
    ForgetConnections,
    LookAtTheHost,
}

/// How often the host's outside table is read back: what something else on
/// the host wiped is written again within this, at the cost of one nft run.
const OUTSIDE_LOOKED_EVERY: Duration = Duration::from_secs(30);

/// A machine found running in `socket`'s vmm, which is not starting now.
fn found_running(
    socket: PathBuf,
    orders: Orders,
    phase: Phase,
    has: alter::Has,
    boots: u64,
) -> Running {
    Running {
        socket,
        orders,
        phase,
        has,
        boots,
        altered: alter::Altered::default(),
        telling: None,
        begun: Arc::new(AtomicBool::new(true)),
        beginning: Arc::default(),
        given: Given::default(),
        after: After::default(),
        library_checked: Arc::default(),
    }
}

/// The rests a worker kept, read back at its start: those between nothing
/// and `below`, the newest [`SWITCH_RESTS`]; a file that cannot be read as
/// rests is ignored, and entries out of range are dropped, each said.
fn kept_rests(path: &std::path::Path, below: Duration) -> std::collections::VecDeque<Duration> {
    let Ok(bytes) = std::fs::read(path) else {
        return std::collections::VecDeque::new();
    };
    let Ok(micros) = serde_json::from_slice::<Vec<u64>>(&bytes) else {
        tracing::warn!(path = %path.display(), "the kept rests of this worker's switches cannot be read: they are ignored, and the first move counts on the constant rest");
        return std::collections::VecDeque::new();
    };
    let all = micros.len();
    let kept: Vec<Duration> = micros
        .into_iter()
        .map(Duration::from_micros)
        .filter(|rest| !rest.is_zero() && *rest < below)
        .collect();
    if kept.len() < all {
        tracing::warn!(path = %path.display(), dropped = all - kept.len(), "kept rests of this worker's switches out of range are dropped");
    }
    kept.into_iter().rev().take(SWITCH_RESTS).rev().collect()
}

/// Where a worker keeps the rests of its last switches: beside its held
/// record.
/// What was sent of a moved machine is no longer on this worker: the worker
/// it moved from must send it again.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct SentLost(String);

/// Drops by reason as the log says them: `reason=count` each, in order.
fn said_drops(drops: &[(&str, u64)]) -> String {
    drops
        .iter()
        .map(|(reason, count)| format!("{reason}={count}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn arriving_path(held: &std::path::Path) -> PathBuf {
    held.with_file_name("arriving.json")
}

/// The machines kept as arriving here, as a restart finds them.
fn kept_arriving(path: &std::path::Path) -> BTreeSet<MachineId> {
    std::fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Vec<String>>(&bytes).ok())
        .unwrap_or_default()
        .into_iter()
        .map(|id| MachineId::from(id.as_str()))
        .collect()
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Lets go of every machine kept as arriving here that the state no
    /// longer has on this worker, or moving to it, wanted running or paused:
    /// a move called off while this worker was down leaves none behind to
    /// refuse a later start here.
    /// Whether a machine is on its way to or from this worker: expected or
    /// arriving here, in its held-still window here, or on this worker or
    /// bound for it with a move under way in the state.
    fn a_move_holds_here(&self) -> bool {
        if !lock(&self.expecting).is_empty()
            || !lock(&self.arriving).is_empty()
            || !lock(&self.windows).is_empty()
        {
            return true;
        }
        let node = self.node();
        self.parts.cluster.state().machines.values().any(|machine| {
            machine.moving.is_some()
                && (machine.moving.as_ref() == Some(&node) || machine.on.as_ref() == Some(&node))
        })
    }

    fn prune_arriving(&self, state: &State) {
        let node = self.node();
        let holding: BTreeSet<MachineId> = lock(&self.held)
            .0
            .iter()
            .filter(|(_, held)| !held.volumes.is_empty())
            .map(|(id, _)| id.clone())
            .collect();
        let stale: Vec<MachineId> = lock(&self.arriving)
            .iter()
            .filter(|id| {
                !holding.contains(*id)
                    && !state.machines.get(*id).is_some_and(|machine| {
                        (machine.on.as_ref() == Some(&node)
                            || machine.moving.as_ref() == Some(&node))
                            && machine.wanted != Phase::Stopped
                    })
            })
            .cloned()
            .collect();
        for id in stale {
            tracing::info!(%id, "a machine kept as arriving here is no longer on its way here: it is let go");
            self.arriving(&id, false);
        }
    }

    /// The volumes the storage server does not serve, each with its live
    /// layer: held here, never let go but by the removal of their machine,
    /// so that no worker opens one from what the pool has of it.
    fn behind(&self) -> BTreeMap<VolumeName, LayerName> {
        self.parts.link.heard.read(|heard| heard.behind.clone())
    }

    /// The order that lets `volume` go here. A volume of a machine that never
    /// ran here (held since its takeover, as the storage server last said,
    /// or held here for a machine still kept as arriving here, as this
    /// worker's own files record across restarts of either program) is given
    /// up as it was
    /// taken, never frozen: the worker it came from may take it back. Any
    /// other is dropped, and so is every volume beside a storage server of a
    /// build before, which holds nothing until resumed and lets a volume go
    /// by a Drop as before. None for one given up so already and not warm here
    /// since: ordering it let go again could open it here and freeze it.
    /// Nothing is let go on a new link before the storage server has said,
    /// on it, what it holds and what it does not serve (it tells the volumes
    /// it does not serve before Local, which says what it holds): a worker
    /// started again knows nothing of them until then. A disk it does not
    /// serve is kept, unless its machine is `removed`.
    fn letting_go(&self, volume: &VolumeName, removed: bool) -> LettingGo {
        let (held, given_up, refused, server_holds, behind) = self.parts.link.heard.read(|heard| {
            (
                heard.held.contains(volume),
                heard.given_up.contains(volume) || heard.giving_up.contains(volume),
                heard.give_up_refused.contains(volume),
                heard.server_holds,
                heard.behind.contains_key(volume),
            )
        });
        if given_up {
            return LettingGo::Already;
        }
        if server_holds.is_none() {
            return LettingGo::AwaitsWord;
        }
        if behind && !removed {
            return LettingGo::Kept;
        }
        if refused {
            return LettingGo::By(Order::Drop {
                volume: volume.clone(),
                removed,
            });
        }
        let arriving = !held && {
            let arriving = lock(&self.arriving).clone();
            lock(&self.held)
                .0
                .iter()
                .any(|(id, machine)| arriving.contains(id) && machine.volumes.contains(volume))
        };
        match (held, arriving, server_holds) {
            (true, _, _) | (false, true, Some(true)) => {
                tracing::info!(%volume, held, arriving, "a disk of a machine that did not run here is given up as it was taken");
                LettingGo::By(Order::GiveUp(volume.clone()))
            }
            (false, true, None) => LettingGo::AwaitsWord,
            (false, true, Some(false)) | (false, false, _) => LettingGo::By(Order::Drop {
                volume: volume.clone(),
                removed,
            }),
        }
    }

    /// Whether this worker holds volumes for `id`: while it does, a machine
    /// kept as arriving here stays so, and its disks are let go as one that
    /// never ran here.
    fn holds_volumes_for(&self, id: &MachineId) -> bool {
        lock(&self.held)
            .0
            .get(id)
            .is_some_and(|held| !held.volumes.is_empty())
    }

    /// Keeps `id` as arriving here, or no longer, across restarts.
    fn arriving(&self, id: &MachineId, arriving: bool) {
        let mut kept = lock(&self.arriving);
        let changed = match arriving {
            true => kept.insert(id.clone()),
            false => kept.remove(id),
        };
        if !changed {
            return;
        }
        let ids: Vec<&str> = kept.iter().map(|id| id.0.as_str()).collect();
        let path = arriving_path(&self.parts.paths.held);
        let written = serde_json::to_vec(&ids)
            .map_err(|error| error.to_string())
            .and_then(|bytes| {
                durable::replace(&*self.steps, &path, &bytes, durable::Keeping::Synced)
                    .map_err(|error| error.to_string())
            });
        if let Err(error) = written {
            tracing::warn!(%id, path = %path.display(), "the machines arriving here are not kept: {error}");
        }
    }
}

fn rests_path(held: &std::path::Path) -> PathBuf {
    held.with_file_name("switch-rests.json")
}

/// Marks `id` as maybe left slowed by a move, and says so in its waiting
/// reason, until its vmm lets it run freely again.
fn maybe_slowed(marks: &Mutex<BTreeSet<MachineId>>, id: &MachineId, why: &str) {
    lock(marks).insert(id.clone());
    tracing::warn!(%id, "its processors are not let run freely again; it is asked again at the machine's next look: {why}");
    crate::waiting::says(
        id,
        crate::waiting::Source::Slowed,
        format!(
            "its processors were slowed for a move and its vmm has not let them run freely again: {why}"
        ),
    );
}

/// `id` runs freely again.
fn freely(marks: &Mutex<BTreeSet<MachineId>>, id: &MachineId) {
    if lock(marks).remove(id) {
        tracing::info!(%id, "a machine left slowed by a move runs freely again");
    }
    crate::waiting::over(id, crate::waiting::Source::Slowed);
}

/// Lets the processors of the machine in a vmm found again run freely: a
/// worker that slowed it for a move and stopped, or whose work for it was cut,
/// may have left it slowed, and the vmm's throttle goes on until told.
async fn run_freely(orders: &mut Orders, id: &MachineId, marks: &Mutex<BTreeSet<MachineId>>) {
    match orders.throttle(vmm::ThrottleRequest { share: 1.0 }).await {
        Ok(_) => tracing::debug!(%id, "a machine found again runs freely"),
        Err(status)
            if matches!(
                status.code(),
                tonic::Code::Unimplemented | tonic::Code::FailedPrecondition
            ) => {}
        Err(status) => maybe_slowed(marks, id, status.message()),
    }
}

/// The vmm of `id` again, through the socket this worker knows it by, after
/// the work for the machine ended without handing it back.
async fn found_again<C: Cluster, P: Processes>(
    shared: &Shared<C, P>,
    id: &MachineId,
) -> Option<Running> {
    let socket = shared
        .parts
        .sockets
        .read()
        .expect("the sockets are not poisoned")
        .get(id)
        .cloned()?;
    let mut orders = crate::vmm::orders(&socket);
    match holding(&mut orders).await {
        Ok(Holding::Machine(held, phase, has, boots, ..)) if held == *id => {
            run_freely(&mut orders, id, &shared.maybe_slowed).await;
            Some(found_running(socket, orders, phase, has, boots))
        }
        Ok(_) | Err(_) => None,
    }
}

fn asked_about(asked: &crate::peers::Asked) -> MachineId {
    use crate::peers::Asked;
    match asked {
        Asked::Expect { machine, .. } | Asked::Forget { machine, .. } => machine.clone(),
        Asked::Bring(coming) => MachineId::from(coming.machine.as_str()),
        Asked::Pages(pages) => MachineId::from(pages.first.machine.as_str()),
        Asked::Last(last) => MachineId::from(last.first.machine.as_str()),
        Asked::Run { machine, .. } => machine.clone(),
        Asked::Pushed { request, .. } => MachineId::from(request.machine.as_str()),
        Asked::Redirect { request, .. } => MachineId::from(request.machine.as_str()),
        Asked::Carry { request, .. } => MachineId::from(request.machine.as_str()),
    }
}

struct Absent {
    seen: Instant,
    position: u64,
    layers: BTreeSet<LocalLayer>,
}

/// Why a worker that answered `status` to an expect can never run the
/// machine, in its own words, when that is what it answered.
fn cannot_run_there(status: &tonic::Status) -> Option<String> {
    virtax_program::failure_detail::<crate::proto::CannotRunHere>(
        status,
        crate::peers::CANNOT_RUN_HERE,
    )
    .map(|refused| refused.why)
}

fn fresh(of: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    format!("{of}.{nanos:x}")
}

/// The index of the network device named `name` now, if there is one.
fn device_index(name: &str) -> Option<u32> {
    let name = std::ffi::CString::new(name).ok()?;
    // SAFETY: `name` is a NUL-terminated string that outlives the call, which reads it only.
    let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
    (index != 0).then_some(index)
}

pub fn memory_name(id: &MachineId) -> String {
    format!("virtax-{id}")
}

fn phase(value: i32) -> anyhow::Result<Phase> {
    Ok(match machine::Phase::try_from(value)? {
        machine::Phase::Stopped => Phase::Stopped,
        machine::Phase::Running => Phase::Running,
        machine::Phase::Paused => Phase::Paused,
        machine::Phase::Hibernated => Phase::Hibernated,
    })
}

/// The assets of the machine this worker runs, as it sees them now: none
/// for a machine that has none; a failure when its vmm cannot tell, for a
/// point kept without the assets its state was taken on could carry the
/// machine on nowhere else.
async fn seen_now(running: Option<&Running>) -> anyhow::Result<Option<SeenFile>> {
    let Some(running) = running else {
        return Ok(None);
    };
    let mut orders = running.orders.clone();
    match orders.seen(vmm::SeenRequest {}).await {
        Ok(seen) => {
            let seen = seen.into_inner();
            Ok(Some(SeenFile {
                assets: seen.assets,
                file: seen.file.into(),
            }))
        }
        Err(status)
            if virtax_program::failure_detail::<vmm::NoAssets>(&status, NO_ASSETS).is_some() =>
        {
            Ok(None)
        }
        Err(status) => {
            tracing::error!(status = %status.message(), "the vmm does not say what assets its machine sees; no point is kept without them");
            Err(anyhow!(
                "the vmm does not say what assets the machine sees, and a point kept without them could carry it on nowhere else: {}",
                status.message()
            ))
        }
    }
}

const NO_ASSETS: &str = "virtax.vmm.NoAssets";

const OTHER_ASSETS: &str = "virtax.vmm.OtherAssets";

static FETCHED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Removes what fetches of assets by an earlier run of this worker left in
/// `cache` when it ended in the middle of one.
fn sweep_fetching(cache: &Path) {
    let directory = cache.join(virtax_vmm::assets::seen::SEEN);
    let Ok(entries) = std::fs::read_dir(&directory) else {
        return;
    };
    let own = format!("{FETCHING_PREFIX}{}.", std::process::id());
    for entry in entries.filter_map(Result::ok) {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.starts_with(FETCHING_PREFIX) && !name.starts_with(&own) {
            match std::fs::remove_file(entry.path()) {
                Ok(()) => {
                    tracing::info!(file = %entry.path().display(), "what an earlier fetch of assets left is removed")
                }
                Err(error) => {
                    tracing::warn!(file = %entry.path().display(), "what an earlier fetch of assets left cannot be removed: {error}")
                }
            }
        }
    }
}

/// The assets named `seen`, as the worker `peer` sends them, written into
/// `making` with their holes kept, and then read back whole: only the very
/// assets `name` says are taken. Says how many bytes of data came.
async fn fetched_into(
    peer: &mut crate::peers::Client,
    seen: &str,
    making: &Path,
    name: &virtax_vmm::assets::SeenName,
) -> anyhow::Result<u64> {
    use std::os::unix::fs::{FileExt, OpenOptionsExt};
    let mut chunks = peer
        .assets(crate::proto::AssetsRequest {
            seen: seen.to_owned(),
        })
        .await
        .map_err(|status| anyhow!("it does not send them: {}", status.message()))?
        .into_inner();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o444)
        .open(making)
        .with_context(|| format!("cannot write {}", making.display()))?;
    let mut size = None;
    let mut bytes = 0;
    while let Some(chunk) = chunks
        .message()
        .await
        .map_err(|status| anyhow!("they stopped coming: {}", status.message()))?
    {
        if chunk.size > FETCHED_MOST {
            bail!(
                "they were said to be {} bytes, more than the {FETCHED_MOST} assets may be",
                chunk.size
            );
        }
        match size {
            None => size = Some(chunk.size),
            Some(said) if said != chunk.size => {
                bail!("they were said to be {said} bytes, then {}", chunk.size)
            }
            Some(_) => {}
        }
        let end = chunk.at.checked_add(chunk.data.len() as u64);
        if end.is_none_or(|end| end > chunk.size) {
            bail!("a piece of them lies past their end");
        }
        file.write_all_at(&chunk.data, chunk.at)
            .with_context(|| format!("cannot write {}", making.display()))?;
        bytes += chunk.data.len() as u64;
    }
    let size = size.ok_or_else(|| anyhow!("nothing of them came"))?;
    file.set_len(size)
        .with_context(|| format!("cannot write {}", making.display()))?;
    drop(file);
    let (checking, wanted) = (making.to_path_buf(), name.clone());
    tokio::task::spawn_blocking(move || virtax_vmm::assets::seen::opened_as(&checking, &wanted))
        .await
        .map_err(|error| anyhow!("they could not be read back: {error}"))?
        .map_err(|error| {
            anyhow!(
                "the copy is not the assets it is named after: {:#}",
                anyhow::Error::from(error)
            )
        })?;
    Ok(bytes)
}

fn refused(what: &'static str) -> impl FnOnce(tonic::Status) -> anyhow::Error {
    move |status| anyhow!("the vmm refused to {what}: {}", status.message())
}

enum Holding {
    Nothing,
    /// The machine, its phase, what it has, its boots, the blocks it lost,
    /// the devices it left needing a reset, and whether the vmm holds it
    /// built ahead, waiting for its state.
    Machine(
        MachineId,
        Phase,
        alter::Has,
        u64,
        Vec<String>,
        Vec<String>,
        bool,
    ),
}

/// Shows the blocks of machine `id` its vmm cannot get back from the storage
/// server as the machine's trouble: an error when they change, and its
/// waiting reason for as long as they are lost.
fn say_lost(id: &MachineId, lost: &[String]) {
    if lost.is_empty() {
        waiting::over(id, waiting::Source::Lost);
        return;
    }
    let why = format!(
        "its block{} {} cannot be had back from the storage server: the machine gets no answer from {}",
        if lost.len() == 1 { "" } else { "s" },
        lost.join(", "),
        if lost.len() == 1 { "it" } else { "them" },
    );
    if waiting::reason(id, waiting::Source::Lost).as_deref() != Some(why.as_str()) {
        tracing::error!(%id, ?lost, "{why}");
    }
    waiting::says(id, waiting::Source::Lost, why);
}

/// Shows the devices machine `id` set up so that they cannot run, which its
/// vmm says wait for the machine to reset them, as the machine's trouble: a
/// warning when they change, and its waiting reason for as long as they wait.
/// The machine runs on without them.
fn say_reset(id: &MachineId, reset: &[String]) {
    if reset.is_empty() {
        waiting::over(id, waiting::Source::Reset);
        return;
    }
    let why = format!(
        "the machine set up its {} so that {} cannot run: it needs a restart from inside",
        reset.join(", "),
        if reset.len() == 1 { "it" } else { "they" },
    );
    if waiting::reason(id, waiting::Source::Reset).as_deref() != Some(why.as_str()) {
        tracing::warn!(%id, ?reset, "{why}");
    }
    waiting::says(id, waiting::Source::Reset, why);
}

async fn holding(orders: &mut Orders) -> anyhow::Result<Holding> {
    let answer = tokio::time::timeout(ASKING, orders.holding(vmm::HoldingRequest {}))
        .await
        .context("the vmm does not answer")?
        .map_err(refused("say what it holds"))?
        .into_inner();
    Ok(match answer.holding {
        Some(vmm::holding_answer::Holding::Busy(busy)) => {
            let held = busy.holding.context("a busy vmm named no machine")?;
            Holding::Machine(
                MachineId::from(held.id.as_str()),
                phase(busy.phase)?,
                alter::Has::from(&held),
                busy.boots,
                busy.lost,
                busy.reset,
                busy.prepared,
            )
        }
        Some(vmm::holding_answer::Holding::Spare(_)) | None => Holding::Nothing,
    })
}

impl<C: Cluster, P: Processes> Worker<C, P> {
    pub fn new(parts: Parts<C, P>) -> anyhow::Result<Self> {
        let held_path = parts.paths.held.clone();
        let mut held = Held::load(&parts.paths.held)?;
        let took_up = held.take_up(parts.memory.as_ref());
        parts.link.heard.keep_left(held.left());
        let rests = kept_rests(&rests_path(&parts.paths.held), STILL_AT_MOST_KEPT);
        let left = left_over::load(&left_over::path(&parts.paths.held));
        let arriving = kept_arriving(&arriving_path(&parts.paths.held));
        let (wake, woken) = tokio::sync::mpsc::unbounded_channel();
        let (to_forget, network_again, taps_here) = match &parts.network {
            Some(network) => {
                let network = network.lock().expect("the network is not poisoned");
                (
                    Some((network.to_forget(), network.settings().pins.clone())),
                    Some(network.again()),
                    Some(network.taps_here()),
                )
            }
            None => (None, None, None),
        };
        let worker = Self {
            shared: Arc::new(Shared {
                to_forget,
                network_again,
                look_applies: AtomicBool::new(false),
                taps_here,
                parts,
                held: Mutex::new(held),
                spares: Mutex::default(),
                stocking: AtomicBool::new(false),
                saving: Mutex::default(),
                lives: Mutex::default(),
                freezes_ordered: Mutex::default(),
                expecting: Mutex::default(),
                redirected: Mutex::default(),
                using: Mutex::default(),
                in_background: Mutex::default(),
                outside_looked: Mutex::default(),
                outside_unread: AtomicBool::new(false),
                routed: Mutex::default(),
                speaker: None,
                announced: None,
                early: Mutex::default(),
                announcing_at_most: ANNOUNCING_AT_MOST,
                untapped: Mutex::default(),
                called_off: Mutex::default(),
                bringing: Mutex::default(),
                merge_failed: Mutex::default(),
                receiving: tokio::sync::Mutex::default(),
                arrivals: Mutex::default(),
                arriving: Mutex::new(arriving),
                landing: Arc::default(),
                runs: Arc::default(),
                longest: LONGEST,
                move_way: virtax_cluster::configuration::MoveWay::default(),
                still: straight::STILL,
                still_at_most: STILL_AT_MOST,
                switch_rests: Mutex::new(rests),
                maybe_slowed: Mutex::new(BTreeSet::new()),
                recent_rates: Mutex::new(BTreeMap::new()),
                move_connections: virtax_cluster::configuration::MoveConnections::default(),
                cannot_release: AtomicBool::new(false),
                coming_disks: Mutex::new(BTreeMap::new()),
                takes: Mutex::new(BTreeMap::new()),
                move_peers: Mutex::new(BTreeMap::new()),
                last_parts: Mutex::new(BTreeMap::new()),
                attempts: Mutex::new(BTreeMap::new()),
                left_over: Mutex::new(left),
                regions_removed: std::sync::atomic::AtomicU64::new(0),
                forgets: Mutex::new(left_over::Forgets::default()),
                refused_tried: Mutex::new(BTreeMap::new()),
                steps: Arc::new(durable::Disk),
                left_over_file: Arc::new(durable::Kept::new(
                    left_over::path(&held_path),
                    "the regions left over",
                )),
                held_file: Arc::new(durable::Kept::new(held_path, "what the worker holds")),
                windows: Mutex::new(BTreeMap::new()),
                receives: Mutex::new(BTreeMap::new()),
                silences: Silences::default(),
                fetching_assets: FETCHING_ASSETS,
                #[cfg(test)]
                after_waking: Duration::ZERO,
                sent: Mutex::default(),
                guests: crate::services::Guests::default(),
                library: None,
                showing: crate::peers::Showing::default(),
                vmm_telemetry: None,
                telemetry_attached: Arc::new(Mutex::new(BTreeSet::new())),
                gate: Arc::default(),
                wake,
                try_now: Mutex::default(),
            }),
            slots: BTreeMap::new(),
            asks: BTreeMap::new(),
            making: Arc::default(),
            unmade: Started::default(),
            captured: BTreeSet::new(),
            asked: None,
            asked_local: Instant::now(),
            absent: None,
            woken,
            unanswered: BTreeSet::new(),
            found_running: Some(Vec::new()),
            copies: BTreeMap::new(),
            send_again: BTreeMap::new(),
            gone_copies: BTreeMap::new(),
            healing: BTreeMap::new(),
            arrived: BTreeMap::new(),
            held: None,
            #[cfg(test)]
            passes: Arc::default(),
        };
        if took_up {
            worker.shared.keep_held(durable::Keeping::Synced);
        }
        Ok(worker)
    }

    fn shared_mut(&mut self) -> &mut Shared<C, P> {
        Arc::get_mut(&mut self.shared).expect("a worker is set up before it works")
    }

    /// The version of init's library every running oci machine here is to
    /// use; none unless given.
    #[must_use]
    /// How many layers a region of a machine's memory may have before it is
    /// made shorter.
    pub fn with_longest(mut self, longest: usize) -> Self {
        self.shared_mut().longest = longest;
        self
    }

    /// How machines move away from this worker: straight, in rounds, unless
    /// given.
    /// Shares with whoever else asks this worker of its machines which ones
    /// are landing here.
    #[cfg(test)]
    pub fn with_steps(mut self, steps: Arc<dyn durable::Steps>) -> Self {
        runs::written_with(&self.shared_mut().runs, Arc::clone(&steps));
        self.shared_mut().steps = steps;
        self
    }

    /// Keeps `told` to what the host's speaker is to be told: every connected
    /// network and every net of one at this host; `announced` is what it has
    /// answered for, which a machine's start and a move wait on.
    pub fn with_speaker(
        mut self,
        told: tokio::sync::watch::Sender<Option<crate::speaker::Told>>,
        announced: tokio::sync::watch::Receiver<crate::speaker::Told>,
    ) -> Self {
        let shared = self.shared_mut();
        shared.speaker = Some(told);
        shared.announced = Some(announced);
        self
    }

    /// Waits at most `at_most` for the speaker, in place of
    /// [`ANNOUNCING_AT_MOST`].
    #[cfg(test)]
    pub fn announcing_at_most(mut self, at_most: Duration) -> Self {
        self.shared_mut().announcing_at_most = at_most;
        self
    }

    pub fn with_landing(mut self, landing: Landing) -> Self {
        self.shared_mut().landing = landing;
        self
    }

    /// Shares with whoever answers whether this worker runs a machine what it
    /// knows of each machine's guest.
    pub fn with_runs(mut self, runs: runs::Runs) -> Self {
        runs::kept_at(&runs, runs::path(&self.shared_mut().parts.paths.held));
        runs::written_with(&runs, Arc::clone(&self.shared_mut().steps));
        self.shared_mut().runs = runs;
        self
    }

    pub fn with_move_way(mut self, way: virtax_cluster::configuration::MoveWay) -> Self {
        self.shared_mut().move_way = way;
        self
    }

    /// The common configuration's stillness for moves: what the switch aims
    /// at, and the longest a move may hold a machine still.
    pub fn with_stills(mut self, still: Option<Duration>, at_most: Option<Duration>) -> Self {
        let shared = self.shared_mut();
        shared.still = still.unwrap_or(straight::STILL);
        shared.still_at_most = at_most.unwrap_or(STILL_AT_MOST);
        let at_most = shared.still_at_most;
        let rests = shared
            .switch_rests
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let before = rests.len();
        rests.retain(|rest| *rest < at_most);
        if rests.len() < before {
            tracing::warn!(
                dropped = before - rests.len(),
                at_most_ms = at_most.as_millis(),
                "kept rests of this worker's switches longer than a machine may be held still are dropped"
            );
        }
        self
    }

    /// How a move's calls reach the worker the machine moves to: all on one
    /// connection unless given.
    pub fn with_move_connections(
        mut self,
        connections: virtax_cluster::configuration::MoveConnections,
    ) -> Self {
        self.shared_mut().move_connections = connections;
        self
    }

    pub fn with_library(mut self, library: Option<crate::services::library::Library>) -> Self {
        self.shared_mut().library = library;
        self
    }

    /// The assets this worker's moves show the workers they go to, as its
    /// peers' server answers for them.
    pub fn with_showing(mut self, showing: crate::peers::Showing) -> Self {
        self.shared_mut().showing = showing;
        self
    }

    pub fn with_vmm_telemetry(
        mut self,
        vmm_telemetry: Option<virtax_program::telemetry::VmmForwarder>,
    ) -> Self {
        self.shared_mut().vmm_telemetry = vmm_telemetry;
        self
    }

    /// The guest services whose files this worker gives the machines that
    /// have them; none unless given.
    #[must_use]
    pub fn with_guests(mut self, guests: crate::services::Guests) -> Self {
        self.shared_mut().guests = guests;
        self
    }

    /// How long the storage server may say nothing while work waits on it;
    /// [`SILENCE`] and [`SILENCE_SAVING`] unless given.
    #[cfg(test)]
    #[must_use]
    pub fn with_silences(mut self, silences: Silences) -> Self {
        self.shared_mut().silences = silences;
        self
    }

    /// The longest a coming machine's assets may take to come;
    /// [`FETCHING_ASSETS`] unless given.
    #[cfg(test)]
    #[must_use]
    pub fn with_fetching_assets(mut self, within: Duration) -> Self {
        self.shared_mut().fetching_assets = within;
        self
    }

    /// How long a machine's task lingers after it woke the work; none unless
    /// given.
    #[cfg(test)]
    #[must_use]
    pub fn with_after_waking(mut self, after: Duration) -> Self {
        self.shared_mut().after_waking = after;
        self
    }

    /// What the worker shares with its tasks, for a test to look into.
    #[cfg(test)]
    fn shared(&self) -> Arc<Shared<C, P>> {
        Arc::clone(&self.shared)
    }

    /// How many passes the worker has made, counted from here on.
    #[cfg(test)]
    pub(super) fn passes(&self) -> Arc<std::sync::atomic::AtomicUsize> {
        Arc::clone(&self.passes)
    }

    pub fn answering(mut self, asked: tokio::sync::mpsc::Receiver<crate::peers::Asking>) -> Self {
        self.asked = Some(asked);
        self
    }

    pub async fn work(mut self, stop: CancellationToken) -> anyhow::Result<()> {
        std::fs::create_dir_all(&self.shared.parts.paths.vmms)?;
        sweep_fetching(&self.shared.parts.processes.assets());
        self.inventory().await?;
        if self.unanswered.is_empty() {
            runs::ready(&self.shared.runs);
        }
        self.asked = self
            .asked
            .take()
            .map(|asked| self.answer_calls(asked, stop.clone()));
        let mut changes = self.shared.parts.cluster.changes();
        let mut ticked = true;
        loop {
            changes.mark_unchanged();
            self.forget_called_off();
            self.shared.unfollow_not_coming();
            self.pass(ticked).await;
            self.take_the_taps();
            ticked = false;
            let mut stopped = false;
            let asking = {
                let (asked, woken) = (&mut self.asked, &mut self.woken);
                let asked = async {
                    match asked.as_mut() {
                        Some(asked) => asked.recv().await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    _ = changes.changed() => None,
                    () = tokio::time::sleep(TICK) => {
                        ticked = true;
                        None
                    }
                    _ = woken.recv() => None,
                    asking = asked => asking,
                    () = stop.cancelled() => {
                        stopped = true;
                        None
                    }
                }
            };
            if stopped {
                self.wind_down().await;
                return Ok(());
            }
            if let Some(asking) = asking {
                self.take_asking(asking);
                while let Some(asking) = self.asked.as_mut().and_then(|asked| asked.try_recv().ok())
                {
                    self.take_asking(asking);
                }
            }
        }
    }

    /// Takes up the calls of other workers from `asked` as they come, until
    /// `stop`: a moving machine's pages, last, disks, packets and run each by
    /// a task of its own at once, never behind a pass of the work loop, and
    /// refused once the stop has begun; the others, in order, through what
    /// this answers, to the work loop. A machine's pages, last and run never
    /// overtake its Expect: the worker it moves from sends them only once
    /// this worker answered the Expect, and lays only the attempt expected.
    fn answer_calls(
        &self,
        mut asked: tokio::sync::mpsc::Receiver<crate::peers::Asking>,
        stop: CancellationToken,
    ) -> tokio::sync::mpsc::Receiver<crate::peers::Asking> {
        let (forward, forwarded) = tokio::sync::mpsc::channel(16);
        let shared = Arc::clone(&self.shared);
        tokio::spawn(async move {
            loop {
                let asking = tokio::select! {
                    asking = asked.recv() => asking,
                    () = stop.cancelled() => None,
                };
                let Some(asking) = asking else {
                    return;
                };
                if let Some(asking) = Self::by_itself(&shared, &stop, asking)
                    && forward.send(asking).await.is_err()
                {
                    return;
                }
            }
        });
        forwarded
    }

    /// Takes up a call that a task of its own answers, or refuses it once
    /// the stop has begun; answers any other call as it came.
    fn by_itself(
        shared: &Arc<Shared<C, P>>,
        stop: &CancellationToken,
        asking: crate::peers::Asking,
    ) -> Option<crate::peers::Asking> {
        use crate::peers::Asked;
        let crate::peers::Asking {
            asked,
            answer,
            since,
        } = asking;
        let stopping = stop.is_cancelled() || shared.gate.closed();
        let shared = Arc::clone(shared);
        let task: std::pin::Pin<Box<dyn Future<Output = ()> + Send>> = match asked {
            Asked::Pages(pages) => {
                let crate::peers::Pages { first, rest, held } = *pages;
                Box::pin(async move {
                    let id = MachineId::from(first.machine.as_str());
                    if let Err(why) = runs::takes(&shared.runs, &id) {
                        let _ = held.send(Err(crate::peers::NotHeld::Refused(why)));
                        return;
                    }
                    let written = shared.take_pages(first, rest).await;
                    let _ = held.send(written.map_err(|error| {
                        let why = format!("{error:#}");
                        match error.chain().any(|cause| cause.is::<laying::Bound>()) {
                            true => crate::peers::NotHeld::Stalled(why),
                            false => crate::peers::NotHeld::Refused(why),
                        }
                    }));
                })
            }
            Asked::Last(last) => {
                let crate::peers::Last { first, rest, ready } = *last;
                Box::pin(async move {
                    let id = MachineId::from(first.machine.as_str());
                    if let Some(why) = shared.parts.cluster.held() {
                        let _ = ready.send(Err(format!(
                            "this worker cannot follow the cluster, so it takes the last of no machine: {why}"
                        )));
                        return;
                    }
                    if let Err(why) = runs::takes(&shared.runs, &id) {
                        let _ = ready.send(Err(why));
                        return;
                    }
                    let readied = shared.take_last(first, rest).await;
                    let _ = ready.send(readied.map_err(|error| format!("{error:#}")));
                })
            }
            Asked::Pushed { request, followed } => Box::pin(async move {
                let done = shared.disk_pushed(request).await;
                let _ = followed.send(done.map_err(|error| format!("{error:#}")));
            }),
            Asked::Redirect {
                request,
                redirected,
            } => Box::pin(async move {
                let done = shared.redirected_here(&request);
                let _ = redirected.send(done.map_err(|error| format!("{error:#}")));
            }),
            Asked::Carry { request, carried } => Box::pin(async move {
                let done = shared.carried_here(&request);
                let _ = carried.send(done.map_err(|error| format!("{error:#}")));
            }),
            Asked::Run {
                machine,
                sends_again,
                ran,
            } => Box::pin(async move {
                if let Err(why) = runs::takes(&shared.runs, &machine) {
                    let _ = ran.send(Err(crate::peers::NotRun::Refused(why)));
                    return;
                }
                let done = shared.runs_here(&machine).await;
                let _ = ran.send(done.map_err(|error| {
                    let why = format!("{error:#}");
                    match sends_again && error.is::<SentLost>() {
                        true => crate::peers::NotRun::Lost(why),
                        false => crate::peers::NotRun::Refused(why),
                    }
                }));
            }),
            Asked::Expect { ref machine, .. }
                if let Err(why) = runs::takes(&shared.runs, machine) =>
            {
                let _ = answer.send(Err(why));
                return None;
            }
            Asked::Expect { .. } if let Some(why) = shared.parts.cluster.held() => {
                let _ = answer.send(Err(format!(
                    "this worker cannot follow the cluster, so no machine moves to it: {why}"
                )));
                return None;
            }
            asked @ (Asked::Expect { .. } | Asked::Bring(_) | Asked::Forget { .. }) => {
                return Some(crate::peers::Asking {
                    asked,
                    answer,
                    since,
                });
            }
        };
        if stopping {
            let _ = answer.send(Err(String::from(
                "this worker stops: it takes no moving machine's work from now on",
            )));
            return None;
        }
        let _ = answer.send(Ok(()));
        tokio::spawn(task);
        None
    }

    /// Queues a call of another worker about a machine for that machine.
    fn take_asking(&mut self, asking: crate::peers::Asking) {
        let about = asked_about(&asking.asked);
        self.asks.entry(about).or_default().push_back(asking);
    }

    /// Forgets, as if the worker each comes from had asked, every machine
    /// expected here that this worker's view no longer has moving here and
    /// that is not here either: a move called off whose forget never came.
    /// What was made ready for it, its packets' place and the connections
    /// carried for it included, is undone.
    fn forget_called_off(&mut self) {
        let node = self.shared.node();
        let state = self.shared.parts.cluster.state();
        let called_off: Vec<(MachineId, NodeName)> = lock(&self.shared.expecting)
            .iter()
            .filter(|(id, _)| {
                state.machines.get(*id).is_none_or(|machine| {
                    machine.moving.as_ref() != Some(&node) && machine.on.as_ref() != Some(&node)
                })
            })
            .map(|(id, expected)| (id.clone(), expected.from.clone()))
            .collect();
        for (id, from) in called_off {
            let queued = self.asks.entry(id.clone()).or_default();
            if queued
                .iter()
                .any(|asking| matches!(asking.asked, crate::peers::Asked::Forget { .. }))
            {
                continue;
            }
            tracing::info!(%id, %from, "a machine expected here is no longer moving here in this worker's view: it is forgotten");
            let (answer, _) = tokio::sync::oneshot::channel();
            queued.push_back(crate::peers::Asking {
                asked: crate::peers::Asked::Forget {
                    machine: id,
                    from,
                    attempt: None,
                },
                answer,
                since: Instant::now(),
            });
        }
    }

    /// The stop: from now on this worker ends no vmm and holds no machine
    /// still anew. The work that holds a machine still is waited for, at most
    /// as long as the machine may be held still and its run answered, and
    /// never longer than `STOP_WAITS_AT_MOST`; every other work is ended at
    /// once. Every vmm is left as it is, for the next worker's inventory.
    ///
    /// What a cut leaves, by the kind of work: a move cut before its switch
    /// is agreed leaves the machine paused here, and the next worker resumes
    /// it; a move cut after its switch is agreed, before the other worker
    /// says the machine runs there, leaves the still copy, which the next
    /// worker never resumes and ends once the other worker says the machine
    /// runs there. A hibernation holds the machine still through saving its
    /// memory to the pool, which can outlast the wait for a big machine: cut,
    /// it leaves the machine paused, and the next worker, finding it paused
    /// and wanted hibernated, hibernates it again: correct, only slower. A
    /// capture cut leaves the machine paused; the next worker resumes it and
    /// the point is taken again.
    async fn wind_down(&mut self) {
        let still = self.shared.gate.close();
        let state = self.shared.parts.cluster.state();
        let longest = still
            .iter()
            .filter_map(|id| state.machines.get(id))
            .map(|machine| {
                machine
                    .held_still_at_most
                    .unwrap_or(self.shared.still_at_most)
            })
            .max()
            .unwrap_or_default()
            + RUNNING_HERE;
        if longest > STOP_WAITS_AT_MOST {
            tracing::warn!(
                asked_ms = longest.as_millis(),
                waited_ms = STOP_WAITS_AT_MOST.as_millis(),
                "a machine held still may be held longer than a stop waits: the stop waits at most {} s",
                STOP_WAITS_AT_MOST.as_secs()
            );
        }
        let longest = longest.min(STOP_WAITS_AT_MOST);
        tracing::info!(still = ?still, "the worker stops: it ends no vmm from now on; the work that holds a machine still is waited for, every other work is ended");
        for (id, slot) in &self.slots {
            if let Some(busy) = &slot.busy
                && !still.contains(id)
            {
                busy.abort();
            }
        }
        if !still.is_empty()
            && !self
                .shared
                .gate
                .released_by(tokio::time::Instant::now() + longest)
                .await
        {
            tracing::warn!(
                waited_ms = longest.as_millis(),
                "the work that holds a machine still did not end in time; it is ended, and its vmm is left as it is"
            );
        }
        for slot in self.slots.values_mut() {
            if let Some(busy) = slot.busy.take() {
                busy.abort();
                let _ = busy.await;
            }
        }
    }

    /// The vmms here that hold, paused, a machine the state has on another
    /// worker: the still copy a move left when this worker's program was
    /// stopped before the move's last step. Such a copy is never resumed: it
    /// is kept as it is, and the worker the machine moved to is told to run
    /// it (harmless when it runs there already), again at every pass until it
    /// says it does; then the copy is ended. A copy whose machine the state
    /// places here again is ended too, never resumed. Answers each copy, and
    /// whether it is ended now.
    fn still_copies(
        &mut self,
        state: &State,
        here: &BTreeSet<MachineId>,
        node: &NodeName,
        position: u64,
    ) -> BTreeMap<MachineId, bool> {
        let found: Vec<(MachineId, Option<NodeName>)> = self
            .slots
            .iter()
            .filter(|(id, slot)| {
                slot.busy.is_none()
                    && slot
                        .seen
                        .as_ref()
                        .is_some_and(|seen| seen.phase == Phase::Paused)
                    && (here.contains(*id) || still_elsewhere(state, id, node).is_some())
                    && (!here.contains(*id) || self.copies.contains_key(*id))
            })
            .map(|(id, _)| (id.clone(), still_elsewhere(state, id, node)))
            .collect();
        for (id, copy) in &self.copies {
            let stopped = self.slots.get(id).is_some_and(|slot| slot.busy.is_none())
                && !found.iter().any(|(found, _)| found == id)
                && !copy.runs_there.load(Ordering::Acquire)
                && state.machines.get(id).is_none_or(|machine| {
                    machine.wanted == Phase::Stopped && machine.on.as_ref() != Some(node)
                });
            if stopped {
                tracing::info!(%id, on = %copy.on, "the still copy of a machine that moved is ended by its stop: the worker it moved to is told it is gone");
                self.gone_copies
                    .entry(id.clone())
                    .or_insert_with(|| GoneCopy {
                        to: copy.on.clone(),
                        since: Instant::now(),
                        telling: None,
                        told: Arc::default(),
                    });
            }
        }
        let slots = &self.slots;
        self.copies.retain(|id, _| {
            found.iter().any(|(found, _)| found == id)
                || slots.get(id).is_some_and(|slot| slot.busy.is_some())
        });
        let mut copies = BTreeMap::new();
        for (id, on) in found {
            let Some(on) = on else {
                tracing::info!(%id, "the still copy of a machine that moved away is placed here again (it was brought back): its disks and packets are taken back and it goes on here as it is wanted");
                crate::waiting::over(&id, crate::waiting::Source::Moved);
                self.copies.remove(&id);
                continue;
            };
            let copy = self
                .copies
                .entry(id.clone())
                .or_insert_with(|| Copy::new(on.clone()));
            if copy.on != on {
                *copy = Copy::new(on.clone());
            }
            let lost = lock(&copy.lost).take();
            if let Some(why) = lost {
                if copy.sent_again >= SENT_AGAIN_AT_MOST {
                    copy.refused.store(true, Ordering::Release);
                }
                if copy.sent_again < SENT_AGAIN_AT_MOST && !copy.asked_back {
                    copy.sent_again += 1;
                    tracing::warn!(%id, %on, times = copy.sent_again, "{on} lost what was sent of the machine: its still copy here is sent again ({why})");
                    self.send_again.insert(id.clone(), (on.clone(), why));
                    copies.insert(id, false);
                    continue;
                }
                tracing::warn!(%id, %on, "{on} lost what was sent of the machine, which was sent again {SENT_AGAIN_AT_MOST} times already: its still copy is kept held still here ({why})");
            }
            if copy
                .asking
                .as_ref()
                .is_some_and(tokio::task::JoinHandle::is_finished)
            {
                copy.asking = None;
            }
            if copy
                .back
                .as_ref()
                .is_some_and(tokio::task::JoinHandle::is_finished)
            {
                copy.back = None;
                let said = lock(&copy.back_said).take();
                if let Some(back) = said {
                    copy.asked_back |= back.asked();
                    copy.back_tries += 1;
                    if let Some(why) = back.again() {
                        let again = switch::back_again(copy.back_tries);
                        copy.back_next = Some(Instant::now() + again);
                        crate::waiting::says(
                            &id,
                            crate::waiting::Source::Moved,
                            switch::waits_to_ask_back(&on, copy.back_tries, why, again),
                        );
                    } else {
                        copy.back_next = Some(Instant::now() + MOVING_ON);
                    }
                }
            }
            let arriving_there = state
                .machines
                .get(&id)
                .is_some_and(|machine| machine.arriving.is_some());
            if copy.back.is_none()
                && arriving_there
                && copy.refused.load(Ordering::Acquire)
                && copy.found_at.elapsed() >= BACK_AFTER
                && copy.back_next.is_none_or(|next| Instant::now() >= next)
            {
                tracing::warn!(%id, %on, "{on} does not run the machine: its still copy here is asked back");
                let (cluster, machine, to, said) = (
                    Arc::clone(&self.shared.parts.cluster),
                    id.clone(),
                    on.clone(),
                    Arc::clone(&copy.back_said),
                );
                copy.back = Some(tokio::spawn(async move {
                    let back = switch::ask_back(cluster.as_ref(), &machine, &to).await;
                    *lock(&said) = Some(back);
                }));
            }
            if copy.runs_there.load(Ordering::Acquire) {
                tracing::info!(%id, %on, "the still copy of a machine that moved there runs there now: it is ended here");
                crate::waiting::over(&id, crate::waiting::Source::Moved);
                copies.insert(id, true);
                continue;
            }
            tracing::warn!(%id, %on, "this vmm holds the still copy of a machine that moved to {on}: it is kept paused and never resumed, until {on} says the machine runs there");
            if let Some(wanted) = state
                .machines
                .get(&id)
                .map(|machine| machine.wanted)
                .filter(|wanted| !matches!(wanted, Phase::Running | Phase::Paused))
            {
                tracing::warn!(%id, %on, %wanted, "a machine wanted otherwise is still on its way to {on}: its only copy here is kept until {on} runs it");
            }
            crate::waiting::says(
                &id,
                crate::waiting::Source::Moved,
                not_run_there(&on, "it is asked again at every pass"),
            );
            if copy.asking.is_none() {
                let peer = self.shared.parts.cluster.peer(&on);
                let machine = id.0.clone();
                let runs_there = Arc::clone(&copy.runs_there);
                let lost = Arc::clone(&copy.lost);
                let refused = Arc::clone(&copy.refused);
                copy.asking = Some(tokio::spawn(async move {
                    let Some(mut peer) = peer else {
                        return;
                    };
                    let told = tokio::time::timeout(
                        TELLING_RUN,
                        peer.run(crate::proto::RunRequest {
                            machine,
                            at: position,
                            sends_again: true,
                        }),
                    )
                    .await;
                    match told {
                        Ok(Ok(_)) => runs_there.store(true, Ordering::Release),
                        Ok(Err(status)) if status.code() == tonic::Code::NotFound => {
                            *lock(&lost) = Some(status.message().to_owned());
                        }
                        Ok(Err(_)) => refused.store(true, Ordering::Release),
                        Err(_) => {}
                    }
                }));
            }
            copies.insert(id, false);
        }
        copies
    }

    /// Tells the worker each still copy ended by a stop had moved to that the
    /// copy is gone, once its vmm here is ended: that worker forgets the
    /// machine's coming, so that a start there is a cold one and not refused
    /// for a memory that never comes. Told again at every pass until it
    /// answers, for [`TELLING_GONE`] at most.
    fn tell_copies_gone(&mut self) {
        let node = self.shared.node();
        let slots = &self.slots;
        self.gone_copies.retain(|id, gone| {
            if slots
                .get(id)
                .is_some_and(|slot| slot.busy.is_some() || slot.running.is_some())
            {
                return true;
            }
            if gone
                .telling
                .as_ref()
                .is_some_and(|telling| !telling.is_finished())
            {
                return true;
            }
            if gone.told.load(Ordering::Acquire) {
                tracing::info!(%id, to = %gone.to, "the worker a stopped machine moved to knows its still copy is gone");
                return false;
            }
            if gone.since.elapsed() > TELLING_GONE {
                tracing::warn!(%id, to = %gone.to, "the worker a stopped machine moved to was not told within {} s that its still copy is gone; it is no longer told", TELLING_GONE.as_secs());
                return false;
            }
            let Some(mut peer) = self.shared.parts.cluster.peer(&gone.to) else {
                return true;
            };
            let (machine, from, told) = (id.0.clone(), node.0.clone(), Arc::clone(&gone.told));
            gone.telling = Some(tokio::spawn(async move {
                let forgotten = tokio::time::timeout(
                    TELLING_RUN,
                    peer.forget(crate::proto::ForgetRequest {
                        machine,
                        from,
                        attempt: String::new(),
                    }),
                )
                .await;
                if matches!(forgotten, Ok(Ok(_))) {
                    told.store(true, Ordering::Release);
                }
            }));
            true
        });
    }

    async fn inventory(&mut self) -> anyhow::Result<()> {
        let mut sockets: Vec<PathBuf> = std::fs::read_dir(&self.shared.parts.paths.vmms)?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "sock")
            })
            .collect();
        sockets.sort();
        for socket in sockets {
            self.take_in(socket).await;
        }
        Ok(())
    }

    /// Once, after the first pass whose routes were applied: puts this
    /// worker's program on the taps of
    /// the machines that ran on through its restart. Each tap is told its
    /// net's address, as the vmm says it, and its scope, as the cluster's
    /// state gives it; a tap whose net the state does not give keeps the
    /// program it had, which the network says.
    fn take_the_taps(&mut self) {
        // Only once the routes are in: a pass held up, or one whose apply
        // failed, leaves the old programs on their old maps, as before.
        if self.found_running.is_none() || lock(&self.shared.routed).is_none() {
            return;
        }
        let Some(found) = self.found_running.take() else {
            return;
        };
        let Some(network) = self.shared.parts.network.clone() else {
            return;
        };
        let state = self.shared.parts.cluster.state();
        let mut taps = Vec::new();
        for (id, nets) in &found {
            let wanted = state.machines.get(id);
            for net in nets {
                let scope = wanted
                    .and_then(|machine| machine.shape.nets.iter().find(|wanted| wanted.is(net)))
                    .and_then(crate::net::scope_of_net);
                let tap = crate::vmm::tap_name(&self.shared.parts.paths.taps, &id.0, &net.name.0);
                match (tap.parse(), net.address.parse(), scope) {
                    (Ok(tap), Ok(address), Some(scope)) => taps.push(virtax_network::FoundTap {
                        tap,
                        scope,
                        address,
                    }),
                    _ => {
                        tracing::warn!(%id, %tap, "the state does not say this net of a machine found running: its tap keeps the program it had")
                    }
                }
            }
        }
        network
            .lock()
            .expect("the network is not poisoned")
            .take_the_taps(&taps);
    }

    /// Looks at one vmm found on this worker: a spare one is kept spare, one
    /// that holds a machine is that machine's, and a socket nothing listens
    /// on any more is removed. A vmm that is there but does not answer, or
    /// answers with an error, keeps its socket and is looked at again at the
    /// next pass.
    async fn take_in(&mut self, socket: PathBuf) {
        let mut orders = crate::vmm::orders(&socket);
        match holding(&mut orders).await {
            Ok(Holding::Nothing) => {
                tracing::info!(socket = %socket.display(), "found a spare vmm");
                self.shared.attach_vmm_telemetry(&socket, orders);
                lock(&self.shared.spares).push(socket);
            }
            Ok(Holding::Machine(id, Phase::Stopped, has, _, _, _, true)) => {
                tracing::warn!(%id, socket = %socket.display(), "found a vmm holding a machine built ahead for its move here and never run: what came of it went with this worker's restart, so the vmm is ended with its taps; the machine is neither reported stopped nor are its disks let go here");
                if let Err(error) = self
                    .shared
                    .parts
                    .processes
                    .end(&socket, crate::vmm::ENDING)
                    .await
                {
                    tracing::warn!(%id, socket = %socket.display(), "the vmm built ahead does not end; it is looked at again: {error:#}");
                    self.unanswered.insert(socket);
                    return;
                }
                for net in &has.nets {
                    let tap =
                        crate::vmm::tap_name(&self.shared.parts.paths.taps, &id.0, &net.name.0);
                    match &self.shared.parts.network {
                        Some(network) => {
                            let untapped = tap.parse().and_then(|tap| {
                                network
                                    .lock()
                                    .expect("the network is not poisoned")
                                    .untap(&tap)
                            });
                            if let Err(error) = untapped {
                                tracing::warn!(%id, %tap, "the tap of the vmm built ahead stays: {error:#}");
                            }
                        }
                        None => self.shared.parts.processes.remove_tap(&tap),
                    }
                }
            }
            Ok(Holding::Machine(id, phase, has, boots, ..)) => {
                tracing::info!(%id, %phase, socket = %socket.display(), "found a machine running");
                if let Some(found) = &mut self.found_running {
                    found.push((id.clone(), has.nets.clone()));
                }
                runs::found(&self.shared.runs, &id, phase == Phase::Running);
                run_freely(&mut orders, &id, &self.shared.maybe_slowed).await;
                crate::waiting::found(&id);
                self.shared.attach_vmm_telemetry(&socket, orders.clone());
                self.shared.sockets_insert(&id, &socket);
                let slot = self.slots.entry(id).or_default();
                slot.seen = Some(Seen {
                    phase,
                    has: has.clone(),
                });
                slot.running = Some(found_running(socket, orders, phase, has, boots));
            }
            Err(error) if crate::vmm::listened(&socket) => {
                tracing::warn!(socket = %socket.display(), "a vmm that does not say what it holds keeps its socket; it is looked at again: {error:#}");
                self.unanswered.insert(socket);
            }
            Err(error) => {
                tracing::warn!(socket = %socket.display(), "a vmm socket nothing listens on is removed: {error:#}");
                let _ = std::fs::remove_file(&socket);
            }
        }
    }

    /// Takes back each machine whose task has ended: its vmm, and the points
    /// it captured.
    /// The pass of a worker held up, whose view stays where it was while the
    /// cluster goes on: nothing is decided from that view. What runs here
    /// runs on and what is paused stays paused; no machine is started,
    /// stopped, moved, hibernated or captured, no still copy is ended, no
    /// freeze, disk, route or layer is ordered from the state, and every
    /// machine here says that it waits for its worker. What was under way
    /// ends by the cluster's answers alone.
    fn held_pass(&mut self, why: String) {
        let node = self.shared.node();
        let state = self.shared.parts.cluster.state();
        let machines: BTreeSet<MachineId> = state
            .here(&node)
            .map(|(id, _)| id.clone())
            .chain(self.slots.keys().cloned())
            .collect();
        let says = format!("it waits for its worker, which cannot follow the cluster: {why}");
        for id in &machines {
            crate::waiting::says(id, crate::waiting::Source::Worker, says.clone());
        }
        if self.held.as_ref().is_none_or(|(was, _)| *was != why) {
            tracing::warn!(%why, machines = machines.len(), "this worker is held up: it decides nothing from its view, keeps what runs here running and starts, stops or moves nothing until it follows the cluster again");
        }
        let mut told = self.held.take().map(|(_, told)| told).unwrap_or_default();
        told.extend(machines);
        self.held = Some((why, told));
    }

    async fn reap(&mut self) {
        for (id, slot) in &mut self.slots {
            if !slot
                .busy
                .as_ref()
                .is_some_and(|busy| busy.is_finished() || slot.done.load(Ordering::Acquire))
            {
                continue;
            }
            let Some(busy) = slot.busy.take() else {
                continue;
            };
            match busy.await {
                Ok(back) => {
                    slot.running = back.running;
                    slot.quiet = back.quiet;
                    self.captured.extend(back.captured);
                    if let Some(asked) = slot.trying.take() {
                        slot.failing = match back.failed {
                            false => None,
                            true => Some(failed_again(
                                id,
                                slot.failing.take(),
                                asked,
                                slot.running.is_some(),
                            )),
                        };
                        if let Some(failing) = &slot.failing {
                            let (wake, next) = (self.shared.wake.clone(), failing.next);
                            tokio::spawn(async move {
                                tokio::time::sleep_until(next.into()).await;
                                let _ = wake.send(());
                            });
                        }
                    }
                }
                Err(error) => {
                    tracing::error!(%id, "the work for the machine ended without handing its vmm back: {error}");
                    slot.running = found_again(&self.shared, id).await;
                    slot.quiet = None;
                }
            }
            slot.seen = slot.running.as_ref().map(|running| Seen {
                phase: running.phase,
                has: running.has.clone(),
            });
        }
    }

    /// Tells a storage server whose store is new to it that the store is
    /// known, naming every volume the record has open here that a storage
    /// server served here before: one whose live layer is not in that store
    /// is not served from then on, and its machine is stopped here. A disk
    /// made or plugged since, never served, has nothing a store could have
    /// taken with it, and is opened as any new disk once the store is known.
    fn know_store(&self, state: &State, node: &NodeName) {
        let heard = &self.shared.parts.link.heard;
        let Some(store) = heard.take_fresh_store() else {
            return;
        };
        let volumes: Vec<VolumeName> = {
            let held = lock(&self.shared.held);
            state
                .volumes
                .iter()
                .filter(|(_, volume)| volume.open.as_ref() == Some(node))
                .map(|(name, _)| name)
                .filter(|name| served_before(&held.0, name))
                .cloned()
                .collect()
        };
        tracing::warn!(%store, open = volumes.len(), "the storage server's store is new to it: it is told the store is known, with every volume open here that it served before");
        self.shared
            .parts
            .link
            .order(Order::KnownStore { store, volumes });
    }

    /// Has the phase of each machine that runs or is paused here, with
    /// nothing working on it and nothing moving it, reported again when its
    /// view has a volume of it not open here: the cluster then opens its
    /// volumes here, as any transition does, and the machine can move again.
    /// Only when this worker's storage server has each such volume open and
    /// no other worker holds it, since a transition makes this worker the
    /// holder of every disk of the machine; otherwise the machine's waiting
    /// reason says what keeps it. Every [`HEALING_EVERY`] at most and
    /// [`HEALING_TRIES`] times; past that it is said, in the machine's waiting
    /// reason too, and left until the worker starts again.
    fn heal_open(&mut self, state: &State, node: &NodeName) {
        let warm = self
            .shared
            .parts
            .link
            .heard
            .read(|heard| heard.warm.clone());
        let mut seen = BTreeSet::new();
        for (id, slot) in &self.slots {
            let Some(phase) = slot.seen.as_ref().map(|seen| seen.phase) else {
                continue;
            };
            let settled = slot.busy.is_none()
                && matches!(phase, Phase::Running | Phase::Paused)
                && state.machines.get(id).is_some_and(|machine| {
                    machine.on.as_ref() == Some(node)
                        && machine.moving.is_none()
                        && machine.phase == phase
                });
            if !settled {
                continue;
            }
            let not_open = self.shared.not_open_here(state, id);
            if not_open.is_empty() {
                continue;
            }
            seen.insert(id.clone());
            let held_elsewhere: Vec<(VolumeName, NodeName)> = not_open
                .iter()
                .filter_map(|volume| {
                    let holder = state.volumes.get(volume)?.held.clone()?;
                    (holder != *node).then(|| (volume.clone(), holder))
                })
                .collect();
            let not_here: Vec<VolumeName> = not_open
                .iter()
                .filter(|volume| !warm.contains(*volume))
                .cloned()
                .collect();
            if !held_elsewhere.is_empty() || !not_here.is_empty() {
                let why = match held_elsewhere.is_empty() {
                    false => format!(
                        "its disks {not_open:?} are not open on this worker in the cluster's state, and another worker still has some of them ({held_elsewhere:?}): it cannot move until they are let go and open here"
                    ),
                    true => format!(
                        "its disks {not_open:?} are not open on this worker in the cluster's state, and this worker's storage server does not have {not_here:?} open: it cannot move until they are"
                    ),
                };
                if waiting::reason(id, waiting::Source::Open).as_deref() != Some(why.as_str()) {
                    tracing::warn!(%id, volumes = ?not_open, held = ?held_elsewhere, not_here = ?not_here, "{why}");
                }
                waiting::says(id, waiting::Source::Open, why);
                continue;
            }
            let healing = self.healing.entry(id.clone()).or_insert(Healing {
                tries: 0,
                next: Instant::now(),
            });
            if healing.tries >= HEALING_TRIES || Instant::now() < healing.next {
                continue;
            }
            healing.tries += 1;
            healing.next = Instant::now() + HEALING_EVERY;
            if healing.tries == HEALING_TRIES {
                let why = format!(
                    "its disks {not_open:?} are not open on this worker in the cluster's state after its phase was reported again {} times: it cannot move until this worker starts again",
                    healing.tries
                );
                tracing::error!(%id, volumes = ?not_open, "{why}");
                waiting::says(id, waiting::Source::Open, why);
            } else {
                tracing::warn!(%id, volumes = ?not_open, ?phase, try_ = healing.tries, "volumes of a machine running here are not open here in the cluster's view: its phase is reported again, so that they are");
                waiting::says(
                    id,
                    waiting::Source::Open,
                    format!(
                        "its disks {not_open:?} are not open on this worker in the cluster's state yet: its phase is reported again so that they are"
                    ),
                );
            }
            self.shared.report(id, phase);
        }
        for id in self.slots.keys().filter(|id| !seen.contains(*id)) {
            if waiting::reason(id, waiting::Source::Open).is_some() {
                waiting::over(id, waiting::Source::Open);
            }
        }
        self.healing
            .retain(|id, healing| seen.contains(id) || healing.tries >= HEALING_TRIES);
    }

    /// Has the phase of each machine that runs or is paused here, with
    /// nothing working on it and nothing moving it, told when the view still
    /// has it arriving from the worker it moved from: a switch leaves it so,
    /// and the worker it moved to says that it runs it, or holds it paused,
    /// whatever phase the cluster already has it in, also when this worker
    /// started again before saying so. Never for a machine this worker keeps
    /// as on its way here and never run here (its `arriving` record): what a
    /// vmm holds of it is not the machine, and the worker it left holds it
    /// still. Only the phase the view has, which ends its arriving and
    /// changes nothing else. Every [`HEALING_EVERY`] at most, for as long as
    /// the view has it arriving.
    fn tell_arrived(&mut self, state: &State, node: &NodeName) {
        let kept_arriving = lock(&self.shared.arriving).clone();
        let mut seen = BTreeSet::new();
        for (id, slot) in &self.slots {
            let Some(phase) = slot.seen.as_ref().map(|seen| seen.phase) else {
                continue;
            };
            let Some(from) = state
                .machines
                .get(id)
                .filter(|machine| {
                    slot.busy.is_none()
                        && matches!(phase, Phase::Running | Phase::Paused)
                        && !kept_arriving.contains(id)
                        && machine.on.as_ref() == Some(node)
                        && machine.moving.is_none()
                        && machine.phase == phase
                })
                .and_then(|machine| machine.arriving.clone())
            else {
                continue;
            };
            seen.insert(id.clone());
            let told = self.arrived.entry(id.clone()).or_insert(Healing {
                tries: 0,
                next: Instant::now(),
            });
            if Instant::now() < told.next {
                continue;
            }
            told.tries = told.tries.saturating_add(1);
            told.next = Instant::now() + HEALING_EVERY;
            tracing::info!(%id, %from, ?phase, try_ = told.tries, "a machine that moved here is here as the cluster has it, which still has it on its way from the worker it left: its phase is told");
            self.shared.report(id, phase);
        }
        self.arrived.retain(|id, _| seen.contains(id));
    }

    /// Hands `job` for `id` to a task of the machine's own, with the vmm it
    /// has. The work is woken when the task ends, so that what follows from
    /// it, and what was wanted of the machine meanwhile, is done then; a
    /// reconcile that changed nothing is quiet until the state moves on.
    /// `seen` is the generation of this worker's view of the cluster that
    /// `state` was read at: a reconcile that changed nothing is quiet only
    /// until the view moves on, by a change agreed or by a report of this
    /// worker's own made or forgotten.
    fn hand_out(&mut self, id: &MachineId, job: Job, state: &Arc<State>, at: u64, seen: u64) {
        let slot = self.slots.entry(id.clone()).or_default();
        slot.trying = match &job {
            Job::Reconcile { wanted, .. } => Some(Box::new(asked(wanted))),
            Job::Ask(_) | Job::Leave | Job::SendAgain { .. } => None,
        };
        slot.stopping = CancellationToken::new();
        let done = Arc::new(AtomicBool::new(false));
        slot.done = Arc::clone(&done);
        let mut hand = Hand {
            shared: Arc::clone(&self.shared),
            running: slot.running.take(),
            using: Vec::new(),
            stopping: slot.stopping.clone(),
            at,
            triggered: None,
            still: None,
            attempt: String::new(),
            again: 0,
            slowed: None,
            stalls: 0,
            fresh: 0,
        };
        let (id, state) = (id.clone(), Arc::clone(state));
        slot.busy = Some(tokio::spawn(async move {
            let shared = Arc::clone(&hand.shared);
            hand.triggered = shared
                .parts
                .cluster
                .triggered(&crate::triggers::Subject::Machine(id.clone()), at)
                .await;
            hand.free_if_slowed(&id).await;
            let was = hand.running.as_ref().map(|running| running.phase);
            let plain = matches!(job, Job::Reconcile { .. });
            let mut back = hand.run(&id, job, &state).await;
            let now = back.running.as_ref().map(|running| running.phase);
            let quiet = plain
                && !back.failed
                && was == now
                && back.captured.is_empty()
                && shared.parts.cluster.generation() == seen;
            back.quiet = quiet.then_some(seen);
            done.store(true, Ordering::Release);
            let _ = shared.wake.send(());
            #[cfg(test)]
            if !shared.after_waking.is_zero() {
                tokio::time::sleep(shared.after_waking).await;
            }
            back
        }));
    }

    async fn pass(&mut self, ticked: bool) {
        #[cfg(test)]
        self.passes.fetch_add(1, Ordering::SeqCst);
        self.reap().await;
        if let Some(why) = self.shared.parts.cluster.held() {
            self.held_pass(why);
            return;
        }
        if let Some((_, told)) = self.held.take() {
            tracing::info!(
                machines = told.len(),
                "this worker follows the cluster again: its machines are looked at anew"
            );
            for id in &told {
                crate::waiting::over(id, crate::waiting::Source::Worker);
                if let Some(slot) = self.slots.get_mut(id) {
                    slot.quiet = None;
                }
            }
        }
        self.shared
            .prune_arriving(&self.shared.parts.cluster.state());
        runs::follow(
            &self.shared.runs,
            || {
                let position = self.shared.parts.cluster.position();
                (position, self.shared.parts.cluster.state())
            },
            &self.shared.node(),
        );
        if ticked && let Some(network) = &self.shared.parts.network {
            let counted = network
                .lock()
                .expect("the network is not poisoned")
                .drops_since();
            if !counted.dropped.is_empty() {
                tracing::info!(drops = %said_drops(&counted.dropped), "the packet programs dropped packets since the last look");
            }
            if !counted.carried_back.is_empty() {
                tracing::info!(
                    answers = %said_drops(&counted.carried_back),
                    "answers carried back through the ingress node instead of leaving from this worker since the last look, none dropped"
                );
            }
        }
        self.shared
            .in_the_background(Background::SweepLeftOver, Shared::sweep_left_over);
        self.shared.forget_attempts();
        self.shared.forget_receive_locks();
        for socket in std::mem::take(&mut self.unanswered) {
            self.take_in(socket).await;
        }
        if self.unanswered.is_empty() {
            runs::ready(&self.shared.runs);
        }
        let seen = self.shared.parts.cluster.generation();
        let position = self.shared.parts.cluster.position();
        let state = Arc::new(self.shared.parts.cluster.state());
        let node = self.shared.node();
        let present: BTreeSet<MachineId> = self
            .slots
            .iter()
            .filter(|(_, slot)| slot.seen.is_some())
            .map(|(id, _)| id.clone())
            .collect();
        lock(&self.shared.expecting).retain(|id, _| !present.contains(id));
        lock(&self.shared.arrivals).retain(|_, arrival| arrival.ran.elapsed() < ARRIVALS);
        let here: BTreeSet<MachineId> = state.here(&node).map(|(id, _)| id.clone()).collect();
        self.heal_open(&state, &node);
        self.know_store(&state, &node);
        self.tell_arrived(&state, &node);
        self.shared
            .parts
            .cluster
            .keep_triggers(position, &|subject| match subject {
                crate::triggers::Subject::Machine(id) => here.contains(id),
                crate::triggers::Subject::Disk(disk) => state.making.contains_key(disk),
                crate::triggers::Subject::Point(point) => state
                    .points
                    .get(point)
                    .is_some_and(|found| here.contains(&found.of)),
            })
            .await;
        let copies = self.still_copies(&state, &here, &node, position);
        self.tell_copies_gone();
        let kept: BTreeSet<MachineId> = self
            .slots
            .iter()
            .filter(|(id, slot)| slot.busy.is_none() && !copies.contains_key(*id))
            .filter_map(|(id, slot)| Some((id, slot.seen.as_ref()?.phase)))
            .filter(|(id, phase)| {
                !here.contains(*id) && runs_elsewhere_by_mistake(&state, id, *phase)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in &kept {
            let on = state
                .machines
                .get(id)
                .and_then(|machine| machine.on.clone());
            tracing::warn!(%id, ?on, "the state places the machine on another worker, but it runs here and nothing moved it: it is kept running here");
        }
        let behind = self.shared.behind();
        let held: Vec<MachineId> = lock(&self.shared.held)
            .0
            .iter()
            .filter(|(id, entry)| {
                !(state.machines.contains_key(*id)
                    && entry
                        .volumes
                        .iter()
                        .any(|volume| behind.contains_key(volume)))
            })
            .map(|(id, _)| id.clone())
            .collect();
        let gone: BTreeSet<MachineId> = present
            .iter()
            .chain(&held)
            .filter(|id| !here.contains(*id) && !kept.contains(*id) && !copies.contains_key(*id))
            .chain(copies.iter().filter(|(_, ends)| **ends).map(|(id, _)| id))
            .cloned()
            .collect();
        let asked: Vec<MachineId> = self
            .asks
            .iter()
            .filter(|(_, asks)| !asks.is_empty())
            .map(|(id, _)| id.clone())
            .collect();
        for slot in self
            .slots
            .iter()
            .filter(|(id, slot)| {
                slot.busy.is_some()
                    && state
                        .machines
                        .get(*id)
                        .is_none_or(|machine| machine.wanted == Phase::Stopped)
            })
            .map(|(_, slot)| slot)
        {
            slot.stopping.cancel();
        }
        let sending: Vec<MachineId> = self.send_again.keys().cloned().collect();
        let ids: BTreeSet<MachineId> = here
            .iter()
            .chain(&gone)
            .chain(&asked)
            .chain(&sending)
            .cloned()
            .collect();
        for id in ids {
            if let Some(slot) = self.slots.get(&id)
                && slot.busy.is_some()
                && state
                    .machines
                    .get(&id)
                    .is_none_or(|machine| machine.wanted == Phase::Stopped)
            {
                slot.stopping.cancel();
            }
            if let Some(slot) = self.slots.get(&id)
                && (slot.busy.is_some()
                    || (!ticked
                        && slot.quiet == Some(seen)
                        && !gone.contains(&id)
                        && !asked.contains(&id)))
            {
                continue;
            }
            let job = match self.asks.get_mut(&id).and_then(VecDeque::pop_front) {
                Some(asking) => Job::Ask(asking),
                None if self.send_again.contains_key(&id) => {
                    let Some((to, why)) = self.send_again.remove(&id) else {
                        continue;
                    };
                    Job::SendAgain { to, why }
                }
                None if gone.contains(&id) => {
                    tracing::info!(%id, "the machine is no longer on this worker");
                    Job::Leave
                }
                None => {
                    let Some(wanted) = state.machines.get(&id) else {
                        continue;
                    };
                    if !self.unanswered.is_empty()
                        && self
                            .slots
                            .get(&id)
                            .is_none_or(|slot| slot.running.is_none())
                    {
                        tracing::warn!(%id, unanswered = self.unanswered.len(), "the machine has no vmm known here while a vmm here does not say what it holds: nothing is done for it until that vmm is looked at again");
                        continue;
                    }
                    if lock(&self.shared.try_now).remove(&id)
                        && let Some(slot) = self.slots.get_mut(&id)
                    {
                        slot.failing = None;
                    }
                    if let Some(slot) = self.slots.get(&id)
                        && slot.failing.as_ref().is_some_and(|failing| {
                            failing.holds(wanted, Instant::now(), slot.running.is_some())
                        })
                    {
                        continue;
                    }
                    let captures: Vec<(PointId, Point)> = state
                        .points
                        .iter()
                        .filter(|(point, found)| {
                            found.of == id
                                && wanted.arriving.is_none()
                                && found.taken.is_none()
                                && !found.failed
                                && found.kept == Kept::ForCallers
                                && !self.captured.contains(*point)
                        })
                        .map(|(point, found)| (point.clone(), found.clone()))
                        .collect();
                    Job::Reconcile {
                        wanted: Box::new(wanted.clone()),
                        captures,
                    }
                }
            };
            self.hand_out(&id, job, &state, position, seen);
        }
        self.asks.retain(|_, asks| !asks.is_empty());
        self.slots
            .retain(|id, slot| slot.busy.is_some() || slot.running.is_some() || here.contains(id));
        self.drop_idle_volumes(&state);
        self.drop_removed_not_served(&state);
        self.freeze_what_the_state_froze(&state);
        self.make_disks(&state);
        self.route();
        self.shared
            .in_the_background(Background::ForgetConnections, Shared::forget_connections);
        if ticked {
            self.shared
                .in_the_background(Background::LookAtTheHost, Shared::look_at_the_host);
        }
        self.shared
            .in_the_background(Background::GiveUpUnused, |shared| {
                if let Err(error) = shared.give_up_unused() {
                    tracing::error!("{error:#}");
                }
            });
        self.forget_layers(&state);
        if let Err(error) = self.stock() {
            tracing::error!("{error:#}");
        }
        record_machine_counts(&state, &node);
    }

    /// The disks of every machine this worker has or works on, as the state
    /// lists them and as their vmms hold them.
    fn in_use(&self, state: &State) -> BTreeSet<VolumeName> {
        self.slots
            .iter()
            .filter(|(_, slot)| slot.busy.is_some() || slot.seen.is_some())
            .flat_map(|(id, slot)| {
                state
                    .machines
                    .get(id)
                    .into_iter()
                    .flat_map(|machine| &machine.disks)
                    .chain(slot.seen.iter().flat_map(|seen| &seen.has.blocks))
                    .map(|disk| disk.volume.clone())
            })
            .collect()
    }

    /// Freezes here what the cluster's state froze and this worker has not:
    /// a volume whose live layer the state names otherwise than the storage
    /// server last said. The state is read after what was heard, and the link
    /// puts what it hears in the state before it marks it heard, so a freeze
    /// of this worker's own is never taken for one it is behind on. A freeze
    /// the storage server refused is not ordered again for the same live
    /// layer: a refusal changes what was heard, and ordering it again would
    /// go round at full speed. Nor is one ordered here in the last
    /// [`FREEZE_ANSWERED_WITHIN`] that it has not answered yet: the
    /// unanswered orders are read before the refusals, and the link records
    /// a refusal before it marks the order answered, so no pass between the
    /// order and its refusal orders it again. A freeze is given once only,
    /// so one lost with a conversation that broke stays unanswered: after
    /// that while it is ordered again; one refused, after
    /// [`FREEZE_REFUSED_AGAIN`], since the reason may pass (a live layer let
    /// go for a switch that is then called off). The live layer the storage
    /// server writes is known only from what it said (its last freeze, or the
    /// layer it named with the volume warm), else from the machine's start
    /// here, and kept as long as the machine has its slot, whatever the view
    /// says of the volume meanwhile: a view behind the machine's Running
    /// report sees it open nowhere. Ordering a freeze changes nothing here
    /// until the storage server says it froze. Where the state names several
    /// layers past it, they are frozen one at a time, each in a pass of its
    /// own, so that every layer the state named is made, sealed and whole.
    /// Where it is not known at all, as from a storage server of a build
    /// before after this worker restarted, the state's live layer is ordered:
    /// a freeze to the layer the storage server already writes makes none.
    /// Nothing is ordered for the disks of a machine whose work is under way
    /// here: a capture or a hibernation orders the freezes it needs itself,
    /// stepping through the same layers first.
    fn freeze_what_the_state_froze(&self, state: &State) {
        let node = self.shared.node();
        let ours: BTreeSet<VolumeName> = self
            .slots
            .iter()
            .filter(|(_, slot)| slot.busy.is_some() || slot.seen.is_some())
            .filter_map(|(id, _)| state.machines.get(id))
            .flat_map(|machine| machine.disks.iter().map(|disk| disk.volume.clone()))
            .collect();
        let warm: BTreeSet<VolumeName> = self
            .shared
            .parts
            .link
            .heard
            .read(|heard| heard.warm.difference(&heard.dropped).cloned().collect());
        let open: BTreeSet<VolumeName> = ours
            .iter()
            .filter(|volume| {
                state
                    .volumes
                    .get(*volume)
                    .is_some_and(|found| found.open.as_ref() == Some(&node))
            })
            .cloned()
            .collect();
        let mut lives = lock(&self.shared.lives);
        lives.retain(|volume, _| ours.contains(volume));
        let mut ordered = lock(&self.shared.freezes_ordered);
        ordered.retain(|_, at| at.elapsed() < FREEZE_REFUSED_AGAIN);
        let unanswered: BTreeSet<(VolumeName, LayerName)> = self
            .shared
            .parts
            .link
            .heard
            .unanswered(&|order| matches!(order, Order::Freeze { .. }))
            .into_iter()
            .filter_map(|order| match order {
                Order::Freeze { volume, live } => Some((volume, live)),
                _ => None,
            })
            .collect();
        let (frozen, told, refused) = self.shared.parts.link.heard.read(|heard| {
            let refused: BTreeSet<(VolumeName, LayerName)> = heard
                .failed
                .iter()
                .filter_map(|(order, _)| match order {
                    Order::Freeze { volume, live } => Some((volume.clone(), live.clone())),
                    _ => None,
                })
                .collect();
            (heard.frozen.clone(), heard.lives.clone(), refused)
        });
        for volume in &ours {
            if let Some(live) = frozen.get(volume).or_else(|| told.get(volume)) {
                lives.insert(volume.clone(), live.clone());
            }
        }
        let working: BTreeSet<VolumeName> = self
            .slots
            .iter()
            .filter(|(_, slot)| slot.busy.is_some())
            .filter_map(|(id, _)| state.machines.get(id))
            .flat_map(|machine| machine.disks.iter().map(|disk| disk.volume.clone()))
            .collect();
        let now = self.shared.parts.cluster.state();
        let behind: Vec<(VolumeName, LayerName, bool)> = open
            .iter()
            .filter(|volume| warm.contains(*volume) && !working.contains(*volume))
            .filter_map(|volume| {
                let found = now.volumes.get(volume)?;
                let named = found.live.clone()?;
                let here = lives.get(volume);
                let next = steps(&found.frozen, here, &named).into_iter().next()?;
                Some((volume.clone(), next, here.is_some()))
            })
            .collect();
        for (volume, live, known) in behind {
            let freeze = (volume.clone(), live.clone());
            let since = ordered.get(&freeze).map(Instant::elapsed);
            let waits = since.is_some_and(|since| {
                (unanswered.contains(&freeze) && since < FREEZE_ANSWERED_WITHIN)
                    || refused.contains(&freeze)
            });
            if waits {
                continue;
            }
            ordered.insert(freeze, Instant::now());
            match known {
                true => {
                    tracing::info!(%volume, %live, "the state names a newer live layer for a volume open here: the next one is frozen here too")
                }
                false => {
                    tracing::info!(%volume, %live, "this worker does not know which live layer its storage server writes for a volume open here: the state's is ordered, which changes nothing if it is that one")
                }
            }
            self.shared.parts.link.order(Order::Freeze { volume, live });
        }
    }

    fn drop_idle_volumes(&self, state: &State) {
        let in_use = self.in_use(state);
        let used: BTreeSet<&VolumeName> = in_use.iter().collect();
        let idle = self
            .shared
            .parts
            .link
            .heard
            .read(|heard| idle_volumes(&heard.warm, &heard.dropped, &used));
        for volume in idle {
            if let LettingGo::By(order) = self.shared.letting_go(&volume, false) {
                tracing::info!(%volume, "no machine here uses this warm volume; it is dropped");
                self.shared.parts.link.order(order);
            }
        }
    }

    /// Lets go, as for a removal, each disk the storage server does not
    /// serve whose volume the cluster no longer has: one removed alone,
    /// detached from a machine that is not removed, which no letting go of
    /// a machine's disks reaches. The storage server asked for the volume's
    /// record of this worker's view, and a view only moves on, so a volume
    /// gone from it is removed, once the worker follows the cluster; one being
    /// made is not gone.
    fn drop_removed_not_served(&self, state: &State) {
        // A worker that does not follow the cluster yet, one started again,
        // may have a view that lacks a volume agreed before its start: gone
        // from it is no sign of a removal until it follows.
        if !self.shared.parts.cluster.follows_now() {
            return;
        }
        let heard = &self.shared.parts.link.heard;
        let gone: Vec<VolumeName> = heard.read(|heard| {
            heard
                .behind
                .keys()
                .filter(|volume| {
                    !state.volumes.contains_key(*volume)
                        && !state.making.contains_key(*volume)
                        && !heard.dropped.contains(*volume)
                })
                .cloned()
                .collect()
        });
        for volume in gone {
            let ordered = !heard
                .unanswered(&|order| {
                    matches!(order, Order::Drop { volume: of, removed: true } if *of == volume)
                })
                .is_empty();
            if ordered {
                continue;
            }
            if let LettingGo::By(order) = self.shared.letting_go(&volume, true) {
                tracing::info!(%volume, "a disk this worker's storage server does not serve is removed: it is let go");
                self.shared.parts.link.order(order);
            }
        }
    }

    fn route(&self) {
        let Some(routes) = self.shared.routes_now() else {
            return;
        };
        self.shared.tell_speaker(&routes);
        let Some(network) = self.shared.parts.network.clone() else {
            return;
        };
        // The look's full apply never runs while a move holds a machine to or
        // from this worker: an arriving machine is never kept waiting on the
        // network's lock for it. It is taken by the first pass after.
        if self.shared.look_applies.load(Ordering::SeqCst) && !self.shared.a_move_holds_here() {
            self.shared.look_applies.store(false, Ordering::SeqCst);
            network.lock().expect("the network is not poisoned").redo();
        }
        if !applies(
            lock(&self.shared.routed).as_ref(),
            &routes,
            self.shared
                .network_again
                .as_ref()
                .is_some_and(|again| again.load(Ordering::SeqCst)),
        ) {
            return;
        }
        let follows = self.shared.parts.cluster.follows_now();
        let applied = {
            let mut network = network.lock().expect("the network is not poisoned");
            if follows {
                network.may_sweep();
            }
            network.apply(&routes)
        };
        // A failed apply is tried again at the next pass, though its routes
        // are the same: what was last applied is not these.
        if applied.is_err() {
            *lock(&self.shared.routed) = None;
        }
        match applied {
            Ok(()) => *lock(&self.shared.routed) = Some(routes),
            Err(virtax_network::Error::NoTap(tap)) => {
                let mut untapped = lock(&self.shared.untapped);
                if untapped.as_ref() != Some(&tap) {
                    tracing::info!(%tap, "every net is routed but one whose tap is not made yet; it is routed once its machine's vmm has made it");
                    *untapped = Some(tap);
                }
            }
            Err(error) => tracing::error!("the routes are not applied: {error:#}"),
        }
    }

    fn make_disks(&mut self, state: &State) {
        self.unmade.keep_only(state.making.keys());
        let node = self.shared.node();
        for (disk, making) in state.making.iter().filter(|(_, making)| making.on == node) {
            match &making.step {
                Step::Resolve(image) => self.resolve(disk, image),
                Step::Wait => {}
                Step::Fail(why) => {
                    if self.unmade.first(disk, Stage::Make) {
                        tracing::warn!(%disk, why, "the disk cannot be made");
                        self.shared.parts.cluster.register(Change::DiskFailed {
                            disk: disk.clone(),
                            why: why.clone(),
                        });
                    }
                }
                Step::Make {
                    source,
                    layer,
                    before,
                } => self.make_disk(state, disk, source, layer, before),
            }
        }
    }

    fn maker(&mut self, disk: &VolumeName, stage: Stage) -> Option<Arc<dyn Maker>> {
        let Some(maker) = self.shared.parts.maker.clone() else {
            if self.unmade.first(disk, stage) {
                tracing::error!(%disk, "this worker cannot make disks");
            }
            return None;
        };
        self.unmade.first(disk, stage).then_some(maker)
    }

    fn resolve(&mut self, disk: &VolumeName, image: &Image) {
        let Some(maker) = self.maker(disk, Stage::Resolve) else {
            return;
        };
        let (cluster, disk, image) = (
            self.shared.parts.cluster.clone(),
            disk.clone(),
            image.clone(),
        );
        tokio::spawn(async move {
            tracing::info!(%disk, image = image.image, "resolving the disk's image");
            let resolved = tokio::task::spawn_blocking(move || maker.resolve(&image))
                .await
                .map_err(anyhow::Error::from)
                .and_then(|resolved| resolved);
            cluster.register(match resolved {
                Ok(digest) => {
                    tracing::info!(%disk, %digest, "the disk's image is resolved");
                    Change::Resolved { disk, digest }
                }
                Err(error) => Change::DiskFailed {
                    disk,
                    why: format!("{error:#}"),
                },
            });
        });
    }

    fn make_disk(
        &mut self,
        state: &State,
        disk: &VolumeName,
        source: &Source,
        layer: &LayerName,
        before: &Before,
    ) {
        let unfrozen = state
            .volumes
            .get(disk)
            .is_some_and(|volume| volume.live.as_ref() == Some(layer));
        let known = match before {
            _ if unfrozen => Some(Change::DiskFailed {
                disk: disk.clone(),
                why: "the disk has no frozen layer to be made into".into(),
            }),
            Before::Nothing => None,
            Before::Whole { size, says } => Some(Change::DiskReady {
                disk: disk.clone(),
                size: *size,
                says: says.as_deref().and_then(|says| {
                    <virtax_machine::proto::ImageSays as prost::Message>::decode(says).ok()
                }),
            }),
            Before::Unsized => Some(Change::DiskFailed {
                disk: disk.clone(),
                why: format!(
                    "the layer {layer} is whole in the pool, and the cluster does not know how large it is"
                ),
            }),
            Before::Half => Some(Change::DiskFailed {
                disk: disk.clone(),
                why: format!("the layer {layer} was left half made in the pool by an earlier try"),
            }),
        };
        if let Some(known) = known {
            if self.unmade.first(disk, Stage::Make) {
                tracing::info!(%disk, %layer, ?known, "the disk's layer was there before");
                self.shared.parts.cluster.register(known);
            }
            return;
        }
        let Some(maker) = self.maker(disk, Stage::Make) else {
            return;
        };
        if !self
            .making
            .lock()
            .expect("the disks being made are not poisoned")
            .insert(disk.clone())
        {
            return;
        }
        let (cluster, making_now) = (self.shared.parts.cluster.clone(), self.making.clone());
        let (disk, source, layer) = (disk.clone(), source.clone(), layer.clone());
        let position = cluster.position();
        let source_kind = match &source {
            Source::Empty { .. } => "empty",
            Source::Image { .. } => "image",
            Source::Url { .. } => "url",
        };
        let is_image = matches!(source, Source::Image { .. });
        tokio::spawn(async move {
            use tracing::Instrument;
            let triggered = cluster
                .triggered(&crate::triggers::Subject::Disk(disk.clone()), position)
                .await;
            let span = raft_linked(
                tracing::info_span!(
                    parent: None,
                    "virtax.disk.make",
                    otel.name = virtax_program::telemetry::metrics::spans::DISK_MAKE,
                    "virtax.disk.id" = %disk,
                    "virtax.disk.source" = source_kind,
                    "virtax.raft.position" = raft_position(triggered.as_ref(), position),
                ),
                triggered.as_ref(),
            );
            async move {
                tracing::info!(%disk, ?source, %layer, "making a disk");
                let started = Instant::now();
                let hooks = Arc::new(ClusterHooks {
                    cluster: cluster.clone(),
                    runtime: tokio::runtime::Handle::current(),
                    disk: disk.clone(),
                    meanwhile: crate::maker::meanwhile(&source),
                    short: std::sync::atomic::AtomicBool::new(false),
                });
                if hooks.meanwhile.is_some() {
                    hooks.waiting(hooks.meanwhile.clone());
                }
                let making = Arc::clone(&hooks);
                let within = tracing::Span::current();
                let made = tokio::task::spawn_blocking(move || {
                    within.in_scope(|| maker.make(&source, &layer, making))
                })
                .await
                .map_err(anyhow::Error::from)
                .and_then(|made| made);
                hooks.done();
                let outcome = crate::metered::Outcome::of(&made);
                crate::metered::operation(crate::metered::Operation::DiskMake, started, outcome);
                if is_image {
                    crate::metered::image_converted(started, outcome);
                }
                cluster.register(match made {
                    Ok(made) => Change::DiskReady {
                        disk: disk.clone(),
                        size: made.size,
                        says: made.says,
                    },
                    Err(error) => Change::DiskFailed {
                        disk: disk.clone(),
                        why: format!("{error:#}"),
                    },
                });
                making_now
                    .lock()
                    .expect("the disks being made are not poisoned")
                    .remove(&disk);
            }
            .instrument(span)
            .await;
        });
    }

    fn forget_layers(&mut self, state: &State) {
        if self.asked_local.elapsed() >= LOCAL_EVERY {
            self.shared.parts.link.order(Order::Local);
            self.asked_local = Instant::now();
        }
        let Some(local) = self.shared.parts.link.heard.take_local() else {
            return;
        };
        let mut held: BTreeSet<MemoryLayerName> = lock(&self.shared.held)
            .0
            .values()
            .flat_map(|held| &held.regions)
            .flat_map(|region| region.under.iter().chain(std::iter::once(&region.own)))
            .cloned()
            .collect();
        held.extend(lock(&self.shared.saving).iter().cloned());
        held.extend(lock(&self.shared.using).marks.keys().cloned());
        let absent: BTreeSet<LocalLayer> = local
            .into_iter()
            .filter(|layer| match layer {
                LocalLayer::Disk(name) => !state.has_disk_layer(name),
                LocalLayer::Memory(name) => {
                    !state.memory.contains_key(name)
                        && !state.in_points(name)
                        && !held.contains(name)
                }
            })
            .collect();
        let position = self.shared.parts.cluster.position();
        let before = match self.absent.take() {
            Some(before) if before.seen.elapsed() < LOCAL_EVERY => {
                self.absent = Some(Absent {
                    layers: before.layers.intersection(&absent).cloned().collect(),
                    ..before
                });
                return;
            }
            before => before,
        };
        if let Some(before) = before
            && position > before.position
        {
            let forgotten: Vec<LocalLayer> = before.layers.intersection(&absent).cloned().collect();
            if !forgotten.is_empty() {
                self.shared.parts.link.order(Order::Forget(forgotten));
            }
        }
        self.absent = Some(Absent {
            seen: Instant::now(),
            position,
            layers: absent,
        });
    }

    /// Spare vmms are started away from the loop that takes the workers'
    /// requests, so that a hand-over never waits for a vmm to start.
    fn stock(&self) -> anyhow::Result<()> {
        lock(&self.shared.spares).retain(|socket| socket.exists());
        if lock(&self.shared.spares).len() >= self.shared.parts.spare
            || self.shared.stocking.swap(true, Ordering::SeqCst)
        {
            return Ok(());
        }
        let shared = Arc::clone(&self.shared);
        tokio::spawn(async move {
            if let Err(error) = shared.stock().await {
                tracing::error!("{error:#}");
            }
            shared.stocking.store(false, Ordering::SeqCst);
        });
        Ok(())
    }
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    async fn stock(&self) -> anyhow::Result<()> {
        while lock(&self.spares).len() < self.parts.spare {
            let socket = self.parts.paths.vmms.join(format!("{}.sock", fresh("vmm")));
            self.parts.processes.spawn(&socket)?;
            let orders = crate::vmm::connect(&socket).await?;
            self.attach_vmm_telemetry(&socket, orders);
            tracing::info!(socket = %socket.display(), "a spare vmm is started");
            lock(&self.spares).push(socket);
        }
        Ok(())
    }

    fn node(&self) -> NodeName {
        self.parts.cluster.node().clone()
    }

    fn attach_vmm_telemetry(&self, socket: &Path, orders: Orders) {
        if let Some(forwarder) = &self.vmm_telemetry {
            crate::vmm::spawn_telemetry_pump(
                orders,
                forwarder.clone(),
                socket.to_path_buf(),
                Arc::clone(&self.telemetry_attached),
            );
        }
    }

    /// The volumes of machine `id`, as `state` has it, that `state` does not
    /// have open on this worker.
    fn not_open_here(&self, state: &State, id: &MachineId) -> Vec<VolumeName> {
        let node = self.node();
        state
            .machines
            .get(id)
            .into_iter()
            .flat_map(|machine| &machine.disks)
            .filter(|disk| {
                state
                    .volumes
                    .get(&disk.volume)
                    .is_none_or(|volume| volume.open.as_ref() != Some(&node))
            })
            .map(|disk| disk.volume.clone())
            .collect()
    }

    fn report(&self, machine: &MachineId, to: Phase) {
        self.parts.cluster.register(Change::Transition {
            machine: machine.clone(),
            to,
            on: self.node(),
        });
    }

    /// Runs `work` on a blocking thread unless the same work runs there
    /// already.
    fn in_the_background(self: &Arc<Self>, which: Background, work: fn(&Self)) {
        if !lock(&self.in_background).insert(which) {
            return;
        }
        struct Running<C: Cluster, P: Processes>(Arc<Shared<C, P>>, Background);
        impl<C: Cluster, P: Processes> Drop for Running<C, P> {
            fn drop(&mut self) {
                lock(&self.0.in_background).remove(&self.1);
            }
        }
        let running = Running(Arc::clone(self), which);
        let working = tokio::task::spawn_blocking(move || work(&running.0));
        tokio::spawn(async move {
            if let Err(error) = working.await
                && error.is_panic()
            {
                let panic = error.into_panic();
                let why = panic
                    .downcast_ref::<&str>()
                    .map(|why| (*why).to_owned())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                tracing::error!(?which, %why, "work of the loop's pass panicked on its blocking thread; the next pass does it again");
            }
        });
    }

    /// Runs `work` with the host module on a blocking thread, not on a
    /// thread of the runtime every machine's work shares: a call that gives
    /// up a region or a layer frees its pages before it returns, which takes
    /// as long as they are many (about 20 GiB a second).
    async fn with_memory<T: Send + 'static>(
        &self,
        work: impl FnOnce(&dyn Memory) -> T + Send + 'static,
    ) -> T {
        let memory = Arc::clone(&self.parts.memory);
        blocking(move || work(&*memory)).await
    }

    /// Forgets `layer` in the host module unless something here uses it now:
    /// a region this worker holds, other than those in `given_up`, a task
    /// that marked it (`Hand::uses`), or a machine expected here. The layer
    /// is marked as being forgotten unless a task has marked it, both under
    /// the `using` lock: a task that marks it after waits for that mark to
    /// go (`forgotten`), finds the layer gone and brings it, and one that
    /// marked it before keeps it. A machine's expected layers are checked
    /// once the mark stands, since the task that brings them marks them
    /// before they are expected. The forget itself runs with no lock held.
    /// None when it is kept.
    fn forget_unused(
        &self,
        layer: &MemoryLayerName,
        given_up: &BTreeSet<RegionName>,
        kept_of: Option<&MachineId>,
    ) -> anyhow::Result<Option<Outcome>> {
        let held = lock(&self.held).0.values().any(|machine| {
            machine.regions.iter().any(|region| {
                !given_up.contains(&region.name)
                    && (region.own == *layer || region.under.contains(layer))
            })
        });
        if held {
            tracing::debug!(%layer, "a layer of memory is kept, not forgotten: a region here holds it");
            return Ok(None);
        }
        let Some(_forgetting) = Forgetting::marked(&self.using, layer) else {
            tracing::debug!(%layer, "a layer of memory is kept, not forgotten: a task here uses it");
            return Ok(None);
        };
        let expected = lock(&self.expecting)
            .values()
            .any(|expected| expected.layers.contains(layer));
        if expected {
            tracing::debug!(%layer, "a layer of memory is kept, not forgotten: a machine expected here needs it");
            return Ok(None);
        }
        // What the file of what is left over names, read under its lock: a
        // region left over that lies on it, other than those being given up,
        // or what is kept for a machine, other than the one whose kept layers
        // go. Unnamed, the layer is marked as being forgotten before the lock
        // goes, and the module's forget runs with no lock held: whoever names
        // a layer (add_kept) leaves a marked one, or one forgotten meanwhile,
        // unnamed, so no name outlives its layer and nothing waits for the
        // module.
        let left = lock(&self.left_over);
        let named = left.iter().any(|(machine, entries)| {
            entries.iter().any(|entry| {
                let going = match entry.kept {
                    Some(_) => kept_of == Some(machine),
                    None => given_up.contains(&entry.region),
                };
                !going && entry.layers().any(|named| named == layer)
            })
        });
        if named {
            tracing::debug!(%layer, "a layer of memory is kept, not forgotten: it is kept for a machine, or a region left over lies on it");
            return Ok(None);
        }
        lock(&self.forgets).mark(layer);
        drop(left);
        let forgot = self.parts.memory.forget(layer);
        lock(&self.forgets).ended(layer, matches!(forgot, Ok(Outcome::Done)));
        forgot.map(Some)
    }

    /// Waits until none of `layers` is being forgotten (`forget_unused`),
    /// and says so once in the log when that takes long.
    async fn forgotten(&self, layers: &[MemoryLayerName]) {
        let began = Instant::now();
        let mut said = false;
        while layers
            .iter()
            .any(|layer| lock(&self.using).forgetting.contains_key(layer))
        {
            if !said && began.elapsed() >= FORGOTTEN_LONG {
                tracing::warn!(
                    ?layers,
                    waited_ms = began.elapsed().as_millis(),
                    "bringing layers of memory waits for their forget in the host module, which frees their pages"
                );
                said = true;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Gives up every layer of memory the cluster lists here that nothing here
    /// uses or expects, and every layer saved for a point that is gone. Runs
    /// on a blocking thread of its own (see `pass`), never in the work loop:
    /// each forget frees the layer's pages before it returns.
    fn give_up_unused(&self) -> anyhow::Result<()> {
        let (state, forgettable) = self.unused_now();
        self.give_up_now(&state, forgettable)
    }

    /// The layers of memory the cluster lists here that nothing here uses or
    /// expects now, with the state they were read from: a snapshot, each
    /// checked again right before its forget (`forget_unused`).
    fn unused_now(&self) -> (Arc<State>, Vec<MemoryLayerName>) {
        let node = self.node();
        let state = self.parts.cluster.state();
        let mut used: BTreeSet<MemoryLayerName> = lock(&self.held)
            .0
            .values()
            .flat_map(|held| &held.regions)
            .flat_map(|region| region.under.iter().cloned())
            .collect();
        used.extend(lock(&self.using).marks.keys().cloned());
        used.extend(
            lock(&self.expecting)
                .values()
                .flat_map(|expected| expected.layers.iter().cloned()),
        );
        // Layers the file of what is left over names are not tried at all:
        // they are kept for a machine or under a region left over.
        let named: BTreeSet<MemoryLayerName> = lock(&self.left_over)
            .values()
            .flatten()
            .flat_map(left_over::LeftOver::layers)
            .cloned()
            .collect();
        let forgettable: Vec<MemoryLayerName> = state
            .memory
            .iter()
            .filter(|(layer, found)| {
                if named.contains(*layer) {
                    tracing::debug!(%layer, "a layer of memory the file of what is left over names is not given up by the pass");
                    return false;
                }
                found.here.contains(&node)
                    && !used.contains(layer)
                    && (found.whole || !state.in_points(layer))
            })
            .map(|(layer, _)| layer.clone())
            .collect();
        (state, forgettable)
    }

    /// Gives up `forgettable`, read from `state`, and every layer saved for a
    /// point that is gone, each unless something here came to use it since.
    fn give_up_now(&self, state: &State, forgettable: Vec<MemoryLayerName>) -> anyhow::Result<()> {
        let none = BTreeSet::new();
        // A layer whose forget fails keeps none after it from being given up:
        // the pass goes on, reports what it forgot, and answers the first
        // failure at its end.
        let mut failed = None;
        // Listed then unlisted, in the pass's one order.
        let mut gone = Vec::new();
        for layer in forgettable {
            let outcome = match self.forget_unused(&layer, &none, None) {
                Ok(outcome) => outcome,
                Err(error) => {
                    tracing::warn!(%layer, "a layer of memory is not given up: {error:#}");
                    failed.get_or_insert(error);
                    continue;
                }
            };
            let Some(outcome) = outcome else {
                tracing::info!(%layer, "a layer of memory that seemed unused is used again: it is kept");
                continue;
            };
            tracing::info!(%layer, ?outcome, "a layer of memory is given up");
            if outcome != Outcome::InUse {
                self.forgotten_here(&layer, true);
                gone.push(layer);
            }
        }
        for layer in self.saved_for_nothing(state) {
            let outcome = match self.forget_unused(&layer, &none, None) {
                Ok(outcome) => outcome,
                Err(error) => {
                    tracing::warn!(%layer, "a layer of memory saved for a point that is gone is not given up: {error:#}");
                    failed.get_or_insert(error);
                    continue;
                }
            };
            let Some(outcome) = outcome else {
                continue;
            };
            tracing::info!(%layer, ?outcome, "a layer of memory saved for a point that is gone is given up");
            if outcome != Outcome::InUse {
                self.forgotten_here(&layer, false);
                gone.push(layer);
            }
        }
        self.order_forgotten(gone);
        failed.map_or(Ok(()), Err)
    }

    /// Says that `layer`, just forgotten here, is gone: it is no longer being
    /// saved, and, when the cluster lists it here (`listed`), the cluster is
    /// told so at once, before a task here can bring it back.
    fn forgotten_here(&self, layer: &MemoryLayerName, listed: bool) {
        lock(&self.saving).remove(layer);
        if listed {
            self.parts.cluster.register(Change::Gone {
                layer: layer.clone(),
                on: self.node(),
            });
        }
    }

    /// Orders the storage server to forget `layers`, forgotten here, in one
    /// order; none when there are none.
    fn order_forgotten(&self, layers: Vec<MemoryLayerName>) {
        if !layers.is_empty() {
            self.parts.link.order(Order::Forget(
                layers
                    .into_iter()
                    .map(crate::link::LocalLayer::Memory)
                    .collect(),
            ));
        }
    }

    /// The layers this worker saved whole to the pool, with no save of them
    /// still under way, that nothing names any more: no point, no layer of
    /// memory the cluster knows, and no region, here or in the cluster. A
    /// point deleted while its layer was still being saved leaves such a
    /// layer, which nothing else gives up. A layer whose save failed is kept:
    /// a point that names it may still come to be agreed.
    fn saved_for_nothing(&self, state: &State) -> Vec<MemoryLayerName> {
        let mut named: BTreeSet<MemoryLayerName> = lock(&self.held)
            .0
            .values()
            .flat_map(|held| &held.regions)
            .flat_map(|region| region.under.iter().chain(std::iter::once(&region.own)))
            .cloned()
            .collect();
        named.extend(
            state
                .machines
                .values()
                .flat_map(|machine| &machine.regions)
                .flat_map(|region| region.layers.iter().cloned()),
        );
        named.extend(lock(&self.using).marks.keys().cloned());
        named.extend(
            lock(&self.expecting)
                .values()
                .flat_map(|expected| expected.layers.iter().cloned()),
        );
        let candidates: Vec<MemoryLayerName> = lock(&self.saving)
            .iter()
            .filter(|layer| {
                !named.contains(*layer)
                    && !state.memory.contains_key(*layer)
                    && !state.in_points(layer)
            })
            .cloned()
            .collect();
        let heard = &self.parts.link.heard;
        candidates
            .into_iter()
            .filter(|layer| {
                heard.read(|heard| heard.saved.contains(layer))
                    && heard
                        .unanswered(&|order| matches!(order, Order::Save(saved) if saved == layer))
                        .is_empty()
            })
            .collect()
    }

    /// Gives up, with regions just removed from the host module, every layer
    /// of memory only they had, under them or as their own: one that no other
    /// region held here names and that nothing here uses or expects. A layer
    /// that is in a point and not yet whole in the pool is kept, the only copy
    /// of what that point lacks, and given up by the pass once the pool has it
    /// (give_up_layers). One the host module still has in use, under a region
    /// this worker does not hold, is kept too, and said so.
    fn give_up_layers_with(
        &self,
        regions: &BTreeSet<RegionName>,
        layers: &BTreeSet<MemoryLayerName>,
        kept_of: Option<&MachineId>,
        say_refused: bool,
    ) -> GivenUp {
        let mut used: BTreeSet<MemoryLayerName> = lock(&self.held)
            .0
            .values()
            .flat_map(|held| &held.regions)
            .filter(|region| !regions.contains(&region.name))
            .flat_map(|region| region.under.iter().chain(std::iter::once(&region.own)))
            .cloned()
            .collect();
        used.extend(lock(&self.using).marks.keys().cloned());
        used.extend(
            lock(&self.expecting)
                .values()
                .flat_map(|expected| expected.layers.iter().cloned()),
        );
        let state = self.parts.cluster.state();
        let node = self.node();
        let mut gone = Vec::new();
        let mut given_up = GivenUp::default();
        for layer in layers.iter().filter(|layer| !used.contains(*layer)) {
            let found = state.memory.get(layer);
            let whole = found.is_some_and(|found| found.whole);
            if state.in_points(layer) && !whole {
                tracing::info!(%layer, "a layer of memory a point has not yet whole in the pool is kept here: it is given up once the pool has it");
                continue;
            }
            if !whole && lock(&self.saving).contains(layer) {
                tracing::info!(%layer, "a layer of memory still being saved to the pool is kept here: it is given up once the pool has it");
                continue;
            }
            let forgot = match self.forget_unused(layer, regions, kept_of) {
                Ok(None) => {
                    tracing::info!(%layer, "a layer of memory a region given up here had is used again: it is kept");
                    continue;
                }
                Ok(Some(outcome)) => Ok(outcome),
                Err(error) => Err(error),
            };
            match forgot {
                Ok(Outcome::Done) => {
                    tracing::info!(%layer, "a layer of memory only a region given up here had is given up with it");
                    given_up.forgotten.insert(layer.clone());
                    lock(&self.saving).remove(layer);
                    gone.push(LocalLayer::Memory(layer.clone()));
                    if found.is_some_and(|found| found.here.contains(&node)) {
                        self.parts.cluster.register(Change::Gone {
                            layer: layer.clone(),
                            on: node.clone(),
                        });
                    }
                }
                Ok(Outcome::Missing) => {}
                Ok(Outcome::InUse) => {
                    if say_refused {
                        tracing::warn!(%layer, "a layer of memory a region given up here had is still in use in the host module, under a region this worker does not hold: it is kept");
                    }
                    given_up.refused.insert(layer.clone());
                }
                Err(error) => {
                    if say_refused {
                        tracing::warn!(%layer, "a layer of memory a region given up here had is not given up: {error:#}");
                    }
                    given_up.refused.insert(layer.clone());
                }
            }
        }
        if !gone.is_empty() {
            self.parts.link.order(Order::Forget(gone));
        }
        given_up
    }

    /// Keeps held.json as the worker holds now: its bytes and generation
    /// taken under the guard, the file written once the guard is let go.
    /// Notes as served every volume of a held machine that its storage
    /// server says is warm; says whether any was not noted yet.
    pub(super) fn mark_served(&self) -> bool {
        let warm = self.parts.link.heard.read(|heard| heard.warm.clone());
        let mut held = lock(&self.held);
        let mut added = false;
        for entry in held.0.values_mut() {
            let serving: Vec<VolumeName> = entry
                .volumes
                .iter()
                .filter(|volume| warm.contains(*volume))
                .cloned()
                .collect();
            added |= entry.served.add(&serving);
        }
        added
    }

    /// Keeps what this worker holds, what its storage server has served noted
    /// first: a volume served and not noted would not be named to a new store.
    /// Every write of it before a machine can write its disks is synced: a
    /// start's and a plug's at once, one in a held-still window as the window
    /// ends (an arriving machine, whose disks the record has left by the
    /// worker they came from, which no new store refuses).
    fn keep_held(&self, keeping: durable::Keeping) {
        self.mark_served();
        let (bytes, generation, left) = {
            let held = lock(&self.held);
            (
                serde_json::to_vec_pretty(&*held),
                self.held_file.generation(),
                held.left(),
            )
        };
        self.parts.link.heard.keep_left(left);
        match bytes {
            Ok(bytes) => self.held_file.keep(
                &*self.steps,
                generation,
                durable::Content::Bytes(bytes),
                keeping,
            ),
            Err(error) => tracing::error!("cannot keep what the worker holds: {error:#}"),
        }
    }

    /// A move's held-still window opens: what is written in it is synced as
    /// it ends, however the code leaves it.
    fn window_opens(&self) -> durable::Window {
        durable::Window::open(
            Arc::clone(&self.steps),
            &[&self.held_file, &self.left_over_file],
        )
    }

    /// Keeps the window of machine `id`, whose last came here, open until it
    /// runs here or its move is forgotten; one opened for it before stays
    /// and takes this one in.
    fn window_stays(&self, id: &MachineId, window: durable::Window) {
        let mut windows = lock(&self.windows);
        match windows.get_mut(id) {
            Some(open) => open.join(window),
            None => {
                windows.insert(id.clone(), window);
            }
        }
    }

    fn window_of(&self, id: &MachineId) -> Option<durable::Window> {
        lock(&self.windows).remove(id)
    }

    fn sockets_insert(&self, id: &MachineId, socket: &Path) {
        self.parts
            .sockets
            .write()
            .expect("the sockets are not poisoned")
            .insert(id.clone(), socket.to_owned());
    }

    fn sockets_remove(&self, id: &MachineId) {
        self.parts
            .sockets
            .write()
            .expect("the sockets are not poisoned")
            .remove(id);
    }

    /// Waits until `done` holds of what the storage server said, without
    /// this node's view of the cluster: it wakes only when the storage server
    /// says something, and makes no view.
    async fn until_heard(
        &self,
        patience: Duration,
        what: &str,
        of: impl Fn(&Order) -> bool,
        done: impl Fn(&Heard) -> bool,
    ) -> anyhow::Result<()> {
        let heard = &self.parts.link.heard;
        self.waiting(patience, what, of, Wakes::OnWhatIsHeard, || {
            heard.read(&done)
        })
        .await
    }

    /// Waits until `done` holds of what the storage server said and of what
    /// the cluster says, asked through [`Cluster`]'s questions: it wakes when
    /// either changes and makes no view of the cluster.
    async fn until_cluster(
        &self,
        patience: Duration,
        what: &str,
        of: impl Fn(&Order) -> bool,
        done: impl Fn(&Heard) -> bool,
    ) -> anyhow::Result<()> {
        let heard = &self.parts.link.heard;
        self.waiting(patience, what, of, Wakes::AlsoOnTheCluster, || {
            heard.read(&done)
        })
        .await
    }

    /// Whether the cluster has every layer of `layers` whole in the pool.
    fn whole(&self, layers: &[MemoryLayerName]) -> bool {
        layers.iter().all(|layer| {
            self.parts
                .cluster
                .memory_layer(layer)
                .is_some_and(|found| found.whole)
        })
    }

    /// Whether the cluster has `point` taken.
    fn taken(&self, point: &PointId) -> bool {
        self.parts
            .cluster
            .point_facts(point)
            .is_some_and(|found| found.taken)
    }

    async fn waiting(
        &self,
        patience: Duration,
        what: &str,
        of: impl Fn(&Order) -> bool,
        wakes: Wakes,
        done: impl Fn() -> bool,
    ) -> anyhow::Result<()> {
        let mut changes = self.parts.cluster.changes();
        let mut failed = self.parts.link.heard.changes();
        let heard = &self.parts.link.heard;
        let waiting = async {
            let mut silences = 0;
            let mut ordered_again = Instant::now();
            loop {
                changes.mark_unchanged();
                failed.mark_unchanged();
                if done() {
                    return Ok(());
                }
                if let Some((_, why)) = heard.failure(&of) {
                    return Err(anyhow::Error::new(Refused {
                        what: what.to_owned(),
                        why,
                    }));
                }
                let unanswered = heard.unanswered(&of);
                let silence = match unanswered
                    .iter()
                    .any(|order| matches!(order, Order::Save(_) | Order::Bring(_)))
                {
                    true => self.silences.saving,
                    false => self.silences.any,
                };
                let quiet = heard.silent_for().min(ordered_again.elapsed());
                if !unanswered.is_empty() && quiet >= silence {
                    silences += 1;
                    if silences >= SILENCES {
                        bail!(
                            "the storage server said nothing for {} seconds, {SILENCES} times, while waiting for {what}",
                            silence.as_secs()
                        );
                    }
                    let again: Vec<Order> = unanswered
                        .into_iter()
                        .filter(Order::is_repeatable)
                        .collect();
                    tracing::warn!(
                        what,
                        orders = again.len(),
                        "the storage server said nothing for {silence:?}; what it did not answer and may be given again is ordered again"
                    );
                    for order in again {
                        self.parts.link.order(order);
                    }
                    ordered_again = Instant::now();
                    continue;
                }
                if heard.silent_for() < silence {
                    silences = 0;
                }
                let cluster_changed = async {
                    match wakes {
                        Wakes::AlsoOnTheCluster => {
                            let _ = changes.changed().await;
                        }
                        Wakes::OnWhatIsHeard => std::future::pending::<()>().await,
                    }
                };
                tokio::select! {
                    () = cluster_changed => {}
                    _ = failed.changed() => {}
                    () = tokio::time::sleep(silence.saturating_sub(quiet)) => {}
                }
            }
        };
        tokio::time::timeout(patience, waiting)
            .await
            .map_err(|_| anyhow!("waited {} seconds for {what}", patience.as_secs()))?
    }

    async fn warm(&self, id: &MachineId, disks: &[Disk]) -> anyhow::Result<()> {
        self.warm_as(id, disks, false).await
    }

    /// Warms `disks`; `held` for a machine on its way here that has not run
    /// here: what this opens takes no write until it is resumed.
    async fn warm_as(&self, id: &MachineId, disks: &[Disk], held: bool) -> anyhow::Result<()> {
        let volumes: Vec<VolumeName> = disks.iter().map(|disk| disk.volume.clone()).collect();
        self.until_heard(
            WARMING,
            "the storage server to say its store is known",
            |_| false,
            |heard| !heard.warms_wait(),
        )
        .await?;
        let behind = self.behind();
        if let Some((volume, live)) = volumes
            .iter()
            .find_map(|volume| behind.get_key_value(volume))
        {
            bail!(
                "its disk {volume} is not served by this worker's storage server: its live layer {live} is not in the server's store, which is new to it"
            );
        }
        {
            // A disk followed for a coming machine stops being so as its warm
            // is ordered, never before: the pass that ends stray follows
            // would order its Unfollow first, giving up its frozen layers
            // only for the warm to fetch them again.
            let mut coming = lock(&self.coming_disks);
            let warm = self.parts.link.heard.read(|heard| heard.warm.clone());
            for volume in &volumes {
                coming.remove(volume);
                if warm.contains(volume) {
                    continue;
                }
                self.parts.link.order(match held {
                    true => Order::WarmHeld(volume.clone()),
                    false => Order::Warm(volume.clone()),
                });
            }
        }
        let warming = self.until_heard(
            WARMING,
            "its disks to be ready",
            |order| {
                matches!(order, Order::Warm(volume) | Order::WarmHeld(volume) if volumes.contains(volume))
            },
            |heard| volumes.iter().all(|volume| heard.warm.contains(volume)),
        );
        let saying = async {
            let mut said: Option<String> = None;
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let waits = self.parts.link.heard.volume_question_waits();
                let why = match (waits, self.parts.cluster.held()) {
                    (Some(_), Some(held)) => Some(format!(
                        "its disks wait for its worker, which cannot follow the cluster: {held}"
                    )),
                    (Some(waited), None) if waited >= VIEW_SAID_AFTER => Some(String::from(
                        "its disks wait for this worker's view of the cluster to catch up",
                    )),
                    _ => None,
                };
                if why != said {
                    match &why {
                        Some(why) => waiting::says(id, waiting::Source::View, why.clone()),
                        None => waiting::over(id, waiting::Source::View),
                    }
                    said = why;
                }
            }
        };
        let warmed = tokio::select! {
            warmed = warming => warmed,
            () = saying => unreachable!("saying never ends"),
        };
        waiting::over(id, waiting::Source::View);
        if warmed.is_err() {
            self.find_unreadable(&volumes).await;
        }
        warmed
    }

    /// Orders the storage server to let `volumes` go and waits until it
    /// has: each one's live layer frozen, whole in the pool and given up.
    /// Answers those kept: disks the storage server does not serve, let go
    /// only when their machine is `removed`.
    async fn drop_volumes(
        &self,
        id: &MachineId,
        volumes: &[VolumeName],
        removed: bool,
    ) -> anyhow::Result<Vec<VolumeName>> {
        let mut awaiting = Vec::new();
        let mut kept = Vec::new();
        for volume in volumes {
            match self.letting_go(volume, removed) {
                LettingGo::By(order) => self.parts.link.order(order),
                LettingGo::AwaitsWord => awaiting.push(volume.clone()),
                LettingGo::Kept => kept.push(volume.clone()),
                LettingGo::Already => {}
            }
        }
        if !awaiting.is_empty() {
            tracing::info!(%id, disks = ?awaiting, "the machine's disks wait for the storage server to say, on its new link, what it holds and what it does not serve");
            waiting::says(
                id,
                waiting::Source::LinkWord,
                String::from(
                    "its disks wait for the storage server to say, on its new link, what it holds and what it does not serve",
                ),
            );
            let said = self
                .until_heard(
                    SERVER_SAYS,
                    "the storage server to say what it holds and what it does not serve",
                    |_| false,
                    |heard| heard.server_holds.is_some(),
                )
                .await;
            if said.is_err() {
                self.parts.link.order(Order::Local);
                bail!(
                    "its disks are not let go yet: the storage server has not said, on its new link, what it holds and what it does not serve (asked again), and nothing is let go before it has"
                );
            }
            waiting::over(id, waiting::Source::LinkWord);
            for volume in &awaiting {
                match self.letting_go(volume, removed) {
                    LettingGo::By(order) => self.parts.link.order(order),
                    LettingGo::Kept => kept.push(volume.clone()),
                    LettingGo::AwaitsWord | LettingGo::Already => {}
                }
            }
        }
        if !kept.is_empty() {
            tracing::info!(%id, disks = ?kept, "disks the storage server does not serve stay held here until their machine is removed");
        }
        self.until_heard(
            DROPPING,
            "its disks to be let go",
            |order| {
                matches!(order, Order::Drop { volume, .. } | Order::GiveUp(volume) if volumes.contains(volume))
            },
            |heard| {
                volumes
                    .iter()
                    .filter(|volume| !kept.contains(*volume))
                    .all(|volume| heard.dropped.contains(volume))
            },
        )
        .await?;
        Ok(kept)
    }

    /// Lets the disks of a machine that stopped go, so that no other worker
    /// opens them while this one still has them.
    async fn let_disks_go(&self, id: &MachineId, wanted: &Machine) -> anyhow::Result<()> {
        let volumes: Vec<VolumeName> = wanted
            .disks
            .iter()
            .map(|disk| disk.volume.clone())
            .collect();
        let kept = self
            .drop_volumes(id, &volumes, false)
            .await
            .context("the machine's disks are not let go yet")?;
        if let Some(entry) = lock(&self.held).0.get_mut(id) {
            entry.volumes.retain(|volume| kept.contains(volume));
        }
        self.keep_held(durable::Keeping::Synced);
        Ok(())
    }

    async fn fetch(&self, point: &PointId) -> anyhow::Result<Saved> {
        if let Some(fetched) = self
            .parts
            .link
            .heard
            .read(|heard| heard.fetched.get(point).cloned())
        {
            return Ok(fetched);
        }
        self.parts.link.order(Order::Fetch {
            point: point.clone(),
            seen: false,
        });
        self.until_heard(
            FETCHING,
            "the state of its point to come from the pool",
            |order| matches!(order, Order::Fetch { point: fetched, .. } if fetched == point),
            |heard| heard.fetched.contains_key(point),
        )
        .await?;
        self.parts
            .link
            .heard
            .read(|heard| heard.fetched.get(point).cloned())
            .ok_or_else(|| anyhow!("the state of {point} was fetched and is gone"))
    }

    /// Has the assets named `seen` kept here under that name, from the worker
    /// `from` a machine that sees them moves from, when it says it answers
    /// for them: taken only when they are the very assets the name says.
    /// Says how many bytes of data came.
    async fn fetch_assets(&self, from: &NodeName, shows: bool, seen: &str) -> anyhow::Result<u64> {
        if !shows {
            bail!("{from} does not say it answers for the assets of its machines");
        }
        let name: virtax_vmm::assets::SeenName = seen.parse()?;
        let mut peer = self
            .parts
            .cluster
            .peer(from)
            .ok_or_else(|| anyhow!("no client reaches {from}"))?;
        let cache = self.parts.processes.assets();
        let directory = cache.join(virtax_vmm::assets::seen::SEEN);
        std::fs::create_dir_all(&directory)
            .with_context(|| format!("cannot keep assets in {}", directory.display()))?;
        let making = directory.join(format!(
            "{FETCHING_PREFIX}{}.{}",
            std::process::id(),
            FETCHED.fetch_add(1, Ordering::Relaxed)
        ));
        let fetched = tokio::time::timeout(
            self.fetching_assets,
            fetched_into(&mut peer, seen, &making, &name),
        )
        .await
        .unwrap_or_else(|_| {
            Err(anyhow!(
                "they did not come within {} s",
                self.fetching_assets.as_secs()
            ))
        });
        let kept = virtax_vmm::assets::seen::kept(&cache, &name);
        let placed = fetched.and_then(|bytes| {
            std::fs::rename(&making, &kept)
                .with_context(|| format!("cannot keep them as {}", kept.display()))?;
            Ok(bytes)
        });
        if placed.is_err() {
            let _ = std::fs::remove_file(&making);
        }
        placed
    }

    /// Brings from the pool the assets `point`'s state was taken on, as a
    /// file on this worker.
    async fn fetch_seen(&self, point: &PointId) -> anyhow::Result<SeenFile> {
        self.parts.link.order(Order::Fetch {
            point: point.clone(),
            seen: true,
        });
        self.until_heard(
            FETCHING,
            "the assets of its point to come from the pool",
            |order| matches!(order, Order::Fetch { point: fetched, .. } if fetched == point),
            |heard| heard.fetched.contains_key(point),
        )
        .await?;
        self.parts
            .link
            .heard
            .read(|heard| heard.seen.get(point).cloned())
            .ok_or_else(|| anyhow!("the pool keeps no assets beside the state of {point}"))
    }

    async fn find_unreadable(&self, volumes: &[VolumeName]) {
        let Some(maker) = self.parts.maker.clone() else {
            return;
        };
        let state = self.parts.cluster.state();
        let layers: BTreeSet<&LayerName> = volumes
            .iter()
            .filter_map(|volume| state.volumes.get(volume))
            .flat_map(|volume| &volume.frozen)
            .filter(|layer| state.images.contains(*layer))
            .collect();
        for layer in layers {
            let Some(found) = state.layers.get(layer).filter(|found| found.is_whole()) else {
                continue;
            };
            let (checking, layer, segments) =
                (maker.clone(), layer.clone(), found.segments.clone());
            let checked = tokio::task::spawn_blocking({
                let layer = layer.clone();
                move || checking.readability(&layer, &segments)
            })
            .await
            .map_err(anyhow::Error::from)
            .and_then(|checked| checked);
            match checked {
                Ok(Readability::Readable) => {}
                Ok(Readability::Unreadable { why }) => {
                    tracing::warn!(%layer, why, "an image's layer cannot be read");
                    self.parts
                        .cluster
                        .register(Change::Unreadable { layer, why });
                }
                Err(error) => {
                    tracing::warn!(%layer, "cannot tell whether an image's layer can be read: {error:#}")
                }
            }
        }
    }

    async fn spare(&self) -> anyhow::Result<(PathBuf, Orders)> {
        loop {
            let popped = lock(&self.spares).pop();
            let Some(socket) = popped else {
                break;
            };
            let mut orders = crate::vmm::orders(&socket);
            let popped = guard::Taken::new(
                socket,
                Arc::clone(&self.parts.processes),
                Arc::clone(&self.gate),
            );
            let held = holding(&mut orders).await;
            let socket = popped.handed();
            match held {
                Ok(Holding::Nothing) => {
                    self.attach_vmm_telemetry(&socket, orders.clone());
                    return Ok((socket, orders));
                }
                Ok(Holding::Machine(..)) | Err(_) => {
                    tracing::warn!(socket = %socket.display(), "a spare vmm is not spare any more");
                }
            }
        }
        let socket = self.parts.paths.vmms.join(format!("{}.sock", fresh("vmm")));
        self.parts.processes.spawn(&socket)?;
        let spawned = guard::Taken::new(
            socket,
            Arc::clone(&self.parts.processes),
            Arc::clone(&self.gate),
        );
        let orders = crate::vmm::connect(spawned.socket()).await?;
        let socket = spawned.handed();
        self.attach_vmm_telemetry(&socket, orders.clone());
        Ok((socket, orders))
    }

    fn nets_of(
        &self,
        id: &MachineId,
        wanted: &Machine,
    ) -> Vec<(String, std::net::Ipv4Addr, virtax_network::Scope)> {
        nets_with_scopes(&self.parts.paths.taps, id, wanted)
    }

    /// Orders the storage server to save the layers of `taken` that are not
    /// whole yet. It is called only once the report that names them is
    /// registered, so the cluster never agrees one whole while nothing names
    /// it.
    /// Writes one sender's pages of a round into the machine's memory here,
    /// making its regions first when they are not made yet, and says how many
    /// bytes the call carried.
    async fn take_pages(
        self: &Arc<Self>,
        first: crate::proto::PageChunk,
        mut rest: tonic::Streaming<crate::proto::PageChunk>,
    ) -> anyhow::Result<crate::peers::Held> {
        let id = MachineId::from(first.machine.as_str());
        let round = first.round;
        let started = Instant::now();
        let over: BTreeSet<MemoryLayerName> = if round == 0 {
            first
                .over
                .split(',')
                .filter(|name| !name.is_empty())
                .map(MemoryLayerName::from)
                .collect()
        } else {
            BTreeSet::new()
        };
        self.receive(&id, &over, durable::Keeping::Synced).await?;
        if !over.is_empty()
            && let Some(receiving) = self.receiving.lock().await.get_mut(&id)
        {
            receiving.over.extend(over);
        }
        let memory = memory_name(&id);
        let made = started.elapsed();
        let again = first.again;
        tracing::info!(%id, round, again, made_us = made.as_micros(), "a call of a round's pages begins");
        if again > 0 {
            laying::begin_again(&self.attempt_of(&id), &first.attempt, again).await?;
        }
        let mut laying = laying::Laying::start(
            Arc::clone(&self.parts.memory),
            memory,
            self.attempt_of(&id),
            first.attempt.clone(),
            again,
        );
        let mut waited = Duration::ZERO;
        let mut chunks = 0_u64;
        let mut next = Some(first);
        let taken = async {
            loop {
                let waiting = Instant::now();
                let chunk = match next.take() {
                    Some(chunk) => chunk,
                    None => match tokio::time::timeout(CHUNK_BOUND, rest.message()).await {
                        Ok(Ok(Some(chunk))) => chunk,
                        Ok(Ok(None)) => break,
                        Ok(Err(status)) => {
                            bail!("the call ended after {chunks} chunks: {}", status.message())
                        }
                        Err(_) => {
                            return Err(anyhow::Error::new(laying::Bound(format!(
                                "no chunk came on the call for {} s, after {chunks} chunks",
                                CHUNK_BOUND.as_secs()
                            ))));
                        }
                    },
                };
                waited += waiting.elapsed();
                chunks += 1;
                laying
                    .lay(laying::Chunk {
                        at: chunk.at,
                        data: chunk.data,
                        zeros: chunk.zeros,
                        runs: chunk.runs,
                    })
                    .await?;
            }
            anyhow::Ok(())
        };
        if let Err(error) = taken.await {
            tracing::warn!(%id, round, again, waited_us = waited.as_micros(), took_us = started.elapsed().as_micros(), "a call of a round's pages ends with its pages not held: {error:#}");
            return Err(error);
        }
        let laying::Laid { bytes, took: laid } = laying.done().await.inspect_err(|error| {
            tracing::warn!(%id, round, again, "a call of a round's pages ends with its pages not held: {error:#}");
        })?;
        let ahead = self
            .receiving
            .lock()
            .await
            .get(&id)
            .map(|receiving| Arc::clone(&receiving.prepared));
        let prepared =
            ahead.is_some_and(|ahead| matches!(ahead.borrow().said, Some(Prepared::Ready)));
        tracing::info!(
            %id,
            round,
            bytes,
            prepared,
            made_us = made.as_micros(),
            waited_us = waited.as_micros(),
            laid_us = laid.as_micros(),
            took_us = started.elapsed().as_micros(),
            "a round's pages from one sender are held"
        );
        Ok(crate::peers::Held {
            bytes,
            prepared,
            waited_us: u64::try_from(waited.as_micros()).unwrap_or(u64::MAX),
            laid_us: u64::try_from(laid.as_micros()).unwrap_or(u64::MAX),
        })
    }

    /// What a vmm is handed with a machine: the machine as the vmm sees it,
    /// fitted with its taps, its memory, its assets and, carried on, its
    /// state; and the services the machine is given.
    fn handed(
        &self,
        id: &MachineId,
        wanted: &Machine,
        taps: Vec<String>,
        state: Option<&Saved>,
    ) -> (vmm::TakeRequest, Vec<(String, PathBuf)>) {
        let services = self.guests.of(wanted.begin.as_deref());
        let request = vmm::TakeRequest {
            machine: Some(machine::Machine {
                id: id.0.clone(),
                cpus: wanted.shape.cpus,
                memory: wanted.shape.memory,
                most: Some(machine::Most {
                    cpus: wanted.most().cpus,
                    memory: wanted.most().memory,
                }),
                blocks: wanted
                    .disks
                    .iter()
                    .map(|disk| machine::Block {
                        name: disk.name.0.clone(),
                        volume: disk.volume.0.clone(),
                    })
                    .collect(),
                boot: Some(machine::Boot {
                    by: by(&wanted.boot).into(),
                    block: wanted.shape.boot.0.clone(),
                }),
                nets: wanted
                    .shape
                    .nets
                    .iter()
                    .map(|net| machine::Net {
                        name: net.name.0.clone(),
                        address: net.address.clone(),
                    })
                    .collect(),
            }),
            fittings: Some(vmm::Fittings {
                boot: Some(fitted_boot(&wanted.boot)),
                taps: wanted
                    .shape
                    .nets
                    .iter()
                    .zip(taps)
                    .map(|(net, tap)| vmm::Tap {
                        net: net.name.0.clone(),
                        tap,
                        largest: None,
                    })
                    .collect(),
                memory: Some(memory_name(id)),
                files: Vec::new(),
                state: state.map(|saved| vmm::Saved {
                    bytes: saved.0.clone(),
                }),
                seen: None,
                assets: crate::services::guest::with_parts(assets(&wanted.boot), &services),
            }),
        };
        (request, services)
    }

    /// The machine's regions here for its pages, made over the layers of its
    /// memory the pool has and this worker brought, and mapped into its
    /// memory at their places.
    async fn receive(
        self: &Arc<Self>,
        id: &MachineId,
        over: &BTreeSet<MemoryLayerName>,
        keeping: durable::Keeping,
    ) -> anyhow::Result<()> {
        let machine = self.receive_lock(id);
        let _receiving = machine.lock().await;
        if self.receiving.lock().await.contains_key(id) {
            return Ok(());
        }
        if !lock(&self.expecting).contains_key(id) {
            bail!("no machine {id} is on its way here");
        }
        {
            // A removal frees the region's pages: not on a thread of the
            // runtime every machine's work shares.
            let (shared, id) = (Arc::clone(self), id.clone());
            blocking(move || shared.remove_left_over(&id, keeping)).await?;
        }
        laying::drained(&self.attempt_of(id)).await?;
        let started = Instant::now();
        let regions: Vec<Region> = self
            .parts
            .cluster
            .state()
            .machines
            .get(id)
            .map(|machine| machine.regions.clone())
            .unwrap_or_default();
        if regions.is_empty() {
            bail!("the cluster does not know the regions of machine {id}'s memory");
        }
        let under = |region: &Region| -> Vec<MemoryLayerName> {
            region.layers[..region.layers.len().saturating_sub(1)]
                .iter()
                .filter(|layer| !over.contains(*layer))
                .cloned()
                .collect()
        };
        let needed: BTreeSet<MemoryLayerName> = regions.iter().flat_map(under).collect();
        // Marked while its regions are made over them: no forget of them
        // begins meanwhile, and one under way is waited for (`bring_lacking`).
        let _needed = Marked::new(&self.using, needed.iter().cloned());
        let mut confirmed = BTreeSet::new();
        let brought = tokio::time::timeout(RECEIVING, async {
            loop {
                if !self.bring_lacking(id, &needed, &mut confirmed)? {
                    return anyhow::Ok(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        match brought {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(error),
            Err(_) => bail!(
                "the layers of machine {id}'s memory the pool has are not brought here within {} s",
                RECEIVING.as_secs()
            ),
        }
        let memory = memory_name(id);
        let mut made = Vec::new();
        for region in &regions {
            let own = MemoryLayerName::from(fresh(&id.0));
            let region_made = self
                .parts
                .memory
                .create(region.size, &under(region), &own)?;
            self.parts
                .memory
                .map(&region_made.name, &memory, region.at)?;
            made.push(HeldRegion {
                name: region_made.name,
                at: region.at,
                size: region.size,
                under: region_made.under,
                own: region_made.own,
                unsure: false,
            });
        }
        if !lock(&self.expecting).contains_key(id) {
            self.parts.memory.unmap(&memory);
            self.let_go_of(id, &made).await;
            bail!(
                "machine {id} is no longer on its way here: the regions made for its pages are let go"
            );
        }
        for region in &made {
            self.leave_over(id, region, keeping);
        }
        #[cfg(test)]
        if lock(&self.expecting)
            .get(id)
            .is_some_and(|expected| lock(&left_over::SWEPT_WHEN_MADE).contains(&expected.attempt))
        {
            self.sweep_left_over();
        }
        tracing::info!(%id, regions = made.len(), took_us = started.elapsed().as_micros(), "the regions for a coming machine's pages are made");
        let ahead = Arc::new(tokio::sync::watch::Sender::new(Ahead::default()));
        self.receiving.lock().await.insert(
            id.clone(),
            Receiving {
                regions: made,
                prepared: Arc::clone(&ahead),
                state: None,
                over: BTreeSet::new(),
            },
        );
        let shared = Arc::clone(self);
        let id = id.clone();
        tokio::spawn(async move {
            shared.prepare(&id, &ahead).await;
        });
        Ok(())
    }

    /// Builds the vmm kept for a coming machine ahead as its vmm where it
    /// runs now says it is built, once its memory is made here: all of it
    /// but its state. Without that told, or with a vmm that cannot, the
    /// machine is taken and started at its carry-on as before.
    async fn prepare(&self, id: &MachineId, ahead: &tokio::sync::watch::Sender<Ahead>) {
        let started = Instant::now();
        let building = match self.building(id) {
            Ok(building) => building,
            Err(not) => {
                build_says(ahead, not);
                return;
            }
        };
        if !build_starts(ahead) {
            return;
        }
        let built = self.build_ahead(&building).await;
        let lacking = built.as_ref().err().and_then(|error| {
            error.downcast_ref::<tonic::Status>().and_then(|status| {
                virtax_program::failure_detail::<vmm::OtherAssets>(status, OTHER_ASSETS)
            })
        });
        let Some(other) = lacking else {
            build_says(ahead, prepared_by(id, started, built));
            return;
        };
        build_says(
            ahead,
            Prepared::Not(format!(
                "its vmm is not built ahead: the assets it sees, {}, are being brought from {}",
                other.taken, building.from
            )),
        );
        let fetching = Instant::now();
        match self
            .fetch_assets(&building.from, building.shows, &other.taken)
            .await
        {
            Ok(bytes) => {
                tracing::info!(%id, from = %building.from, assets = other.taken, bytes, took_us = fetching.elapsed().as_micros(), "the assets the machine sees came from the worker it moves from");
            }
            Err(why) => {
                tracing::warn!(%id, from = %building.from, assets = other.taken, took_us = fetching.elapsed().as_micros(), "the assets the machine sees did not come from the worker it moves from: {why:#}");
                build_says(
                    ahead,
                    Prepared::Not(format!(
                        "its vmm is not built ahead: the assets it sees, {}, could not be brought from {}: {why:#}",
                        other.taken, building.from
                    )),
                );
                return;
            }
        }
        if !build_starts(ahead) {
            tracing::info!(%id, "the assets the machine sees came after its carry-on here was decided: its vmm is not built ahead");
            return;
        }
        let built = self.build_ahead(&building).await;
        build_says(ahead, prepared_by(id, started, built));
    }

    /// What the vmm kept for a coming machine is to be built ahead as, or
    /// why it is not.
    fn building(&self, id: &MachineId) -> Result<Building, Prepared> {
        let kept = lock(&self.expecting).get(id).map(|expected| {
            (
                expected.built.clone(),
                expected.vmm.clone(),
                expected
                    .nets
                    .iter()
                    .map(|(tap, _, _)| tap.clone())
                    .collect::<Vec<_>>(),
                expected.from.clone(),
                expected.shows,
            )
        });
        let (built, socket, taps, from, shows) = match kept {
            Some((Some(built), Some(socket), taps, from, shows)) => {
                (built, socket, taps, from, shows)
            }
            Some((None, ..)) => {
                return Err(Prepared::Not(
                    "the worker it moves from did not say how it is built".into(),
                ));
            }
            Some((_, None, ..)) | None => {
                return Err(Prepared::Not("no vmm is kept for it".into()));
            }
        };
        let Some(wanted) = self.parts.cluster.state().machines.get(id).cloned() else {
            return Err(Prepared::Not("the cluster does not know it".into()));
        };
        let (request, _) = self.handed(id, &wanted, taps, None);
        Ok(Building {
            socket,
            request: vmm::PrepareRequest {
                machine: request.machine,
                fittings: request.fittings,
                built: Some(built),
            },
            from,
            shows,
        })
    }

    async fn build_ahead(&self, building: &Building) -> anyhow::Result<()> {
        tokio::time::timeout(BUILDING_AHEAD, async {
            let mut orders = crate::vmm::connect(&building.socket).await?;
            orders.prepare(building.request.clone()).await?;
            Ok(())
        })
        .await
        .unwrap_or_else(|_| {
            Err(anyhow!(
                "it was not built ahead within {} s",
                BUILDING_AHEAD.as_secs()
            ))
        })
    }

    /// Ends the vmm kept for a coming machine, which then is taken by
    /// another: one built ahead, or being built, maps the regions made for
    /// its pages.
    async fn end_kept(&self, id: &MachineId) {
        let kept = lock(&self.expecting)
            .get_mut(id)
            .and_then(|expected| expected.vmm.take());
        if let Some(socket) = kept
            && let Err(error) = async {
                self.gate.may_end()?;
                self.parts.processes.end(&socket, crate::vmm::ENDING).await
            }
            .await
        {
            tracing::warn!(%id, socket = %socket.display(), "the vmm kept for a coming machine does not end: {error:#}");
        }
    }

    /// Ends the vmm kept for a coming machine unless it was left as it was,
    /// so that the regions made for its pages can be let go.
    async fn unprepare(&self, id: &MachineId, received: &Receiving) {
        let untouched = matches!(decide(&received.prepared), Prepared::Not(_));
        if !untouched {
            self.end_kept(id).await;
        }
    }

    /// Whether any of `layers` is still lacking here; each lacking one is
    /// ordered from the pool once this worker's view has it whole, and kept
    /// for the coming machine.
    fn bring_lacking(
        &self,
        id: &MachineId,
        layers: &BTreeSet<MemoryLayerName>,
        confirmed: &mut BTreeSet<MemoryLayerName>,
    ) -> anyhow::Result<bool> {
        let state = self.parts.cluster.state();
        let node = self.node();
        let mut lacking = false;
        let mut ordered = Vec::new();
        for layer in layers {
            // A layer being forgotten is lacking: once its forget ends it
            // is gone, and it is brought like any other.
            if lock(&self.using).forgetting.contains_key(layer) {
                lacking = true;
                continue;
            }
            // The module is asked once whether it holds a layer the cluster
            // lists here: from then on the caller's mark keeps it there.
            let listed_here = state
                .memory
                .get(layer)
                .map(|found| found.here.contains(&node));
            let here = match listed_here {
                Some(true) if confirmed.contains(layer) => true,
                Some(true) => {
                    let held = self.parts.memory.held(layer).is_ok();
                    if held {
                        confirmed.insert(layer.clone());
                    } else {
                        tracing::info!(%id, %layer, "a layer of memory the cluster lists here is not in the host module: it is brought again");
                        self.parts.cluster.register(Change::Gone {
                            layer: layer.clone(),
                            on: node.clone(),
                        });
                    }
                    held
                }
                Some(false) => false,
                None => self.parts.memory.held(layer).is_ok(),
            };
            if here {
                lock(&self.bringing).remove(layer);
                continue;
            }
            lacking = true;
            let Some(found) = state.memory.get(layer).filter(|found| found.whole) else {
                continue;
            };
            let under_way = self.bringing(layer);
            if under_way {
                continue;
            }
            self.parts
                .memory
                .receive(layer, found.size)
                .context("its memory cannot be received from the pool")?;
            lock(&self.bringing).insert(layer.clone(), Instant::now());
            ordered.push(layer.clone());
        }
        if !ordered.is_empty() {
            tracing::info!(%id, layers = ?ordered, "layers of a coming machine's memory the rounds did not send are brought from the pool");
            if let Some(expected) = lock(&self.expecting).get_mut(id) {
                expected.layers.extend(ordered.iter().cloned());
            }
            self.parts.link.order(Order::Bring(ordered));
        }
        Ok(lacking)
    }

    /// Lets go of what was made here for a coming machine's pages.
    async fn stop_receiving(self: &Arc<Self>, id: &MachineId) {
        let machine = self.receive_lock(id);
        let _receiving = machine.lock().await;
        let Some(received) = self.receiving.lock().await.remove(id) else {
            return;
        };
        {
            let mut bringing = lock(&self.bringing);
            for layer in received.regions.iter().flat_map(|region| &region.under) {
                bringing.remove(layer);
            }
        }
        self.unprepare(id, &received).await;
        self.parts.memory.unmap(&memory_name(id));
        self.let_go_of(id, &received.regions).await;
    }

    /// Removes regions made here for machine `id`'s pages, and gives up the
    /// layers they lay on that nothing else here has (give_up_layers_with), or
    /// keeps those for the machine while it is still this worker's to run
    /// (left_over::kept_for); one still mapped is left over, and removed once
    /// nothing maps it, with the layers under it.
    async fn let_go_of(self: &Arc<Self>, id: &MachineId, regions: &[HeldRegion]) {
        let mut removed = Vec::new();
        for region in regions {
            // Named before the region that holds them goes, so that no pass
            // forgets them before they are given up or kept for the machine.
            let name = region.name.clone();
            let (shared, machine, under) = (
                Arc::clone(self),
                id.clone(),
                region.under.iter().cloned().collect::<BTreeSet<_>>(),
            );
            match blocking(move || {
                shared.add_kept(&machine, &under, "its region is being removed");
                shared.remove_counted(&name)
            })
            .await
            {
                Ok(Outcome::InUse) => {
                    tracing::warn!(%id, region = %region.name, "a region made for a coming machine's pages is still in use and is left over: it is removed once nothing maps it");
                    self.leave_over(id, region, durable::Keeping::Synced);
                }
                Ok(Outcome::Done | Outcome::Missing) => {
                    removed.push(left_over::LeftOver {
                        region: region.name.clone(),
                        own: region.own.clone(),
                        under: region.under.clone(),
                        attempt: None,
                        kept: None,
                        refused_at: None,
                    });
                }
                Err(error) => {
                    tracing::warn!(%id, region = %region.name, "a region made for a coming machine's pages is not removed: {error:#}");
                }
            }
        }
        if removed.is_empty() {
            return;
        }
        let (shared, machine) = (Arc::clone(self), id.clone());
        blocking(move || {
            for region in &removed {
                shared.give_up_or_keep(&machine, region);
            }
        })
        .await;
    }

    /// The lock machine `id`'s pages are received under.
    fn receive_lock(&self, id: &MachineId) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(lock(&self.receives).entry(id.clone()).or_default())
    }

    /// Forgets the receive lock of every machine nothing expects here and
    /// nothing holds the lock of.
    fn forget_receive_locks(&self) {
        let expecting = lock(&self.expecting);
        lock(&self.receives)
            .retain(|id, machine| expecting.contains_key(id) || Arc::strong_count(machine) > 1);
    }

    /// Takes the last of a moving machine while it is held still where it
    /// ran: its last pages written into its regions here, and its state kept
    /// for the carry-on. Says how long that took, in microseconds.
    async fn take_last(
        self: &Arc<Self>,
        first: crate::proto::LastChunk,
        rest: tonic::Streaming<crate::proto::LastChunk>,
    ) -> anyhow::Result<u64> {
        let window = self.window_opens();
        let id = MachineId::from(first.machine.as_str());
        let taken = self.take_last_of(&id, first, rest).await;
        match taken {
            Ok(_) => self.window_stays(&id, window),
            Err(_) => window.end(),
        }
        taken
    }

    async fn take_last_of(
        self: &Arc<Self>,
        id: &MachineId,
        first: crate::proto::LastChunk,
        mut rest: tonic::Streaming<crate::proto::LastChunk>,
    ) -> anyhow::Result<u64> {
        let started = Instant::now();
        let id = id.clone();
        let (part, parts) = (first.part, first.parts.max(1));
        if part >= parts {
            bail!("the last of machine {id} names part {part} of {parts}");
        }
        if part == 0 && first.state.is_empty() {
            bail!("the last of machine {id} carries no state");
        }
        self.receive(&id, &BTreeSet::new(), durable::Keeping::InHeldStill)
            .await?;
        let made = started.elapsed();
        let memory = memory_name(&id);
        let state = Saved(first.state.clone());
        let attempt = first.attempt.clone();
        if first.again > 0 {
            laying::begin_again(&self.attempt_of(&id), &attempt, first.again).await?;
        }
        let mut laying = laying::Laying::start(
            Arc::clone(&self.parts.memory),
            memory,
            self.attempt_of(&id),
            attempt.clone(),
            first.again,
        );
        let mut next = Some(first);
        loop {
            let chunk = match next.take() {
                Some(chunk) => chunk,
                None => match rest.message().await? {
                    Some(chunk) => chunk,
                    None => break,
                },
            };
            laying
                .lay(laying::Chunk {
                    at: chunk.at,
                    data: chunk.data,
                    zeros: chunk.zeros,
                    runs: chunk.runs,
                })
                .await?;
        }
        let this_part = laying.done().await?;
        let bytes = this_part.bytes;
        if parts > 1 {
            let laid = Arc::clone(
                lock(&self.last_parts)
                    .entry((id.clone(), attempt.clone()))
                    .or_insert_with(|| Arc::new(tokio::sync::watch::channel(0).0)),
            );
            if part != 0 {
                laid.send_modify(|count| *count += 1);
                tracing::info!(%id, part, parts, bytes, laid_us = this_part.took.as_micros(), took_us = started.elapsed().as_micros(), "a part of the last of a moving machine is laid");
                return Ok(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
            }
            let mut counted = laid.subscribe();
            tokio::time::timeout(LAST_PARTS, counted.wait_for(|count| *count + 1 >= parts))
                .await
                .map_err(|_| {
                    anyhow!(
                        "the other parts of the last of machine {id} were not laid within {} s",
                        LAST_PARTS.as_secs()
                    )
                })?
                .map_err(|_| anyhow!("the parts of the last of machine {id} were forgotten"))?;
            lock(&self.last_parts).remove(&(id.clone(), attempt.clone()));
        }
        let written = started.elapsed();
        match self.receiving.lock().await.get_mut(&id) {
            Some(receiving) => receiving.state = Some(state),
            None => bail!("the move of machine {id} was called off while its last came"),
        }
        lock(&self.landing).insert(id.clone());
        let ready = started.elapsed();
        self.arriving(&id, true);
        lock(&self.try_now).insert(id.clone());
        let _ = self.wake.send(());
        tracing::info!(%id, bytes, laid_us = this_part.took.as_micros(), regions_us = made.as_micros(), written_us = written.as_micros(), ready_us = ready.as_micros(), "the last of a moving machine is here: it is ready to run");
        Ok(u64::try_from(ready.as_micros()).unwrap_or(u64::MAX))
    }

    /// Answers a move's run once the machine runs here, or is paused here as
    /// it was wanted: in microseconds from being told.
    async fn runs_here(&self, id: &MachineId) -> anyhow::Result<crate::peers::Ran> {
        let started = Instant::now();
        let node = self.node();
        let mut changes = self.parts.cluster.changes();
        let straight = lock(&self.landing).contains(id) || lock(&self.arrivals).contains_key(id);
        let ran = tokio::time::timeout(RUNNING_HERE, async {
            loop {
                if lock(&self.arrivals).contains_key(id) {
                    return Ok(());
                }
                if straight {
                    if !lock(&self.landing).contains(id) {
                        return Err(anyhow!("machine {id} came straight and did not run here"));
                    }
                    tokio::select! {
                        _ = changes.changed() => {}
                        () = tokio::time::sleep(Duration::from_millis(1)) => {}
                    }
                    continue;
                }
                if lock(&self.arriving).contains(id) {
                    return Err(anyhow::Error::new(SentLost(format!(
                        "machine {id} moved here and what was sent of it is not here any more (this worker started again after its last came): it does not run here"
                    ))));
                }
                let held_here = self
                    .parts
                    .sockets
                    .read()
                    .expect("the sockets are not poisoned")
                    .contains_key(id);
                let here = held_here
                    && self
                        .parts
                        .cluster
                        .state()
                        .machines
                        .get(id)
                        .is_some_and(|machine| {
                            machine.on.as_ref() == Some(&node)
                                && matches!(machine.phase, Phase::Running | Phase::Paused)
                        });
                if here {
                    return Ok(());
                }
                if changes.changed().await.is_err() {
                    return Ok(());
                }
            }
        })
        .await;
        match ran {
            Err(_) => bail!(
                "machine {id} does not run here within {} s of being told",
                RUNNING_HERE.as_secs()
            ),
            Ok(Err(error)) => return Err(error),
            Ok(Ok(())) => {}
        }
        let ran = started.elapsed();
        let arrival = lock(&self.arrivals).remove(id);
        match &arrival {
            Some(arrival) => tracing::info!(
                %id,
                ran_us = ran.as_micros(),
                told_to_seen_us = signed_us(started, arrival.seen),
                seen_to_ran_us = signed_us(arrival.seen, arrival.ran),
                ran_ago_us = arrival.ran.elapsed().as_micros(),
                restored = arrival.restored,
                "a moved machine runs here, as it was told"
            ),
            None => {
                tracing::info!(%id, ran_us = ran.as_micros(), "a moved machine runs here, as it was told");
            }
        }
        Ok(crate::peers::Ran {
            ran_us: u64::try_from(ran.as_micros()).unwrap_or(u64::MAX),
            ran_ago_us: arrival.map(|arrival| {
                u64::try_from(arrival.ran.elapsed().as_micros()).unwrap_or(u64::MAX)
            }),
        })
    }

    /// The regions and the state of a machine whose last came straight, taken
    /// out of what was made for its pages, for its carry-on here.
    async fn last_here(
        &self,
        id: &MachineId,
    ) -> Option<(Saved, Vec<HeldRegion>, Prepared, Mapped, LastWaits)> {
        let mut waits = LastWaits::default();
        let mut began = Instant::now();
        let ahead = {
            let receiving = self.receiving.lock().await;
            waits.map_us = began.elapsed().as_micros();
            let found = receiving.get(id)?;
            found.state.as_ref()?;
            Arc::clone(&found.prepared)
        };
        let mut first = ahead.subscribe();
        began = Instant::now();
        let _ =
            tokio::time::timeout(FIRST_WORD, first.wait_for(|ahead| ahead.said.is_some())).await;
        waits.first_word_us = began.elapsed().as_micros();
        let prepared = decide(&ahead);
        let machine = self.receive_lock(id);
        began = Instant::now();
        let receiving = machine.lock().await;
        waits.receive_lock_us = began.elapsed().as_micros();
        began = Instant::now();
        let received = self.receiving.lock().await.remove(id);
        waits.map_again_us = began.elapsed().as_micros();
        drop(receiving);
        let received = received?;
        let mapped = Mapped {
            memory: Arc::clone(&self.parts.memory),
            name: memory_name(id),
        };
        Some((received.state?, received.regions, prepared, mapped, waits))
    }

    /// The regions a machine carried on here is made of, with what its pages
    /// sent straight stand for in place: each region made for its pages is
    /// frozen where it is, so that its own layer, which holds them, becomes a
    /// layer of its own here, and that layer takes the place in `regions` of
    /// the frozen layer of the worker it moved from whose pages round 0 sent.
    /// That layer is then not brought from the pool. Without one named, the
    /// regions made for its pages are let go, and `regions` stay as they are.
    async fn carry_rounds(&self, id: &MachineId, regions: &[Region]) -> Vec<Region> {
        let machine = self.receive_lock(id);
        let receiving = machine.lock().await;
        let received = self.receiving.lock().await.remove(id);
        drop(receiving);
        let Some(received) = received else {
            return regions.to_vec();
        };
        let started = Instant::now();
        self.unprepare(id, &received).await;
        self.parts.memory.unmap(&memory_name(id));
        let mut sent: BTreeMap<u64, MemoryLayerName> = BTreeMap::new();
        for HeldRegion {
            name: region, at, ..
        } in &received.regions
        {
            if !received.over.is_empty() {
                match self
                    .parts
                    .memory
                    .freeze(region, &MemoryLayerName::from(fresh(&id.0)))
                {
                    Ok(frozen) => {
                        if let Some(layer) = frozen.under.last() {
                            sent.insert(*at, layer.clone());
                        }
                    }
                    Err(error) => {
                        tracing::warn!(%id, %region, "the pages sent straight are not kept: {error:#}");
                    }
                }
            }
            let name = region.clone();
            match self.with_memory(move |memory| memory.remove(&name)).await {
                Ok(Outcome::Done) => {
                    self.regions_removed
                        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%id, %region, "a region made for a coming machine's pages is not removed: {error:#}");
                }
            }
        }
        let regions: Vec<Region> = regions
            .iter()
            .map(|region| {
                let mut region = region.clone();
                if let Some(own) = sent.get(&region.at) {
                    region.layers = stood_in(&region.layers, &received.over, own);
                }
                region
            })
            .collect();
        tracing::info!(%id, layers = sent.len(), took_us = started.elapsed().as_micros(), "the pages sent straight stand in place of the layers they were sent from");
        regions
    }

    /// Has the storage server bring the state of `point`, which a machine
    /// handed over to this worker is carried on from, as soon as this
    /// worker's view has it kept, while the cluster has yet to agree that the
    /// machine is here. It only reads: the machine is taken and started once
    /// the move is agreed, and the start finds the state here already.
    async fn fetch_ahead(&self, id: &MachineId, point: &PointId) {
        let node = self.node();
        let mut changes = self.parts.cluster.changes();
        let ahead = tokio::time::timeout(FETCHING_AHEAD, async {
            loop {
                let state = self.parts.cluster.state();
                if state
                    .machines
                    .get(id)
                    .is_some_and(|machine| machine.on.as_ref() == Some(&node))
                {
                    return false;
                }
                if state
                    .points
                    .get(point)
                    .is_some_and(|found| found.kept_in_pool)
                {
                    return true;
                }
                if changes.changed().await.is_err() {
                    return false;
                }
            }
        })
        .await;
        if ahead == Ok(true)
            && self
                .parts
                .link
                .heard
                .read(|heard| !heard.fetched.contains_key(point))
        {
            tracing::info!(%id, %point, "the state of a machine handed over here is brought ahead of the agreed move");
            self.parts.link.order(Order::Fetch {
                point: point.clone(),
                seen: false,
            });
        }
    }

    fn save(&self, taken: &Taken) {
        let state = self.parts.cluster.state();
        for layer in taken.memory.iter().flat_map(|region| &region.layers) {
            let whole = state.memory.get(layer).is_some_and(|found| found.whole);
            if !whole {
                self.order_save(layer);
            }
        }
    }

    /// Orders `layer` saved to the pool, unless a save of it is under way:
    /// ordered and not answered, or saved already. One the storage server
    /// failed, or that a storage server started again before it answered,
    /// is ordered again. The layer stays among those being saved meanwhile,
    /// kept here until the pool has it.
    fn order_save(&self, layer: &MemoryLayerName) {
        let first = lock(&self.saving).insert(layer.clone());
        let heard = &self.parts.link.heard;
        let under_way = !first
            && (heard.read(|heard| heard.saved.contains(layer))
                || !heard
                    .unanswered(&|order| matches!(order, Order::Save(saved) if saved == layer))
                    .is_empty());
        if !under_way {
            self.parts.link.order(Order::Save(layer.clone()));
        }
    }

    /// Whether `layer` is being brought from the pool: ordered within
    /// [`BRINGING`] and not answered. A bring a storage server started again
    /// before it answered is not.
    fn bringing(&self, layer: &MemoryLayerName) -> bool {
        lock(&self.bringing)
            .get(layer)
            .is_some_and(|since| since.elapsed() < BRINGING)
            && !self
                .parts
                .link
                .heard
                .unanswered(
                    &|order| matches!(order, Order::Bring(layers) if layers.contains(layer)),
                )
                .is_empty()
    }
}

impl<C: Cluster, P: Processes> Hand<C, P> {
    async fn run(mut self, id: &MachineId, job: Job, state: &State) -> Back {
        let mut captured = Vec::new();
        let mut failed = false;
        match job {
            Job::Ask(asking) => {
                let waited = asking.since.elapsed();
                if waited > ASK_WAITED {
                    tracing::warn!(%id, waited_ms = waited.as_millis(), "a worker's request about the machine waited before it was taken up");
                }
                let answer = self.answer(asking.asked).await;
                let _ = asking
                    .answer
                    .send(answer.map_err(|error| format!("{error:#}")));
            }
            Job::Leave => {
                if let Err(error) = self.give_up_machine(id, Leaving::Leaves).await {
                    tracing::error!(%id, "{error:#}");
                }
            }
            Job::SendAgain { to, why } => {
                if let Err(error) = self.send_again(id, &to, &why).await {
                    tracing::warn!(%id, %to, "the still copy is not sent again; it is kept held still and asked for again: {error:#}");
                }
            }
            Job::Reconcile { wanted, captures } => {
                let reconciled = match self.look(id).await {
                    Ok(()) => self.reconcile(state, id, &wanted).await,
                    Err(error) => Err(error),
                };
                match reconciled {
                    Ok(()) => {
                        if self
                            .running
                            .as_ref()
                            .map_or(Phase::Stopped, |running| running.phase)
                            == wanted.wanted
                        {
                            waiting::over(id, waiting::Source::Worker);
                        }
                    }
                    Err(error) if self.stopping.is_cancelled() && self.running.is_none() => {
                        tracing::info!(%id, "what the machine was waiting for is left: it is wanted stopped ({error:#})");
                        waiting::over(id, waiting::Source::Worker);
                    }
                    Err(error) => {
                        tracing::error!(%id, "{error:#}");
                        waiting::says(id, waiting::Source::Worker, format!("{error:#}"));
                        failed = true;
                    }
                }
                let mut failures: Vec<(PointId, Unthrough)> = Vec::new();
                let mut captures = captures.into_iter();
                while let Some((point, found)) = captures.next() {
                    use tracing::Instrument;
                    if self.running.is_none() {
                        failures.extend(
                            std::iter::once(point)
                                .chain(captures.by_ref().map(|(point, _)| point))
                                .map(|point| (point, Unthrough::NotTried)),
                        );
                        break;
                    }
                    let triggered = self
                        .parts
                        .cluster
                        .triggered(&crate::triggers::Subject::Point(point.clone()), self.at)
                        .await
                        .or_else(|| self.triggered.clone());
                    let span = raft_linked(
                        tracing::info_span!(
                            parent: None,
                            "virtax.machine.capture",
                            otel.name = virtax_program::telemetry::metrics::spans::MACHINE_CAPTURE,
                            "virtax.machine.id" = %found.of,
                            "virtax.point.id" = %point,
                            "virtax.raft.position" = raft_position(triggered.as_ref(), self.at),
                        ),
                        triggered.as_ref(),
                    );
                    let started = Instant::now();
                    let outcome = self.capture(&point, &found).instrument(span).await;
                    crate::metered::operation(
                        crate::metered::Operation::Capture,
                        started,
                        crate::metered::Outcome::of(&outcome),
                    );
                    match outcome {
                        Ok(_) => {
                            tracing::info!(%point, machine = %found.of, "captured");
                            captured.push(point);
                        }
                        Err(error) => {
                            tracing::error!(%point, "{error:#}");
                            failures.push((point, Unthrough::Failed(format!("{error:#}"))));
                        }
                    }
                }
                say_captures(id, &failures);
            }
        }
        Back {
            running: self.running.take(),
            captured,
            quiet: None,
            failed,
        }
    }

    /// Asks the machine's vmm what it holds, and how. A machine that booted
    /// again since it was last looked at, having restarted itself, keeps
    /// nothing inside as it was: init is told everything again, the guest
    /// services' files included.
    async fn look(&mut self, id: &MachineId) -> anyhow::Result<()> {
        let Some(running) = self.running.as_mut() else {
            return Ok(());
        };
        match holding(&mut running.orders).await {
            Ok(Holding::Machine(held, phase, has, boots, lost, reset, _)) if held == *id => {
                running.phase = phase;
                running.has = has;
                if phase == Phase::Paused {
                    runs::paused_said(&self.shared.runs, id);
                }
                say_lost(id, &lost);
                say_reset(id, &reset);
                if boots != running.boots {
                    tracing::info!(%id, boots, "the machine restarted itself; init is told everything again");
                    running.boots = boots;
                    running.telling = None;
                    running.begun = Arc::new(AtomicBool::new(false));
                    running.after.send_replace(Moment::None);
                    running.library_checked = Arc::default();
                    running.given = Given::default();
                    running.altered = alter::Altered::default();
                }
            }
            Ok(_) => {
                tracing::warn!(%id, "the vmm no longer holds the machine");
                running.phase = Phase::Stopped;
            }
            Err(error) if crate::vmm::listened(&running.socket) => {
                bail!(
                    "its vmm does not say what it holds, but it is there: it is looked at again later ({error:#})"
                );
            }
            Err(error) => {
                tracing::warn!(%id, "the machine's vmm is gone: nothing listens on its socket ({error:#})");
                running.phase = Phase::Stopped;
            }
        }
        Ok(())
    }

    async fn answer(&mut self, asked: crate::peers::Asked) -> anyhow::Result<()> {
        use crate::peers::Asked;
        match asked {
            Asked::Expect {
                machine,
                from,
                built,
                attempt,
                shows,
            } => self.expect(&machine, from, built, attempt, shows).await,
            Asked::Bring(coming) => self.bring_coming(coming).await,
            Asked::Forget {
                machine,
                from,
                attempt,
            } => {
                let expected = lock(&self.expecting)
                    .get(&machine)
                    .map(|expected| expected.attempt.clone());
                match (attempt, expected) {
                    (Some(attempt), Some(expected)) if attempt != expected => {
                        tracing::info!(%machine, %from, called_off = attempt, expected, "a move's attempt that is no longer the one expected is called off: the one expected is kept");
                    }
                    _ => self.forget_coming(&machine, &from).await,
                }
                Ok(())
            }
            Asked::Last(_)
            | Asked::Run { .. }
            | Asked::Pushed { .. }
            | Asked::Redirect { .. }
            | Asked::Carry { .. } => {
                bail!(
                    "a moving machine's last, its run, its disks and its packets are handled by tasks of their own"
                )
            }
            Asked::Pages(_) => bail!("a machine's pages are written by a task of their own"),
        }
    }

    async fn expect(
        &mut self,
        id: &MachineId,
        from: NodeName,
        built: Option<vmm::AsBuilt>,
        attempt: String,
        shows: bool,
    ) -> anyhow::Result<()> {
        let state = self.parts.cluster.state();
        let machine = state
            .machines
            .get(id)
            .ok_or_else(|| anyhow!("no such machine {id} is on its way here"))?;
        let sent_again = machine.on.as_ref() == Some(&self.node())
            && machine.moving.is_none()
            && lock(&self.arriving).contains(id);
        if machine.moving.as_ref() != Some(&self.node()) && !sent_again {
            bail!("machine {id} is not being moved to this worker");
        }
        if sent_again {
            tracing::info!(%id, %from, "a machine that moved here and whose memory was lost with this worker's restart is sent again");
        }
        let earlier = lock(&self.expecting)
            .get(id)
            .map(|expected| (expected.from.clone(), expected.attempt.clone()));
        match earlier {
            Some((earlier, before)) if earlier == from && before == attempt => {
                tracing::info!(%id, %from, "a machine expected here already is expected again: nothing more is made for it");
                return Ok(());
            }
            Some((earlier, before)) => {
                tracing::info!(%id, %from, before, attempt, "a machine expected here is expected under another attempt of its move: what was made for the earlier one is given up, and it starts over");
                self.forget_coming(id, &earlier).await;
            }
            None => {}
        }
        self.may_run_here(id, &machine.shape.nets)?;
        self.expect_attempt(id, Some(attempt.clone())).await?;
        let volumes: Vec<VolumeName> = machine
            .disks
            .iter()
            .map(|disk| disk.volume.clone())
            .collect();
        match sent_again {
            false => self.follow_disks(id, &volumes),
            true => self.unfollow_disks(&volumes),
        }
        let mut nets = Vec::new();
        let mut tap_indexes = BTreeMap::new();
        for net in &machine.shape.nets {
            let tap = crate::vmm::tap_name(&self.parts.paths.taps, &id.0, &net.name.0);
            let address: std::net::Ipv4Addr = net
                .address
                .parse()
                .with_context(|| format!("net {} of {id} has no address", net.name))?;
            match &self.parts.network {
                Some(network) => {
                    let mut network = network.lock().expect("the network is not poisoned");
                    let name = tap.parse()?;
                    let scope = crate::net::scope_of_net(net).ok_or_else(|| {
                        anyhow!("net {} of {id} names no routed network", net.name)
                    })?;
                    tap_indexes.insert(tap.clone(), network.tap(&name, scope, address)?);
                    network.lengthen(&name, redirect::COMING_QUEUE)?;
                    nets.push((tap, address, scope));
                }
                None => {
                    self.parts.processes.make_tap(&tap)?;
                    nets.push((tap, address, virtax_network::Scope::Cluster));
                }
            }
        }
        tracing::info!(%id, taps = ?nets.iter().map(|(tap, _, _)| tap.as_str()).collect::<Vec<_>>(), frames = redirect::COMING_QUEUE, "the taps of a coming machine hold this many frames a queue while it is on its way");
        let (socket, mut orders) = self.spare().await?;
        let held = orders
            .hold(vmm::HoldRequest {
                taps: nets.iter().map(|(tap, _, _)| tap.clone()).collect(),
            })
            .await;
        if let Err(status) = held {
            lock(&self.spares).push(socket);
            bail!("a vmm does not hold the taps of {id}: {}", status.message());
        }
        tracing::info!(%id, %from, "a machine is expected here: a vmm holds its taps");
        let under: Vec<MemoryLayerName> = machine
            .regions
            .iter()
            .flat_map(|region| region.layers[..region.layers.len().saturating_sub(1)].iter())
            .filter(|layer| self.parts.memory.held(layer).is_err())
            .filter(|layer| state.memory.get(*layer).is_some_and(|found| found.whole))
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        lock(&self.expecting).insert(
            id.clone(),
            Expected {
                from: from.clone(),
                attempt,
                built,
                nets,
                tap_indexes,
                vmm: Some(socket),
                layers: BTreeSet::new(),
                carried: None,
                shows,
            },
        );
        if !under.is_empty() {
            let started = Instant::now();
            self.bring(Some(id), &under)
                .await
                .context("the layers of its memory the pool has are not brought here")?;
            tracing::info!(%id, layers = under.len(), took_ms = started.elapsed().as_millis(), "the layers of an expected machine's memory the pool has are brought here ahead of its rounds");
            if let Some(expected) = lock(&self.expecting).get_mut(id) {
                expected.layers.extend(under);
            }
        }
        // Announced last, once it is expected: every way out before this
        // leaves nothing announced, and a Forget from now on finds it. The
        // one way out after it, the speaker not answering, gives up all
        // that was made for it, as a Forget would.
        if !self.announce(id).await {
            self.forget_coming(id, &from).await;
            bail!(
                "the host's speaker did not announce the nets of {id} on its connected networks within {} s: this worker is not ready for the switch, and what it made for the machine is given up",
                self.announcing_at_most.as_secs()
            );
        }
        Ok(())
    }

    async fn bring_coming(&mut self, coming: crate::proto::Coming) -> anyhow::Result<()> {
        let id = MachineId::from(coming.machine.as_str());
        let Some(nets) = lock(&self.expecting)
            .get(&id)
            .map(|expected| expected.nets.clone())
        else {
            bail!("no machine {id} is on its way here");
        };
        let state = self.parts.cluster.state();
        let carried_from_last = coming.handed_over
            && self
                .receiving
                .lock()
                .await
                .get(&id)
                .is_some_and(|received| received.state.is_some());
        let layers: Vec<MemoryLayerName> = coming
            .memory
            .iter()
            .map(|layer| MemoryLayerName::from(layer.as_str()))
            .filter(|layer| {
                !carried_from_last && state.memory.get(layer).is_some_and(|found| found.whole)
            })
            .collect();
        if carried_from_last && !coming.memory.is_empty() {
            tracing::info!(%id, layers = coming.memory.len(), "a machine whose last came straight is carried on from the pages sent: the layers of its point are not brought");
        }
        self.bring(Some(&id), &layers).await?;
        if let Some(expected) = lock(&self.expecting).get_mut(&id) {
            expected.layers.extend(layers.iter().cloned());
        }
        if !coming.handed_over {
            tracing::info!(%id, layers = layers.len(), from = %coming.from, "a round of a coming machine is here; its packets still go where it runs");
            return Ok(());
        }
        if !coming.point.is_empty() {
            let shared = Arc::clone(&self.shared);
            let point = PointId::from(coming.point.as_str());
            let coming_id = id.clone();
            tokio::spawn(async move { shared.fetch_ahead(&coming_id, &point).await });
        }
        let Some(network) = self.parts.network.clone() else {
            return Ok(());
        };
        let at = virtax_network::Position(self.parts.cluster.position());
        let mut network = network.lock().expect("the network is not poisoned");
        if let Some(connections) = &coming.connections {
            let addresses: Vec<std::net::Ipv4Addr> = nets
                .iter()
                .filter(|(_, _, scope)| *scope == virtax_network::Scope::Cluster)
                .map(|(_, address, _)| *address)
                .collect();
            let carried = network.carry_for(
                &addresses,
                &crate::peers::connections_of(connections),
                Duration::from_millis(coming.left_behind_ms),
            )?;
            self.shared.carried(&id, carried);
        }
        for (tap, address, scope) in &nets {
            network.moved(
                *scope,
                *address,
                &virtax_network::Place::Here { tap: tap.parse()? },
                at,
            )?;
        }
        tracing::info!(%id, layers = layers.len(), "what of a coming machine is in the pool is here, and its packets come here");
        Ok(())
    }

    async fn forget_coming(&mut self, id: &MachineId, from: &NodeName) {
        if let Some(window) = self.window_of(id) {
            window.end();
        }
        lock(&self.landing).remove(id);
        // A machine the cluster has switched here stays arriving: what was
        // sent of it is forgotten, never that it moved here and did not run
        // here, so it is never started here from its disks.
        let switched_here = self
            .parts
            .cluster
            .state()
            .machines
            .get(id)
            .is_some_and(|machine| {
                machine.on.as_ref() == Some(&self.node()) && machine.moving.is_none()
            });
        if !switched_here {
            self.arriving(id, false);
            self.unannounce(id);
        }
        lock(&self.last_parts).retain(|(machine, _), _| machine != id);
        if let Err(error) = self.expect_attempt(id, None).await {
            tracing::warn!(%id, %from, "a coming machine's move is forgotten while its attempt is not: {error:#}");
        }
        let on_here = self
            .parts
            .cluster
            .state()
            .machines
            .get(id)
            .is_some_and(|machine| machine.on.as_ref() == Some(&self.node()));
        if !on_here {
            self.unfollow_coming(id);
        }
        // The layers brought for it are named in the file before it stops
        // being expected, so that no pass forgets them while it is let go of
        // (the vmm ended, the receive lock waited for); then given up or kept
        // for it below.
        let brought: BTreeSet<MemoryLayerName> = lock(&self.expecting)
            .get(id)
            .map(|expected| expected.layers.iter().cloned().collect())
            .unwrap_or_default();
        let machine = id.clone();
        self.off_the_runtime(move |shared| {
            shared.add_kept(
                &machine,
                &brought,
                "it is being let go of as no longer coming",
            );
        })
        .await;
        let removed = lock(&self.expecting).remove(id);
        if let Some(socket) = removed.as_ref().and_then(|expected| expected.vmm.as_ref())
            && let Err(error) = async {
                self.gate.may_end()?;
                self.parts.processes.end(socket, crate::vmm::ENDING).await
            }
            .await
        {
            tracing::warn!(socket = %socket.display(), "the vmm held for a machine that is not coming does not end: {error:#}");
        }
        self.shared.stop_receiving(id).await;
        self.forget_attempts();
        let Some(expected) = removed else {
            return;
        };
        {
            let mut bringing = lock(&self.bringing);
            for layer in &expected.layers {
                bringing.remove(layer);
            }
        }
        // The layers brought here for it, which no region may lie on yet:
        // what nothing else here has is given up, or kept for the machine
        // while it is still this worker's to run (left_over::kept_for).
        let layers: BTreeSet<MemoryLayerName> = expected.layers.iter().cloned().collect();
        let machine = id.clone();
        self.off_the_runtime(move |shared| shared.give_up_or_keep_brought(&machine, &layers))
            .await;
        if let (Some(network), Some(carried)) = (&self.parts.network, &expected.carried) {
            let undone = network
                .lock()
                .expect("the network is not poisoned")
                .uncarry(carried);
            if let Err(error) = undone {
                tracing::warn!(%id, "what was carried here for it is not undone: {error:#}");
            }
        }
        let back = self.parts.cluster.worker_at(from);
        for (tap, address, scope) in &expected.nets {
            #[cfg(test)]
            {
                redirect::flips::told(
                    &self.node(),
                    id,
                    *address,
                    &redirect::Toward::Worker(from.clone()),
                );
                redirect::flips::said(format!(
                    "{}: {id} {address} connections forgotten",
                    self.node()
                ));
            }
            match &self.parts.network {
                Some(network) => {
                    let mut network = network.lock().expect("the network is not poisoned");
                    if let Some(worker) = back {
                        let at = virtax_network::Position(self.parts.cluster.position());
                        if let Err(error) = network.moved(
                            *scope,
                            *address,
                            &virtax_network::Place::On { worker },
                            at,
                        ) {
                            tracing::warn!(%id, %address, "the net is not sent back: {error:#}");
                        }
                    }
                    if let Err(error) = tap.parse().and_then(|tap| network.untap(&tap)) {
                        tracing::warn!(%tap, "the tap stays: {error:#}");
                    }
                }
                None => self.parts.processes.remove_tap(tap),
            }
        }
        tracing::info!(%id, from = %expected.from, "a machine that was on its way here is not coming");
    }

    async fn reconcile(
        &mut self,
        state: &State,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<()> {
        if wanted.wanted == Phase::Stopped && !self.holds_volumes_for(id) {
            self.arriving(id, false);
        }
        let behind: Vec<(VolumeName, LayerName)> = {
            let behind = self.behind();
            wanted
                .disks
                .iter()
                .filter_map(|disk| {
                    behind
                        .get(&disk.volume)
                        .map(|live| (disk.volume.clone(), live.clone()))
                })
                .collect()
        };
        if !behind.is_empty() && self.running.is_some() {
            return self.stop_behind(id, &behind).await;
        }
        let local = self.running.as_ref().map(|running| running.phase);
        if local == Some(Phase::Running) && wanted.on.as_ref() == Some(&self.node()) {
            self.resume_held(id).await;
        }
        if local == Some(Phase::Paused)
            && matches!(
                wanted.wanted,
                Phase::Running | Phase::Paused | Phase::Hibernated
            )
            && self.half_switched(id, wanted)
            && !self.undo_half_switch(id, wanted).await?
        {
            return Ok(());
        }
        if wanted.wanted == Phase::Hibernated && wanted.arriving.is_some() {
            waiting::says(
                id,
                waiting::Source::Worker,
                String::from(
                    "it is on its way here: its hibernation waits until it runs here or is brought back",
                ),
            );
            return Ok(());
        }
        if wanted.wanted != Phase::Hibernated || !self.called_off(state, id) {
            lock(&self.called_off).remove(id);
        }
        use tracing::Instrument;
        let machine_span =
            |name: &'static str, extra_point: Option<&PointId>, extra_node: Option<&NodeName>| {
                let triggered = self.triggered.as_ref();
                let pos = raft_position(triggered, self.at);
                let span = match (extra_point, extra_node) {
                    (Some(point), _) => tracing::info_span!(
                        parent: None,
                        "virtax.machine",
                        otel.name = name,
                        "virtax.machine.id" = %id,
                        "virtax.point.id" = %point,
                        "virtax.raft.position" = pos,
                    ),
                    (None, Some(node)) => tracing::info_span!(
                        parent: None,
                        "virtax.machine",
                        otel.name = name,
                        "virtax.machine.id" = %id,
                        "virtax.node.name" = %node,
                        "virtax.raft.position" = pos,
                    ),
                    (None, None) => tracing::info_span!(
                        parent: None,
                        "virtax.machine",
                        otel.name = name,
                        "virtax.machine.id" = %id,
                        "virtax.raft.position" = pos,
                    ),
                };
                raft_linked(span, triggered)
            };
        match (local, wanted.wanted) {
            (None, Phase::Running | Phase::Paused) => {
                let (span_name, op) = match &wanted.from {
                    Some(_) => (
                        virtax_program::telemetry::metrics::spans::MACHINE_CARRY_ON,
                        crate::metered::Operation::CarryOn,
                    ),
                    None => (
                        virtax_program::telemetry::metrics::spans::MACHINE_START,
                        crate::metered::Operation::Start,
                    ),
                };
                let span = machine_span(span_name, wanted.from.as_ref(), None);
                let started = Instant::now();
                let stopping = self.stopping.clone();
                let res = async {
                    unless_stopped(&stopping, self.start(state, id, wanted)).await?;
                    if wanted.wanted == Phase::Running {
                        self.tell(id, wanted);
                    }
                    match wanted.wanted {
                        Phase::Paused => {
                            if self.running.as_ref().map(|running| running.phase)
                                != Some(Phase::Paused)
                            {
                                self.order(id, Steer::Pause).await?;
                            }
                            self.report(id, Phase::Paused);
                        }
                        _ if self.reached(wanted) => self.report(id, wanted.wanted),
                        _ => {}
                    }
                    Ok::<_, anyhow::Error>(())
                }
                .instrument(span)
                .await;
                crate::metered::operation(op, started, crate::metered::Outcome::of(&res));
                res?;
            }
            (None, Phase::Stopped) => {
                let holds = lock(&self.held)
                    .0
                    .get(id)
                    .is_some_and(|held| !held.regions.is_empty() || !held.taps.is_empty());
                if holds {
                    self.give_up_machine(id, Leaving::Stays).await?;
                }
                if wanted.phase != Phase::Stopped || wanted.on.as_ref() == Some(&self.node()) {
                    self.let_disks_go(id, wanted).await?;
                    self.report(id, Phase::Stopped);
                }
            }
            (None, Phase::Hibernated) => {
                if matches!(wanted.phase, Phase::Running | Phase::Paused) {
                    self.no_vmm_to_hibernate(state, id, wanted).await?;
                }
            }
            (Some(Phase::Stopped | Phase::Hibernated), _) if lock(&self.arriving).contains(id) => {
                tracing::warn!(%id, "the vmm here holds a machine on its way here that never ran here: it is ended with its taps; the machine is neither reported stopped nor are its disks let go here");
                self.give_up_machine(id, Leaving::Stays).await?;
                for (tap, _, _) in self.nets_of(id, wanted) {
                    self.untap(&tap);
                }
            }
            (Some(Phase::Stopped | Phase::Hibernated), _) => {
                self.give_up_machine(id, Leaving::Stays).await?;
                self.let_disks_go(id, wanted).await?;
                self.report(id, Phase::Stopped);
            }
            (Some(phase), Phase::Stopped) => {
                let span = machine_span(
                    virtax_program::telemetry::metrics::spans::MACHINE_STOP,
                    None,
                    None,
                );
                let started = Instant::now();
                let res = async {
                    let gently = wanted.gently.filter(|_| phase == Phase::Running);
                    let stopped = match gently {
                        Some(grace) => self.stop_gently(id, grace, wanted.begin.is_some()).await,
                        None => false,
                    };
                    if !stopped {
                        self.end_now(id).await?;
                    }
                    self.give_up_machine(id, Leaving::Stays).await?;
                    self.let_disks_go(id, wanted).await?;
                    self.report(id, Phase::Stopped);
                    Ok::<_, anyhow::Error>(())
                }
                .instrument(span)
                .await;
                crate::metered::operation(
                    crate::metered::Operation::Stop,
                    started,
                    crate::metered::Outcome::of(&res),
                );
                res?;
            }
            (Some(phase @ (Phase::Running | Phase::Paused)), Phase::Hibernated)
                if lock(&self.called_off).contains_key(id) =>
            {
                if phase == Phase::Running {
                    self.alter(state, id, wanted).await;
                    self.tell(id, wanted);
                }
            }
            (Some(_), Phase::Hibernated) => {
                let span = machine_span(
                    virtax_program::telemetry::metrics::spans::MACHINE_HIBERNATE,
                    None,
                    None,
                );
                let started = Instant::now();
                let res = self.hibernate(state, id).instrument(span).await;
                crate::metered::operation(
                    crate::metered::Operation::Hibernate,
                    started,
                    crate::metered::Outcome::of(&res),
                );
                res?;
            }
            (Some(Phase::Running), Phase::Paused) => {
                let span = machine_span(
                    virtax_program::telemetry::metrics::spans::MACHINE_PAUSE,
                    None,
                    None,
                );
                let started = Instant::now();
                let res = async {
                    self.order(id, Steer::Pause).await?;
                    self.report(id, Phase::Paused);
                    Ok::<_, anyhow::Error>(())
                }
                .instrument(span)
                .await;
                crate::metered::operation(
                    crate::metered::Operation::Pause,
                    started,
                    crate::metered::Outcome::of(&res),
                );
                res?;
            }
            (Some(Phase::Paused), Phase::Running) => {
                let span = machine_span(
                    virtax_program::telemetry::metrics::spans::MACHINE_RESUME,
                    None,
                    None,
                );
                let started = Instant::now();
                let res = async {
                    self.warm(id, &wanted.disks)
                        .await
                        .context("its disks are not ready to be resumed on")?;
                    self.order(id, Steer::Resume).await?;
                    self.alter(state, id, wanted).await;
                    self.tell(id, wanted);
                    if self.reached(wanted) {
                        self.report(id, Phase::Running);
                    }
                    Ok::<_, anyhow::Error>(())
                }
                .instrument(span)
                .await;
                crate::metered::operation(
                    crate::metered::Operation::Resume,
                    started,
                    crate::metered::Outcome::of(&res),
                );
                res?;
            }
            (Some(phase @ (Phase::Running | Phase::Paused)), wanted_phase)
                if phase == wanted_phase
                    && wanted.phase == phase
                    && wanted
                        .moving
                        .as_ref()
                        .is_some_and(|to| *to != self.shared.node()) =>
            {
                let to = wanted.moving.clone().expect("the machine is moving");
                let span = machine_span(
                    virtax_program::telemetry::metrics::spans::MACHINE_MOVE,
                    None,
                    Some(&to),
                );
                let started = Instant::now();
                let res = self.move_out(id, wanted, &to).instrument(span).await;
                crate::metered::operation(
                    crate::metered::Operation::Move,
                    started,
                    crate::metered::Outcome::of(&res),
                );
                res?;
            }
            (Some(phase @ (Phase::Running | Phase::Paused)), _) => {
                if phase == Phase::Running {
                    self.alter(state, id, wanted).await;
                    self.tell(id, wanted);
                }
                if wanted.phase != phase && (phase == Phase::Paused || self.reached(wanted)) {
                    self.report(id, phase);
                }
                if wanted.phase == phase {
                    self.keep_short(state, id).await;
                }
            }
        }
        Ok(())
    }

    /// Keeps the memory of `id` short: a region with more than `longest`
    /// layers has the run of them that only this machine has merged into
    /// one, which the pool is given. The cluster learns of the merged layer
    /// beside the ones it replaces first, and in their place once the pool
    /// has it; the replaced ones are forgotten here. A merge cut short, by a
    /// restart or a failure, is finished first, from the chain as the host
    /// module has it and the regions as the cluster has them.
    async fn keep_short(&mut self, state: &State, id: &MachineId) {
        if lock(&self.merge_failed)
            .get(id)
            .is_some_and(|since| since.elapsed() < MERGE_AGAIN)
        {
            return;
        }
        let done = match self.agree_chain(state, id).await {
            Ok(true) => self.merge_one(state, id).await,
            Ok(false) => Ok(()),
            Err(error) => Err(error),
        };
        match done {
            Ok(()) => {
                lock(&self.merge_failed).remove(id);
            }
            Err(error) => {
                tracing::warn!(%id, "the layers of its memory are not merged: {error:#}");
                lock(&self.merge_failed).insert(id.clone(), Instant::now());
            }
        }
    }

    async fn merge_one(&mut self, state: &State, id: &MachineId) -> anyhow::Result<()> {
        let Some(held) = lock(&self.held).0.get(id).cloned() else {
            return Ok(());
        };
        let Some((region, run)) = held
            .regions
            .iter()
            .filter(|region| region.under.len() + 1 > self.longest)
            .map(|region| (region, mergeable(state, id, &region.under)))
            .find(|(_, run)| !run.is_empty())
        else {
            return Ok(());
        };
        let merged = MemoryLayerName::from(fresh(&id.0));
        let made = {
            let (name, run, merged) = (region.name.clone(), run.clone(), merged.clone());
            self.with_memory(move |memory| memory.merge(&name, &run, &merged))
                .await
                .context("the host module does not merge them")?
        };
        // A merge lowers how many regions lie on the layers it replaced, as a
        // removal does: what the module refused to forget may be allowed now.
        self.regions_removed
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if let Some(entry) = lock(&self.held).0.get_mut(id) {
            for found in entry
                .regions
                .iter_mut()
                .filter(|found| found.name == region.name)
            {
                found.under.clone_from(&made.under);
            }
        }
        self.keep_held(durable::Keeping::Synced);
        tracing::info!(%id, region = %region.name, %merged, layers = run.len(), "layers of the machine's memory are merged into one");
        self.forget_merged_away(id, &run).await;
        let state = self.parts.cluster.state();
        self.agree_chain(&state, id).await.map(|_| ())
    }

    /// Brings the regions the cluster has of `id` to the chain the host
    /// module has, so that they always read as a chain the pool can give:
    /// a layer here that the pool does not have yet is named beside the
    /// layers it replaced, put into the pool, and only then named in their
    /// place; a layer the cluster names that is no longer here is dropped.
    /// Says whether the two agree, which is when a merge may begin.
    async fn agree_chain(&mut self, state: &State, id: &MachineId) -> anyhow::Result<bool> {
        let Some(held) = lock(&self.held).0.get(id).cloned() else {
            return Ok(false);
        };
        let Some(machine) = state.machines.get(id) else {
            return Ok(false);
        };
        let here: Vec<Region> = held.regions.iter().map(HeldRegion::region).collect();
        if machine.regions == here {
            return Ok(true);
        }
        let named: BTreeSet<&MemoryLayerName> =
            here.iter().flat_map(|region| &region.layers).collect();
        let replaced: Vec<MemoryLayerName> = machine
            .regions
            .iter()
            .flat_map(|region| &region.layers)
            .filter(|layer| !named.contains(layer))
            .cloned()
            .collect();
        let unsaved: Vec<MemoryLayerName> = held
            .regions
            .iter()
            .flat_map(|region| &region.under)
            .filter(|layer| !state.memory.get(*layer).is_some_and(|found| found.whole))
            .cloned()
            .collect();
        if !unsaved.is_empty() {
            let agreed: BTreeSet<&MemoryLayerName> = machine
                .regions
                .iter()
                .flat_map(|region| &region.layers)
                .collect();
            if unsaved.iter().any(|layer| !agreed.contains(layer)) {
                let beside: Vec<Region> = held
                    .regions
                    .iter()
                    .map(|region| {
                        let mut beside = region.clone();
                        if let Some(at) = region
                            .under
                            .iter()
                            .position(|layer| unsaved.contains(layer))
                        {
                            beside
                                .under
                                .splice(at + 1..at + 1, replaced.iter().cloned());
                        }
                        beside.region()
                    })
                    .collect();
                self.parts.cluster.register(Change::Regions {
                    machine: id.clone(),
                    regions: beside,
                });
            }
            for layer in &unsaved {
                self.order_save(layer);
            }
            self.until_cluster(
                SAVING,
                "its merged layer of memory to be in the pool",
                |order| matches!(order, Order::Save(layer) if unsaved.contains(layer)),
                |_| self.whole(&unsaved),
            )
            .await?;
        }
        self.parts.cluster.register(Change::Regions {
            machine: id.clone(),
            regions: here,
        });
        self.forget_merged_away(id, &replaced).await;
        Ok(false)
    }

    fn reached(&self, wanted: &Machine) -> bool {
        self.running
            .as_ref()
            .is_some_and(|running| running.reached(wanted))
    }

    fn tell(&mut self, id: &MachineId, wanted: &Machine) {
        let told = match self.told(wanted) {
            Some(Ok(told)) => told,
            Some(Err(error)) => {
                tracing::error!(%id, "{error:#}");
                return;
            }
            None => return,
        };
        let (Some(begin), Some(running)) = (&wanted.begin, self.running.as_mut()) else {
            return;
        };
        let missing =
            crate::services::guest::missing(id, &self.shared.guests, begin, &running.given);
        if missing.is_empty()
            && running
                .telling
                .as_ref()
                .is_some_and(|telling| telling.told == told)
        {
            return;
        }
        let gaining = crate::services::guest::gaining(
            id,
            running.orders.clone(),
            missing,
            Arc::clone(&running.given),
        );
        let telling = crate::inside::tell(id.0.clone(), running.socket.clone(), told.clone());
        let (after, mut told_orders, machine) = (
            Arc::clone(&running.after),
            running.orders.clone(),
            id.clone(),
        );
        let library = self
            .shared
            .library
            .clone()
            .filter(|_| !running.library_checked.load(Ordering::Acquire));
        let library_checked = Arc::clone(&running.library_checked);
        let begun = Arc::clone(&running.begun);
        let beginning = Arc::clone(&running.beginning);
        let answered = Arc::new(AtomicBool::new(false));
        let answering = Arc::clone(&answered);
        let report =
            (wanted.wanted == Phase::Running && wanted.phase != Phase::Running).then(|| {
                (
                    Arc::clone(&self.shared.parts.cluster),
                    Change::Transition {
                        machine: id.clone(),
                        to: Phase::Running,
                        on: self.shared.parts.cluster.node().clone(),
                    },
                )
            });
        let telling_span = {
            use opentelemetry::trace::TraceContextExt;
            use tracing_opentelemetry::OpenTelemetrySpanExt;
            let within = tracing::Span::current().context();
            match within.span().span_context().is_valid() {
                true => {
                    let span = tracing::info_span!(
                        parent: None,
                        "virtax.machine.begin",
                        otel.name = "virtax.machine.begin",
                        "virtax.machine.id" = %id,
                    );
                    let _ = span.set_parent(within);
                    span
                }
                false => tracing::Span::none(),
            }
        };
        let task = tokio::spawn(async move {
            use tracing::Instrument;
            async move {
            gaining.await;
            telling.await;
            beginning.answered();
            answering.store(true, Ordering::Release);
            moment_told(&machine, &after, &told_orders).await;
            // A machine carried on had begun already: once its services have
            // heard, it runs, without waiting for the library's check.
            let report = match (begun.load(Ordering::Acquire), report) {
                (true, Some((cluster, running))) => {
                    cluster.register(running);
                    None
                }
                (_, report) => report,
            };
            if let Some(library) = library {
                match crate::services::library::ensure(&machine, &mut told_orders, &library).await {
                    Ok(_) => library_checked.store(true, Ordering::Release),
                    Err(error) => {
                        tracing::warn!(%machine, "the machine's init library could not be checked: {error:#}");
                    }
                }
            }
            begun.store(true, Ordering::Release);
            if let Some((cluster, running)) = report {
                cluster.register(running);
            }
            }
            .instrument(telling_span)
            .await;
        })
        .abort_handle();
        running.telling = Some(Telling {
            told,
            answered,
            since: Instant::now(),
            task,
        });
    }

    async fn order(&mut self, id: &MachineId, order: Steer) -> anyhow::Result<()> {
        if matches!(order, Steer::Resume) {
            runs::may_start(&self.shared.runs, id, self.toward_here(id))?;
        }
        let resuming = matches!(order, Steer::Resume);
        let pausing = matches!(order, Steer::Pause);
        let ordered = self.order_now(order).await;
        if pausing
            && ordered.is_ok()
            && self
                .running
                .as_ref()
                .is_some_and(|running| running.phase == Phase::Paused)
        {
            runs::paused_said(&self.shared.runs, id);
        }
        if resuming {
            match &ordered {
                Ok(()) => {
                    let ran = self
                        .running
                        .as_ref()
                        .is_some_and(|running| running.phase == Phase::Running);
                    if ran {
                        self.resume_held(id).await;
                    }
                    runs::started(&self.shared.runs, id, ran);
                }
                // The vmm may have resumed the guest and lost its answer: never
                // taken as not run unless the vmm says it holds it paused.
                Err(_) => {
                    let paused = match self.running.as_mut() {
                        Some(running) => matches!(
                            holding(&mut running.orders).await,
                            Ok(Holding::Machine(_, Phase::Paused | Phase::Stopped, ..))
                        ),
                        None => false,
                    };
                    match paused {
                        true => runs::started(&self.shared.runs, id, false),
                        false => {
                            tracing::warn!(%id, "the machine's resume did not say how it ended, nor does its vmm: whether its guest runs here is not known");
                            runs::unsure(&self.shared.runs, id);
                        }
                    }
                }
            }
        }
        ordered
    }

    async fn order_now(&mut self, order: Steer) -> anyhow::Result<()> {
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("it has no vmm on this worker"))?;
        let busy = match order {
            Steer::Pause => running
                .orders
                .pause(vmm::PauseRequest {})
                .await
                .map_err(refused("pause"))?,
            Steer::Resume => running
                .orders
                .resume(vmm::ResumeRequest {})
                .await
                .map_err(refused("resume"))?,
            Steer::Stop { power_button } => running
                .orders
                .stop(vmm::StopRequest {
                    grace: power_button.map(|grace| grace.as_secs_f64()),
                })
                .await
                .map_err(refused("stop"))?,
        };
        running.phase = phase(busy.into_inner().phase)?;
        Ok(())
    }

    /// Waits, at most [`HANDED`], until this worker's view of the cluster
    /// shows `done`; the machine `id` says meanwhile that it waits for
    /// `what`.
    async fn in_cluster(
        &self,
        id: Option<&MachineId>,
        what: &str,
        done: impl Fn() -> bool,
    ) -> anyhow::Result<()> {
        if done() {
            return Ok(());
        }
        if let Some(id) = id {
            waiting::says(id, waiting::Source::Worker, format!("it waits for {what}"));
        }
        self.until_cluster(HANDED, what, |_| false, |_| done())
            .await
    }

    /// The state of `point`, once this worker's view shows it kept: a
    /// storage server that answers that it is not whole yet is asked again,
    /// for [`HANDED`] at most.
    async fn fetch_whole(&self, id: Option<&MachineId>, point: &PointId) -> anyhow::Result<Saved> {
        self.in_cluster(id, "its point's state to be in the pool", || {
            self.parts
                .cluster
                .point_facts(point)
                .is_some_and(|found| found.kept_in_pool)
        })
        .await?;
        let since = Instant::now();
        loop {
            match self.fetch(point).await {
                Ok(kept) => return Ok(kept),
                Err(error)
                    if error.downcast_ref::<Refused>().is_some() && since.elapsed() < HANDED =>
                {
                    tracing::warn!(%point, "the state of the point is not read yet; it is read again: {error:#}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn bring(
        &mut self,
        id: Option<&MachineId>,
        layers: &[MemoryLayerName],
    ) -> anyhow::Result<()> {
        let node = self.node();
        let memory = Arc::clone(&self.parts.memory);
        self.in_cluster(id, "its memory to be in the pool", || {
            layers
                .iter()
                .all(|layer| match self.parts.cluster.memory_layer(layer) {
                    Some(found) => found.here.contains(&node) || found.whole,
                    None => memory.held(layer).is_ok(),
                })
        })
        .await?;
        let shared = Arc::clone(&self.shared);
        let progress = move || {
            let (done, all) = brought(
                &shared.parts.cluster.state(),
                shared.parts.memory.as_ref(),
                layers,
                &node,
            );
            format!(
                "its memory is being brought from the pool: {} of {} GiB",
                gib(done),
                gib(all)
            )
        };
        let since = Instant::now();
        let bringing = async {
            loop {
                let brought = self.bring_once(layers).await;
                match brought {
                    Err(error)
                        if error.downcast_ref::<Refused>().is_some()
                            && since.elapsed() < HANDED =>
                    {
                        tracing::warn!(
                            "a layer of memory is not brought yet; it is ordered again: {error:#}"
                        );
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    brought => return brought,
                }
            }
        };
        match id {
            Some(id) => saying(id, bringing, progress).await,
            None => bringing.await,
        }
    }

    async fn bring_once(&mut self, layers: &[MemoryLayerName]) -> anyhow::Result<()> {
        let node = self.node();
        self.uses(layers.iter().cloned());
        self.forgotten(layers).await;
        let listed = self.parts.cluster.state();
        for layer in layers.iter().filter(|layer| {
            listed
                .memory
                .get(*layer)
                .is_some_and(|found| found.here.contains(&node))
                && self.parts.memory.held(layer).is_err()
        }) {
            tracing::info!(%layer, "a layer of memory the cluster lists here is not in the host module: it is brought again");
            self.parts.cluster.register(Change::Gone {
                layer: layer.clone(),
                on: node.clone(),
            });
        }
        let state = self.parts.cluster.state();
        let state = &state;
        let lacking: Vec<(MemoryLayerName, u64)> = layers
            .iter()
            .filter_map(|layer| match state.memory.get(layer) {
                Some(found) if found.here.contains(&node) => None,
                Some(found) if found.whole => Some(Ok((layer.clone(), found.size))),
                Some(_) => Some(Err(anyhow!(
                    "its memory is neither on this worker nor in the pool yet"
                ))),
                None if self.parts.memory.held(layer).is_ok() => None,
                None => Some(Err(anyhow!("a part of its memory is known nowhere"))),
            })
            .collect::<anyhow::Result<_>>()?;
        if lacking.is_empty() {
            return Ok(());
        }
        self.uses(lacking.iter().map(|(layer, _)| layer.clone()));
        let names: Vec<MemoryLayerName> = lacking.iter().map(|(layer, _)| layer.clone()).collect();
        let mut ordered = Vec::new();
        for (layer, size) in &lacking {
            let under_way = self.bringing(layer);
            if under_way {
                tracing::info!(%layer, "a layer of memory is being brought already; it is waited for, not ordered again");
                continue;
            }
            let received = self
                .parts
                .memory
                .receive(layer, *size)
                .with_context(|| String::from("its memory cannot be received from the pool"))?;
            if received == Received::HeldAlready {
                tracing::info!(%layer, "a layer of memory is here already from an earlier try; it is brought again whole");
            }
            lock(&self.bringing).insert(layer.clone(), Instant::now());
            ordered.push(layer.clone());
        }
        if !ordered.is_empty() {
            self.parts.link.order(Order::Bring(ordered));
        }
        let brought = self
            .until_cluster(
                BRINGING,
                "its memory to come from the pool",
                |order| matches!(order, Order::Bring(brought) if brought.iter().any(|layer| names.contains(layer))),
                |_| {
                    names.iter().all(|layer| {
                        self.parts
                            .cluster
                            .memory_layer(layer)
                            .is_some_and(|found| found.here.contains(&node))
                    })
                },
            )
            .await;
        if brought.is_ok()
            || brought
                .as_ref()
                .is_err_and(|error| error.downcast_ref::<Refused>().is_some())
        {
            let mut bringing = lock(&self.bringing);
            for layer in &names {
                bringing.remove(layer);
            }
        }
        brought
    }

    /// Starts the machine here, unless this worker said it does not run it
    /// and its view no longer has it here when its guest is about to run;
    /// what came of it is known to whoever asks whether this worker runs it.
    async fn start(
        &mut self,
        state: &State,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<()> {
        let expected = lock(&self.expecting).contains_key(id);
        let window = self
            .window_of(id)
            .or_else(|| expected.then(|| self.window_opens()));
        let keeping = match window {
            Some(_) => durable::Keeping::InHeldStill,
            None => durable::Keeping::Synced,
        };
        let mut window = window;
        let started = self
            .start_now(state, id, wanted, keeping, &mut window)
            .await;
        let ran = started.is_ok()
            && self
                .running
                .as_ref()
                .is_some_and(|running| running.phase == Phase::Running);
        if ran {
            self.resume_held(id).await;
        }
        drop(window);
        runs::started(&self.shared.runs, id, ran);
        started
    }

    /// Whether this worker's latest view has `id` on this worker or moving to
    /// it.
    fn toward_here(&self, id: &MachineId) -> bool {
        let node = self.node();
        self.parts
            .cluster
            .state()
            .machines
            .get(id)
            .is_some_and(|machine| {
                machine.on.as_ref() == Some(&node) || machine.moving.as_ref() == Some(&node)
            })
    }

    async fn start_now(
        &mut self,
        state: &State,
        id: &MachineId,
        wanted: &Machine,
        keeping: durable::Keeping,
        window: &mut Option<durable::Window>,
    ) -> anyhow::Result<()> {
        self.shared.may_run_here(id, &wanted.shape.nets)?;
        let seen = Instant::now();
        let mut waits = LastWaits::default();
        let mut adopted = None;
        let mut prepared = None;
        let mut mapped: Option<Mapped> = None;
        let from = match &wanted.from {
            Some(point) => {
                self.in_cluster(Some(id), &format!("point {point} to be taken"), || {
                    self.taken(point)
                })
                .await
                .with_context(|| {
                    format!("it starts from point {point}, which has not been taken")
                })?;
                let mut taken = self
                    .parts
                    .cluster
                    .state()
                    .points
                    .get(point)
                    .and_then(|found| found.taken.clone())
                    .ok_or_else(|| {
                        anyhow!("it starts from point {point}, which has not been taken yet")
                    })?;
                match self.last_here(id).await {
                    Some((last, regions, ready, mapping, waited)) => {
                        waits = waited;
                        mapped = Some(mapping);
                        taken.state = last;
                        adopted = Some(self.adopt(id, wanted, regions, keeping, &mut waits)?);
                        prepared = Some(ready);
                    }
                    None if taken.on != self.shared.node() => {
                        taken.state = self.fetch_whole(Some(id), point).await?;
                    }
                    None => {}
                }
                Some(taken)
            }
            None => None,
        };
        let _landed = Landed(Arc::clone(&self.shared.landing), id.clone());
        let mut switched = None;
        if wanted.from.is_none()
            && let Some((last, regions, ready, mapping, waited)) = self.last_here(id).await
        {
            waits = waited;
            mapped = Some(mapping);
            tracing::info!(%id, "the machine was switched here with no point: it is carried on from what came straight");
            adopted = Some(self.adopt(id, wanted, regions, keeping, &mut waits)?);
            prepared = Some(ready);
            switched = Some(last);
        }
        if wanted.from.is_none() && switched.is_none() && lock(&self.arriving).contains(id) {
            bail!(
                "it moved here and its memory did not come with it (this worker started again after its last came): it is not started from its disks; the worker it moved from keeps it held still"
            );
        }
        let carried: Option<&Saved> = from
            .as_ref()
            .map(|taken| &taken.state)
            .or(switched.as_ref());
        let found_us = seen.elapsed().as_micros();
        let volumes: Vec<VolumeName> = wanted
            .disks
            .iter()
            .map(|disk| disk.volume.clone())
            .collect();
        let taken_over = switched.is_some() && self.disks_left_here(&volumes);
        let disks_ready = match taken_over {
            true => self.take_over_disks(&volumes).await,
            false => {
                self.warm_as(id, &wanted.disks, wanted.arriving.is_some())
                    .await
            }
        };
        if let Err(error) = disks_ready {
            if adopted.is_some() {
                durable::Window::ends(window);
                self.shared.end_kept(id).await;
                self.give_up_machine(id, Leaving::Stays).await?;
            }
            return Err(error);
        }
        for disk in &wanted.disks {
            if let Some(live) = state
                .volumes
                .get(&disk.volume)
                .and_then(|volume| volume.live.clone())
            {
                lock(&self.lives).insert(disk.volume.clone(), live);
            }
        }
        let warm_us = seen.elapsed().as_micros() - found_us;
        let straight = adopted.is_some();
        let held = match adopted {
            Some(held) => held,
            None => {
                self.make_or_bring(id, wanted, from.as_ref(), keeping, window)
                    .await?
            }
        };
        let vmm_from = seen.elapsed().as_micros();
        if let Err(refused) = runs::may_start(&self.shared.runs, id, self.toward_here(id)) {
            durable::Window::ends(window);
            self.give_up_machine(id, Leaving::Stays).await?;
            return Err(refused);
        }
        if !self.shared.held_already(id) && !self.shared.announce(id).await {
            tracing::warn!(%id, at_most_s = self.shared.announcing_at_most.as_secs(), "the host's speaker did not announce the machine's nets on its connected networks in time: it runs, and they are announced as the speaker answers");
        }
        let restored = match (&prepared, carried) {
            (Some(Prepared::Ready), Some(state)) => match self.restore(id, wanted, state).await {
                Ok(running) => Some(running),
                Err(error) => {
                    tracing::warn!(%id, "the vmm built ahead for the machine does not run it; it is taken and started instead: {error:#}");
                    None
                }
            },
            (Some(Prepared::Not(why)), _) => {
                tracing::info!(%id, "the machine is taken and started: {why}");
                None
            }
            (Some(Prepared::Failed(why)), _) => {
                tracing::info!(%id, "the machine is taken and started by another vmm: {why}");
                self.shared.end_kept(id).await;
                None
            }
            _ => None,
        };
        let restored_here = restored.is_some();
        let taken = match restored {
            Some(running) => Ok(running),
            None => self.take(id, wanted, carried, wanted.from.as_ref()).await,
        };
        match taken {
            Ok(running) => {
                let moment = match straight {
                    true => None,
                    false => crate::services::hooks::after_start(state, id, wanted.from.as_ref()),
                };
                let holds = moment
                    .is_some_and(|moment| self.shared.guests.hear(wanted.begin.as_deref(), moment));
                let since = Instant::now();
                running
                    .after
                    .send_replace(moment.map_or(Moment::None, |moment| Moment::Waiting {
                        moment,
                        since,
                        holds,
                    }));
                self.sockets_insert(id, &running.socket);
                self.running = Some(running);
                if straight {
                    let ran = Instant::now();
                    let vmm_us = ran
                        .duration_since(seen)
                        .as_micros()
                        .saturating_sub(vmm_from);
                    tracing::info!(
                        %id,
                        seen_to_ran_us = signed_us(seen, ran),
                        last_and_prepare_us = found_us,
                        map_us = waits.map_us,
                        first_word_us = waits.first_word_us,
                        receive_lock_us = waits.receive_lock_us,
                        map_again_us = waits.map_again_us,
                        tap_us = waits.tap_us,
                        keep_us = waits.keep_us,
                        warm_us,
                        restore_or_take_us = vmm_us,
                        restored = restored_here,
                        "a machine whose last came straight runs here, step by step"
                    );
                    lock(&self.shared.arrivals).insert(
                        id.clone(),
                        Arrival {
                            seen,
                            ran,
                            restored: restored_here,
                        },
                    );
                }
                self.parts.cluster.register(Change::Regions {
                    machine: id.clone(),
                    regions: held.regions.iter().map(HeldRegion::region).collect(),
                });
                tracing::info!(%id, "the machine runs");
                self.arriving(id, false);
                let held = lock(&self.held).0.get(id).cloned();
                if let Some(held) = held {
                    self.not_left_over(id, &held.regions, keeping);
                }
                drop(mapped.take());
                Ok(())
            }
            Err(error) => {
                durable::Window::ends(window);
                self.give_up_machine(id, Leaving::Stays).await?;
                Err(error)
            }
        }
    }

    /// The machine's regions made here for its start: over the layers of
    /// the point it starts from, brought from the pool when this worker lacks
    /// them, with what its pages sent straight stand in place of; or one empty
    /// region of its memory's size.
    async fn make_or_bring(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        from: Option<&Taken>,
        keeping: durable::Keeping,
        window: &mut Option<durable::Window>,
    ) -> anyhow::Result<HeldMachine> {
        let regions: Vec<Region> = match from {
            Some(taken) => self.carry_rounds(id, &taken.memory).await,
            None => {
                self.shared.stop_receiving(id).await;
                vec![Region {
                    at: 0,
                    size: wanted.most().memory,
                    layers: Vec::new(),
                }]
            }
        };
        if from.is_some() {
            let layers: Vec<MemoryLayerName> = regions
                .iter()
                .flat_map(|region| region.layers.iter().cloned())
                .collect();
            self.bring(Some(id), &layers).await?;
        }
        match self.make(id, wanted, &regions, keeping) {
            Ok(held) => Ok(held),
            Err(error) => {
                durable::Window::ends(window);
                self.give_up_machine(id, Leaving::Stays).await?;
                Err(error)
            }
        }
    }

    /// Takes as the machine's own the regions made here for its pages, which
    /// hold its memory as its last left it, mapped into its memory already.
    fn adopt(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        regions: Vec<HeldRegion>,
        keeping: durable::Keeping,
        waits: &mut LastWaits,
    ) -> anyhow::Result<HeldMachine> {
        {
            let mut held = lock(&self.held);
            let entry = held.0.entry(id.clone()).or_default();
            entry.volumes = wanted
                .disks
                .iter()
                .map(|disk| disk.volume.clone())
                .collect();
            entry.regions.extend(regions);
        }
        let began = Instant::now();
        // The taps made for it as it was expected here are its own already:
        // a tap is made persistent (TUNSETPERSIST), so it stays until it is
        // taken away, whatever holds it. No network call and no network lock
        // for them while it is held still. A tap made for another address or
        // scope than the net says now is made as any other.
        // A tap whose device is gone since, or is another device now (one
        // removed from outside and made again bare), is made as any other:
        // the network sets it up again. Its index is read without the
        // network's lock.
        let (made, indexes): (
            BTreeMap<String, (std::net::Ipv4Addr, virtax_network::Scope)>,
            BTreeMap<String, u32>,
        ) = lock(&self.expecting)
            .get(id)
            .map(|expected| {
                (
                    expected
                        .nets
                        .iter()
                        .map(|(tap, address, scope)| (tap.clone(), (*address, *scope)))
                        .collect(),
                    expected.tap_indexes.clone(),
                )
            })
            .unwrap_or_default();
        for net in &wanted.shape.nets {
            let tap = crate::vmm::tap_name(&self.parts.paths.taps, &id.0, &net.name.0);
            let same_device = indexes
                .get(&tap)
                .is_none_or(|index| device_index(&tap) == Some(*index));
            let as_made = same_device
                && made.get(&tap).is_some_and(|(address, scope)| {
                    net.address.parse() == Ok(*address)
                        && crate::net::scope_of_net(net) == Some(*scope)
                });
            match as_made {
                true => {
                    let mut held = lock(&self.held);
                    let taps = &mut held.0.entry(id.clone()).or_default().taps;
                    if !taps.contains(&tap) {
                        taps.push(tap);
                    }
                }
                false => {
                    self.tap(id, net)?;
                }
            }
        }
        waits.tap_us = began.elapsed().as_micros();
        let held = lock(&self.held).0.get(id).cloned().unwrap_or_default();
        let began = Instant::now();
        self.keep_held(keeping);
        waits.keep_us = began.elapsed().as_micros();
        Ok(held)
    }

    /// Drops from the record the regions held for `id` that the host module
    /// no longer has, as after the host started again: a later move would
    /// otherwise read their layers, which are gone with them. A module that
    /// cannot list its regions leaves the record as it is.
    fn drop_regions_gone(&self, id: &MachineId) {
        let listed: BTreeSet<RegionName> = match self.parts.memory.regions() {
            Ok(Some(listed)) => listed.into_iter().map(|(name, _)| name).collect(),
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(%id, "the host module does not list its regions: the regions held for the machine stay recorded: {error:#}");
                return;
            }
        };
        let mut held = lock(&self.held);
        let Some(machine) = held.0.get_mut(id) else {
            return;
        };
        machine.regions.retain(|region| {
            let there = listed.contains(&region.name);
            if !there {
                tracing::warn!(%id, region = %region.name, "a region held for the machine is no longer the host module's, as after the host started again: it is dropped from the record");
            }
            there
        });
    }

    fn make(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        regions: &[Region],
        keeping: durable::Keeping,
    ) -> anyhow::Result<HeldMachine> {
        lock(&self.held).0.entry(id.clone()).or_default().volumes = wanted
            .disks
            .iter()
            .map(|disk| disk.volume.clone())
            .collect();
        self.drop_regions_gone(id);
        let memory = memory_name(id);
        for region in regions {
            let own = MemoryLayerName::from(fresh(&id.0));
            let made = self
                .parts
                .memory
                .create(region.size, &region.layers, &own)?;
            lock(&self.held)
                .0
                .entry(id.clone())
                .or_default()
                .regions
                .push(HeldRegion {
                    name: made.name.clone(),
                    at: region.at,
                    size: region.size,
                    under: made.under,
                    own: made.own,
                    unsure: false,
                });
            self.parts.memory.map(&made.name, &memory, region.at)?;
        }
        for net in &wanted.shape.nets {
            self.tap(id, net)?;
        }
        let held = lock(&self.held).0.get(id).cloned().unwrap_or_default();
        self.keep_held(keeping);
        Ok(held)
    }

    /// Runs a moved machine in the vmm built ahead for it: its disks joined,
    /// its processors and devices set from its state, and let run, or left
    /// paused as it was wanted. A vmm that does not is ended.
    async fn restore(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        state: &Saved,
    ) -> anyhow::Result<Running> {
        let socket = lock(&self.expecting)
            .get_mut(id)
            .and_then(|expected| expected.vmm.take())
            .ok_or_else(|| anyhow!("no vmm was built ahead for it"))?;
        let socket = guard::Taken::new(
            socket,
            Arc::clone(&self.parts.processes),
            Arc::clone(&self.gate),
        );
        let started = Instant::now();
        let restored = async {
            let mut orders = crate::vmm::connect(socket.socket()).await?;
            let busy = orders
                .restore(vmm::RestoreRequest {
                    state: state.0.clone(),
                    paused: (wanted.wanted == Phase::Paused).then_some(true),
                })
                .await
                .map_err(refused("restore the machine"))?
                .into_inner();
            Ok::<_, anyhow::Error>((orders, busy))
        }
        .await;
        let (orders, busy) = match restored {
            Ok(restored) => restored,
            Err(error) => {
                socket.end().await?;
                return Err(error);
            }
        };
        let phase = phase(busy.phase)?;
        let socket = socket.handed();
        tracing::info!(%id, restored_us = started.elapsed().as_micros(), "the moved machine runs in the vmm built ahead for it");
        let services = self.shared.guests.of(wanted.begin.as_deref());
        Ok(Running {
            socket,
            orders,
            phase,
            has: busy
                .holding
                .as_ref()
                .map(alter::Has::from)
                .unwrap_or_default(),
            boots: busy.boots,
            altered: alter::Altered::default(),
            telling: None,
            begun: Arc::new(AtomicBool::new(true)),
            beginning: Arc::new(crate::metered::Beginning::since(None)),
            given: Arc::new(Mutex::new(
                services.into_iter().map(|(service, _)| service).collect(),
            )),
            after: After::default(),
            library_checked: Arc::default(),
        })
    }

    async fn take(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        state: Option<&Saved>,
        point: Option<&PointId>,
    ) -> anyhow::Result<Running> {
        let carried_on = state.is_some();
        let held_for_it = lock(&self.expecting)
            .get_mut(id)
            .and_then(|expected| expected.vmm.take());
        let (socket, mut orders) = match held_for_it {
            Some(socket) => {
                let socket = guard::Taken::new(
                    socket,
                    Arc::clone(&self.parts.processes),
                    Arc::clone(&self.gate),
                );
                let orders = crate::vmm::connect(socket.socket()).await?;
                (socket, orders)
            }
            None => {
                let (socket, orders) = self.spare().await?;
                (
                    guard::Taken::new(
                        socket,
                        Arc::clone(&self.parts.processes),
                        Arc::clone(&self.gate),
                    ),
                    orders,
                )
            }
        };
        let taps = lock(&self.held)
            .0
            .get(id)
            .map(|held| held.taps.clone())
            .unwrap_or_default();
        let (request, services) = self.shared.handed(id, wanted, taps, state);
        let machine_kind = match (&wanted.boot, &wanted.begin) {
            (_, Some(_)) => crate::metered::MachineKind::Oci,
            (Boot::Firmware { .. }, None) => crate::metered::MachineKind::Efi,
            (Boot::Kernel { .. }, None) => crate::metered::MachineKind::Kernel,
        };
        let mut begin_started_at = None;
        let started = async {
            let took = orders.take(request.clone()).await;
            let took = match (took, point.filter(|_| carried_on)) {
                (Err(status), Some(point)) => {
                    match virtax_program::failure_detail::<vmm::OtherAssets>(&status, OTHER_ASSETS) {
                        Some(other) => {
                            tracing::info!(%id, %point, taken = other.taken, handed = ?other.handed, "this worker cannot show the machine the assets its state was taken on; they are brought from the pool");
                            let seen = self.fetch_seen(point).await.with_context(|| {
                                format!(
                                    "the machine's state was taken on the assets {}, which this worker does not have ({})",
                                    other.taken,
                                    other.handed.as_deref().map_or_else(
                                        || "it has none".to_owned(),
                                        |handed| format!("its own are {handed}")
                                    )
                                )
                            })?;
                            tracing::info!(%id, %point, assets = seen.assets, file = %seen.file.display(), "the assets the machine's state was taken on came from the pool; the vmm is handed them");
                            let mut request = request;
                            if let Some(fittings) = request.fittings.as_mut() {
                                fittings.seen = Some(vmm::Seen {
                                    assets: seen.assets,
                                    file: seen.file.display().to_string(),
                                });
                            }
                            orders.take(request).await
                        }
                        None => Err(status),
                    }
                }
                (took, _) => took,
            };
            took.map_err(refused("take the machine"))?;
            let vmm_start_at = Instant::now();
            if wanted.begin.is_some() {
                begin_started_at = Some(vmm_start_at);
            }
            let start_res = orders
                .start(vmm::StartRequest {
                    paused: (wanted.wanted == Phase::Paused).then_some(true),
                })
                .await;
            let outcome = crate::metered::Outcome::of(&start_res);
            crate::metered::vmm_started(vmm_start_at, machine_kind, outcome);
            if outcome == crate::metered::Outcome::Error && wanted.begin.is_some() {
                crate::metered::begun(vmm_start_at, outcome);
            }
            let busy = start_res
                .map_err(refused("start the machine"))?
                .into_inner();
            Ok::<_, anyhow::Error>((
                phase(busy.phase)?,
                busy.holding
                    .as_ref()
                    .map(alter::Has::from)
                    .unwrap_or_default(),
                busy.boots,
            ))
        }
        .await;
        match started {
            Ok((phase, has, boots)) => Ok(Running {
                socket: socket.handed(),
                orders,
                phase,
                has,
                boots,
                altered: alter::Altered::default(),
                telling: None,
                begun: Arc::new(AtomicBool::new(carried_on)),
                beginning: Arc::new(crate::metered::Beginning::since(begin_started_at)),
                given: Arc::new(Mutex::new(
                    services.into_iter().map(|(service, _)| service).collect(),
                )),
                after: After::default(),
                library_checked: Arc::default(),
            }),
            Err(error) => {
                socket.end().await?;
                Err(error)
            }
        }
    }

    /// After a hold of machine `id` whose vmm could not resume it: its vmm
    /// holds it paused, so this worker takes it as paused, and the cluster
    /// is told so, and why, never left showing it running. It is resumed when
    /// it can be, as a machine paused while wanted running is.
    fn stays_paused(&mut self, id: &MachineId, held_for: &HeldFor, error: &anyhow::Error) {
        if let Some(running) = self.running.as_mut() {
            running.phase = Phase::Paused;
        }
        let what = match held_for {
            HeldFor::Move(..) => "held still for its move",
            HeldFor::Point => "held still for a point",
        };
        let why = format!(
            "it was {what} and does not run on here yet: {error:#}; it stays paused and is tried again"
        );
        tracing::error!(%id, "{why}");
        waiting::says(id, waiting::Source::Worker, why);
        self.report(id, Phase::Paused);
    }

    async fn held_still(
        &mut self,
        id: &MachineId,
        point: &PointId,
        kept: &Kept,
        held_for: HeldFor,
    ) -> anyhow::Result<Taken> {
        if let Some(why) = self.parts.cluster.held() {
            bail!(
                "this worker cannot follow the cluster, so no machine is held still on it: {why}"
            );
        }
        let state = self.parts.cluster.state();
        let found = state
            .machines
            .get(id)
            .ok_or_else(|| anyhow!("no such machine {id}"))?
            .clone();
        let held = lock(&self.held)
            .0
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow!("it has no memory on this worker"))?;
        let made = state
            .points
            .get(point)
            .map(|known| known.disks.clone())
            .unwrap_or_default();
        let lives: Vec<(VolumeName, LayerName)> = found
            .disks
            .iter()
            .map(|disk| {
                let named = match made.is_empty() {
                    true => None,
                    false => state
                        .volumes
                        .get(&disk.volume)
                        .and_then(|volume| volume.live.clone()),
                };
                (
                    disk.volume.clone(),
                    named.unwrap_or_else(|| LayerName::from(fresh(&disk.volume.0))),
                )
            })
            .collect();
        // The freezes step from the layer the storage server writes each disk
        // to through the layers the state names past it; a worker started
        // again hears that layer only when the storage server tells it the
        // volume is warm, as it does when the link opens. Until it is heard,
        // reckoning from the state would freeze to the state's live layer and
        // step over a layer it names between the two, which would then never
        // be made: so it is waited for before the machine is held, and the
        // machine runs on, untouched, when it is not heard in time.
        let told = tokio::time::timeout(TOLD_WARM, async {
            let mut changes = self.parts.link.heard.changes();
            loop {
                changes.mark_unchanged();
                let unsaid = self.parts.link.heard.read(|heard| {
                    lives
                        .iter()
                        .find(|(volume, _)| !heard.says_what_it_writes(volume))
                        .map(|(volume, _)| volume.clone())
                });
                let unsaid = unsaid?;
                if changes.changed().await.is_err() {
                    return Some(unsaid);
                }
            }
        })
        .await;
        let unsaid = match told {
            Ok(unsaid) => unsaid,
            Err(_) => self.parts.link.heard.read(|heard| {
                lives
                    .iter()
                    .find(|(volume, _)| !heard.says_what_it_writes(volume))
                    .map(|(volume, _)| volume.clone())
            }),
        };
        if let Some(volume) = unsaid {
            bail!(
                "its storage server has not said what it writes {volume} to on this link within {} s: the machine runs on here, untouched",
                TOLD_WARM.as_secs()
            );
        }
        if self.still.is_none() {
            self.still = Some(self.shared.gate.hold(id)?);
        }
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("it has no vmm on this worker"))?;
        let was = running.phase;
        if was == Phase::Running && found.begin.is_some() && held_for == HeldFor::Point {
            // The moment of the start before it is told first, by this
            // capture when nothing has begun to tell it: once, in order.
            moment_told(id, &running.after, &running.orders).await;
            crate::services::hooks::tell(
                id,
                &mut running.orders,
                virtax_init_proto::init::Hook::BeforeCapture,
            )
            .await;
        }
        if was == Phase::Running {
            running
                .orders
                .pause(vmm::PauseRequest {})
                .await
                .map_err(refused("pause"))?;
        }
        if self.slowed.is_some() {
            let freed = running
                .orders
                .throttle(vmm::ThrottleRequest { share: 1.0 })
                .await;
            self.slowed = None;
            match freed {
                Ok(_) => freely(&self.shared.maybe_slowed, id),
                Err(status) => maybe_slowed(&self.shared.maybe_slowed, id, status.message()),
            }
        }
        if let HeldFor::Move(to, by) = &held_for {
            self.shared
                .redirect(id, &found, to, *by, redirect::Carrying::AtTheHold)
                .await?;
        }
        let memory = self.shared.parts.memory.clone();
        let still = async {
            let saved = running
                .orders
                .save(vmm::SaveRequest {})
                .await
                .map_err(refused("save"))?
                .into_inner();
            let seen = seen_now(Some(&*running)).await?;
            // Every region frozen in one call off the runtime: a task aborted
            // as the worker stops never leaves some of them frozen and the
            // others not.
            let names: Vec<RegionName> = held
                .regions
                .iter()
                .map(|region| region.name.clone())
                .collect();
            let (memory, machine) = (Arc::clone(&memory), id.0.clone());
            let frozen = blocking(move || {
                names
                    .iter()
                    .map(|region| {
                        let own = MemoryLayerName::from(fresh(&machine));
                        memory.freeze(region, &own).map_err(freeze_failed)
                    })
                    .collect::<anyhow::Result<Vec<_>>>()
            })
            .await?;
            anyhow::Ok((saved, frozen, seen))
        }
        .await;
        let resume = |kept: &Kept| was == Phase::Running && *kept == Kept::ForCallers;
        let (saved, frozen, seen) = match still {
            Ok(still) => still,
            Err(error) => {
                if was == Phase::Running {
                    let resumed = running
                        .orders
                        .resume(vmm::ResumeRequest {})
                        .await
                        .map_err(refused("resume"));
                    if let Err(resume) = resumed {
                        self.stays_paused(id, &held_for, &resume);
                        return Err(resume.context(format!("{error:#}")));
                    }
                }
                return Err(error);
            }
        };
        let now = self.parts.cluster.state();
        let mut ordered: Vec<LayerName> = Vec::new();
        for (volume, live) in &lives {
            let here = self.parts.link.heard.read(|heard| {
                heard
                    .frozen
                    .get(volume)
                    .or_else(|| heard.lives.get(volume))
                    .cloned()
            });
            let through = match now.volumes.get(volume) {
                Some(found) => held_steps(&found.frozen, found.live.as_ref(), here.as_ref(), live),
                None => vec![live.clone()],
            };
            for step in through {
                while self
                    .parts
                    .link
                    .heard
                    .failure(&|order| matches!(order, Order::Freeze { volume: failed, live: made } if failed == volume && *made == step))
                    .is_some()
                {}
                ordered.push(step.clone());
                self.parts.link.order(Order::Freeze {
                    volume: volume.clone(),
                    live: step,
                });
            }
        }
        let waited = self
            .until_heard(
                FREEZING,
                "its disks to be frozen",
                |order| matches!(order, Order::Freeze { live, .. } if ordered.contains(live)),
                |heard| {
                    lives
                        .iter()
                        .all(|(volume, live)| heard.frozen.get(volume) == Some(live))
                },
            )
            .await;
        if waited.is_err() || resume(kept) {
            let running = self
                .running
                .as_mut()
                .ok_or_else(|| anyhow!("it has no vmm on this worker"))?;
            if was == Phase::Running {
                let resumed = running
                    .orders
                    .resume(vmm::ResumeRequest {})
                    .await
                    .map_err(refused("resume"));
                if let Err(resume) = resumed {
                    self.stays_paused(id, &held_for, &resume);
                    return Err(resume);
                }
            }
        }
        if let Some(entry) = lock(&self.held).0.get_mut(id) {
            for (region, made) in entry.regions.iter_mut().zip(&frozen) {
                region.under.clone_from(&made.under);
                region.own = made.own.clone();
                region.unsure = false;
            }
        }
        self.keep_held(match held_for {
            HeldFor::Move(..) => durable::Keeping::InHeldStill,
            HeldFor::Point => durable::Keeping::Synced,
        });
        waited?;
        let taken = Taken {
            on: self.shared.node(),
            state: Saved(saved.bytes),
            memory: held
                .regions
                .iter()
                .zip(&frozen)
                .map(|(region, made)| Region {
                    at: region.at,
                    size: region.size,
                    layers: made.under.clone(),
                })
                .collect(),
            disks: found
                .disks
                .iter()
                .map(|disk| Disk {
                    name: disk.name.clone(),
                    volume: made
                        .iter()
                        .find(|known| known.name == disk.name)
                        .map_or_else(
                            || VolumeName::from(format!("{point}.{}", disk.name)),
                            |known| known.volume.clone(),
                        ),
                })
                .collect(),
        };
        self.parts.cluster.register(Change::Taken {
            point: point.clone(),
            machine: id.clone(),
            taken: taken.clone(),
        });
        let node = self.shared.node();
        for layer in taken
            .memory
            .iter()
            .flat_map(|region| &region.layers)
            .collect::<BTreeSet<_>>()
        {
            self.parts.cluster.register(Change::Here {
                layer: layer.clone(),
                on: node.clone(),
            });
        }
        self.save(&taken);
        self.keep(point, &taken, seen).await;
        let regions = lock(&self.held)
            .0
            .get(id)
            .map(|entry| entry.regions.iter().map(HeldRegion::region).collect());
        if let Some(regions) = regions {
            self.parts.cluster.register(Change::Regions {
                machine: id.clone(),
                regions,
            });
        }
        Ok(taken)
    }

    async fn capture(&mut self, point: &PointId, found: &Point) -> anyhow::Result<Taken> {
        self.held_still(&found.of, point, &found.kept, HeldFor::Point)
            .await
    }

    /// Orders the storage server to keep `point`'s state, once the cluster
    /// has agreed that the point was taken, so that the worker can answer
    /// for it when the storage server asks: this worker's own report of the
    /// taking, still on its way, is not enough.
    async fn keep(&self, point: &PointId, taken: &Taken, seen: Option<SeenFile>) {
        if taken.state.0.is_empty() {
            tracing::error!(%point, "a point's state is not kept without its bytes");
            return;
        }
        let cluster = Arc::clone(&self.parts.cluster);
        let agreed = self
            .waiting(
                KNOWING,
                "the cluster to agree that its point was taken",
                |_| false,
                Wakes::AlsoOnTheCluster,
                || {
                    cluster
                        .agreed()
                        .points
                        .get(point)
                        .is_some_and(|found| found.taken.is_some())
                },
            )
            .await;
        if let Err(error) = agreed {
            tracing::warn!(%point, "the point's state is not kept yet: {error:#}");
            return;
        }
        lock(&self.sent).insert(point.clone(), taken.state.clone());
        self.parts.link.order(Order::Keep {
            point: point.clone(),
            state: taken.state.clone(),
            seen,
        });
    }

    /// Hibernates `id` into a point of its own. The machine's region and vmm
    /// are given up only once the point's state and every layer of its memory
    /// are in the pool; until then it stays held, paused, and says why.
    async fn hibernate(&mut self, state: &State, id: &MachineId) -> anyhow::Result<()> {
        let (point, taken) = state
            .points
            .iter()
            .find(|(_, point)| point.of == *id && point.kept == Kept::ForTheMachineAlone)
            .map(|(point, found)| (point.clone(), found.taken.clone()))
            .unwrap_or_else(|| (PointId::from(fresh(&id.0)), None));
        let taken = match taken {
            Some(mut taken) => {
                let kept = state
                    .points
                    .get(&point)
                    .is_some_and(|found| found.kept_in_pool)
                    || self
                        .parts
                        .link
                        .heard
                        .read(|heard| heard.kept.contains(&point));
                if self
                    .running
                    .as_ref()
                    .is_none_or(|running| running.phase != Phase::Paused)
                {
                    let error = anyhow!("it has run on since its state was taken");
                    return self.call_off(state, id, &point, &error).await;
                }
                let sent = lock(&self.sent).get(&point).cloned();
                match sent {
                    Some(sent) => taken.state = sent,
                    None => {
                        let stopping = self.stopping.clone();
                        match unless_stopped(&stopping, self.state_again()).await {
                            Ok(again) => taken.state = again,
                            Err(error) if stopping.is_cancelled() => return Err(error),
                            Err(error) => return self.call_off(state, id, &point, &error).await,
                        }
                    }
                }
                if !kept {
                    tracing::info!(%id, %point, "the hibernation's state is not kept yet; the storage server is ordered to keep it");
                    let seen = match seen_now(self.running.as_ref()).await {
                        Ok(seen) => seen,
                        Err(error) => return self.call_off(state, id, &point, &error).await,
                    };
                    self.keep(&point, &taken, seen).await;
                }
                // A save cut since the state was taken (failed, or not
                // answered by a storage server that started again) is
                // ordered again; one under way is not.
                self.save(&taken);
                taken
            }
            None => {
                self.held_still(id, &point, &Kept::ForTheMachineAlone, HeldFor::Point)
                    .await?
            }
        };
        let layers: Vec<MemoryLayerName> = taken
            .memory
            .iter()
            .flat_map(|region| region.layers.iter().cloned())
            .collect();
        let ordered = |order: &Order| {
            matches!(order, Order::Save(layer) if layers.contains(layer))
                || matches!(order, Order::Keep { point: kept, .. } if *kept == point)
        };
        let kept = |heard: &Heard| {
            heard.kept.contains(&point)
                || self
                    .parts
                    .cluster
                    .point_facts(&point)
                    .is_some_and(|found| found.kept_in_pool)
        };
        let shared = Arc::clone(&self.shared);
        let said_layers = layers.clone();
        saying(
            id,
            unless_stopped(
                &self.stopping,
                self.until_cluster(
                    SAVING,
                    "its memory and state to be in the pool",
                    ordered,
                    |heard| {
                        layers.iter().all(|layer| {
                            heard.saved.contains(layer) || self.whole(std::slice::from_ref(layer))
                        }) && kept(heard)
                    },
                ),
            ),
            || {
                let (done, all) = saved(
                    &shared.parts.cluster.state(),
                    shared.parts.memory.as_ref(),
                    &shared.parts.link.heard.read(|heard| heard.saving.clone()),
                    &said_layers,
                );
                format!(
                    "it waits for its memory to be saved in the pool: {} of {} GiB",
                    gib(done),
                    gib(all)
                )
            },
        )
        .await
        .context(
            "the machine stays held here, paused, until its hibernation is safe in the pool",
        )?;
        let (agreed, read) = tokio::join!(
            saying(
                id,
                unless_stopped(
                    &self.stopping,
                    self.until_cluster(
                        SAVING,
                        "the cluster to agree that its memory and state are in the pool",
                        ordered,
                        |heard| self.whole(&layers) && kept(heard),
                    ),
                ),
                || String::from(
                    "it waits for the cluster to agree that its memory and state are in the pool"
                ),
            ),
            unless_stopped(&self.stopping, self.read_back(id, &point, &taken.state)),
        );
        agreed.context(
            "the machine stays held here, paused, until its hibernation is safe in the pool",
        )?;
        if let Err(error) = read {
            if self.stopping.is_cancelled() {
                return Err(error);
            }
            return self.call_off(state, id, &point, &error).await;
        }
        self.give_up_machine(id, Leaving::Leaves).await?;
        lock(&self.sent).remove(&point);
        self.report(id, Phase::Hibernated);
        Ok(())
    }

    /// A machine wanted hibernated that has no vmm here though the cluster
    /// has it running or paused. Its own hibernation, when one is in the
    /// pool, is what it is: it is reported hibernated, and its memory is
    /// safe. One whose state is not kept yet is waited for. Only a machine
    /// with no hibernation of its own at all has lost its memory, and that is
    /// said, never only reported as a stop.
    async fn no_vmm_to_hibernate(
        &mut self,
        state: &State,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<()> {
        if lock(&self.arriving).contains(id) {
            let why = "it has not run here yet: it moved here and its memory is still held whole by the worker it moved from, so it is not hibernated until it runs here";
            tracing::warn!(%id, "its hibernation waits: {why}");
            bail!("its hibernation waits: {why}");
        }
        let own: Vec<&Point> = state
            .points
            .values()
            .filter(|point| {
                point.of == *id && point.kept == Kept::ForTheMachineAlone && point.taken.is_some()
            })
            .collect();
        if own.iter().any(|point| point.kept_in_pool) {
            tracing::warn!(%id, "the machine has no vmm here and its hibernation is kept in the pool: it is hibernated");
            self.give_up_machine(id, Leaving::Leaves).await?;
            self.report(id, Phase::Hibernated);
            return Ok(());
        }
        if !own.is_empty() {
            bail!("its hibernation waits for its state to be kept in the pool");
        }
        let why = "its memory is lost: it has no vmm on this worker and no hibernation of it is in the pool";
        tracing::error!(%id, "{why}");
        self.parts.cluster.register(Change::Stayed {
            machine: id.clone(),
            why: why.to_owned(),
            doing: crate::state::Doing::Hibernation,
            point: None,
        });
        self.give_up_machine(id, Leaving::Stays).await?;
        self.let_disks_go(id, wanted).await?;
        self.report(id, Phase::Stopped);
        bail!("{why}")
    }

    /// Reads back the state the storage server says it keeps for `point`:
    /// a machine is given up only once its hibernation's state comes back
    /// from the pool as the bytes its vmm gave.
    async fn read_back(&self, id: &MachineId, point: &PointId, sent: &Saved) -> anyhow::Result<()> {
        if sent.0.is_empty() {
            bail!("no state was taken for it");
        }
        let kept = self.fetch_whole(Some(id), point).await?;
        if kept != *sent {
            bail!(
                "what the pool keeps for its point {point} is {} bytes, not the {} bytes saved",
                kept.0.len(),
                sent.0.len()
            );
        }
        Ok(())
    }

    /// The state of the machine, taken again from its vmm, which still holds
    /// it paused as its hibernation left it. The bytes are never in the
    /// cluster's state, so a hibernation that is carried on and that this
    /// worker did not send them for itself, as after a restart, takes them
    /// again; the vmm is given [`STATE_AGAIN`] to give them.
    async fn state_again(&mut self) -> anyhow::Result<Saved> {
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("it has no vmm on this worker any more"))?;
        if running.phase != Phase::Paused {
            bail!("it has run on since its state was taken");
        }
        let since = Instant::now();
        loop {
            let left = STATE_AGAIN.saturating_sub(since.elapsed());
            let why =
                match tokio::time::timeout(left, running.orders.save(vmm::SaveRequest {})).await {
                    Ok(Ok(saved)) if !saved.get_ref().bytes.is_empty() => {
                        return Ok(Saved(saved.into_inner().bytes));
                    }
                    Ok(Ok(_)) => "its vmm gave it empty".to_owned(),
                    Ok(Err(status)) => format!("its vmm did not give it: {}", status.message()),
                    Err(_) => format!(
                        "its vmm did not give it within {} seconds",
                        STATE_AGAIN.as_secs()
                    ),
                };
            if since.elapsed() + ASKING >= STATE_AGAIN {
                bail!(why);
            }
            tracing::warn!("the machine's state is asked of its vmm again: {why}");
            tokio::time::sleep(ASKING).await;
        }
    }

    /// Whether the hibernation of `id` that this worker called off is still
    /// the one the cluster has: its point is still there. Once the cluster
    /// has dropped it, a wish to hibernate the machine is a new one, though
    /// the wish never read otherwise in between.
    fn called_off(&self, state: &State, id: &MachineId) -> bool {
        lock(&self.called_off)
            .get(id)
            .is_some_and(|point| state.points.contains_key(point))
    }

    /// Calls off the hibernation of `id`, whose state could not be taken
    /// again: the machine goes on as the cluster last knew it, running or
    /// paused, and the cluster is told, once, that the hibernation is called
    /// off and why; by that the wish goes back to that phase and the
    /// hibernation's point is dropped. Nothing else is reported of it: the
    /// machine's phase in the cluster never changed while it was held, and a
    /// second report that calls it off could land after a new wish to
    /// hibernate and undo it.
    async fn call_off(
        &mut self,
        state: &State,
        id: &MachineId,
        point: &PointId,
        why: &anyhow::Error,
    ) -> anyhow::Result<()> {
        let before = state
            .machines
            .get(id)
            .map_or(Phase::Running, |machine| machine.phase);
        self.look(id).await?;
        let paused = self
            .running
            .as_ref()
            .is_some_and(|running| running.phase == Phase::Paused);
        let resumed = match before == Phase::Running && paused {
            true => self.order(id, Steer::Resume).await,
            false => Ok(()),
        };
        let said = format!("its state could not be saved: {why}");
        self.parts.cluster.register(Change::Stayed {
            machine: id.clone(),
            why: said.clone(),
            doing: crate::state::Doing::Hibernation,
            point: Some(point.clone()),
        });
        // Never left shown running while its vmm holds it paused: said
        // paused, and why, after the call-off (which sets the wish back to the
        // phase the cluster has, running), so that it is resumed when it can
        // be, as a move called off is. That it does not run is what the
        // call-off comes to, so its reason stays the machine's after it.
        let stays = resumed.err().map(|error| {
            let why = format!(
                "its hibernation was called off ({said}) and it does not run on here yet: {error:#}; it stays paused and is tried again"
            );
            tracing::error!(%id, "{why}");
            waiting::says(id, waiting::Source::Worker, why.clone());
            self.report(id, Phase::Paused);
            why
        });
        lock(&self.called_off).insert(id.clone(), point.clone());
        crate::metered::called_off(crate::metered::CalledOff::Hibernate);
        tracing::warn!(%id, "the hibernation is called off: {why:#}");
        match stays {
            Some(stays) => bail!(stays),
            None => bail!("its hibernation was called off: {said}"),
        }
    }

    async fn move_out(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
    ) -> anyhow::Result<()> {
        let point = PointId::from(fresh(&id.0));
        self.attempt = fresh(&id.0);
        self.again = 0;
        self.drop_move_peer(id);
        self.progress(id, to, crate::progress::Step::Preparing);
        let built = self.as_built().await;
        let _shows = self.shows(id, built.as_ref()).await;
        if let Some(mut peer) = self.parts.cluster.peer(to) {
            let since = Instant::now();
            let expected = loop {
                let expected = tokio::time::timeout(
                    EXPECTING,
                    peer.expect(crate::proto::ExpectRequest {
                        assets: true,
                        machine: id.0.clone(),
                        from: self.shared.node().0,
                        built: built.clone(),
                        attempt: self.attempt.clone(),
                    }),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(tonic::Status::deadline_exceeded(format!(
                        "it did not say within {} s that it expects the machine",
                        EXPECTING.as_secs()
                    )))
                });
                match expected {
                    Err(status)
                        if status.code() == tonic::Code::Unavailable
                            && since.elapsed() < REACHING
                            && cannot_run_there(&status).is_none() =>
                    {
                        tracing::info!(%id, %to, "the worker it moves to does not answer yet; it is asked again: {}", status.message());
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    expected => break expected,
                }
            };
            if let Ok(answer) = &expected {
                lock(&self.takes).insert(
                    to.clone(),
                    straight::Takes {
                        runs: answer.get_ref().runs,
                        parts: answer.get_ref().parts,
                    },
                );
            }
            if let Err(status) = expected {
                let why = match cannot_run_there(&status) {
                    Some(why) => format!("{to} can never run the machine: {why}"),
                    None => format!("{to} does not expect the machine: {}", status.message()),
                };
                tracing::warn!(%id, %to, "the move is called off: {why}");
                self.stay(id, wanted, to, &why, None).await;
                return Ok(());
            }
        }
        let rounds = match self.move_way {
            virtax_cluster::configuration::MoveWay::Straight => {
                self.rounds(id, wanted, to, built.is_some()).await
            }
            virtax_cluster::configuration::MoveWay::Pool => {
                tracing::info!(%id, %to, way = "pool", "the machine moves through the pool, with no rounds, as this worker's configuration says: the move goes to the switch");
                Ok(Rounds::none())
            }
        };
        let rounds = match rounds {
            Ok(rounds) => rounds,
            Err(why) => {
                let why = format!("{why:#}");
                tracing::warn!(%id, %to, "the move is called off: {why}");
                self.stay(id, wanted, to, &why, None).await;
                return Ok(());
            }
        };
        let through = self.through_a_point(to, &rounds, built.is_some());
        let Some(through) = through else {
            return self.move_straight(id, wanted, to, rounds, built).await;
        };
        let Rounds {
            left,
            disks,
            reader,
            ..
        } = rounds;
        if let Some(kept) = reader {
            module_calls::let_go(kept.reader).await;
        }
        drop(disks);
        let deepest = lock(&self.held)
            .0
            .get(id)
            .into_iter()
            .flat_map(|held| &held.regions)
            .map(|region| region.under.len() + 1)
            .max()
            .unwrap_or(0);
        if deepest + 1 > MOST_LAYERS {
            let why = format!(
                "it can only switch through a point ({}), and its memory has {deepest} layers, too many for that point's freeze",
                through.says()
            );
            tracing::warn!(%id, %to, "the move is called off: {why}");
            self.stay(id, wanted, to, &why, None).await;
            return Ok(());
        }
        tracing::info!(%id, %to, why = %through.says(), "the move switches through a point");
        let still = Instant::now();
        let mut window = Some(self.window_opens());
        self.progress(id, to, crate::progress::Step::SwitchingOver);
        tracing::info!(%id, %to, "moving the machine: it is held still");
        let handed = match self
            .hand_over(id, wanted, to, &point, still, left, &built, &mut window)
            .await
        {
            Ok(handed) => handed,
            Err(why) => {
                tracing::warn!(%id, %to, "the move is called off: {why:#}");
                self.stay(id, wanted, to, &format!("{why:#}"), Some(&point))
                    .await;
                drop(window);
                return Ok(());
            }
        };
        let moved_on = self
            .until_cluster(
                MOVING_ON,
                "the worker the machine moved to to run it",
                |_| false,
                |_| {
                    self.parts
                        .cluster
                        .placed_where(id)
                        .is_some_and(|(on, phase)| {
                            on.as_ref() == Some(to) && phase == wanted.wanted
                        })
                },
            )
            .await;
        let held = still.elapsed();
        self.progress(
            id,
            to,
            match &moved_on {
                Ok(()) => crate::progress::Step::Done {
                    held_still_ms: u64::try_from(handed.held.as_millis()).unwrap_or(u64::MAX),
                },
                Err(error) => crate::progress::Step::Failed {
                    why: format!("the machine moved but does not run there yet: {error:#}"),
                },
            },
        );
        if moved_on.is_ok()
            && let Some(still) = self.still.as_mut()
        {
            still.ran_there();
        }
        match &moved_on {
            Ok(()) => tracing::info!(
                %id,
                %to,
                held_ms = held.as_millis(),
                frozen_ms = handed.frozen.as_millis(),
                saved_ms = handed.saved.as_millis(),
                dropped_ms = handed.dropped.as_millis(),
                agreed_ms = handed.agreed.as_millis(),
                "the machine moved and runs there"
            ),
            Err(error) => {
                tracing::warn!(%id, %to, "the machine moved but does not run there yet: {error:#}")
            }
        }
        self.drop_move_peer(id);
        self.give_up_machine(id, Leaving::Leaves).await
    }

    #[expect(clippy::too_many_arguments, reason = "the steps of one hand-over")]
    async fn hand_over(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
        point: &PointId,
        still: Instant,
        left: Vec<straight::Run>,
        built: &Option<vmm::AsBuilt>,
        window: &mut Option<durable::Window>,
    ) -> anyhow::Result<Handed> {
        let at_most = wanted.held_still_at_most.unwrap_or(self.still_at_most);
        let taken = self
            .held_still(
                id,
                point,
                &Kept::ForTheMachineAlone,
                HeldFor::Move(to.clone(), still + at_most),
            )
            .await?;
        if self.as_built().await != *built {
            bail!(
                "its vmm here has it built otherwise than when {to} was asked to expect it; it runs on here, and the move can be tried again"
            );
        }
        let frozen = still.elapsed();
        let layers: Vec<MemoryLayerName> = taken
            .memory
            .iter()
            .flat_map(|region| region.layers.iter().cloned())
            .collect();
        let shared = Arc::clone(&self.shared);
        let progress = || {
            let (done, all) = saved(
                &shared.parts.cluster.state(),
                shared.parts.memory.as_ref(),
                &shared.parts.link.heard.read(|heard| heard.saving.clone()),
                &layers,
            );
            format!("{} of {} GiB", gib(done), gib(all))
        };
        let peers = self.move_clients_of(id, to);
        let mut last = None;
        if !peers.is_empty() {
            let held = lock(&self.held)
                .0
                .get(id)
                .cloned()
                .ok_or_else(|| anyhow!("it has no memory on this worker"))?;
            let memory = self.parts.memory.clone();
            let carried: u64 = left.iter().map(|run| run.len).sum();
            let regions: Vec<module_calls::Placed> = held
                .regions
                .iter()
                .map(|region| (region.name.clone(), region.at, region.size))
                .collect();
            let fresh = module_calls::written(&memory, regions.clone())
                .await
                .context("the host module does not say what the machine wrote last")?;
            let written_since: u64 = fresh.iter().map(|run| run.len).sum();
            let mut runs = left;
            runs.extend(fresh);
            tracing::info!(%id, %to, carried_bytes = carried, written_bytes = written_since, "the last carries what the rounds left and what was written since");
            let reader =
                module_calls::reading(&memory, memory_name(id), regions, module_calls::For::Last)
                    .await
                    .context("the machine's memory cannot be read to be sent")?;
            let collected = still.elapsed();
            let sent = tokio::time::timeout(
                at_most.saturating_sub(still.elapsed()),
                straight::send_last(
                    &peers,
                    reader.share(),
                    straight::units(&runs),
                    &id.0,
                    taken.state.0.clone(),
                    self.takes(to),
                    &self.attempt,
                    self.again,
                ),
            )
            .await;
            module_calls::let_go(reader).await;
            let (sent, ready_us) = sent.map_err(|_| {
                anyhow!(
                    "{to} did not take the last of the machine within {} s; it runs on here",
                    at_most.as_secs_f64()
                )
            })??;
            last = Some((collected, sent, ready_us, still.elapsed()));
            self.until_cluster(
                at_most.saturating_sub(still.elapsed()),
                "its point to be taken in the cluster",
                |_| false,
                |_| self.taken(point),
            )
            .await
            .with_context(|| {
                format!(
                    "its point was not taken in the cluster within the {} s a moving machine may be held still; it runs on here",
                    at_most.as_secs_f64()
                )
            })?;
        } else {
            saying(
                id,
                self.until_cluster(
                    at_most.saturating_sub(still.elapsed()),
                    "its memory and state to be in the pool",
                    |order| {
                        matches!(order, Order::Save(layer) if layers.contains(layer))
                            || matches!(order, Order::Keep { point: kept, .. } if kept == point)
                    },
                    |heard| self.whole(&layers) && heard.kept.contains(point),
                ),
                || format!("it is held still while its memory and state are saved in the pool: {}", progress()),
            )
            .await
            .with_context(|| {
                format!(
                    "its memory and state did not reach the pool within the {} s a moving machine may be held still ({} saved): the pool is too slow for a move now, and the move can be tried again",
                    at_most.as_secs_f64(),
                    progress()
                )
            })?;
        }
        let saved = still.elapsed();
        let volumes: Vec<VolumeName> = wanted
            .disks
            .iter()
            .map(|disk| disk.volume.clone())
            .collect();
        self.drop_volumes(id, &volumes, false)
            .await
            .context("the machine's disks are not let go in time; the move is called off")?;
        let dropped = still.elapsed();
        if dropped > at_most {
            bail!(
                "it would be held still {:.1} s, more than the {} s a moving machine may be: saving its memory and state took {:.1} s and letting its disks go {:.1} s; the pool is too slow for a move now, and the move can be tried again",
                dropped.as_secs_f64(),
                at_most.as_secs_f64(),
                saved.saturating_sub(frozen).as_secs_f64(),
                dropped.saturating_sub(saved).as_secs_f64()
            );
        }
        tokio::time::timeout(
            at_most.saturating_sub(dropped),
            self.send_ahead(id, wanted, to, &layers, &volumes, point),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "{to} did not take the machine within {} s; it runs on here (its disks were let go after {:.1} s), and the move can be tried again",
                at_most.as_secs_f64(),
                dropped.as_secs_f64()
            )
        })??;
        self.parts
            .cluster
            .decide(Change::Moved {
                machine: id.clone(),
                to: to.clone(),
                from: point.clone(),
            })
            .await
            .map_err(|refused| anyhow!("the cluster refused the move: {refused}"))?;
        let agreed = still.elapsed();
        let mut ran_us = 0;
        let mut ran_ago_us = None;
        if let Some(mut peer) = peers.first().cloned() {
            let at = self.parts.cluster.position();
            let told = tokio::time::timeout(
                TELLING_RUN,
                peer.run(crate::proto::RunRequest {
                    machine: id.0.clone(),
                    at,
                    sends_again: false,
                }),
            )
            .await
            .unwrap_or_else(|_| {
                Err(tonic::Status::deadline_exceeded(format!(
                    "it did not answer within {} s",
                    TELLING_RUN.as_secs()
                )))
            });
            match told {
                Ok(answer) => {
                    let answer = answer.into_inner();
                    ran_us = answer.ran_us;
                    ran_ago_us = answer.ran_ago_us;
                }
                Err(status) => {
                    tracing::warn!(%id, %to, "the worker it moved to was not told to run it; it runs it once its view shows the move: {}", status.message())
                }
            }
        }
        let told = still.elapsed();
        if let Some(window) = window.take() {
            window.end();
        }
        let still_us = ran_ago_us.map(|ago| still_for(told, ago));
        if let Some((collected, sent, ready_us, lasted)) = last {
            tracing::info!(
                %id,
                %to,
                pause_save_freeze_us = frozen.as_micros(),
                collect_us = collected.saturating_sub(frozen).as_micros(),
                last_us = sent.took.as_micros(),
                last_bytes = sent.data,
                last_zero_bytes = sent.zeros,
                ready_us,
                taken_us = saved.saturating_sub(lasted).as_micros(),
                disks_us = dropped.saturating_sub(saved).as_micros(),
                handed_over_and_agreed_us = agreed.saturating_sub(dropped).as_micros(),
                run_us = told.saturating_sub(agreed).as_micros(),
                ran_us,
                still_us,
                held_us = told.as_micros(),
                "the move's switch, step by step"
            );
        }
        Ok(Handed {
            frozen,
            saved,
            dropped,
            agreed,
            held: told,
        })
    }

    /// The move's rounds: the machine's memory goes straight to `to` while it
    /// runs. One freeze first, of its memory and disks, so that round 0 can
    /// send what it had of its own up to then and the switch's last freeze
    /// holds only what it wrote while the rounds ran; then each round sends
    /// what it wrote since the one before, until boxd's rule ends them.
    async fn rounds(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
        built_ahead: bool,
    ) -> anyhow::Result<Rounds> {
        let Some(peer) = self.parts.cluster.peer(to) else {
            return Ok(Rounds::none());
        };
        let mut peers = self.move_clients(peer.clone(), to);
        self.keep_move_peer(id, peers.clone());
        let memory = self.parts.memory.clone();
        let regions_before: Vec<module_calls::Placed> = lock(&self.held)
            .0
            .get(id)
            .into_iter()
            .flat_map(|held| &held.regions)
            .map(|region| (region.name.clone(), region.at, region.size))
            .collect();
        module_calls::written(&memory, regions_before)
            .await
            .context("the host module does not say what the machine wrote")?;
        // When the host module was last asked what the machine wrote: what it
        // tells next was written since then, a stalled round and its resend
        // included.
        let mut asked_at = Instant::now();
        let held = lock(&self.held)
            .0
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow!("it has no memory on this worker"))?;
        let regions: Vec<module_calls::Placed> = held
            .regions
            .iter()
            .map(|region| (region.name.clone(), region.at, region.size))
            .collect();
        let state = self.parts.cluster.state();
        let mut sent: BTreeSet<MemoryLayerName> = BTreeSet::new();
        let mut layers = Vec::new();
        for region in &held.regions {
            layers.push((region.own.clone(), region.at));
            for layer in &region.under {
                if state.memory.get(layer).is_some_and(|found| found.whole) {
                    continue;
                }
                sent.insert(layer.clone());
                layers.push((layer.clone(), region.at));
            }
        }
        let mut runs = module_calls::holding(&memory, layers).await?;
        runs.extend(unsure_whole(id, &held.regions));
        let reader = module_calls::reading(
            &memory,
            memory_name(id),
            regions.clone(),
            module_calls::For::Rounds,
        )
        .await
        .context("the machine's memory cannot be read to be sent")?;
        let over = sent
            .iter()
            .map(|layer| layer.0.as_str())
            .collect::<Vec<_>>()
            .join(",");
        tracing::info!(%id, %to, over = %over, "the move's rounds begin: its memory goes straight to the other worker while it runs, nothing of it frozen");
        let mut round = 0;
        let mut before = None;
        let mut prepared: bool;
        let disks = Arc::clone(&self.shared).tell_disks(id, wanted, to);
        let mut disks_ready;
        let mut would_end: Option<Instant> = None;
        let rounds_began = Instant::now();
        let mut ending = straight::Ending::with_recent(self.recent_rate(to));
        // Set once the rule has said the rounds end, while the switch waits on
        // the other worker or the disks: the rounds sent meanwhile are not the
        // rule's to slow the machine or call the move off by.
        let mut switching: Option<&'static str> = None;
        let mut carrying: Option<redirect::Carrying> = None;
        let rounds_ended: Instant;
        let still = straight::aim(self.shared.still, wanted.held_still_at_most);
        if let Some(why) = straight::too_short(wanted.held_still_at_most, self.switch_rest()) {
            bail!(why);
        }
        loop {
            let units = straight::units(&runs);
            let bytes: u64 = units.iter().map(|unit| unit.len).sum();
            let bound = straight::round_bound(bytes, rounds_began.elapsed());
            tracing::info!(%id, %to, round, units = units.len(), bytes, bound_s = bound.as_secs(), again = self.again, "a round of the move begins");
            let round_began = Instant::now();
            // When the round's last attempt began: a stall excuses only the time
            // since then, not the round's earlier attempts again.
            let mut attempt_began = round_began;
            let sent = loop {
                let sending = tokio::time::timeout(
                    bound.saturating_sub(round_began.elapsed()),
                    straight::send_round(
                        &peers,
                        reader.share(),
                        units.clone(),
                        &id.0,
                        round,
                        &over,
                        self.takes_runs(to),
                        &self.attempt,
                        self.again,
                    ),
                )
                .await
                .map_err(|_| {
                    anyhow!(
                        "round {round} of the machine's memory did not reach {to} within {:.0} s",
                        bound.as_secs_f64()
                    )
                })?;
                match sending {
                    Ok(sent) => break sent,
                    Err(error)
                        if error.is::<straight::Stalled>()
                            && self.stalls < straight::MOST_AGAIN =>
                    {
                        let why = format!("round {round} stalled: {error:#}");
                        peers = match self.fresh_connections(id, to, &why) {
                            Ok(fresh) => fresh,
                            Err(cannot) => return Err(error.context(format!("{cannot:#}"))),
                        };
                        ending.excuse(attempt_began.elapsed());
                        attempt_began = Instant::now();
                        self.stalls += 1;
                    }
                    Err(error) => {
                        return Err(error.context(format!(
                            "round {round} of the machine's memory did not reach {to}"
                        )));
                    }
                }
            };
            prepared = sent.prepared;
            tracing::info!(%id, %to, round, "the host module is asked what the machine wrote since the round began");
            runs = module_calls::written(&memory, regions.clone())
                .await
                .context("the host module does not say what the machine wrote")?;
            let writing = asked_at.elapsed();
            asked_at = Instant::now();
            let mut left: u64 = runs.iter().map(|run| run.len).sum();
            let share = ending.share();
            let rest = self.switch_rest();
            // Whether the rule judged this very round: a round sent while the
            // switch waits is not judged, and its rate counts for nothing.
            let mut judged = false;
            let next_of = match switching {
                Some(why) => {
                    if straight::still_ends(
                        left,
                        ending.waiting_rate(),
                        straight::budget(still, rest),
                    ) {
                        straight::Next::Switch(why)
                    } else {
                        tracing::info!(%id, %to, round, left_bytes = left, "a round sent while the switch waited left more than the end allows: the rounds go on as before");
                        switching = None;
                        straight::Next::Round
                    }
                }
                None => {
                    judged = true;
                    ending.next(
                        straight::Ran {
                            round,
                            left,
                            before,
                            rate: sent.rate(),
                            written: left as f64 / writing.as_secs_f64().max(1e-3),
                            sent: sent.data + sent.zeros,
                        },
                        still,
                        rest,
                        straight::MOST_ROUNDS,
                        Instant::now(),
                    )
                }
            };
            if judged && round == 0 && ending.counted() && share >= 1.0 {
                self.count_rate(to, sent.rate());
            }
            let next = next_of;
            tracing::info!(
                %id,
                %to,
                round,
                sent_bytes = sent.data,
                zero_bytes = sent.zeros,
                ms = sent.took.as_millis(),
                read_us = reader.took().as_micros(),
                scan_us = sent.scanned.as_micros(),
                blocked_us = sent.blocked.as_micros(),
                streams = straight::STREAMS,
                to_waited_us_most = sent.waited_most.as_micros(),
                to_laid_us_most = sent.laid_most.as_micros(),
                mb_per_s = format!("{:.0}", sent.rate() / 1e6),
                share,
                rest_us = rest.as_micros(),
                budget_us = straight::budget(still, rest).as_micros(),
                left_bytes = left,
                told_runs = runs.len(),
                "a round of the move went straight to the other worker"
            );
            self.progress(
                id,
                to,
                crate::progress::Step::CopyingMemory {
                    round,
                    remaining: left,
                },
            );
            match next {
                straight::Next::Round => {
                    before = Some(left);
                    round += 1;
                }
                straight::Next::FreshRound => {
                    let why = format!(
                        "round {round} ran at {:.0} MB/s, far below the rounds before it or the recent rounds into {to}",
                        sent.rate() / 1e6
                    );
                    if self.fresh >= straight::MOST_FRESH {
                        tracing::info!(%id, %to, round, "a sick round is followed by one more round on the same connections: its rounds went on fresh connections {} times already", self.fresh);
                    } else {
                        match self.fresh_connections(id, to, &why) {
                            Ok(fresh) => {
                                self.fresh += 1;
                                peers = fresh;
                            }
                            Err(cannot) => {
                                tracing::info!(%id, %to, round, "a sick round is followed by one more round on the same connections: {cannot:#}")
                            }
                        }
                    }
                    before = Some(left);
                    round += 1;
                }
                straight::Next::Slow(share) => {
                    self.slow(id, share).await.context(
                        "it writes faster than its rounds carry, and its vmm does not slow it",
                    )?;
                    tracing::info!(%id, %to, round, share, written_mb_per_s = format!("{:.0}", left as f64 / writing.as_secs_f64().max(1e-3) / 1e6), carried_mb_per_s = format!("{:.0}", sent.rate() / 1e6), "the machine writes faster than its rounds carry: its processors run this share of the time while the last rounds run");
                    before = Some(left);
                    round += 1;
                }
                straight::Next::CallOff(why) => {
                    bail!(why);
                }
                straight::Next::Switch(why) => {
                    disks_ready = disks.ready(&|volume| {
                        let live = self
                            .parts
                            .cluster
                            .state()
                            .volumes
                            .get(volume)?
                            .live
                            .clone()?;
                        self.parts
                            .link
                            .heard
                            .read(|heard| heard.pushed.get(&live).copied())
                    });
                    let ended = *would_end.get_or_insert_with(Instant::now);
                    let unprepared = built_ahead && !prepared;
                    let not_open = self.not_open_here(&self.parts.cluster.state(), id);
                    if !not_open.is_empty() && ended.elapsed() >= OPEN_WAIT {
                        bail!(
                            "its volumes {not_open:?} are not open on this worker in its view of the cluster within {} s of the rounds' end: the switch would be refused, so the move is called off before the machine is held still",
                            OPEN_WAIT.as_secs()
                        );
                    }
                    let waits = match &disks_ready {
                        _ if !not_open.is_empty() => Some(format!(
                            "its volumes {not_open:?} are not open on this worker in its view of the cluster yet"
                        )),
                        Err(waits) if rounds_began.elapsed() < DISKS_READY => Some(waits.clone()),
                        _ if unprepared && ended.elapsed() < PREPARED_WAIT => Some(String::from(
                            "the other worker has not built its vmm ahead yet",
                        )),
                        _ => None,
                    };
                    if let Some(waits) = waits {
                        tracing::info!(%id, %to, round, waits, "the rounds would end, and go on while the switch is not ready");
                        switching = Some(why);
                        before = Some(left);
                        round += 1;
                        tokio::time::sleep(SWITCH_AGAIN).await;
                        continue;
                    }
                    if let Err(waits) = &disks_ready {
                        tracing::warn!(%id, %to, rounds = round + 1, waits, "its disks are not ready for the switch within {} s: it switches through a point", DISKS_READY.as_secs());
                    }
                    if unprepared {
                        tracing::warn!(%id, %to, rounds = round + 1, "the other worker did not build its vmm ahead within {} ms of the rounds' end: it switches through a point", PREPARED_WAIT.as_millis());
                    }
                    let straight_on = disks_ready.is_ok()
                        && !unprepared
                        && prepared
                        && !self.cannot_release.load(Ordering::Relaxed);
                    if straight_on && carrying.is_none() {
                        // What comes before the pause is done here, while
                        // the machine runs and before the pages it wrote
                        // since the round are read: what it writes
                        // meanwhile is weighed by the rounds' own rule, and
                        // one more round is taken when it passes it. Once
                        // a move: the guard adds one round at most.
                        carrying = Some(self.carrying_ahead(id, wanted, to).await);
                        let fresh = module_calls::written(&memory, regions.clone())
                            .await
                            .context("the host module does not say what the machine wrote")?;
                        // The next round's writing rate is counted from
                        // this ask, not from the round's.
                        asked_at = Instant::now();
                        let more: u64 = fresh.iter().map(|run| run.len).sum();
                        let passes = straight::one_more_round(left, more, sent.rate(), still, rest);
                        runs.extend(fresh);
                        left += more;
                        if passes {
                            tracing::info!(%id, %to, round, left_bytes = left, written_bytes = more, "what the machine wrote while its switch was made ready passes the rounds' rule: one more round");
                            before = Some(left);
                            round += 1;
                            continue;
                        }
                    }
                    rounds_ended = Instant::now();
                    tracing::info!(%id, %to, rounds = round + 1, left_bytes = left, why, disks_ready = disks_ready.is_ok(), "the move's rounds end");
                    break;
                }
            }
        }
        // The rounds' reader reads the last when it can, and is let go of
        // after the hold: undoing a mapping of a large machine takes long,
        // and the machine would run and write meanwhile.
        let reader = match memory.last_reads_as_rounds() {
            true => Some(KeptReader { reader, regions }),
            false => {
                module_calls::let_go(reader).await;
                None
            }
        };
        Ok(Rounds {
            left: runs,
            prepared,
            disks: Some(disks),
            disks_wait: disks_ready.as_ref().err().cloned(),
            disks_ready: disks_ready.is_ok(),
            reader,
            carrying,
            ended: Some(rounds_ended),
        })
    }

    async fn send_ahead(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
        layers: &[MemoryLayerName],
        volumes: &[VolumeName],
        point: &PointId,
    ) -> anyhow::Result<()> {
        let nets = self.nets_of(id, wanted);
        let redirected = lock(&self.redirected).remove(id);
        let connections = match redirected {
            true => None,
            false => self.connections_on(&nets)?,
        };
        let pool_part = !layers.is_empty() || !volumes.is_empty() || !point.0.is_empty();
        if let Some(mut peer) = self.parts.cluster.peer(to)
            && (pool_part || !redirected)
        {
            peer.bring(crate::proto::Coming {
                machine: id.0.clone(),
                memory: layers.iter().map(|layer| layer.0.clone()).collect(),
                volumes: volumes.iter().map(|volume| volume.0.clone()).collect(),
                connections,
                left_behind_ms: u64::try_from(LEFT_BEHIND.as_millis()).unwrap_or(u64::MAX),
                from: self.shared.node().0,
                handed_over: true,
                point: point.0.clone(),
            })
            .await
            .map_err(|status| {
                anyhow!(
                    "{to} did not take what of the machine is in the pool: {}",
                    status.message()
                )
            })?;
        }
        if redirected {
            return Ok(());
        }
        if self.parts.cluster.worker_at(to).is_some() || self.parts.network.is_none() {
            for (_, address, scope) in &nets {
                self.point(id, *scope, *address, &redirect::Toward::Worker(to.clone()))
                    .with_context(|| format!("its packets are not sent on to {to}"))?;
            }
        }
        Ok(())
    }

    /// Tells whoever follows the move of `id` to `to` where it stands.
    fn progress(&self, id: &MachineId, to: &NodeName, step: crate::progress::Step) {
        crate::progress::told(crate::progress::Moving {
            machine: id.clone(),
            from: self.node(),
            to: to.clone(),
            step,
        });
    }

    /// Gives the move's calls fresh connections to `to`, under the next count
    /// of times its rounds were sent again, so that the other worker lays no
    /// more chunks of a call on the connections before; at most
    /// [`straight::MOST_AGAIN`] times a move, whatever asks for it.
    fn fresh_connections(
        &mut self,
        id: &MachineId,
        to: &NodeName,
        why: &str,
    ) -> anyhow::Result<Vec<crate::peers::Client>> {
        if self.again >= straight::MOST_AGAIN + straight::MOST_FRESH {
            bail!(
                "its calls already changed to fresh connections {} times",
                self.again
            );
        }
        let first = self
            .parts
            .cluster
            .peer(to)
            .ok_or_else(|| anyhow!("no client reaches {to}"))?;
        self.again += 1;
        let peers = self.move_clients(first, to);
        self.keep_move_peer(id, peers.clone());
        tracing::warn!(%id, %to, again = self.again, "the move's calls go on fresh connections, and the round is sent again on them: {why}");
        Ok(peers)
    }

    /// Lets the machine's processors run only `share` of the time, through
    /// its vmm; 1 lets them run freely again.
    async fn slow(&mut self, id: &MachineId, share: f64) -> anyhow::Result<()> {
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("it has no vmm on this worker"))?;
        running
            .orders
            .throttle(vmm::ThrottleRequest { share })
            .await
            .map_err(refused("throttle"))?;
        self.slowed = (share < 1.0).then(|| id.clone());
        tracing::debug!(%id, share, "the machine's processors run a share of the time");
        Ok(())
    }

    /// Lets the machine's processors run freely again, if this work slowed
    /// them; when its vmm does not, the machine is marked to be asked again
    /// at its next look, and says so.
    async fn unslow(&mut self, id: &MachineId) {
        if self.slowed.is_none() {
            return;
        }
        match self.slow(id, 1.0).await {
            Ok(()) => freely(&self.shared.maybe_slowed, id),
            Err(error) => {
                self.slowed = None;
                maybe_slowed(&self.shared.maybe_slowed, id, &format!("{error:#}"));
            }
        }
    }

    /// Asks the vmm of a machine a move may have left slowed to let it run
    /// freely again, at the machine's look; it stays marked until the vmm
    /// answers.
    async fn free_if_slowed(&mut self, id: &MachineId) {
        if !lock(&self.shared.maybe_slowed).contains(id) {
            return;
        }
        let Some(running) = self.running.as_mut() else {
            return;
        };
        match running
            .orders
            .throttle(vmm::ThrottleRequest { share: 1.0 })
            .await
        {
            Ok(_) => freely(&self.shared.maybe_slowed, id),
            Err(status)
                if matches!(
                    status.code(),
                    tonic::Code::FailedPrecondition | tonic::Code::Unimplemented
                ) =>
            {
                freely(&self.shared.maybe_slowed, id);
            }
            Err(status) => maybe_slowed(&self.shared.maybe_slowed, id, status.message()),
        }
    }

    async fn stay(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
        why: &str,
        point: Option<&PointId>,
    ) {
        self.unslow(id).await;
        self.drop_move_peer(id);
        self.progress(
            id,
            to,
            crate::progress::Step::Failed {
                why: why.to_owned(),
            },
        );
        lock(&self.redirected).remove(id);
        for (tap, address, scope) in self.nets_of(id, wanted) {
            if let Err(error) = self.point(id, scope, address, &redirect::Toward::Tap(tap)) {
                tracing::warn!(%id, %address, "the net does not come back here: {error:#}");
            }
        }
        let resumed = match self.warm(id, &wanted.disks).await {
            Err(error) => Err(error.context("its disks are not ready here again")),
            Ok(()) if wanted.wanted == Phase::Running && self.paused_here(id).await => {
                self.order(id, Steer::Resume).await
            }
            Ok(()) => Ok(()),
        };
        if let Err(error) = resumed {
            let why = format!(
                "its move was called off and it does not run on here yet: {error:#}; it stays paused and is tried again"
            );
            tracing::error!(%id, "{why}");
            waiting::says(id, waiting::Source::Worker, why);
            self.report(id, Phase::Paused);
        }
        if let Some(mut peer) = self.parts.cluster.peer(to) {
            let (id, to, from, attempt) = (
                id.clone(),
                to.clone(),
                self.shared.node().0,
                self.attempt.clone(),
            );
            tokio::spawn(async move {
                let forgotten = peer
                    .forget(crate::proto::ForgetRequest {
                        machine: id.0.clone(),
                        from,
                        attempt,
                    })
                    .await;
                if let Err(status) = forgotten {
                    tracing::warn!(%id, %to, "the worker it was going to did not forget it: {}", status.message());
                }
            });
        }
        self.parts.cluster.register(Change::Stayed {
            machine: id.clone(),
            why: why.to_owned(),
            doing: crate::state::Doing::Move,
            point: point.cloned(),
        });
        crate::metered::called_off(crate::metered::CalledOff::Move);
    }

    /// Whether this worker's vmm holds `id` paused: a machine wanted
    /// running that is paused here was paused by its move, and only such a
    /// machine is resumed when the move is called off.
    async fn paused_here(&mut self, id: &MachineId) -> bool {
        let Some(running) = self.running.as_mut() else {
            return false;
        };
        match holding(&mut running.orders).await {
            Ok(Holding::Machine(held, phase, ..)) if held == *id => {
                running.phase = phase;
                phase == Phase::Paused
            }
            Ok(_) => false,
            Err(error) => {
                tracing::warn!(%id, "the vmm does not say whether it holds the machine paused; it is asked to resume: {error:#}");
                true
            }
        }
    }

    async fn give_up_machine(&mut self, id: &MachineId, leaving: Leaving) -> anyhow::Result<()> {
        match &self.still {
            Some(still) => still.may_end()?,
            None => self.shared.gate.may_end()?,
        }
        if matches!(leaving, Leaving::Leaves) {
            waiting::forget(id);
        }
        if let Some(running) = self.running.take() {
            self.sockets_remove(id);
            runs::gone(&self.shared.runs, id);
            let within = match running.phase {
                Phase::Stopped => crate::vmm::STOPPED,
                Phase::Running | Phase::Paused | Phase::Hibernated => crate::vmm::ENDING,
            };
            self.parts.processes.end(&running.socket, within).await?;
        }
        // Only once its vmm has ended: a vmm that could not be ended may still
        // run the machine slowed, and keeps the mark that says so.
        if lock(&self.shared.maybe_slowed).remove(id) {
            tracing::info!(%id, "a machine marked as maybe slowed is given up: the mark goes with it");
        }
        waiting::over(id, waiting::Source::Slowed);
        let found = lock(&self.held).0.get(id).cloned();
        let Some(held) = found else {
            return Ok(());
        };
        for region in &held.regions {
            let since = Instant::now();
            let mut outcome = self.remove_region(&region.name).await?;
            while outcome == Outcome::InUse && since.elapsed() < LETTING_GO {
                tokio::time::sleep(Duration::from_millis(50)).await;
                outcome = self.remove_region(&region.name).await?;
            }
            if outcome == Outcome::InUse && self.end_forgotten(id).await > 0 {
                outcome = self.remove_region(&region.name).await?;
            }
            if outcome == Outcome::InUse {
                bail!("its memory on this worker is still in use");
            }
            tracing::info!(%id, region = %region.name, ?outcome, "a region is given up");
        }
        let regions: BTreeSet<RegionName> = held
            .regions
            .iter()
            .map(|region| region.name.clone())
            .collect();
        let layers: BTreeSet<MemoryLayerName> = held
            .regions
            .iter()
            .flat_map(|region| region.under.iter().chain(std::iter::once(&region.own)))
            .cloned()
            .collect();
        self.off_the_runtime(move |shared| {
            let _ = shared.give_up_layers_with(&regions, &layers, None, true);
        })
        .await;
        for tap in &held.taps {
            self.untap(tap);
        }
        match leaving {
            Leaving::Stays => {
                if let Some(entry) = lock(&self.held).0.get_mut(id) {
                    entry.regions.clear();
                    entry.taps.clear();
                }
            }
            Leaving::Leaves if lock(&self.arriving).contains(id) => {
                tracing::info!(%id, volumes = held.volumes.len(), "a machine on its way here that never ran here is let go: its disks are left as the worker it came from left them, never dropped here");
                self.unfollow_disks(&held.volumes);
                if let Some(machine) = self.parts.cluster.state().machines.get(id) {
                    for (tap, _, _) in self.nets_of(id, machine) {
                        self.untap(&tap);
                    }
                }
                lock(&self.held).0.remove(id);
            }
            Leaving::Leaves => {
                let removed = !self.parts.cluster.state().machines.contains_key(id);
                let kept = self.drop_volumes(id, &held.volumes, removed).await?;
                match kept.is_empty() {
                    true => {
                        lock(&self.held).0.remove(id);
                    }
                    false => {
                        if let Some(entry) = lock(&self.held).0.get_mut(id) {
                            entry.volumes = kept;
                        }
                    }
                }
            }
        }
        self.keep_held(durable::Keeping::Synced);
        Ok(())
    }

    /// Asks `id` to shut down within `grace`, init for an oci machine and
    /// the power button for an efi one, for as long as the stop still wants
    /// it: a later stop without a grace ends the wait at once, and one with
    /// a shorter grace shortens it. Says whether the machine stopped by
    /// itself; when it did not, it is still to be ended.
    async fn stop_gently(&mut self, id: &MachineId, grace: Duration, oci: bool) -> bool {
        let Some(running) = &self.running else {
            return false;
        };
        let started = Instant::now();
        let mut deadline: Option<Instant> = None;
        let mut changes = self.parts.cluster.changes();
        let socket = running.socket.clone();
        let mut orders = running.orders.clone();
        let gentle = async move {
            match oci {
                true => crate::inside::stop(&socket, grace).await.map(|()| None),
                false => orders
                    .stop(vmm::StopRequest {
                        grace: Some(grace.as_secs_f64()),
                    })
                    .await
                    .map(|busy| Some(busy.into_inner().phase))
                    .map_err(|status| anyhow!("the vmm did not stop it: {}", status.message())),
            }
        };
        tokio::pin!(gentle);
        match oci {
            true => {
                tracing::info!(%id, grace_ms = grace.as_millis(), "init is asked to shut the machine down")
            }
            false => {
                tracing::info!(%id, grace_ms = grace.as_millis(), "the machine's power button is pressed")
            }
        }
        loop {
            let until = deadline.map(tokio::time::Instant::from_std);
            tokio::select! {
                done = &mut gentle => {
                    return match done {
                        Ok(None) => {
                            tracing::info!(%id, took_ms = started.elapsed().as_millis(), "init shut the machine down");
                            false
                        }
                        Ok(Some(now)) => match (phase(now), self.running.as_mut()) {
                            (Ok(now), Some(running)) => {
                                running.phase = now;
                                now == Phase::Stopped
                            }
                            _ => false,
                        },
                        Err(error) => {
                            tracing::warn!(%id, "the machine is ended without having shut down: {error:#}");
                            false
                        }
                    };
                }
                changed = changes.changed() => {
                    if changed.is_err() {
                        continue;
                    }
                    let now = self.parts.cluster.state().machines.get(id).map(|machine| machine.gently);
                    match now {
                        Some(None) => {
                            tracing::info!(%id, "a later stop ends the machine at once");
                            return false;
                        }
                        Some(Some(shorter)) if shorter < grace => {
                            let sooner = started + shorter;
                            if deadline.is_none_or(|was| sooner < was) {
                                tracing::info!(%id, grace_ms = shorter.as_millis(), "a later stop gives the machine less time to shut down");
                                deadline = Some(sooner);
                            }
                        }
                        _ => {}
                    }
                }
                () = async {
                    match until {
                        Some(until) => tokio::time::sleep_until(until).await,
                        None => std::future::pending().await,
                    }
                } => {
                    tracing::info!(%id, "the machine did not shut down within the shorter grace; it is ended");
                    return false;
                }
            }
        }
    }

    /// Stops a machine with a disk the storage server does not serve, its
    /// live layer not in the server's store, which is new to it: it is ended
    /// here, and its disks stay held here, so that no worker opens one from
    /// what the pool has of it. A start of it fails with the same reason.
    async fn stop_behind(
        &mut self,
        id: &MachineId,
        behind: &[(VolumeName, LayerName)],
    ) -> anyhow::Result<()> {
        let disks: Vec<String> = behind
            .iter()
            .map(|(volume, live)| format!("{volume} (live layer {live})"))
            .collect();
        tracing::error!(%id, disks = ?disks, "the machine is stopped: the storage server does not serve its disks, whose live layers are not in its store, which is new to it; they stay held here");
        self.end_now(id).await?;
        self.give_up_machine(id, Leaving::Stays).await?;
        self.report(id, Phase::Stopped);
        waiting::says(
            id,
            waiting::Source::Lost,
            format!(
                "it was stopped: this worker's storage server does not serve its disk{} {}, whose live layer{} not in the server's store, which is new to it; the disk{} held here",
                if disks.len() == 1 { "" } else { "s" },
                disks.join(", "),
                if disks.len() == 1 { " is" } else { "s are" },
                if disks.len() == 1 { " stays" } else { "s stay" },
            ),
        );
        Ok(())
    }

    /// Ends `id` at once; a machine its vmm already holds stopped is ended.
    async fn end_now(&mut self, id: &MachineId) -> anyhow::Result<()> {
        let Err(error) = self.order(id, Steer::Stop { power_button: None }).await else {
            return Ok(());
        };
        let Some(running) = self.running.as_mut() else {
            return Err(error);
        };
        match holding(&mut running.orders).await {
            Ok(Holding::Machine(held, Phase::Stopped, ..)) if held == *id => {
                running.phase = Phase::Stopped;
                Ok(())
            }
            _ => Err(error),
        }
    }

    /// Forgets the layers a merge of machine `id`'s memory replaced, each
    /// unless something here still uses it (`forget_unused`), and reports each
    /// forgotten as the give-up pass does (`forgotten_here`), in an order of
    /// its own.
    async fn forget_merged_away(&self, id: &MachineId, layers: &[MemoryLayerName]) {
        for layer in layers {
            let forgotten = layer.clone();
            match self
                .off_the_runtime(move |shared| {
                    shared.forget_unused(&forgotten, &BTreeSet::new(), None)
                })
                .await
            {
                Ok(Some(outcome)) if outcome != Outcome::InUse => {
                    self.forgotten_here(layer, true);
                    self.order_forgotten(vec![layer.clone()]);
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%id, %layer, "a layer of memory merged into another is not forgotten: {error:#}");
                }
            }
        }
    }

    /// Runs `work` on a blocking thread, not on a thread of the runtime every
    /// machine's work shares: a call of the host module that gives up a
    /// layer frees its pages before it returns, which takes as long as the
    /// layer is large (about 20 GiB a second).
    async fn off_the_runtime<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Shared<C, P>) -> T + Send + 'static,
    ) -> T {
        let shared = Arc::clone(&self.shared);
        blocking(move || work(&shared)).await
    }

    /// Removes region `name` from the host module on a blocking thread: the
    /// removal frees its own layer's pages.
    async fn remove_region(&self, name: &RegionName) -> anyhow::Result<Outcome> {
        let name = name.clone();
        self.off_the_runtime(move |shared| shared.remove_counted(&name))
            .await
    }

    /// Keeps `layers` from being given up while this task uses them, before
    /// they are held.
    fn uses(&mut self, layers: impl IntoIterator<Item = MemoryLayerName>) {
        let mut using = lock(&self.shared.using);
        for layer in layers {
            *using.marks.entry(layer.clone()).or_default() += 1;
            self.using.push(layer);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Stage {
    Resolve,
    Make,
}

fn record_machine_counts(state: &State, node: &NodeName) {
    crate::metered::machines(state.here(node).map(|(_, machine)| machine.phase));
}

#[derive(Debug, Default)]
struct Started(BTreeSet<(VolumeName, Stage)>);

impl Started {
    fn keep_only<'a>(&mut self, listed: impl Iterator<Item = &'a VolumeName>) {
        let listed: BTreeSet<&VolumeName> = listed.collect();
        self.0.retain(|(disk, _)| listed.contains(disk));
    }

    fn first(&mut self, disk: &VolumeName, stage: Stage) -> bool {
        self.0.insert((disk.clone(), stage))
    }
}

/// What wakes a wait besides what the storage server says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wakes {
    AlsoOnTheCluster,
    OnWhatIsHeard,
}

/// What a machine is held still for: a point it is captured or hibernated
/// into, whose services are told before; or the switch of a move, which
/// tells it nothing but what a resume tells it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum HeldFor {
    Point,
    /// The machine moves to this worker: its packets go there from the
    /// moment it is held still, and the move may hold it still until then.
    Move(NodeName, Instant),
}

/// Takes a machine off the ones landing here when its start is over, run or
/// failed.
struct Landed(Arc<Mutex<BTreeSet<MachineId>>>, MachineId);

impl Drop for Landed {
    fn drop(&mut self) {
        lock(&self.0).remove(&self.1);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leaving {
    Stays,
    Leaves,
}

enum Steer {
    Pause,
    Resume,
    /// Ends the machine; with `power_button`, the vmm first presses its power
    /// button and waits up to that long for it to power itself off.
    Stop {
        power_button: Option<Duration>,
    },
}

/// What `work` comes to, unless the machine is wanted stopped meanwhile
/// (`stopping`): a stop, forced or not, waits for nothing the machine's work
/// waits for.
async fn unless_stopped<T>(
    stopping: &CancellationToken,
    work: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::select! {
        done = work => done,
        () = stopping.cancelled() => bail!("it is wanted stopped"),
    }
}

/// What follows the failure of the work for `id` asked `asked`: tried again
/// after a while that grows with each failure in a row for the same thing
/// asked, and, with no vmm here, left as it is after [`TRIES`] of them.
fn failed_again(
    id: &MachineId,
    before: Option<Failing>,
    asked: Box<Asked>,
    has_vmm: bool,
) -> Failing {
    let tries = before
        .filter(|before| before.asked == asked)
        .map_or(0, |before| before.tries)
        + 1;
    let wait = AGAIN_AFTER[(tries as usize - 1).min(AGAIN_AFTER.len() - 1)];
    match (has_vmm, tries >= TRIES) {
        (false, true) => {
            tracing::warn!(%id, tries, "the machine is left as it is after failing this many times in a row, until what is wanted of it changes")
        }
        _ => {
            tracing::info!(%id, tries, wait_s = wait.as_secs(), "the machine's work failed; it is tried again later")
        }
    }
    Failing {
        asked,
        tries,
        next: Instant::now() + wait,
    }
}

/// The worker the state places `id` on, when it is another than `node` and
/// the machine is not wanted stopped: a paused vmm of it here is its still
/// copy, whatever else it is wanted as (a hibernation waits on the worker it
/// moved to until it runs there); a machine wanted stopped is stopped on both.
fn still_elsewhere(state: &State, id: &MachineId, node: &NodeName) -> Option<NodeName> {
    state
        .machines
        .get(id)
        .filter(|machine| machine.wanted != Phase::Stopped)
        .and_then(|machine| machine.on.clone())
        .filter(|on| on != node)
}

fn runs_elsewhere_by_mistake(state: &State, id: &MachineId, phase: Phase) -> bool {
    phase == Phase::Running
        && state.machines.get(id).is_some_and(|machine| {
            matches!(machine.wanted, Phase::Running | Phase::Paused) && machine.on.is_some()
        })
}

/// The layers a machine held still freezes a volume to, in turn, ending
/// with `own`: the steps from `here`, the layer its storage server last said
/// it writes, through the state's chain, then `own`; only `own` when the
/// storage server is ahead of the state, writing a layer the state names
/// neither in its chain nor as its live one (a freeze the state has not
/// applied yet).
fn held_steps(
    frozen: &[LayerName],
    named: Option<&LayerName>,
    here: Option<&LayerName>,
    own: &LayerName,
) -> Vec<LayerName> {
    let mut through = match (named, here) {
        (Some(named), Some(here)) if here != named && !frozen.contains(here) => Vec::new(),
        (Some(named), here) => steps(frozen, here, named),
        (None, _) => Vec::new(),
    };
    if through.last() != Some(own) {
        through.push(own.clone());
    }
    through
}

/// Why a capture of a machine did not go through in a pass.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Unthrough {
    /// It was tried and failed, for this reason.
    Failed(String),
    /// It was not tried: the machine's vmm left this worker before it.
    NotTried,
}

impl std::fmt::Display for Unthrough {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed(why) => f.write_str(why),
            Self::NotTried => {
                f.write_str("not tried, as the machine does not run on this worker any more")
            }
        }
    }
}

/// Says on machine `id` what of its captures this pass did not get through,
/// each with why (one failed, or was not tried as the machine no longer runs
/// here), all of them together; or that none waits, when every one went
/// through. It is made from this pass alone, so it says what waits now.
fn say_captures(id: &MachineId, failures: &[(PointId, Unthrough)]) {
    let untried = failures
        .iter()
        .filter(|(_, why)| matches!(why, Unthrough::NotTried))
        .count();
    let again = match (untried, failures.len() - untried) {
        (0, _) => "tried again",
        (_, 0) => "tried once it runs here again",
        _ => "tried again, those not tried once it runs here again",
    };
    match failures {
        [] => waiting::over(id, waiting::Source::Capture),
        [(point, why)] => waiting::says(
            id,
            waiting::Source::Capture,
            format!("its capture as point {point} has not gone through yet, and is {again}: {why}"),
        ),
        many => waiting::says(
            id,
            waiting::Source::Capture,
            format!(
                "its captures as points {} have not gone through yet, and are {again}",
                many.iter()
                    .map(|(point, why)| format!("{point} ({why})"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ),
    }
}

/// The layers to freeze a volume to, in turn, its storage server writing to
/// `here` and the state naming `frozen` below `named`: each layer after
/// `here` in the chain, then `named`; only `named` when `here` is not in the
/// chain or not known; none when `here` is `named`.
fn steps(frozen: &[LayerName], here: Option<&LayerName>, named: &LayerName) -> Vec<LayerName> {
    if here == Some(named) {
        return Vec::new();
    }
    let after = here
        .and_then(|here| frozen.iter().position(|layer| layer == here))
        .map_or(&[][..], |at| &frozen[at + 1..]);
    after.iter().chain([named]).cloned().collect()
}

/// Whether a storage server served `volume` here before: so held for a
/// machine, or held for none, which this worker cannot tell (the safe side).
fn served_before(held: &BTreeMap<MachineId, HeldMachine>, volume: &VolumeName) -> bool {
    let mut holding = held
        .values()
        .filter(|machine| machine.volumes.contains(volume))
        .peekable();
    holding.peek().is_none() || holding.any(|machine| machine.served.has(volume))
}

fn idle_volumes(
    warm: &BTreeSet<VolumeName>,
    dropped: &BTreeSet<VolumeName>,
    used: &BTreeSet<&VolumeName>,
) -> Vec<VolumeName> {
    warm.difference(dropped)
        .filter(|volume| !used.contains(volume))
        .cloned()
        .collect()
}

/// A point's chain of layers with the pages sent straight standing in for
/// the layers they were sent of: every one of those leaves the chain, and
/// `own`, which holds the pages, takes the place of the topmost of them.
fn stood_in(
    layers: &[MemoryLayerName],
    over: &BTreeSet<MemoryLayerName>,
    own: &MemoryLayerName,
) -> Vec<MemoryLayerName> {
    let Some(top) = layers.iter().rposition(|layer| over.contains(layer)) else {
        return layers.to_vec();
    };
    layers
        .iter()
        .enumerate()
        .filter_map(|(at, layer)| match at == top {
            true => Some(own.clone()),
            false => (!over.contains(layer)).then(|| layer.clone()),
        })
        .collect()
}

fn by(boot: &Boot) -> machine::boot::By {
    match boot {
        Boot::Kernel { .. } => machine::boot::By::Kernel,
        Boot::Firmware { .. } => machine::boot::By::Firmware,
    }
}

fn fitted_boot(boot: &Boot) -> vmm::fittings::Boot {
    match boot {
        Boot::Kernel {
            kernel,
            command_line,
            ..
        } => vmm::fittings::Boot::Kernel(vmm::KernelBoot {
            kernel: kernel.display().to_string(),
            command_line: command_line.clone(),
            initramfs: None,
        }),
        Boot::Firmware { firmware } => vmm::fittings::Boot::Firmware(vmm::FirmwareBoot {
            firmware: firmware.display().to_string(),
        }),
    }
}

fn assets(boot: &Boot) -> Option<vmm::Assets> {
    match boot {
        Boot::Kernel {
            assets: Some(assets),
            ..
        } => Some(vmm::Assets {
            from: vec![assets.display().to_string()],
        }),
        Boot::Kernel { assets: None, .. } | Boot::Firmware { .. } => None,
    }
}

#[cfg(test)]
mod tests;

mod alter;
mod built;
mod disks;
pub(crate) mod durable;
mod forgotten;
mod guard;
mod laying;
mod left_over;
mod module_calls;
mod redirect;
pub mod runs;
mod stopping;
mod straight;
mod switch;
mod undo;

#[cfg(test)]
mod started {
    use super::*;

    #[test]
    fn a_disk_is_started_once_at_each_stage_until_the_state_no_longer_lists_it() {
        let mut started = Started::default();
        let disk = VolumeName::from("dsk_a");
        assert!(started.first(&disk, Stage::Resolve));
        started.keep_only([&disk].into_iter());
        assert!(!started.first(&disk, Stage::Resolve));
        assert!(started.first(&disk, Stage::Make));
        assert!(!started.first(&disk, Stage::Make));
        started.keep_only(std::iter::empty());
        assert!(started.first(&disk, Stage::Resolve));
        assert!(started.first(&disk, Stage::Make));
    }
}
