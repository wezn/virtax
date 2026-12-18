use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};
use virtax_init_proto::init;
use virtax_storage as wire;
use virtax_storage::storage_link_server::{StorageLink, StorageLinkServer};
use virtax_vmm::vmm_server::{Vmm, VmmServer};

use super::*;
use crate::cluster::Local;
use crate::control::{Awaited, Request as Want};
use crate::maker::{Hooks, Made as MadeDisk, Maker};
use crate::memory::Made;
use crate::state::{Boot, Net, Shape, Source, Step, Stretch, Wanted};

mod ahead;
mod alter;
mod arrived;
mod back;
mod fabric;

/// A worker's peers as the tests serve them: what `Peers` answers, and a
/// round of pages taken and counted, since the worker a machine moves to is
/// not the one under test.
/// Every Pushed a fake worker-1 was asked, by every test: each test reads
/// those of its own machine.
static PUSHED: Mutex<Vec<crate::proto::PushedRequest>> = Mutex::new(Vec::new());

/// The machines whose run worker-1 holds until the test lets it go: said
/// when worker-1 is told to run the machine, and the test's release.
static RUN_HELD: Mutex<BTreeMap<String, (CancellationToken, CancellationToken)>> =
    Mutex::new(BTreeMap::new());

/// The machines whose move still keeps a client of the worker they move to,
/// by every test.
pub(super) static MOVE_PEERS_KEPT: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// The first chunk of every call of a last a fake worker-1 took, by every
/// test: the machine, and the part and parts it named.
static LASTS: Mutex<Vec<(String, u32, u32)>> = Mutex::new(Vec::new());

/// Every chunk of a round a fake worker-1 took, by every test: the machine
/// and how many runs the chunk carried.
static CHUNKS: Mutex<Vec<(String, usize)>> = Mutex::new(Vec::new());

/// Taps the stand-in vmms refuse to hold.
static HOLD_REFUSED: std::sync::LazyLock<Mutex<BTreeSet<String>>> =
    std::sync::LazyLock::new(Mutex::default);

/// Machines a fake worker-1 expected once, and refuses to expect again.
static EXPECTED_ONCE: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// Machines a fake worker-1 said it lost what was sent of, once.
static LOST: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
/// Machines whose vmm resumed them and lost the answer.
static RESUME_REPLY_LOST: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
/// Machines whose vmm paused them and lost the answer, and says nothing since.
static PAUSE_REPLY_LOST: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
/// When the fake worker-1 was first asked to run each refused-then-lost machine.
static REFUSED_SINCE: Mutex<BTreeMap<String, Instant>> = Mutex::new(BTreeMap::new());
/// The still copies the fake worker-1 was told are gone, as forgets.
static FORGOTTEN: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Machines a fake worker-1 that would never run them runs from now on.
pub(super) static RUNS_NOW: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// The machine and the times sent again each call of a round named, as a
/// fake worker-1 took the call's first chunk, by every test.
static AGAINS: Mutex<Vec<(String, u32)>> = Mutex::new(Vec::new());

/// The machines whose disk a fake worker-1 answered, once, it had read only
/// a segment short of where it was told: its follow was still opening.
static ANSWERED_LATE: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// When a fake worker-1 was asked each Pushed, by every test, in order.
static PUSHED_AT: Mutex<Vec<(String, Instant)>> = Mutex::new(Vec::new());

/// How far short of where it was told a fake worker-1 answers late.
const SEGMENT_BEHIND: u64 = 64 << 20;

/// How far the fake storage server says a disk whose machine is named for
/// it is in the pool at first, and how much more each time a guest that
/// writes steadily has written.
const PUSHED_FIRST: u64 = 128 << 20;
const PUSHED_STEP: u64 = 64 << 10;

/// When a fake worker-1 was asked each Pushed of machine `machine`.
fn pushed_at_of(machine: &str) -> Vec<Instant> {
    PUSHED_AT
        .lock()
        .unwrap()
        .iter()
        .filter(|(asked, _)| asked == machine)
        .map(|(_, at)| *at)
        .collect()
}

/// What a fake worker-1 was told of machine `machine`'s disks.
fn pushed_of(machine: &str) -> Vec<crate::proto::PushedRequest> {
    PUSHED
        .lock()
        .unwrap()
        .iter()
        .filter(|pushed| pushed.machine == machine)
        .cloned()
        .collect()
}

struct TakesPages(
    crate::peers::Peers,
    Arc<Mutex<Vec<crate::proto::PageChunk>>>,
);

#[tonic::async_trait]
impl crate::proto::workers_server::Workers for TakesPages {
    async fn expect(
        &self,
        request: Request<crate::proto::ExpectRequest>,
    ) -> Result<Response<crate::proto::ExpectAnswer>, Status> {
        let older = request.get_ref().machine.starts_with("older");
        let machine = request.get_ref().machine.clone();
        if machine.contains("forgot-always")
            && !EXPECTED_ONCE.lock().unwrap().insert(machine.clone())
        {
            return Err(Status::failed_precondition(format!(
                "regions made for an earlier attempt's pages of machine {machine} are still in use (region-1): this attempt's are not made over them"
            )));
        }
        if request.get_ref().machine.starts_with("copy-forgot-once")
            || request.get_ref().machine.starts_with("copy-lost-each-time")
        {
            return Ok(Response::new(crate::proto::ExpectAnswer {
                expecting: request.into_inner().machine,
                runs: true,
                parts: true,
            }));
        }
        let mut answer = self.0.expect(request).await?;
        if older {
            answer.get_mut().runs = false;
            answer.get_mut().parts = false;
        }
        Ok(answer)
    }

    async fn bring(
        &self,
        request: Request<crate::proto::Coming>,
    ) -> Result<Response<crate::proto::BringAnswer>, Status> {
        self.0.bring(request).await
    }

    async fn forget(
        &self,
        request: Request<crate::proto::ForgetRequest>,
    ) -> Result<Response<crate::proto::ForgetAnswer>, Status> {
        if request.get_ref().machine.starts_with("copy-") {
            FORGOTTEN
                .lock()
                .unwrap()
                .push(request.get_ref().machine.clone());
            return Ok(Response::new(crate::proto::ForgetAnswer::default()));
        }
        self.0.forget(request).await
    }

    async fn redirect(
        &self,
        request: Request<crate::proto::RedirectRequest>,
    ) -> Result<Response<crate::proto::RedirectAnswer>, Status> {
        carried::said(
            &request.get_ref().machine,
            match request.get_ref().connections {
                Some(_) => "redirected with its connections",
                None => "redirected",
            },
        );
        self.0.redirect(request).await
    }

    async fn pages(
        &self,
        request: Request<Streaming<crate::proto::PageChunk>>,
    ) -> Result<Response<crate::proto::PagesHeld>, Status> {
        let mut chunks = request.into_inner();
        let (mut machine, mut round, mut bytes) = (String::new(), 0, 0);
        while let Some(mut chunk) = chunks.message().await? {
            if !chunk.machine.is_empty() {
                machine.clone_from(&chunk.machine);
                round = chunk.round;
                AGAINS.lock().unwrap().push((machine.clone(), chunk.again));
                if (machine.contains("stalls-once") && chunk.again == 0)
                    || (machine.contains("stalls-twice") && chunk.again < 2)
                {
                    std::future::pending::<()>().await;
                }
            }
            if machine.starts_with("unheld") {
                std::future::pending::<()>().await;
            }
            chunk.round = round;
            CHUNKS
                .lock()
                .unwrap()
                .push((machine.clone(), chunk.runs.len()));
            bytes += chunk.data.len() as u64 + chunk.zeros;
            self.1.lock().unwrap().push(chunk);
        }
        Ok(Response::new(crate::proto::PagesHeld {
            prepared: machine.starts_with("prepared")
                || (machine.starts_with("late-prepared") && round >= 3),
            machine,
            round,
            bytes,
            ..Default::default()
        }))
    }

    async fn last(
        &self,
        request: Request<Streaming<crate::proto::LastChunk>>,
    ) -> Result<Response<crate::proto::LastReady>, Status> {
        let mut chunks = request.into_inner();
        let mut machine = String::new();
        while let Some(chunk) = chunks.message().await? {
            if !chunk.machine.is_empty() {
                LASTS
                    .lock()
                    .unwrap()
                    .push((chunk.machine.clone(), chunk.part, chunk.parts));
            }
            if !chunk.machine.is_empty() {
                machine.clone_from(&chunk.machine);
            }
            self.1.lock().unwrap().push(crate::proto::PageChunk {
                machine: chunk.machine,
                round: u32::MAX,
                at: chunk.at,
                data: chunk.data,
                zeros: chunk.zeros,
                over: String::new(),
                runs: chunk.runs,
                attempt: chunk.attempt,
                again: chunk.again,
            });
        }
        let sent_before = LASTS
            .lock()
            .unwrap()
            .iter()
            .filter(|(of, part, _)| *of == machine && *part == 0)
            .count();
        if machine.contains("lost-each-time") && sent_before > 1 {
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
        Ok(Response::new(crate::proto::LastReady {
            machine,
            ready_us: 1,
        }))
    }

    async fn run(
        &self,
        request: Request<crate::proto::RunRequest>,
    ) -> Result<Response<crate::proto::RunAnswer>, Status> {
        let crate::proto::RunRequest {
            machine,
            sends_again,
            ..
        } = request.into_inner();
        if (machine.contains("forgot-once") || machine.contains("lost-each-time")) && !sends_again {
            return Err(Status::failed_precondition(
                "the worker it moved from did not say it sends it again: it is not told it was lost",
            ));
        }
        if machine.contains("refused-then-lost") {
            let first = *REFUSED_SINCE
                .lock()
                .unwrap()
                .entry(machine.clone())
                .or_insert_with(Instant::now);
            if first.elapsed() < Duration::from_millis(1800) {
                return Err(Status::unavailable(
                    "this worker cannot run the machine yet",
                ));
            }
            if LOST.lock().unwrap().insert(machine.clone()) {
                return Err(Status::not_found(
                    "what was sent of it is not here any more: this worker started again",
                ));
            }
        }
        if machine.contains("forgot-always") && !RUNS_NOW.lock().unwrap().contains(&machine) {
            return Err(Status::not_found(
                "what was sent of it is not here any more: this worker started again",
            ));
        }
        if machine.contains("never-runs") && !RUNS_NOW.lock().unwrap().contains(&machine) {
            return Err(Status::unavailable("this worker cannot run the machine"));
        }
        if machine.contains("lost-each-time") {
            return Err(Status::not_found(
                "what was sent of it is not here any more: this worker started again",
            ));
        }
        if machine.contains("forgot-once") && LOST.lock().unwrap().insert(machine.clone()) {
            return Err(Status::not_found(
                "what was sent of it is not here any more: this worker started again",
            ));
        }
        let held = RUN_HELD.lock().unwrap().get(&machine).cloned();
        if let Some((told, released)) = held {
            told.cancel();
            released.cancelled().await;
        }
        Ok(Response::new(crate::proto::RunAnswer {
            machine,
            ran_us: 1,
            ..Default::default()
        }))
    }

    async fn carry(
        &self,
        request: Request<crate::proto::CarryRequest>,
    ) -> Result<Response<crate::proto::CarryAnswer>, Status> {
        let request = request.into_inner();
        carried::said(&request.machine, "carried");
        Ok(Response::new(crate::proto::CarryAnswer {
            machine: request.machine,
            carried_us: 1,
        }))
    }

    async fn pushed(
        &self,
        request: Request<crate::proto::PushedRequest>,
    ) -> Result<Response<crate::proto::PushedAnswer>, Status> {
        let request = request.into_inner();
        PUSHED.lock().unwrap().push(request.clone());
        if request.machine.starts_with("prepared-unhanded") && request.left.is_some() {
            return Err(Status::failed_precondition(
                "the disk is not read up to where it was let go",
            ));
        }
        PUSHED_AT
            .lock()
            .unwrap()
            .push((request.machine.clone(), Instant::now()));
        let late = request.machine.contains("pushed-")
            && request.left.is_none()
            && request.through > 0
            && ANSWERED_LATE
                .lock()
                .unwrap()
                .insert(request.machine.clone());
        let followed = match late {
            true => request.through.saturating_sub(SEGMENT_BEHIND),
            false => request.through,
        };
        Ok(Response::new(crate::proto::PushedAnswer {
            sequence: request.left.as_ref().map_or(0, |left| left.sequence),
            volume: request.volume,
            followed,
            ready: true,
        }))
    }
}
/// What the fake worker a machine moves to was asked of its connections and
/// its packets, per machine, in order.
mod carried {
    use std::sync::Mutex;

    static SAID: Mutex<Vec<(String, &'static str)>> = Mutex::new(Vec::new());

    pub fn said(machine: &str, what: &'static str) {
        SAID.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((machine.to_owned(), what));
    }

    pub fn of(machine: &str) -> Vec<&'static str> {
        SAID.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(of, _)| of == machine)
            .map(|(_, what)| *what)
            .collect()
    }
}

mod bounded;
mod brought;
mod calledoff;
mod coming;
mod disks;
mod fetched;
mod forgotten;
mod giving_up;
mod handover;
mod held;
mod hibernation;
mod lacking;
mod last;
mod layers;
mod let_go;
mod machines;
mod overtaken;
mod pages;
mod pool;
mod reaching;
mod rebooted;
mod redirect;
mod refused;
mod regions;
mod restarted;
mod runs;
mod services;
mod shown;
mod signed;
mod slowed;
mod stocking;
mod stood_in;
mod stopping;
mod straight;
mod switch;
mod taken_up;
mod waits;
mod way;

const MIB: u64 = 1 << 20;

#[derive(Default)]
struct Module {
    /// Reads a moving machine's memory region by region, as a worker that
    /// puts memory away does: through a reader made for a list of regions,
    /// which reads the pages as `paged`.
    by_region: bool,
    /// The regions each reader made region by region was made for.
    region_lists: Vec<Vec<(RegionName, u64, u64)>>,
    /// Called with the number of each ask of what was written, once it is
    /// answered, with no lock held.
    on_ask: Option<Box<dyn FnMut(usize) + Send>>,
    /// How many readers of a machine's memory were made.
    readers: usize,
    /// For each reader let go of, how many things the module had seen then.
    let_go: Vec<usize>,
    regions: BTreeMap<RegionName, (Vec<MemoryLayerName>, MemoryLayerName)>,
    layers: BTreeSet<MemoryLayerName>,
    counter: u64,
    written: Vec<u64>,
    pages: BTreeMap<(String, u64), Vec<u8>>,
    /// The memory each region is mapped into; removing the region takes the
    /// pages written there with it.
    mapped: BTreeMap<RegionName, String>,
    unmapped: Vec<String>,
    /// How long letting go of a machine's mapping takes, as unmapping many
    /// pages does.
    unmap_takes: Option<Duration>,
    /// How long removing a region, forgetting a layer or merging layers
    /// takes, as freeing a large layer's pages does; slept outside the
    /// module's own lock.
    gives_up_takes: Option<Duration>,
    /// Removing a region, forgetting a layer or merging layers waits, at
    /// most ten seconds, for this gate to open, and says whether it found it
    /// open.
    gives_up_gated: Option<Gate>,
    gives_up_found_open: Option<bool>,
    /// How long `held` takes after it has read its answer, as listing a big
    /// layer's runs does.
    held_takes: Option<Duration>,
    /// How many regions were removed and how many merges were made.
    removed: u64,
    merged: u64,
    /// A forget panics, once it has taken its time.
    forget_panics: bool,
    /// Layers whose forget fails.
    forget_fails: BTreeSet<MemoryLayerName>,
    in_use: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// A write at this place in the machine's memory waits until its gate is
    /// opened, as a write that faults its pages in slowly does.
    gated_write: Option<(u64, Gate)>,
    /// Runs of pages written since the module was last asked, as (start in
    /// the region, bytes); and runs written at the next freeze, as a writer
    /// on the host does while the machine is held still for it.
    pending: Vec<(u64, u64)>,
    at_freeze: Vec<(u64, u64)>,
    /// Runs written just before each ask, the first entry for the first ask.
    asks: std::collections::VecDeque<Vec<(u64, u64)>>,
    /// A run written while a round reads the machine's memory: the first read
    /// writes it, once.
    during_read: Vec<(u64, u64)>,
    /// What each region's own layer holds, as runs.
    own_holds: Vec<(u64, u64)>,
    /// What these layers hold, as runs, in place of `own_holds` for any of
    /// them that is a region's own and of nothing for any other.
    layer_holds: BTreeMap<MemoryLayerName, Vec<(u64, u64)>>,
    /// How the module answers what its regions are.
    listing: Listing,
    /// Layers `held` fails for, as an ask that fails does, whether or not the
    /// module has them.
    held_fails: BTreeSet<MemoryLayerName>,
    /// What the module was asked and what was read, in order.
    seen: Vec<Seen>,
    /// The ask for what was written, counted from 0, that fails as one whose
    /// copy to the caller fails: the marks it took are lost.
    failing_ask: Option<usize>,
    asked: usize,
}

/// How a fake host module answers what its regions are.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Listing {
    /// It lists them.
    #[default]
    Lists,
    /// It cannot list them, as a module of ABI 1 cannot.
    Cannot,
    /// The ask fails.
    Fails,
}

/// One thing the module was asked, or one read of the machine's memory.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Seen {
    Written(Vec<(u64, u64)>),
    WrittenFailed,
    Holds(Vec<(u64, u64)>),
    Read { at: u64, len: u64 },
}

/// A gate a test opens: whether it is open, and its waiters' wake-up.
type Gate = Arc<(Mutex<bool>, std::sync::Condvar)>;

#[derive(Default, Clone)]
struct FakeMemory(Arc<Mutex<Module>>);

/// The machine's memory read as zeros, where the first read also writes what
/// the module was told to write during a read.
struct WritesWhileRead(Arc<Mutex<Module>>);

impl crate::memory::PagesOut for WritesWhileRead {
    fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()> {
        into.fill(0);
        let mut module = self.0.lock().unwrap();
        module.seen.push(Seen::Read {
            at,
            len: into.len() as u64,
        });
        let written = std::mem::take(&mut module.during_read);
        module.pending.extend(written);
        Ok(())
    }
}

/// What a page of a machine's memory read region by region holds: bytes
/// that name where they are, none of them zero.
fn paged(at: u64, into: &mut [u8]) {
    for (i, byte) in into.iter_mut().enumerate() {
        *byte = (((at + i as u64) * 31 % 251) as u8) | 1;
    }
}

/// A reader of a machine's memory region by region (see `Module::by_region`).
struct ByRegion(Arc<Mutex<Module>>);

impl crate::memory::PagesOut for ByRegion {
    fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()> {
        paged(at, into);
        self.0.lock().unwrap().seen.push(Seen::Read {
            at,
            len: into.len() as u64,
        });
        Ok(())
    }
}

impl Drop for ByRegion {
    fn drop(&mut self) {
        let mut module = self.0.lock().unwrap();
        let seen = module.seen.len();
        module.let_go.push(seen);
    }
}

impl Drop for WritesWhileRead {
    fn drop(&mut self) {
        let mut module = self.0.lock().unwrap();
        let seen = module.seen.len();
        module.let_go.push(seen);
    }
}

impl FakeMemory {
    /// Takes as long as giving up is set to take, with no lock held.
    fn giving_up(&self) {
        let (takes, gate) = {
            let module = self.0.lock().unwrap();
            (module.gives_up_takes, module.gives_up_gated.clone())
        };
        if let Some(gate) = gate {
            let (open, opened) = &*gate;
            let found_open = *opened
                .wait_timeout_while(open.lock().unwrap(), Duration::from_secs(10), |open| !*open)
                .unwrap()
                .0;
            self.0.lock().unwrap().gives_up_found_open = Some(found_open);
        }
        if let Some(takes) = takes {
            std::thread::sleep(takes);
        }
    }
}

impl Memory for FakeMemory {
    fn create(
        &self,
        _: u64,
        over: &[MemoryLayerName],
        own: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        let mut module = self.0.lock().unwrap();
        if let Some(missing) = over.iter().find(|layer| !module.layers.contains(*layer)) {
            bail!("no such layer {missing}");
        }
        module.counter += 1;
        let name = RegionName::from(format!("region-{}", module.counter));
        module
            .regions
            .insert(name.clone(), (over.to_vec(), own.clone()));
        Ok(Made {
            name,
            under: over.to_vec(),
            own: own.clone(),
        })
    }

    fn map(&self, region: &RegionName, memory: &str, _: u64) -> anyhow::Result<()> {
        let mut module = self.0.lock().unwrap();
        match module.regions.contains_key(region) {
            true => {
                module.mapped.insert(region.clone(), memory.to_owned());
                Ok(())
            }
            false => bail!("no such region {region}"),
        }
    }

    fn freeze(&self, region: &RegionName, own: &MemoryLayerName) -> anyhow::Result<Made> {
        let mut module = self.0.lock().unwrap();
        let written = std::mem::take(&mut module.at_freeze);
        module.pending.extend(written);
        if module
            .regions
            .get(region)
            .is_some_and(|(under, _)| under.len() + 1 >= super::MOST_LAYERS)
        {
            return Err(std::io::Error::from_raw_os_error(libc::ENOSPC).into());
        }
        let (mut under, old) = module
            .regions
            .remove(region)
            .ok_or_else(|| anyhow!("no such region {region}"))?;
        module.layers.insert(old.clone());
        under.push(old);
        module
            .regions
            .insert(region.clone(), (under.clone(), own.clone()));
        Ok(Made {
            name: region.clone(),
            under,
            own: own.clone(),
        })
    }

    fn merge(
        &self,
        region: &RegionName,
        layers: &[MemoryLayerName],
        as_: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        self.giving_up();
        let mut module = self.0.lock().unwrap();
        let (under, own) = module
            .regions
            .get(region)
            .cloned()
            .ok_or_else(|| anyhow!("no such region {region}"))?;
        let at = under
            .windows(layers.len())
            .position(|window| window == layers)
            .ok_or_else(|| anyhow!("the layers do not lie one on the other in {region}"))?;
        let mut merged = under[..at].to_vec();
        merged.push(as_.clone());
        merged.extend_from_slice(&under[at + layers.len()..]);
        module.layers.insert(as_.clone());
        module.merged += 1;
        module
            .regions
            .insert(region.clone(), (merged.clone(), own.clone()));
        Ok(Made {
            name: region.clone(),
            under: merged,
            own,
        })
    }

    fn write(&self, memory: &str, at: u64, data: &[u8]) -> anyhow::Result<()> {
        let gate = self
            .0
            .lock()
            .unwrap()
            .gated_write
            .clone()
            .filter(|(gated, _)| *gated == at);
        if let Some((_, gate)) = gate {
            let (open, opened) = &*gate;
            let mut open = open.lock().unwrap();
            while !*open {
                open = opened.wait(open).unwrap();
            }
        }
        self.0
            .lock()
            .unwrap()
            .pages
            .insert((memory.to_owned(), at), data.to_vec());
        Ok(())
    }

    fn zero(&self, memory: &str, at: u64, len: u64) -> anyhow::Result<()> {
        self.0
            .lock()
            .unwrap()
            .pages
            .insert((memory.to_owned(), at), vec![0; usize::try_from(len)?]);
        Ok(())
    }

    fn unmap(&self, memory: &str) {
        let takes = self.0.lock().unwrap().unmap_takes;
        if let Some(takes) = takes {
            std::thread::sleep(takes);
        }
        self.0.lock().unwrap().unmapped.push(memory.to_owned());
    }

    fn receive(&self, layer: &MemoryLayerName, _: u64) -> anyhow::Result<crate::memory::Received> {
        let made = self.0.lock().unwrap().layers.insert(layer.clone());
        Ok(match made {
            true => crate::memory::Received::Made,
            false => crate::memory::Received::HeldAlready,
        })
    }

    fn remove(&self, region: &RegionName) -> anyhow::Result<Outcome> {
        self.giving_up();
        let mut module = self.0.lock().unwrap();
        if module.regions.contains_key(region)
            && module.in_use.as_ref().is_some_and(|in_use| in_use())
        {
            return Ok(Outcome::InUse);
        }
        Ok(match module.regions.remove(region) {
            Some(_) => {
                module.removed += 1;
                if let Some(memory) = module.mapped.remove(region) {
                    module.pages.retain(|(of, _), _| *of != memory);
                }
                Outcome::Done
            }
            None => Outcome::Missing,
        })
    }

    fn reader(&self, _: &str) -> anyhow::Result<Arc<dyn crate::memory::PagesOut>> {
        self.0.lock().unwrap().readers += 1;
        Ok(Arc::new(WritesWhileRead(Arc::clone(&self.0))))
    }

    fn reading(
        &self,
        memory: &str,
        regions: &[(RegionName, u64, u64)],
    ) -> anyhow::Result<Arc<dyn crate::memory::PagesOut>> {
        {
            let mut module = self.0.lock().unwrap();
            if module.by_region {
                module.readers += 1;
                module.region_lists.push(regions.to_vec());
                return Ok(Arc::new(ByRegion(Arc::clone(&self.0))));
            }
        }
        self.reader(memory)
    }

    fn reading_last(
        &self,
        memory: &str,
        regions: &[(RegionName, u64, u64)],
    ) -> anyhow::Result<Arc<dyn crate::memory::PagesOut>> {
        self.reading(memory, regions)
    }

    fn written(&self, _: &RegionName, _: u64) -> anyhow::Result<Vec<(u64, u64)>> {
        let mut module = self.0.lock().unwrap();
        let ask = module.asked;
        module.asked += 1;
        let written = module.asks.pop_front().unwrap_or_default();
        module.pending.extend(written);
        if module.failing_ask == Some(ask) {
            module.pending.clear();
            module.seen.push(Seen::WrittenFailed);
            return Err(std::io::Error::from_raw_os_error(libc::EFAULT).into());
        }
        let told = std::mem::take(&mut module.pending);
        module.seen.push(Seen::Written(told.clone()));
        let hook = module.on_ask.take();
        drop(module);
        if let Some(mut hook) = hook {
            hook(ask);
            self.0.lock().unwrap().on_ask = Some(hook);
        }
        Ok(told)
    }

    fn holds(&self, layer: &MemoryLayerName) -> anyhow::Result<Vec<(u64, u64)>> {
        let module = self.0.lock().unwrap();
        let mut module = module;
        let holds = match (
            module.layer_holds.get(layer),
            module.regions.values().any(|(_, own)| own == layer),
        ) {
            (Some(holds), _) => holds.clone(),
            (None, true) => module.own_holds.clone(),
            (None, false) => Vec::new(),
        };
        module.seen.push(Seen::Holds(holds.clone()));
        Ok(holds)
    }

    fn regions(&self) -> anyhow::Result<Option<Vec<(RegionName, MemoryLayerName)>>> {
        let module = self.0.lock().unwrap();
        match module.listing {
            Listing::Lists => {}
            Listing::Cannot => return Ok(None),
            Listing::Fails => {
                return Err(std::io::Error::from_raw_os_error(libc::EIO).into());
            }
        }
        Ok(Some(
            module
                .regions
                .iter()
                .map(|(region, (_, own))| (region.clone(), own.clone()))
                .collect(),
        ))
    }

    fn held(&self, layer: &MemoryLayerName) -> anyhow::Result<u64> {
        let (answer, takes) = {
            let mut module = self.0.lock().unwrap();
            let answer = if module.held_fails.contains(layer) {
                Err(anyhow!("the module was not asked about {layer}: EIO"))
            } else if !module.layers.contains(layer)
                && !module.regions.values().any(|(_, own)| own == layer)
            {
                Err(anyhow!("no such layer of memory {layer}"))
            } else {
                Ok(match module.written.is_empty() {
                    true => 0,
                    false => module.written.remove(0),
                })
            };
            (answer, module.held_takes)
        };
        if let Some(takes) = takes {
            std::thread::sleep(takes);
        }
        answer
    }

    fn forget(&self, layer: &MemoryLayerName) -> anyhow::Result<Outcome> {
        self.giving_up();
        assert!(
            !self.0.lock().unwrap().forget_panics,
            "the forget of {layer} panics"
        );
        if self.0.lock().unwrap().forget_fails.contains(layer) {
            anyhow::bail!("the module cannot forget {layer}");
        }
        let mut module = self.0.lock().unwrap();
        let used = module
            .regions
            .values()
            .any(|(under, _)| under.contains(layer));
        Ok(match (used, module.layers.contains(layer)) {
            (true, _) => Outcome::InUse,
            (false, true) => {
                module.layers.remove(layer);
                Outcome::Done
            }
            (false, false) => Outcome::Missing,
        })
    }
}

#[derive(Default)]
struct Held {
    holding: Option<(machine::Machine, i32)>,
    taken_with_state: bool,
    taken_state: Option<Vec<u8>>,
    did: Vec<Did>,
    ran: bool,
    held_taps: Vec<String>,
    boots: u64,
    called_not_running: usize,
    resumed_not_paused: usize,
    /// How the machine was built ahead in this vmm, with its memory.
    prepared: Option<(vmm::AsBuilt, Option<String>)>,
    /// The state the machine built ahead was given.
    restored: Option<Vec<u8>>,
    /// The blocks the vmm says it cannot get back.
    lost: Vec<String>,
    /// The devices the vmm says its machine left needing a reset.
    reset: Vec<String>,
    /// How the vmm says its machine is built, when it says.
    built: Option<vmm::AsBuilt>,
    /// How many times its machine's state was saved.
    saves: usize,
    /// The shares its machine's processors were told to run, in order.
    throttles: Vec<f64>,
    /// Whether it refuses to let its machine's processors run freely again.
    refuses_freeing: bool,
    /// How many times it was ordered to pause its machine.
    pauses: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Did {
    Began {
        nets: Vec<String>,
        mounts: Vec<String>,
    },
    Plugged(String),
    Unplugged(String),
    Resized {
        cpus: u32,
        memory: u64,
    },
}

type Begun = Arc<Mutex<Vec<init::BeginRequest>>>;

#[derive(Clone, Default)]
struct FakeVmm(
    Arc<Mutex<Held>>,
    Begun,
    Silent,
    Stops,
    StopTakes,
    PowerButtons,
    Starts,
    Option<Arc<States>>,
    Arc<FakeAssets>,
    /// The vmm does not say that it holds a machine built ahead, as a vmm of
    /// a build before.
    Arc<std::sync::atomic::AtomicBool>,
);

/// The assets the stand-in vmms show: the ones this worker makes from its
/// own files, which a test may change as a new build would, and for each
/// machine the ones it was saved on, which a vmm carries it on over only
/// when it has the very same.
#[derive(Default)]
struct FakeAssets {
    own: Mutex<String>,
    saved_on: Mutex<BTreeMap<String, String>>,
    shown: Mutex<BTreeMap<String, String>>,
    /// Machines whose vmm cannot say what assets they see.
    unsayable: Mutex<BTreeSet<String>>,
    /// Where the vmms keep assets by name, when a test has them build a
    /// machine ahead only over assets they have, as the real one does.
    cache: Mutex<Option<PathBuf>>,
}

impl FakeAssets {
    fn own(&self) -> String {
        let own = self.own.lock().unwrap();
        match own.is_empty() {
            true => "a".repeat(64),
            false => own.clone(),
        }
    }
}

/// The states the stand-in vmms saved, when they are strict as the real one
/// is: each save of a machine is a state of its own, known bytes that name
/// the machine and the save, and a vmm takes a machine from a state only when
/// it is the last one saved of that machine, or, for a machine never saved,
/// one saved of another that it starts from a point of.
#[derive(Default)]
struct States {
    saved: Mutex<BTreeMap<String, Vec<Vec<u8>>>>,
    restored: Mutex<Vec<(String, Vec<u8>)>>,
    ran: Mutex<BTreeSet<String>>,
    saves_left: Mutex<BTreeMap<String, usize>>,
}

const STATE_BYTES: usize = 32 << 10;

impl States {
    /// The state of `machine` as a save gives it: the same bytes while the
    /// machine has not run since its last save, new ones once it has.
    fn save(&self, machine: &str) -> Result<Vec<u8>, Status> {
        if let Some(left) = self.saves_left.lock().unwrap().get_mut(machine) {
            match left.checked_sub(1) {
                Some(fewer) => *left = fewer,
                None => return Err(Status::unavailable("the vmm cannot save the machine now")),
            }
        }
        let ran = self.ran.lock().unwrap().remove(machine);
        let mut saved = self.saved.lock().unwrap();
        let of = saved.entry(machine.to_owned()).or_default();
        if !ran && let Some(last) = of.last() {
            return Ok(last.clone());
        }
        let named = format!("the state of {machine}, save {} ", of.len() + 1);
        let bytes: Vec<u8> = named.bytes().cycle().take(STATE_BYTES).collect();
        of.push(bytes.clone());
        Ok(bytes)
    }

    fn running(&self, machine: &str) {
        self.ran.lock().unwrap().insert(machine.to_owned());
    }

    /// Lets the vmm save `machine` only `saves` more times.
    fn saves_left(&self, machine: &str, saves: usize) {
        self.saves_left
            .lock()
            .unwrap()
            .insert(machine.to_owned(), saves);
    }

    fn restore(&self, machine: &str, state: &[u8]) -> Result<(), Status> {
        let last = self
            .saved
            .lock()
            .unwrap()
            .get(machine)
            .and_then(|saved| saved.last().cloned());
        let started_from_a_point = last.is_none()
            && self
                .saved
                .lock()
                .unwrap()
                .values()
                .any(|saved| saved.iter().any(|one| one == state));
        if last.as_deref() != Some(state) && !started_from_a_point {
            return Err(Status::failed_precondition(format!(
                "the state cannot be read: it is not a state a vmm saved ({} bytes for {machine})",
                state.len()
            )));
        }
        self.restored
            .lock()
            .unwrap()
            .push((machine.to_owned(), state.to_vec()));
        Ok(())
    }

    fn last(&self, machine: &str) -> Option<Vec<u8>> {
        self.saved
            .lock()
            .unwrap()
            .get(machine)
            .and_then(|saved| saved.last().cloned())
    }

    fn restored_of(&self, machine: &str) -> Vec<Vec<u8>> {
        self.restored
            .lock()
            .unwrap()
            .iter()
            .filter(|(of, _)| of == machine)
            .map(|(_, state)| state.clone())
            .collect()
    }
}

/// Whether the stand-in vmms refuse to start their machine or to resume it,
/// and how many starts they were asked for.
#[derive(Default)]
struct StartsOf {
    refusing: std::sync::atomic::AtomicBool,
    refusing_resume: std::sync::atomic::AtomicBool,
    asked: std::sync::atomic::AtomicUsize,
    /// The vmms are of a build that cannot be built ahead for a machine.
    old: std::sync::atomic::AtomicBool,
    /// A vmm built ahead refuses the state it is given as one of a machine
    /// built otherwise.
    unfit: std::sync::atomic::AtomicBool,
    gate: overtaken::Gate,
    /// How many of the next calls asking a vmm that holds a machine what it
    /// holds fail as a broken channel would, while the vmm lives on.
    holding_fails: std::sync::atomic::AtomicUsize,
    /// How many times any vmm was asked what it holds.
    holdings: std::sync::atomic::AtomicUsize,
}

type Starts = Arc<StartsOf>;

type Stops = Arc<Mutex<Vec<f64>>>;

type StopTakes = Arc<Mutex<Duration>>;

type PowerButtons = Arc<Mutex<Vec<Option<f64>>>>;

type Silent = Arc<std::sync::atomic::AtomicBool>;

impl FakeVmm {
    fn busy(&self) -> Result<Response<vmm::Busy>, Status> {
        let held = self.0.lock().unwrap();
        let (machine, phase) = held
            .holding
            .clone()
            .ok_or_else(|| Status::failed_precondition("this vmm has no machine"))?;
        Ok(Response::new(vmm::Busy {
            holding: Some(machine),
            phase,
            boots: held.boots,
            lost: held.lost.clone(),
            reset: held.reset.clone(),
            built: held
                .built
                .clone()
                .or_else(|| held.prepared.as_ref().map(|(built, _)| built.clone()))
                .map(Box::new),
            prepared: held.prepared.is_some()
                && held.restored.is_none()
                && !self.9.load(std::sync::atomic::Ordering::SeqCst),
        }))
    }

    fn ran_strictly(&self) {
        let machine = self
            .0
            .lock()
            .unwrap()
            .holding
            .as_ref()
            .map(|(machine, _)| machine.id.clone());
        if let (Some(states), Some(machine)) = (&self.7, machine) {
            states.running(&machine);
        }
    }

    fn to(&self, phase: machine::Phase) -> Result<Response<vmm::Busy>, Status> {
        if let Some((_, now)) = &mut self.0.lock().unwrap().holding {
            *now = phase.into();
        }
        self.busy()
    }
}

#[tonic::async_trait]
impl Vmm for FakeVmm {
    async fn throttle(
        &self,
        request: Request<vmm::ThrottleRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        let share = request.into_inner().share;
        let mut held = self.0.lock().unwrap();
        held.throttles.push(share);
        if share >= 1.0 && held.refuses_freeing {
            return Err(Status::unavailable("this vmm does not answer"));
        }
        drop(held);
        self.busy()
    }

    async fn hold(
        &self,
        request: Request<vmm::HoldRequest>,
    ) -> Result<Response<vmm::Spare>, Status> {
        let taps = request.into_inner().taps;
        if taps
            .iter()
            .any(|tap| HOLD_REFUSED.lock().unwrap().contains(tap))
        {
            return Err(Status::unavailable("this vmm holds no taps"));
        }
        self.0.lock().unwrap().held_taps = taps;
        Ok(Response::new(vmm::Spare {}))
    }

    async fn holding(
        &self,
        _: Request<vmm::HoldingRequest>,
    ) -> Result<Response<vmm::HoldingAnswer>, Status> {
        self.6.gate.pass(overtaken::Step::Holding).await;
        let silenced = self
            .0
            .lock()
            .unwrap()
            .holding
            .as_ref()
            .is_some_and(|(machine, _)| PAUSE_REPLY_LOST.lock().unwrap().contains(&machine.id));
        if silenced {
            return Err(Status::unavailable("this vmm says nothing now"));
        }
        self.6
            .holdings
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.0.lock().unwrap().holding.is_some()
            && self
                .6
                .holding_fails
                .try_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |left| left.checked_sub(1),
                )
                .is_ok()
        {
            return Err(Status::unavailable("transport error"));
        }
        let holding = match self.busy() {
            Ok(busy) => vmm::holding_answer::Holding::Busy(Box::new(busy.into_inner())),
            Err(_) => vmm::holding_answer::Holding::Spare(vmm::Spare {}),
        };
        Ok(Response::new(vmm::HoldingAnswer {
            holding: Some(holding),
        }))
    }

    async fn take(
        &self,
        request: Request<vmm::TakeRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        let request = request.into_inner();
        {
            let mut held = self.0.lock().unwrap();
            if held.holding.is_some() {
                return Err(Status::failed_precondition(
                    "this vmm already has a machine",
                ));
            }
            held.taken_with_state = request
                .fittings
                .as_ref()
                .is_some_and(|fittings| fittings.state.is_some());
            held.taken_state = request
                .fittings
                .as_ref()
                .and_then(|fittings| fittings.state.as_ref())
                .map(|state| state.bytes.clone());
            let machine = request
                .machine
                .as_ref()
                .map(|machine| machine.id.clone())
                .unwrap_or_default();
            let own = self.8.own();
            let taken_on = request
                .fittings
                .as_ref()
                .filter(|fittings| fittings.state.is_some())
                .and_then(|_| self.8.saved_on.lock().unwrap().get(&machine).cloned());
            let shown = match taken_on {
                None => own,
                Some(taken) => {
                    let handed = request
                        .fittings
                        .as_ref()
                        .and_then(|fittings| fittings.seen.as_ref())
                        .map(|seen| seen.assets.clone());
                    match handed {
                        Some(handed) if handed == taken => handed,
                        None if own == taken => own,
                        handed => {
                            return Err(virtax_program::failure(
                                tonic::Code::FailedPrecondition,
                                "the state was taken on other assets",
                                "virtax.vmm.OtherAssets",
                                &vmm::OtherAssets {
                                    taken,
                                    handed: Some(handed.unwrap_or(own)),
                                },
                            ));
                        }
                    }
                }
            };
            self.8.shown.lock().unwrap().insert(machine, shown);
            if let Some(states) = &self.7 {
                let machine = request
                    .machine
                    .as_ref()
                    .map(|machine| machine.id.clone())
                    .unwrap_or_default();
                if let Some(state) = request
                    .fittings
                    .as_ref()
                    .and_then(|fittings| fittings.state.as_ref())
                {
                    states.restore(&machine, &state.bytes)?;
                }
            }
            held.holding = Some((
                request.machine.unwrap_or_default(),
                machine::Phase::Stopped.into(),
            ));
        }
        self.6.gate.pass(overtaken::Step::Take).await;
        self.busy()
    }

    async fn prepare(
        &self,
        request: Request<vmm::PrepareRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        if self.6.old.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Status::unimplemented("this vmm builds no machine ahead"));
        }
        let request = request.into_inner();
        {
            let held = self.0.lock().unwrap();
            if held.holding.is_some() {
                return Err(Status::failed_precondition(
                    "this vmm already has a machine",
                ));
            }
            if let Some(cache) = self.8.cache.lock().unwrap().clone()
                && let Some(taken) = request
                    .built
                    .as_ref()
                    .and_then(|built| built.assets.clone())
                && taken != self.8.own()
                && !cache.join("seen").join(format!("{taken}.assets")).exists()
            {
                return Err(virtax_program::failure(
                    tonic::Code::FailedPrecondition,
                    "the state was taken on other assets",
                    "virtax.vmm.OtherAssets",
                    &vmm::OtherAssets {
                        taken,
                        handed: Some(self.8.own()),
                    },
                ));
            }
        }
        self.6.gate.pass(overtaken::Step::Prepare).await;
        {
            let mut held = self.0.lock().unwrap();
            held.prepared = Some((
                request.built.unwrap_or_default(),
                request
                    .fittings
                    .as_ref()
                    .and_then(|fittings| fittings.memory.clone()),
            ));
            held.holding = Some((
                request.machine.unwrap_or_default(),
                machine::Phase::Stopped.into(),
            ));
        }
        self.busy()
    }

    async fn restore(
        &self,
        request: Request<vmm::RestoreRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        let request = request.into_inner();
        {
            let mut held = self.0.lock().unwrap();
            let Some((built, _)) = held.prepared.clone() else {
                return Err(Status::failed_precondition("this vmm has no machine"));
            };
            if self.6.unfit.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(virtax_program::failure(
                    tonic::Code::FailedPrecondition,
                    "the state is of a machine built otherwise than the one prepared",
                    "virtax.vmm.NotAsBuilt",
                    &vmm::NotAsBuilt {
                        prepared: Some(built),
                    },
                ));
            }
            held.restored = Some(request.state);
        }
        match request.paused {
            Some(true) => self.to(machine::Phase::Paused),
            Some(false) | None => {
                self.0.lock().unwrap().ran = true;
                self.ran_strictly();
                self.to(machine::Phase::Running)
            }
        }
    }

    async fn start(
        &self,
        request: Request<vmm::StartRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        self.6.gate.pass(overtaken::Step::Start).await;
        self.6
            .asked
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.6.refusing.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Status::failed_precondition(
                "the state cannot be read: it is not a state a vmm saved",
            ));
        }
        match request.into_inner().paused {
            Some(true) => self.to(machine::Phase::Paused),
            Some(false) | None => {
                self.0.lock().unwrap().ran = true;
                self.ran_strictly();
                self.to(machine::Phase::Running)
            }
        }
    }

    async fn stop(
        &self,
        request: Request<vmm::StopRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        self.5.lock().unwrap().push(request.into_inner().grace);
        self.to(machine::Phase::Stopped)
    }

    async fn pause(&self, _: Request<vmm::PauseRequest>) -> Result<Response<vmm::Busy>, Status> {
        self.0.lock().unwrap().pauses += 1;
        let paused = self.to(machine::Phase::Paused);
        let lost = self
            .0
            .lock()
            .unwrap()
            .holding
            .as_ref()
            .map(|(machine, _)| machine.id.clone())
            .filter(|machine| {
                machine.contains("pause-reply-lost")
                    && RESUME_REPLY_LOST.lock().unwrap().contains(machine)
            });
        if let Some(machine) = lost {
            PAUSE_REPLY_LOST.lock().unwrap().insert(machine);
            return Err(Status::unavailable("the answer was lost on the way"));
        }
        paused
    }

    async fn resume(&self, _: Request<vmm::ResumeRequest>) -> Result<Response<vmm::Busy>, Status> {
        if self
            .6
            .refusing_resume
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Status::failed_precondition(
                "the machine cannot start: block boot cannot be had back",
            ));
        }
        {
            let mut held = self.0.lock().unwrap();
            if held
                .holding
                .as_ref()
                .is_some_and(|(_, phase)| *phase != i32::from(machine::Phase::Paused))
            {
                held.resumed_not_paused += 1;
                return Err(Status::failed_precondition("the machine is not paused"));
            }
        }
        self.0.lock().unwrap().ran = true;
        self.ran_strictly();
        let resumed = self.to(machine::Phase::Running);
        let lost = self
            .0
            .lock()
            .unwrap()
            .holding
            .as_ref()
            .map(|(machine, _)| machine.id.clone())
            .filter(|machine| machine.contains("resume-reply-lost"));
        if let Some(machine) = lost {
            RESUME_REPLY_LOST.lock().unwrap().insert(machine);
            return Err(Status::unavailable("the answer was lost on the way"));
        }
        resumed
    }

    async fn seen(&self, _: Request<vmm::SeenRequest>) -> Result<Response<vmm::Seen>, Status> {
        let machine = self
            .0
            .lock()
            .unwrap()
            .holding
            .as_ref()
            .map(|(machine, _)| machine.id.clone())
            .ok_or_else(|| Status::failed_precondition("this vmm has no machine"))?;
        if self.8.unsayable.lock().unwrap().contains(&machine) {
            return Err(Status::unavailable("the assets cannot be read now"));
        }
        let assets = self
            .8
            .shown
            .lock()
            .unwrap()
            .get(&machine)
            .cloned()
            .ok_or_else(|| {
                virtax_program::failure(
                    tonic::Code::FailedPrecondition,
                    "the machine was given no assets",
                    "virtax.vmm.NoAssets",
                    &vmm::NoAssets {},
                )
            })?;
        let directory = std::env::temp_dir().join("virtax-fake-seen");
        let file = directory.join(format!("{assets}.assets"));
        if !file.exists() {
            std::fs::create_dir_all(&directory)
                .map_err(|error| Status::internal(error.to_string()))?;
            std::fs::write(&file, format!("the assets {assets}\n").repeat(100))
                .map_err(|error| Status::internal(error.to_string()))?;
        }
        Ok(Response::new(vmm::Seen {
            file: file.display().to_string(),
            assets,
        }))
    }

    async fn save(&self, _: Request<vmm::SaveRequest>) -> Result<Response<vmm::Saved>, Status> {
        {
            let mut held = self.0.lock().unwrap();
            held.saves += 1;
            if held
                .holding
                .as_ref()
                .is_some_and(|(machine, _)| machine.id.starts_with("prepared-lost"))
            {
                held.lost = vec![String::from("root")];
            }
        }
        if let Some((machine, _)) = &self.0.lock().unwrap().holding
            && let Some(shown) = self.8.shown.lock().unwrap().get(&machine.id)
        {
            self.8
                .saved_on
                .lock()
                .unwrap()
                .insert(machine.id.clone(), shown.clone());
        }
        let bytes = match &self.7 {
            Some(states) => {
                let machine = self
                    .0
                    .lock()
                    .unwrap()
                    .holding
                    .as_ref()
                    .map(|(machine, _)| machine.id.clone())
                    .ok_or_else(|| Status::failed_precondition("this vmm has no machine"))?;
                states.save(&machine)?
            }
            None => vec![7, 7, 7],
        };
        Ok(Response::new(vmm::Saved { bytes }))
    }

    async fn plug(
        &self,
        request: Request<vmm::PlugRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        {
            let mut held = self.0.lock().unwrap();
            let (machine, phase) = held
                .holding
                .as_mut()
                .ok_or_else(|| Status::failed_precondition("this vmm has no machine"))?;
            if *phase != i32::from(machine::Phase::Running) {
                return Err(Status::failed_precondition("the machine does not run"));
            }
            let name = match request.into_inner().plug {
                Some(vmm::plug_request::Plug::Block(vmm::PlugBlock {
                    block: Some(block), ..
                })) => {
                    let name = block.name.clone();
                    machine.blocks.push(block);
                    name
                }
                Some(vmm::plug_request::Plug::Net(vmm::PlugNet { net: Some(net), .. })) => {
                    let name = net.name.clone();
                    machine.nets.push(net);
                    name
                }
                _ => return Err(Status::invalid_argument("nothing to plug")),
            };
            held.did.push(Did::Plugged(name));
        }
        self.busy()
    }

    async fn resize(
        &self,
        request: Request<vmm::ResizeRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        {
            let mut held = self.0.lock().unwrap();
            let (machine, phase) = held
                .holding
                .as_mut()
                .ok_or_else(|| Status::failed_precondition("this vmm has no machine"))?;
            if *phase != i32::from(machine::Phase::Running) {
                return Err(Status::failed_precondition("the machine does not run"));
            }
            let request = request.into_inner();
            let most = machine.most.unwrap_or_default();
            let cpus = request.cpus.unwrap_or(machine.cpus);
            let memory = request.memory.unwrap_or(machine.memory);
            if cpus > most.cpus || memory > most.memory {
                return Err(Status::failed_precondition(
                    "over what the machine can reach",
                ));
            }
            machine.cpus = cpus;
            machine.memory = memory;
            held.did.push(Did::Resized { cpus, memory });
        }
        self.busy()
    }

    async fn unplug(
        &self,
        request: Request<vmm::UnplugRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        {
            let mut held = self.0.lock().unwrap();
            let (machine, phase) = held
                .holding
                .as_mut()
                .ok_or_else(|| Status::failed_precondition("this vmm has no machine"))?;
            if *phase != i32::from(machine::Phase::Running) {
                return Err(Status::failed_precondition("the machine does not run"));
            }
            let name = match request.into_inner().unplug {
                Some(vmm::unplug_request::Unplug::Block(name)) => {
                    machine.blocks.retain(|block| block.name != name);
                    name
                }
                Some(vmm::unplug_request::Unplug::Net(name)) => {
                    machine.nets.retain(|net| net.name != name);
                    name
                }
                None => return Err(Status::invalid_argument("nothing to unplug")),
            };
            held.did.push(Did::Unplugged(name));
        }
        self.busy()
    }

    async fn call(
        &self,
        request: Request<Streaming<vmm::CallRequest>>,
    ) -> Result<Response<tonic::codegen::BoxStream<vmm::Characters>>, Status> {
        let running = self
            .0
            .lock()
            .unwrap()
            .holding
            .as_ref()
            .map(|(_, phase)| *phase)
            == Some(machine::Phase::Running.into());
        if !running {
            self.0.lock().unwrap().called_not_running += 1;
            return Err(Status::failed_precondition("the machine does not run"));
        }
        if self.2.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Status::unavailable("init does not answer yet"));
        }
        let said = request
            .into_inner()
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("init is asked nothing"))?;
        if said.method == "/virtax.init.Init/Stop" {
            let stop = init::StopRequest::decode(said.said.unwrap_or_default().bytes.as_slice())
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            self.3.lock().unwrap().push(stop.grace);
            let takes = *self.4.lock().unwrap();
            tokio::time::sleep(takes).await;
            let answer = init::StopAnswer { stopped: true };
            return Ok(Response::new(Box::pin(tokio_stream::iter([Ok(
                vmm::Characters {
                    bytes: answer.encode_to_vec(),
                },
            )]))));
        }
        let said = Some(said)
            .filter(|said| said.method == "/virtax.init.Init/Begin")
            .and_then(|said| said.said)
            .ok_or_else(|| Status::invalid_argument("init is asked nothing it knows"))?;
        let begun = init::BeginRequest::decode(said.bytes.as_slice())
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let answer = init::BeginAnswer {
            began: begun.machine.clone(),
            unset: Vec::new(),
        };
        self.0.lock().unwrap().did.push(Did::Began {
            nets: begun.nets.iter().map(|net| net.net.clone()).collect(),
            mounts: begun
                .mounts
                .iter()
                .map(|mount| mount.block.clone())
                .collect(),
        });
        self.1.lock().unwrap().push(begun);
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(
            vmm::Characters {
                bytes: answer.encode_to_vec(),
            },
        )]))))
    }
}

#[derive(Clone, Default)]
struct FakeProcesses {
    running: Arc<Mutex<BTreeMap<PathBuf, (CancellationToken, FakeVmm)>>>,
    begun: Begun,
    silent: Silent,
    stops: Stops,
    stop_takes: StopTakes,
    power_buttons: PowerButtons,
    starts: Starts,
    states: Option<Arc<States>>,
    assets: Arc<FakeAssets>,
    /// Its vmms do not say that they hold a machine built ahead.
    prepared_unsaid: Arc<std::sync::atomic::AtomicBool>,
    serving: Option<tokio::runtime::Handle>,
    ended_within: Arc<Mutex<Vec<Duration>>>,
    taps: Arc<Mutex<BTreeSet<String>>>,
    /// How many taps it was asked to make.
    taps_made: Arc<std::sync::atomic::AtomicUsize>,
}

impl FakeProcesses {
    /// How many times the vmm of `machine` was asked to resume it while it
    /// was not paused, which a vmm refuses.
    fn resumed_not_paused(&self, machine: &str) -> usize {
        self.running
            .lock()
            .unwrap()
            .values()
            .map(|(_, vmm)| vmm.0.lock().unwrap())
            .filter(|held| {
                held.holding
                    .as_ref()
                    .is_some_and(|(holding, _)| holding.id == machine)
            })
            .map(|held| held.resumed_not_paused)
            .sum()
    }

    /// How many calls into init the vmm of `machine` refused because the
    /// machine did not run.
    fn called_not_running(&self, machine: &str) -> usize {
        self.running
            .lock()
            .unwrap()
            .values()
            .map(|(_, vmm)| vmm.0.lock().unwrap())
            .filter(|held| {
                held.holding
                    .as_ref()
                    .is_some_and(|(holding, _)| holding.id == machine)
            })
            .map(|held| held.called_not_running)
            .sum()
    }

    fn count(&self) -> usize {
        self.running.lock().unwrap().len()
    }

    /// The shares the vmm of `machine` was told its processors run, in order.
    fn throttles(&self, machine: &str) -> Vec<f64> {
        self.running
            .lock()
            .unwrap()
            .values()
            .map(|(_, vmm)| vmm.0.lock().unwrap())
            .filter(|held| {
                held.holding
                    .as_ref()
                    .is_some_and(|(holding, _)| holding.id == machine)
            })
            .flat_map(|held| held.throttles.clone())
            .collect()
    }

    fn ran(&self) -> usize {
        self.running
            .lock()
            .unwrap()
            .values()
            .filter(|(_, vmm)| vmm.0.lock().unwrap().ran)
            .count()
    }

    /// The states the vmms took their machines with.
    fn taken_states(&self) -> Vec<Vec<u8>> {
        self.running
            .lock()
            .unwrap()
            .values()
            .filter_map(|(_, vmm)| vmm.0.lock().unwrap().taken_state.clone())
            .collect()
    }

    fn taken_with_state(&self) -> usize {
        self.running
            .lock()
            .unwrap()
            .values()
            .filter(|(_, vmm)| vmm.0.lock().unwrap().taken_with_state)
            .count()
    }
}

impl Processes for FakeProcesses {
    fn assets(&self) -> PathBuf {
        self.assets
            .cache
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| std::env::temp_dir().join("virtax-fake-assets"))
    }

    fn make_tap(&self, tap: &str) -> anyhow::Result<()> {
        self.taps_made
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.taps.lock().unwrap().insert(tap.to_owned());
        Ok(())
    }

    fn remove_tap(&self, tap: &str) {
        self.taps.lock().unwrap().remove(tap);
    }

    fn has_tap(&self, tap: &str) -> bool {
        self.taps.lock().unwrap().contains(tap)
    }

    fn spawn(&self, socket: &Path) -> anyhow::Result<()> {
        let stop = CancellationToken::new();
        let vmm = FakeVmm(
            Arc::default(),
            self.begun.clone(),
            self.silent.clone(),
            self.stops.clone(),
            self.stop_takes.clone(),
            self.power_buttons.clone(),
            self.starts.clone(),
            self.states.clone(),
            self.assets.clone(),
            self.prepared_unsaid.clone(),
        );
        self.running
            .lock()
            .unwrap()
            .insert(socket.to_owned(), (stop.clone(), vmm.clone()));
        let at = socket.to_owned();
        let serving = self
            .serving
            .clone()
            .unwrap_or_else(tokio::runtime::Handle::current);
        serving.spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(VmmServer::new(vmm)),
                &at,
                stop,
            )
            .await
        });
        Ok(())
    }

    async fn end(&self, socket: &Path, within: Duration) -> anyhow::Result<()> {
        self.ended_within.lock().unwrap().push(within);
        let ended = self.running.lock().unwrap().remove(socket);
        if let Some((stop, _)) = ended {
            stop.cancel();
            while socket.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
struct FakeStorage {
    cluster: Arc<Local>,
    kept: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    here: Arc<Mutex<Here>>,
    lives: Arc<Mutex<BTreeMap<String, String>>>,
}

#[derive(Default)]
struct Here {
    local: Vec<wire::AnyLayer>,
    forgotten: Vec<wire::AnyLayer>,
    /// How many Forget orders came.
    forget_orders: usize,
    dropped: Vec<String>,
    released: Vec<String>,
    /// Volumes the storage server says are let go as they are, told to every
    /// worker that talks to it, as a storage server tells a worker started
    /// again what it holds.
    released_on_connect: Vec<String>,
    /// Volumes told followed to every worker that opens the link, as a
    /// storage server that ran on through the worker's restart tells them.
    followed_on_connect: Vec<String>,
    /// Volumes warmed after an order to stop following them.
    warmed_unfollowed: Vec<String>,
    /// The logs kept for a worker following them, as ordered: volume, live
    /// layer, from where.
    kept_logs: Vec<(String, String, u64)>,
    /// Is of a build before KeepLog: it does not say it keeps logs.
    old_build: bool,
    /// Volumes warmed or taken over held, not resumed nor let go since: told
    /// held again to a worker that talks to it anew.
    held: BTreeSet<String>,
    /// Volumes warmed, in order: those warmed more often than dropped are
    /// told warm to every worker that talks to it, as a storage server tells
    /// a worker started again.
    warmed: Vec<String>,
    /// The disk orders of a move, in the order given: what, and of which
    /// volume.
    disks: Vec<(&'static str, String)>,
    /// The places each read on up to a point was given, as the worker that
    /// writes the disk named them.
    followed_with: Vec<Vec<(String, u64)>>,
    grown: Vec<(String, u64)>,
    warming_slowly: BTreeSet<String>,
    bringing_slowly: bool,
    saving_slowly: bool,
    brings: Vec<String>,
    fetches: Vec<String>,
    freezes: usize,
    dropping_slowly: bool,
    keeping_fails: bool,
    keeping_nothing: bool,
    saving_fails: bool,
    freezing_fails: bool,
    refused_freezes: usize,
    refused_keeps: usize,
    unanswered_keeps: usize,
    saves: usize,
    freezing_slowly: bool,
    /// How many Freeze and Bring orders came.
    freeze_orders: usize,
    bring_orders: usize,
    /// Ends every conversation with the worker at once when notified, as
    /// the storage server's process ending does: what it was carrying out
    /// is never answered.
    restart: Arc<tokio::sync::Notify>,
    /// The store this fake says it has, and whether it is new to it.
    store: Option<(String, bool)>,
    /// The KnownStore orders that came: the store, and the volumes named.
    known: Vec<(String, Vec<String>)>,
    /// The volumes it does not serve, with their live layers: told on every
    /// link and at each KnownStore, and a warm of one fails.
    behind: BTreeMap<String, String>,
    seen: BTreeMap<String, wire::Seen>,
    fetched_seen: usize,
}

type Told = Result<wire::TalkAnswer, Status>;

fn told(told: wire::told::Told) -> Told {
    Ok(wire::TalkAnswer {
        said: Some(wire::talk_answer::Said::Told(wire::Told {
            told: Some(told),
        })),
    })
}

fn whole(layer: wire::any_layer::Kind) -> Told {
    told(wire::told::Told::Whole(wire::TellWhole {
        layer: Some(wire::AnyLayer { kind: Some(layer) }),
        of: None,
    }))
}

impl FakeStorage {
    /// Whether the answer to `order` is held back until a test lets it go.
    fn slow(&self, order: &wire::ordered::Order) -> bool {
        use wire::ordered::Order as O;
        let here = self.here.lock().unwrap();
        match order {
            O::Warm(warm) => here.warming_slowly.contains(&warm.volume),
            O::Save(_) => here.saving_slowly,
            O::Freeze(_) => here.freezing_slowly,
            O::Drop(_) => here.dropping_slowly,
            O::Bring(_) => here.bringing_slowly,
            O::Release(release) if release.volume.starts_with("prepared-late") => !here
                .disks
                .iter()
                .any(|(what, volume)| *what == "resume" && *volume == release.volume),
            _ => false,
        }
    }

    fn answer(&self, order: wire::ordered::Order) -> Vec<Told> {
        use wire::ordered::Order as O;
        if let O::Warm(warm) = &order
            && let Some(live) = self.here.lock().unwrap().behind.get(&warm.volume).cloned()
        {
            return vec![told(wire::told::Told::Failed(wire::TellFailed {
                order: Some(wire::Ordered {
                    order: Some(order.clone()),
                    trace: None,
                }),
                why: format!(
                    "the live layer {live} of volume {} is not in this worker's local store, which is new to its storage server: it is not served here",
                    warm.volume
                ),
                ..Default::default()
            }))];
        }
        match order {
            O::Warm(warm) => {
                {
                    let mut here = self.here.lock().unwrap();
                    if here
                        .disks
                        .iter()
                        .any(|(what, of)| *what == "unfollow" && *of == warm.volume)
                    {
                        here.warmed_unfollowed.push(warm.volume.clone());
                    }
                    here.warmed.push(warm.volume.clone());
                    if warm.until_resumed {
                        here.held.insert(warm.volume.clone());
                    }
                }
                if let Some(live) = self
                    .cluster
                    .state()
                    .volumes
                    .get(&VolumeName::from(warm.volume.as_str()))
                    .and_then(|volume| volume.live.clone())
                {
                    self.lives
                        .lock()
                        .unwrap()
                        .insert(warm.volume.clone(), live.0);
                }
                let live = self
                    .lives
                    .lock()
                    .unwrap()
                    .get(&warm.volume)
                    .cloned()
                    .unwrap_or_default();
                vec![told(wire::told::Told::Warm(wire::TellWarm {
                    held: warm.until_resumed,
                    volume: warm.volume,
                    live,
                }))]
            }
            O::Release(release) if release.volume.starts_with("prepared-unknown") => {
                vec![told(wire::told::Told::Failed(wire::TellFailed {
                    order: Some(wire::Ordered {
                        order: None,
                        trace: None,
                    }),
                    why: String::from("an order of no kind"),
                    ..Default::default()
                }))]
            }
            O::Release(release) if release.volume.starts_with("prepared-serving") => {
                vec![told(wire::told::Told::Failed(wire::TellFailed {
                    order: Some(wire::Ordered {
                        order: Some(O::Release(release.clone())),
                        trace: None,
                    }),
                    why: format!(
                        "volume {} still takes requests: 1 of its queues run, and it is let go only once its vmm has stopped them",
                        release.volume
                    ),
                    ..Default::default()
                }))]
            }
            O::Release(release) if release.volume.starts_with("prepared-unreleased") => {
                vec![told(wire::told::Told::Failed(wire::TellFailed {
                    order: Some(wire::Ordered {
                        order: Some(O::Release(release.clone())),
                        trace: None,
                    }),
                    why: String::from("this storage server cannot let a volume go as it is"),
                    ..Default::default()
                }))]
            }
            O::Release(release) => {
                self.here
                    .lock()
                    .unwrap()
                    .released
                    .push(release.volume.clone());
                let live = self
                    .cluster
                    .state()
                    .volumes
                    .get(&VolumeName::from(release.volume.as_str()))
                    .and_then(|volume| volume.live.clone())
                    .map(|live| live.0)
                    .unwrap_or_default();
                let told_where = release.volume.starts_with("prepared-told");
                // Two places the cluster holds for the live layer by this
                // worker: the storage server names the first, and the second
                // too unless the volume's name says one is not its own.
                let mut held = Vec::new();
                if release.volume.contains("-places-") {
                    let layer = crate::state::AnyLayer::Disk(LayerName::from(live.as_str()));
                    for at in 0..2 {
                        let placed = self
                            .cluster
                            .change(|state| state.grant(&layer, &"worker-0".into()))
                            .expect("the stand-in keeps its state")
                            .expect("a place for the live layer");
                        if at == 0 || !release.volume.contains("-places-one-unnamed") {
                            held.push(wire::Segment {
                                on: placed.on.0.clone(),
                                at: placed.at,
                                r#use: None,
                            });
                        }
                    }
                }
                vec![told(wire::told::Told::Released(wire::TellReleased {
                    volume: release.volume,
                    live,
                    end: if told_where { 9 * 4096 } else { 0 },
                    sequence: if told_where { 7 } else { 0 },
                    held,
                    newest_slot: told_where.then_some(1),
                    newest_at: told_where.then_some(4096),
                }))]
            }
            O::Resume(resume) => {
                self.here.lock().unwrap().held.remove(&resume.volume);
                self.here
                    .lock()
                    .unwrap()
                    .disks
                    .push(("resume", resume.volume.clone()));
                vec![told(wire::told::Told::Resumed(wire::TellResumed {
                    volume: resume.volume,
                }))]
            }
            O::GiveUp(give_up) => {
                self.here.lock().unwrap().held.remove(&give_up.volume);
                self.here
                    .lock()
                    .unwrap()
                    .disks
                    .push(("give up", give_up.volume.clone()));
                vec![told(wire::told::Told::Dropped(wire::TellDropped {
                    volume: give_up.volume,
                }))]
            }
            O::Follow(follow) => {
                self.here
                    .lock()
                    .unwrap()
                    .disks
                    .push(("follow", follow.volume.clone()));
                vec![told(wire::told::Told::Followed(wire::TellFollowed {
                    volume: follow.volume,
                    at: 0,
                    sequence: 0,
                    ready: true,
                }))]
            }
            O::FollowTo(follow) => {
                let mut here = self.here.lock().unwrap();
                here.disks.push(("follow to", follow.volume.clone()));
                here.followed_with.push(
                    follow
                        .held
                        .iter()
                        .map(|segment| (segment.on.clone(), segment.at))
                        .collect(),
                );
                drop(here);
                vec![told(wire::told::Told::Followed(wire::TellFollowed {
                    volume: follow.volume,
                    at: follow.through,
                    sequence: 0,
                    ready: true,
                }))]
            }
            O::TakeOver(take) => {
                if take.until_resumed {
                    self.here.lock().unwrap().held.insert(take.volume.clone());
                }
                self.here
                    .lock()
                    .unwrap()
                    .disks
                    .push(("take over", take.volume.clone()));
                let live = self
                    .cluster
                    .state()
                    .volumes
                    .get(&VolumeName::from(take.volume.as_str()))
                    .and_then(|volume| volume.live.clone())
                    .map(|live| live.0)
                    .unwrap_or_default();
                vec![told(wire::told::Told::Warm(wire::TellWarm {
                    volume: take.volume,
                    live,
                    held: take.until_resumed,
                }))]
            }
            O::Unfollow(unfollow) => {
                self.here
                    .lock()
                    .unwrap()
                    .disks
                    .push(("unfollow", unfollow.volume));
                Vec::new()
            }
            O::KeepLog(keep) => {
                let mut here = self.here.lock().unwrap();
                here.kept_logs.push((keep.volume, keep.live, keep.from));
                match here.old_build {
                    // A server of a build before reads the order as one of
                    // no kind, and says so with no order in what failed.
                    true => vec![told(wire::told::Told::Failed(wire::TellFailed {
                        order: Some(wire::Ordered {
                            order: None,
                            trace: None,
                        }),
                        why: String::from("an order of no kind"),
                        takes_writes: false,
                    }))],
                    false => Vec::new(),
                }
            }
            O::Drop(drop) => {
                self.here.lock().unwrap().held.remove(&drop.volume);
                self.here.lock().unwrap().dropped.push(drop.volume.clone());
                vec![told(wire::told::Told::Dropped(wire::TellDropped {
                    volume: drop.volume,
                }))]
            }
            O::Keep(_) if self.here.lock().unwrap().unanswered_keeps > 0 => {
                self.here.lock().unwrap().unanswered_keeps -= 1;
                Vec::new()
            }
            O::Keep(keep) if self.here.lock().unwrap().keeping_fails => {
                vec![told(wire::told::Told::Failed(wire::TellFailed {
                    order: Some(wire::Ordered {
                        order: Some(O::Keep(keep.clone())),
                        trace: None,
                    }),
                    why: format!("no such point {}", keep.point),
                    ..Default::default()
                }))]
            }
            O::Keep(keep)
                if !self
                    .cluster
                    .state()
                    .points
                    .get(&PointId::from(keep.point.as_str()))
                    .is_some_and(|point| point.taken.is_some()) =>
            {
                self.here.lock().unwrap().refused_keeps += 1;
                vec![told(wire::told::Told::Failed(wire::TellFailed {
                    order: Some(wire::Ordered {
                        order: Some(O::Keep(keep.clone())),
                        trace: None,
                    }),
                    why: format!("no such point {}", keep.point),
                    ..Default::default()
                }))]
            }
            O::Keep(keep) => {
                if let Some(seen) = keep.seen.clone() {
                    self.here
                        .lock()
                        .unwrap()
                        .seen
                        .insert(keep.point.clone(), seen);
                }
                let nothing = self.here.lock().unwrap().keeping_nothing;
                let state = match nothing {
                    true => Vec::new(),
                    false => keep.state,
                };
                self.kept.lock().unwrap().insert(keep.point.clone(), state);
                vec![told(wire::told::Told::Kept(wire::TellKept {
                    point: keep.point,
                    of: None,
                }))]
            }
            O::Fetch(fetch) => {
                self.here.lock().unwrap().fetches.push(fetch.point.clone());
                let state = self.kept.lock().unwrap().get(&fetch.point).cloned();
                let seen = match fetch.seen {
                    true => {
                        let mut here = self.here.lock().unwrap();
                        here.fetched_seen += 1;
                        here.seen.get(&fetch.point).cloned()
                    }
                    false => None,
                };
                state
                    .map(|state| {
                        told(wire::told::Told::Fetched(wire::TellFetched {
                            point: fetch.point,
                            state,
                            seen,
                        }))
                    })
                    .into_iter()
                    .collect()
            }
            O::Freeze(freeze) if self.here.lock().unwrap().freezing_fails => {
                self.here.lock().unwrap().refused_freezes += 1;
                vec![told(wire::told::Told::Failed(wire::TellFailed {
                    order: Some(wire::Ordered {
                        order: Some(O::Freeze(freeze)),
                        trace: None,
                    }),
                    why: String::from("the layer is already a layer on this worker"),
                    ..Default::default()
                }))]
            }
            O::Freeze(freeze) => {
                self.here.lock().unwrap().freezes += 1;
                let old = self
                    .lives
                    .lock()
                    .unwrap()
                    .insert(freeze.volume.clone(), freeze.live.clone())
                    .map(LayerName::from)
                    .or_else(|| {
                        self.cluster
                            .state()
                            .volumes
                            .get(&VolumeName::from(freeze.volume.as_str()))
                            .and_then(|volume| volume.live.clone())
                    });
                let mut said = vec![told(wire::told::Told::Frozen(wire::TellFrozen {
                    volume: freeze.volume,
                    live: freeze.live,
                }))];
                said.extend(old.map(|layer| whole(wire::any_layer::Kind::Disk(layer.0))));
                said
            }
            O::Save(save) if self.here.lock().unwrap().saving_fails => {
                vec![told(wire::told::Told::Failed(wire::TellFailed {
                    order: Some(wire::Ordered {
                        order: Some(O::Save(save)),
                        trace: None,
                    }),
                    why: String::from("the pool has no room"),
                    ..Default::default()
                }))]
            }
            O::Save(save) => vec![whole(wire::any_layer::Kind::Memory(save.layer))],
            O::Bring(bring) => {
                self.here
                    .lock()
                    .unwrap()
                    .brings
                    .extend(bring.layers.iter().cloned());
                bring
                    .layers
                    .into_iter()
                    .map(|layer| told(wire::told::Told::Here(wire::TellHere { layer })))
                    .collect()
            }
            O::Forget(forget) => {
                let mut here = self.here.lock().unwrap();
                here.local.retain(|layer| !forget.layers.contains(layer));
                here.forgotten.extend(forget.layers);
                here.forget_orders += 1;
                vec![]
            }
            O::Local(wire::OrderLocal {}) => vec![self.local()],
            O::Grow(grow) => {
                self.here
                    .lock()
                    .unwrap()
                    .grown
                    .push((grow.volume, grow.size));
                vec![]
            }
            O::KnownStore(known) => {
                let mut here = self.here.lock().unwrap();
                here.known.push((known.store, known.volumes));
                if let Some(store) = here.store.as_mut() {
                    store.1 = false;
                }
                here.behind
                    .iter()
                    .map(|(volume, live)| {
                        told(wire::told::Told::Behind(wire::TellBehind {
                            volume: volume.clone(),
                            live: live.clone(),
                        }))
                    })
                    .collect()
            }
        }
    }

    fn local(&self) -> Told {
        told(wire::told::Told::Local(wire::TellLocal {
            layers: self.here.lock().unwrap().local.clone(),
            holds_until_resumed: true,
        }))
    }
}

#[tonic::async_trait]
impl StorageLink for FakeStorage {
    async fn talk(
        &self,
        request: Request<Streaming<wire::TalkRequest>>,
    ) -> Result<Response<tonic::codegen::BoxStream<wire::TalkAnswer>>, Status> {
        let mut from_worker = request.into_inner();
        let (saying, said) = mpsc::channel(64);
        let storage = self.clone();
        saying
            .send(storage.local())
            .await
            .map_err(|_| Status::internal("the fake storage server cannot talk"))?;
        let old_build = storage.here.lock().unwrap().old_build;
        let (store, behind) = {
            let here = storage.here.lock().unwrap();
            (here.store.clone(), here.behind.clone())
        };
        for (volume, live) in behind {
            saying
                .send(told(wire::told::Told::Behind(wire::TellBehind {
                    volume,
                    live,
                })))
                .await
                .map_err(|_| Status::internal("the fake storage server cannot talk"))?;
        }
        saying
            .send(told(wire::told::Told::Sizes(wire::TellSizes {
                pools: Vec::new(),
                keeps_logs: !old_build,
                store: store.as_ref().map(|(id, _)| id.clone()).unwrap_or_default(),
                fresh: store.is_some_and(|(_, fresh)| fresh),
                answers_known_store: false,
            })))
            .await
            .map_err(|_| Status::internal("the fake storage server cannot talk"))?;
        let released = storage.here.lock().unwrap().released_on_connect.clone();
        for volume in released {
            let live = storage
                .cluster
                .state()
                .volumes
                .get(&VolumeName::from(volume.as_str()))
                .and_then(|found| found.live.clone())
                .map(|live| live.0)
                .unwrap_or_default();
            saying
                .send(told(wire::told::Told::Released(wire::TellReleased {
                    volume,
                    live,
                    ..Default::default()
                })))
                .await
                .map_err(|_| Status::internal("the fake storage server cannot talk"))?;
        }
        let followed = storage.here.lock().unwrap().followed_on_connect.clone();
        for volume in followed {
            saying
                .send(told(wire::told::Told::Followed(wire::TellFollowed {
                    volume,
                    at: 0,
                    sequence: 0,
                    ready: true,
                })))
                .await
                .map_err(|_| Status::internal("the fake storage server cannot talk"))?;
        }
        let warm: Vec<String> = {
            let here = storage.here.lock().unwrap();
            let mut warm: Vec<String> = here
                .warmed
                .iter()
                .filter(|volume| {
                    let warmed = here.warmed.iter().filter(|each| each == volume).count();
                    let dropped = here.dropped.iter().filter(|each| each == volume).count();
                    warmed > dropped
                })
                .cloned()
                .collect();
            warm.sort();
            warm.dedup();
            warm
        };
        for volume in warm {
            let live = storage
                .lives
                .lock()
                .unwrap()
                .get(&volume)
                .cloned()
                .unwrap_or_default();
            let held = storage.here.lock().unwrap().held.contains(&volume);
            saying
                .send(told(wire::told::Told::Warm(wire::TellWarm {
                    volume,
                    live,
                    held,
                })))
                .await
                .map_err(|_| Status::internal("the fake storage server cannot talk"))?;
        }
        {
            let (storage, saying) = (storage.clone(), saying.clone());
            tokio::spawn(async move {
                let mut written: BTreeMap<String, u64> = BTreeMap::new();
                loop {
                    let lives: Vec<(String, String)> = storage
                        .lives
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|(volume, _)| volume.contains("pushed-"))
                        .map(|(volume, live)| (volume.clone(), live.clone()))
                        .collect();
                    for (volume, live) in lives {
                        let through = match written.get(&volume) {
                            None => PUSHED_FIRST,
                            Some(before) if volume.contains("pushed-steady") => {
                                before + PUSHED_STEP
                            }
                            Some(_) => continue,
                        };
                        written.insert(volume, through);
                        let pushed = told(wire::told::Told::Pushed(wire::TellPushed {
                            layer: live,
                            through,
                            end: through,
                        }));
                        if saying.send(pushed).await.is_err() {
                            return;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            });
        }
        tokio::spawn(async move {
            while let Ok(Some(message)) = from_worker.message().await {
                if let Some(wire::talk_request::FromWorker::Ordered(wire::Ordered {
                    order: Some(order),
                    ..
                })) = message.from_worker
                {
                    match &order {
                        wire::ordered::Order::Save(_) => storage.here.lock().unwrap().saves += 1,
                        wire::ordered::Order::Freeze(_) => {
                            storage.here.lock().unwrap().freeze_orders += 1;
                        }
                        wire::ordered::Order::Bring(_) => {
                            storage.here.lock().unwrap().bring_orders += 1;
                        }
                        _ => {}
                    }
                    if storage.slow(&order) {
                        let (storage, saying) = (storage.clone(), saying.clone());
                        tokio::spawn(async move {
                            while storage.slow(&order) {
                                tokio::time::sleep(Duration::from_millis(20)).await;
                            }
                            for answer in storage.answer(order) {
                                let _ = saying.send(answer).await;
                            }
                        });
                        continue;
                    }
                    for answer in storage.answer(order) {
                        if saying.send(answer).await.is_err() {
                            return;
                        }
                    }
                }
            }
        });
        let restart = self.here.lock().unwrap().restart.clone();
        let (out, outward) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut said = said;
            let ended = restart.notified();
            tokio::pin!(ended);
            ended.as_mut().enable();
            loop {
                tokio::select! {
                    () = &mut ended => return,
                    message = said.recv() => match message {
                        Some(message) => {
                            if out.send(message).await.is_err() {
                                return;
                            }
                        }
                        None => return,
                    },
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(outward))))
    }
}

struct FakeMaker;

impl Maker for FakeMaker {
    fn resolve(&self, _: &Image) -> anyhow::Result<ImageDigest> {
        bail!("no such image")
    }

    fn readability(
        &self,
        _: &LayerName,
        _: &[crate::state::Placed],
    ) -> anyhow::Result<Readability> {
        Ok(Readability::Readable)
    }

    fn make(
        &self,
        source: &Source,
        layer: &LayerName,
        hooks: Arc<dyn Hooks>,
    ) -> anyhow::Result<MadeDisk> {
        match source {
            Source::Empty { size } => {
                for _ in 0..2 {
                    hooks.grant(layer)?;
                }
                hooks.whole(layer);
                Ok(MadeDisk {
                    size: *size,
                    says: None,
                })
            }
            Source::Image { .. } | Source::Url { .. } => bail!("no such image"),
        }
    }
}

/// Starts the fake storage server again: every conversation with it ends at
/// once, and what it was carrying out is never answered.
fn restart_storage(here: &Mutex<Here>) {
    let restart = here.lock().unwrap().restart.clone();
    restart.notify_waiters();
}

fn nets() -> crate::inside::Nets {
    crate::inside::Nets {
        gateway: "10.64.0.1".parse().unwrap(),
        largest: 1450,
    }
}

async fn want(local: &Local, request: Want) -> Vec<String> {
    crate::control::answer(local, request)
        .await
        .unwrap_or_else(|error| panic!("{error:#}"))
}

fn until(on: Awaited) -> Want {
    Want::Wait { on, seconds: 10 }
}

fn phase_of(machine: &str, phase: Phase) -> Want {
    until(Awaited::Phase {
        machine: machine.into(),
        phase,
    })
}

#[tokio::test]
async fn the_worker_creates_captures_carries_on_hibernates_wakes_and_removes_machines() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || {
                State::new(
                    64 * MIB,
                    vec![Stretch {
                        on: "pool".into(),
                        from: 0,
                        to: 1 << 30,
                    }],
                )
            },
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let storage = FakeStorage {
        cluster: local.clone(),
        kept: Arc::default(),
        here: Arc::default(),
        lives: Arc::default(),
    };
    let serving = {
        let (at, stop) = (link_at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let memory = FakeMemory::default();
    let processes = Arc::new(FakeProcesses::default());
    let sockets = Sockets::default();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(memory.clone()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: sockets.clone(),
        maker: Some(Arc::new(FakeMaker)),
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));

    want(
        &local,
        Want::Make {
            volume: "base".into(),
            wanted: Wanted::Url {
                url: "https://nowhere".into(),
            },
        },
    )
    .await;
    want(
        &local,
        until(Awaited::Made {
            volume: "base".into(),
        }),
    )
    .await;
    assert!(local.state().failed.contains_key(&VolumeName::from("base")));
    want(
        &local,
        Want::Make {
            volume: "m.root".into(),
            wanted: Wanted::Empty { size: 64 * MIB },
        },
    )
    .await;
    want(
        &local,
        until(Awaited::Made {
            volume: "m.root".into(),
        }),
    )
    .await;
    let state = local.state();
    let made = &state.volumes[&VolumeName::from("m.root")];
    assert_eq!(made.frozen.len(), 1);
    assert!(made.live.is_some());
    let image = &state.layers[&made.frozen[0]];
    assert!(image.is_whole());
    assert_eq!(image.segments.len(), 2);
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::<Net>::new(),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Running)).await;
    assert!(sockets.read().unwrap().contains_key(&MachineId::from("m")));
    let first = local.state().machines[&MachineId::from("m")]
        .regions
        .clone();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].layers.len(), 1);

    want(
        &local,
        Want::Capture {
            machine: "m".into(),
            point: "p".into(),
        },
    )
    .await;
    want(&local, until(Awaited::Ready { point: "p".into() })).await;
    let state = local.state();
    let taken = state.points[&PointId::from("p")].taken.clone().unwrap();
    assert_eq!(taken.memory[0].layers, first[0].layers);
    assert_eq!(taken.state, Saved(vec![7, 7, 7]));
    let m = &state.machines[&MachineId::from("m")];
    assert_eq!(m.phase, Phase::Running);
    assert_eq!(m.regions[0].layers.len(), 2);

    want(
        &local,
        Want::CarryOn {
            point: "p".into(),
            machine: "n".into(),
        },
    )
    .await;
    want(&local, phase_of("n", Phase::Running)).await;
    assert_eq!(processes.taken_with_state(), 1);
    let n = local.state().machines[&MachineId::from("n")]
        .regions
        .clone();
    assert_eq!(n[0].layers[0], first[0].layers[0]);

    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Hibernated)).await;
    assert!(!sockets.read().unwrap().contains_key(&MachineId::from("m")));
    assert_eq!(local.state().machines[&MachineId::from("m")].on, None);

    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Running,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Running)).await;
    assert_eq!(processes.taken_with_state(), 2);
    assert!(
        local
            .state()
            .points
            .values()
            .all(|point| point.kept == Kept::ForCallers)
    );

    for machine in ["m", "n"] {
        want(
            &local,
            Want::Remove {
                machine: machine.into(),
            },
        )
        .await;
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while !sockets.read().unwrap().is_empty() || !memory.0.lock().unwrap().regions.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker gives up what the removed machines had");
    assert_eq!(processes.count(), 1);

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[tokio::test]
async fn a_restarted_worker_finds_its_machines_and_spare_vmms_again() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let serving_stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            serving_stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let memory = FakeMemory::default();
    let processes = Arc::new(FakeProcesses::default());
    let start = |sockets: Sockets| {
        Worker::new(Parts {
            cluster: local.clone(),
            link: Link::open(link_at.clone(), local.clone()),
            memory: Arc::new(memory.clone()),
            processes: processes.clone(),
            paths: Paths {
                vmm: "virtax-vmm".into(),
                vmms: directory.path().join("vmm"),
                blocks: directory.path().join("blocks.sock"),
                held: directory.path().join("held.json"),
                taps: "vx".into(),
            },
            spare: 2,
            sockets,
            maker: None,
            network: None,
            nets: nets(),
        })
        .unwrap()
    };
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    let stop = CancellationToken::new();
    let working = tokio::spawn(start(Sockets::default()).work(stop.clone()));
    want(&local, phase_of("m", Phase::Running)).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while processes.count() < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("two spare vmms beside the machine's");
    stop.cancel();
    working.await.unwrap().unwrap();
    assert_eq!(processes.count(), 3);

    let sockets = Sockets::default();
    let stop = CancellationToken::new();
    let working = tokio::spawn(start(sockets.clone()).work(stop.clone()));
    tokio::time::timeout(Duration::from_secs(10), async {
        while !sockets.read().unwrap().contains_key(&MachineId::from("m")) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine is found again");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(processes.count(), 3);
    assert_eq!(memory.0.lock().unwrap().regions.len(), 1);
    assert_eq!(
        processes.throttles("m"),
        vec![1.0],
        "a machine found again is let run freely, as a worker that stopped mid-move may have left it slowed"
    );

    want(
        &local,
        Want::Remove {
            machine: "m".into(),
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !memory.0.lock().unwrap().regions.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the region is given up");
    assert_eq!(processes.count(), 2);
    stop.cancel();
    working.await.unwrap().unwrap();
    serving_stop.cancel();
    let _ = serving.await;
}

const DIGEST: &str = "sha256:a3ed95caeb02ffe68cdd9fd84406680ae93d633cb16422d00e8a7c22955b46d4";

#[derive(Default)]
struct CountingMaker {
    resolved: std::sync::atomic::AtomicUsize,
    made: Mutex<Vec<(Source, LayerName)>>,
    unreadable: Option<String>,
    patient: bool,
}

impl CountingMaker {
    fn resolved(&self) -> usize {
        self.resolved.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn made(&self) -> Vec<(Source, LayerName)> {
        self.made.lock().unwrap().clone()
    }
}

impl Maker for CountingMaker {
    fn resolve(&self, _: &Image) -> anyhow::Result<ImageDigest> {
        self.resolved
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(DIGEST.into())
    }

    fn make(
        &self,
        source: &Source,
        layer: &LayerName,
        hooks: Arc<dyn Hooks>,
    ) -> anyhow::Result<MadeDisk> {
        self.made
            .lock()
            .unwrap()
            .push((source.clone(), layer.clone()));
        loop {
            match hooks.grant(layer) {
                Err(crate::state::Refused::PoolFull) if self.patient => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                granted => {
                    granted?;
                    break;
                }
            }
        }
        hooks.whole(layer);
        Ok(MadeDisk {
            size: 1 << 30,
            says: None,
        })
    }

    fn readability(
        &self,
        _: &LayerName,
        _: &[crate::state::Placed],
    ) -> anyhow::Result<Readability> {
        Ok(match &self.unreadable {
            Some(why) => Readability::Unreadable { why: why.clone() },
            None => Readability::Readable,
        })
    }
}

struct Recorded {
    local: Local,
    registered: Mutex<Vec<Change>>,
    full: std::sync::atomic::AtomicBool,
}

impl Cluster for Recorded {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn state(&self) -> Arc<State> {
        self.local.state()
    }

    fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.local.changes()
    }

    fn position(&self) -> u64 {
        self.local.position()
    }

    fn register(&self, change: Change) {
        self.registered.lock().unwrap().push(change.clone());
        self.local.register(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.registered.lock().unwrap().push(change.clone());
        self.local.decide(change).await
    }

    async fn switch(
        &self,
        switch: crate::state::Switch,
        by: std::time::Instant,
    ) -> Result<u64, crate::cluster::Unswitched> {
        self.local.switch(switch, by).await
    }

    async fn grant(
        &self,
        layer: &crate::state::AnyLayer,
    ) -> Result<crate::state::Placed, crate::state::Refused> {
        if self.full.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(crate::state::Refused::PoolFull);
        }
        self.local.grant(layer).await
    }

    async fn usage(&self, usage: virtax_cluster::Usage) {
        self.local.usage(usage).await;
    }
}

fn recorded(directory: &Path) -> Arc<Recorded> {
    Arc::new(Recorded {
        local: Local::open("worker-0".into(), directory.join("record.json"), || {
            State::new(
                64 * MIB,
                vec![Stretch {
                    on: "pool".into(),
                    from: 0,
                    to: 1 << 30,
                }],
            )
        })
        .unwrap(),
        registered: Mutex::new(Vec::new()),
        full: std::sync::atomic::AtomicBool::new(false),
    })
}

fn maker_worker(
    directory: &Path,
    cluster: Arc<Recorded>,
    maker: Arc<CountingMaker>,
) -> Worker<Recorded, FakeProcesses> {
    Worker::new(Parts {
        cluster: cluster.clone(),
        link: Link::open(directory.join("nobody.sock"), cluster),
        memory: Arc::new(FakeMemory::default()),
        processes: Arc::new(FakeProcesses::default()),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.join("vmm"),
            blocks: directory.join("blocks.sock"),
            held: directory.join("held.json"),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: Some(maker),
        network: None,
        nets: nets(),
    })
    .unwrap()
}

#[tokio::test]
async fn a_worker_does_not_start_on_an_empty_held_json_and_says_which_file() {
    let directory = tempfile::tempdir().unwrap();
    let held = directory.path().join("held.json");
    std::fs::write(&held, b"").unwrap();
    let cluster = recorded(directory.path());
    let refused = Worker::new(Parts {
        cluster: cluster.clone(),
        link: Link::open(directory.path().join("nobody.sock"), cluster),
        memory: Arc::new(FakeMemory::default()),
        processes: Arc::new(FakeProcesses::default()),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: held.clone(),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .err()
    .expect("a worker started on an empty held.json");
    assert!(
        format!("{refused:#}").contains(&format!(
            "{} does not read as what this worker holds",
            held.display()
        )),
        "{refused:#}"
    );
}

/// What may be written in a held-still window besides held.json and the
/// record of the regions left over, unsynced: arriving.json, synced there by
/// ruling, and the stand-in cluster's record, which the switch's agreement
/// writes.
pub(super) fn allowed_in_a_window(held: &std::path::Path) -> Vec<std::path::PathBuf> {
    vec![
        super::arriving_path(held),
        held.with_file_name("record.json"),
    ]
}

/// Whether `file` was put in place, or removed, in one of `windows`.
pub(super) fn wrote_in_a_window(
    windows: &[Vec<durable::recording::Step>],
    file: &std::path::Path,
) -> bool {
    windows.iter().flatten().any(|step| match step {
        durable::recording::Step::Rename(_, to) => to == file,
        durable::recording::Step::Remove(path) => path == file,
        _ => false,
    })
}

async fn until_state(cluster: &Recorded, done: impl Fn(&State) -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !done(&cluster.state()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the state changes");
}

fn alpine() -> Image {
    Image {
        image: "alpine".into(),
        size: 0,
        credentials: None,
    }
}

#[tokio::test]
async fn an_image_is_resolved_first_and_made_from_its_digest_once_the_state_says_so() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = recorded(directory.path());
    let maker = Arc::new(CountingMaker::default());
    let mut worker = maker_worker(directory.path(), cluster.clone(), maker.clone());
    let disk = VolumeName::from("dsk_a");
    cluster
        .local
        .change(|state| state.make(disk.clone(), Wanted::Image(alpine()), "worker-0".into()))
        .unwrap()
        .unwrap();
    let unresolved = cluster.state();

    worker.make_disks(&unresolved);
    until_state(&cluster, |state| {
        matches!(&state.making[&disk].step, Step::Make { .. })
    })
    .await;
    worker.make_disks(&unresolved);

    assert_eq!(maker.resolved(), 1);
    assert!(maker.made().is_empty());
    assert_eq!(
        cluster.registered.lock().unwrap().as_slice(),
        [Change::Resolved {
            disk: disk.clone(),
            digest: DIGEST.into(),
        }]
    );

    let resolved = cluster.state();
    let Step::Make { layer, .. } = &resolved.making[&disk].step else {
        panic!("the disk is made once it is resolved");
    };
    worker.make_disks(&resolved);
    until_state(&cluster, |state| state.volumes.contains_key(&disk)).await;
    worker.make_disks(&resolved);
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(maker.resolved(), 1);
    assert_eq!(
        maker.made(),
        [(
            Source::Image {
                image: alpine(),
                digest: DIGEST.into(),
            },
            layer.clone()
        )]
    );
    assert_eq!(
        cluster.state().volumes[&disk].frozen,
        std::slice::from_ref(layer)
    );
    assert_eq!(cluster.state().volumes[&disk].size, 1 << 30);
}

#[tokio::test]
async fn a_disk_that_waits_for_another_to_make_its_layer_is_neither_resolved_nor_made() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = recorded(directory.path());
    let maker = Arc::new(CountingMaker::default());
    let mut worker = maker_worker(directory.path(), cluster.clone(), maker.clone());
    let mut state = State::clone(&cluster.state());
    state.making.insert(
        "dsk_b".into(),
        crate::state::Making {
            on: "worker-0".into(),
            step: Step::Wait,
        },
    );

    worker.make_disks(&state);
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(maker.resolved(), 0);
    assert!(maker.made().is_empty());
    assert!(cluster.registered.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_layer_left_half_made_or_whole_without_a_size_fails_its_disk_and_is_not_made_again() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = recorded(directory.path());
    let maker = Arc::new(CountingMaker::default());
    let mut worker = maker_worker(directory.path(), cluster.clone(), maker.clone());
    let mut state = State::clone(&cluster.state());
    for (disk, before) in [("dsk_half", Before::Half), ("dsk_whole", Before::Unsized)] {
        state.making.insert(
            disk.into(),
            crate::state::Making {
                on: "worker-0".into(),
                step: Step::Make {
                    source: Source::Image {
                        image: alpine(),
                        digest: DIGEST.into(),
                    },
                    layer: format!("image-{disk}-1").as_str().into(),
                    before,
                },
            },
        );
    }

    worker.make_disks(&state);
    worker.make_disks(&state);

    assert!(maker.made().is_empty());
    let failed: Vec<VolumeName> = cluster
        .registered
        .lock()
        .unwrap()
        .iter()
        .map(|change| match change {
            Change::DiskFailed { disk, .. } => disk.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(failed, [VolumeName::from("dsk_half"), "dsk_whole".into()]);
}

#[tokio::test]
async fn an_image_layer_the_pool_cannot_read_is_reported_unreadable_and_others_are_not() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = recorded(directory.path());
    let maker = Arc::new(CountingMaker {
        unreadable: Some("two segments are its Map segment 0".into()),
        ..Default::default()
    });
    let worker = maker_worker(directory.path(), cluster.clone(), maker);
    cluster
        .local
        .change(|state| {
            for (layer, whole) in [("image-a-1", true), ("image-b-1", false), ("base", true)] {
                state.layers.insert(
                    layer.into(),
                    crate::state::Layer {
                        is: crate::state::LayerIs::Frozen { whole },
                        segments: Vec::new(),
                    },
                );
            }
            state.images = ["image-a-1".into(), "image-b-1".into()].into();
            for (volume, over) in [
                ("dsk_a", "image-a-1"),
                ("dsk_b", "image-b-1"),
                ("dsk_c", "base"),
            ] {
                state
                    .add_volume(volume.into(), 1 << 30, &[over.into()])
                    .unwrap();
            }
        })
        .unwrap();

    worker
        .shared
        .find_unreadable(&["dsk_a".into(), "dsk_b".into(), "dsk_c".into()])
        .await;

    assert_eq!(
        cluster.registered.lock().unwrap().as_slice(),
        [Change::Unreadable {
            layer: "image-a-1".into(),
            why: "two segments are its Map segment 0".into(),
        }]
    );
}

fn begin_of(machine: &str, args: &[&str]) -> Vec<u8> {
    init::BeginRequest {
        run: Some(init::Run {
            command: vec!["/bin/sh".into()],
            args: args.iter().map(|arg| (*arg).to_owned()).collect(),
            ..Default::default()
        }),
        machine: machine.into(),
        ..Default::default()
    }
    .encode_to_vec()
}

fn eth0(address: &str) -> Vec<Net> {
    vec![Net {
        name: "eth0".into(),
        address: address.into(),
        scope: None,
    }]
}

fn settings(address: &str) -> Vec<init::NetSettings> {
    vec![init::NetSettings {
        net: "eth0".into(),
        address: address.into(),
        gateway: "10.64.0.1".into(),
        largest: 1450,
        name_servers: vec!["10.64.0.1".into()],
    }]
}

fn begun_of(begun: &Begun, machine: &str) -> Vec<init::BeginRequest> {
    begun
        .lock()
        .unwrap()
        .iter()
        .filter(|told| told.machine == machine)
        .cloned()
        .collect()
}

async fn told_times(begun: &Begun, machine: &str, times: usize) -> Vec<init::BeginRequest> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let told = begun_of(begun, machine);
            if told.len() >= times {
                return told;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("init of {machine} is told {times} times"))
}

#[tokio::test]
async fn init_is_told_the_nets_after_each_start_and_again_only_when_what_it_is_told_changes() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.begin = Some(begin_of("m", &[]));
            }
        })
        .unwrap();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));

    want(&local, phase_of("m", Phase::Running)).await;
    let booted = told_times(&processes.begun, "m", 1).await;
    assert_eq!(booted[0].nets, settings("10.64.0.3"));
    assert_eq!(booted[0].run.as_ref().unwrap().command, vec!["/bin/sh"]);

    want(
        &local,
        Want::Capture {
            machine: "m".into(),
            point: "p".into(),
        },
    )
    .await;
    want(&local, until(Awaited::Ready { point: "p".into() })).await;
    local
        .change(|state| {
            let point = state.points[&PointId::from("p")].clone();
            let taken = point.taken.clone().unwrap();
            let disks = taken
                .disks
                .iter()
                .map(|disk| {
                    let copy = VolumeName::from(format!("n.{}", disk.name));
                    state.copied(&disk.volume, copy.clone()).unwrap();
                    Disk {
                        name: disk.name.clone(),
                        volume: copy,
                    }
                })
                .collect();
            state.machines.insert(
                "n".into(),
                Machine {
                    most: None,
                    shape: Shape {
                        nets: eth0("10.64.0.4"),
                        ..point.shape
                    },
                    boot: point.boot,
                    disks,
                    on: Some("worker-0".into()),
                    phase: Phase::Stopped,
                    wanted: Phase::Running,
                    from: Some("p".into()),
                    regions: Vec::new(),
                    moving: None,
                    gently: None,
                    held_still_at_most: None,
                    arriving: None,
                    begin: Some(begin_of("n", &[])),
                },
            );
        })
        .unwrap();
    want(&local, phase_of("n", Phase::Running)).await;
    let carried = told_times(&processes.begun, "n", 1).await;
    assert_eq!(carried[0].nets, settings("10.64.0.4"));
    assert_eq!(processes.taken_with_state(), 1);

    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Hibernated)).await;
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Running,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Running)).await;
    let woken = told_times(&processes.begun, "m", 2).await;
    assert_eq!(woken[1].nets, settings("10.64.0.3"));

    local
        .change(|state| {
            if let Some(n) = state.machines.get_mut(&MachineId::from("n")) {
                n.begin = Some(begin_of("n", &["-c", "true"]));
            }
        })
        .unwrap();
    let changed = told_times(&processes.begun, "n", 2).await;
    assert_eq!(changed[1].run.as_ref().unwrap().args, vec!["-c", "true"]);
    assert_eq!(changed[1].nets, settings("10.64.0.4"));
    assert_eq!(begun_of(&processes.begun, "m").len(), 2);

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[test]
fn a_machine_booted_by_firmware_is_fitted_with_the_firmware_and_no_assets() {
    let firmware = Boot::Firmware {
        firmware: "/var/tmp/virtax-worker/bin/firmware.fd".into(),
    };
    assert_eq!(by(&firmware), machine::boot::By::Firmware);
    assert_eq!(
        fitted_boot(&firmware),
        vmm::fittings::Boot::Firmware(vmm::FirmwareBoot {
            firmware: "/var/tmp/virtax-worker/bin/firmware.fd".into(),
        })
    );
    assert_eq!(assets(&firmware), None);
    let kernel = Boot::Kernel {
        kernel: "/kernel".into(),
        command_line: "console=ttyS0".into(),
        assets: Some("/assets".into()),
    };
    assert_eq!(by(&kernel), machine::boot::By::Kernel);
    assert!(matches!(
        fitted_boot(&kernel),
        vmm::fittings::Boot::Kernel(_)
    ));
    assert_eq!(
        assets(&kernel),
        Some(vmm::Assets {
            from: vec!["/assets".into()]
        })
    );
}

#[tokio::test]
async fn an_oci_machine_is_running_only_once_its_init_has_answered_begin() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    processes
        .silent
        .store(true, std::sync::atomic::Ordering::Release);
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.begin = Some(begin_of("m", &[]));
            }
        })
        .unwrap();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));

    tokio::time::timeout(Duration::from_secs(10), async {
        while processes.count() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine's vmm is started");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_ne!(
        local.state().machines[&MachineId::from("m")].phase,
        Phase::Running,
        "the vmm runs but init has not answered begin"
    );
    assert!(begun_of(&processes.begun, "m").is_empty());

    processes
        .silent
        .store(false, std::sync::atomic::Ordering::Release);
    want(&local, phase_of("m", Phase::Running)).await;
    assert_eq!(told_times(&processes.begun, "m", 1).await.len(), 1);

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[test]
fn a_warm_volume_no_machine_here_uses_is_idle() {
    let names = |names: &[&str]| -> BTreeSet<VolumeName> {
        names.iter().map(|name| VolumeName::from(*name)).collect()
    };
    let warm = names(&["in-use", "left", "dropped"]);
    let dropped = names(&["dropped"]);
    let in_use = VolumeName::from("in-use");
    assert_eq!(
        idle_volumes(&warm, &dropped, &BTreeSet::from([&in_use])),
        vec![VolumeName::from("left")]
    );
    assert!(
        idle_volumes(
            &names(&["in-use"]),
            &BTreeSet::new(),
            &BTreeSet::from([&in_use])
        )
        .is_empty()
    );
}

#[test]
fn a_running_machine_the_state_places_elsewhere_by_mistake_is_kept() {
    let mut state = State::new(64 * MIB, Vec::new());
    let machine = |on: Option<&str>, wanted: Phase| Machine {
        most: None,
        shape: Shape {
            cpus: 1,
            memory: 64 * MIB,
            boot: "root".into(),
            nets: Vec::new(),
        },
        boot: Boot::Kernel {
            kernel: "/kernel".into(),
            command_line: String::new(),
            assets: None,
        },
        disks: Vec::new(),
        on: on.map(NodeName::from),
        phase: wanted,
        wanted,
        from: None,
        begin: None,
        regions: Vec::new(),
        moving: None,
        gently: None,
        held_still_at_most: None,
        arriving: None,
    };
    state
        .machines
        .insert("moved".into(), machine(Some("worker-1"), Phase::Running));
    state
        .machines
        .insert("stopping".into(), machine(Some("worker-1"), Phase::Stopped));
    state
        .machines
        .insert("hibernating".into(), machine(None, Phase::Hibernated));
    let id = |name: &str| MachineId::from(name);
    assert!(runs_elsewhere_by_mistake(
        &state,
        &id("moved"),
        Phase::Running
    ));
    assert!(
        !runs_elsewhere_by_mistake(&state, &id("moved"), Phase::Paused),
        "a machine found paused that the state has on another worker is the still copy of a move, not a mistake"
    );
    assert_eq!(
        still_elsewhere(&state, &id("moved"), &NodeName::from("worker-0")),
        Some(NodeName::from("worker-1"))
    );
    assert_eq!(
        still_elsewhere(&state, &id("stopping"), &NodeName::from("worker-0")),
        None
    );
    assert!(!runs_elsewhere_by_mistake(
        &state,
        &id("moved"),
        Phase::Stopped
    ));
    assert!(!runs_elsewhere_by_mistake(
        &state,
        &id("stopping"),
        Phase::Running
    ));
    assert!(!runs_elsewhere_by_mistake(
        &state,
        &id("hibernating"),
        Phase::Running
    ));
    assert!(!runs_elsewhere_by_mistake(
        &state,
        &id("removed"),
        Phase::Running
    ));
}

#[tokio::test]
async fn a_layer_absent_twice_while_the_cluster_moves_on_is_ordered_forgotten() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = recorded(directory.path());
    cluster
        .local
        .change(|state| {
            state.layers.insert(
                "a".into(),
                crate::state::Layer {
                    is: crate::state::LayerIs::Frozen { whole: true },
                    segments: Vec::new(),
                },
            )
        })
        .unwrap();
    let disk = |name: &str| wire::AnyLayer {
        kind: Some(wire::any_layer::Kind::Disk(name.to_owned())),
    };
    let memory = wire::AnyLayer {
        kind: Some(wire::any_layer::Kind::Memory("c".to_owned())),
    };
    let here = Arc::new(Mutex::new(Here {
        local: vec![disk("a"), disk("b"), memory.clone()],
        ..Here::default()
    }));
    let storage = FakeStorage {
        cluster: Arc::new(
            Local::open(
                "worker-0".into(),
                directory.path().join("fake.json"),
                || State::new(64 * MIB, Vec::new()),
            )
            .unwrap(),
        ),
        kept: Arc::default(),
        here: here.clone(),
        lives: Arc::default(),
    };
    let stop = CancellationToken::new();
    let at = directory.path().join("link.sock");
    tokio::spawn({
        let (at, stop) = (at.clone(), stop.clone());
        async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        }
    });
    let maker = Arc::new(CountingMaker::default());
    let mut worker = maker_worker(directory.path(), cluster.clone(), maker);
    worker.shared_mut().parts.link = Link::open(at, cluster.clone());
    let forgotten = || here.lock().unwrap().forgotten.clone();
    async fn told_local(worker: &mut Worker<Recorded, FakeProcesses>, cluster: &Recorded) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !worker
                .shared
                .parts
                .link
                .heard
                .read(|heard| heard.local.is_some())
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the storage server tells what it keeps");
        worker.forget_layers(&cluster.state());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    fn a_minute_on(worker: &mut Worker<Recorded, FakeProcesses>, cluster: &Recorded) {
        let ago = Instant::now() - LOCAL_EVERY;
        worker.asked_local = ago;
        if let Some(absent) = worker.absent.as_mut() {
            absent.seen = ago;
        }
        worker.forget_layers(&cluster.state());
    }

    told_local(&mut worker, &cluster).await;
    assert_eq!(forgotten(), vec![], "absent once, nothing is forgotten");

    a_minute_on(&mut worker, &cluster);
    told_local(&mut worker, &cluster).await;
    assert_eq!(
        forgotten(),
        vec![],
        "absent twice while the cluster stood still, nothing is forgotten"
    );

    cluster.local.change(|state| state.counter += 1).unwrap();
    a_minute_on(&mut worker, &cluster);
    told_local(&mut worker, &cluster).await;
    assert_eq!(forgotten(), vec![disk("b"), memory]);
    stop.cancel();
}

#[tokio::test]
async fn a_machine_moving_away_is_held_put_in_the_pool_handed_over_and_let_go_once_it_runs_there() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || {
                State::new(
                    64 * MIB,
                    vec![Stretch {
                        on: "pool".into(),
                        from: 0,
                        to: 1 << 30,
                    }],
                )
            },
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    let memory = FakeMemory::default();
    let sockets = Sockets::default();
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(memory.clone()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: sockets.clone(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    want(&local, phase_of("m", Phase::Running)).await;

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while local.state().machines[&MachineId::from("m")].on != Some("worker-1".into()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the machine is handed over to worker-1");
    let state = local.state();
    let m = &state.machines[&MachineId::from("m")];
    assert_eq!(m.moving, None);
    let point = m
        .from
        .clone()
        .expect("the machine is carried on from its own point");
    let taken = state.points[&point]
        .taken
        .clone()
        .expect("the point was taken");
    assert!(
        state.points[&point].kept_in_pool,
        "the machine's state is in the pool"
    );
    assert!(
        taken
            .memory
            .iter()
            .flat_map(|region| &region.layers)
            .all(|layer| state.memory[layer].whole),
        "all of the machine's memory is in the pool"
    );
    assert_eq!(
        state.volumes[&VolumeName::from("m.root")].frozen.len(),
        1,
        "the rounds freeze no disk: only the switch through a point freezes it, once"
    );
    assert!(
        sockets.read().unwrap().contains_key(&MachineId::from("m")),
        "it is held, not let go, until it runs there"
    );

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.phase = Phase::Running;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while sockets.read().unwrap().contains_key(&MachineId::from("m"))
            || !memory.0.lock().unwrap().regions.is_empty()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker lets the machine go once it runs on the other worker");

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[tokio::test]
async fn an_oci_machine_is_shut_down_through_init_before_its_vmm_is_stopped() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.begin = Some(begin_of("m", &[]));
            }
        })
        .unwrap();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));

    want(&local, phase_of("m", Phase::Running)).await;
    assert!(processes.stops.lock().unwrap().is_empty());
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.gently = Some(Duration::from_secs(7));
            }
        })
        .unwrap();
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Stopped)).await;
    assert_eq!(
        processes.stops.lock().unwrap().as_slice(),
        [7.0],
        "init is asked to shut the machine down, with the grace the stop gave, before it is ended"
    );
    assert_eq!(
        processes.power_buttons.lock().unwrap().as_slice(),
        [None],
        "the vmm of an oci machine ends it without pressing its power button"
    );

    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Running,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Running)).await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.gently = None;
            }
        })
        .unwrap();
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Stopped)).await;
    assert_eq!(
        processes.stops.lock().unwrap().len(),
        1,
        "a stop without gently ends the machine at once"
    );

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[tokio::test]
async fn an_efi_machine_stopped_gently_is_given_the_grace_to_power_itself_off() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Firmware {
                firmware: "/firmware.fd".into(),
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));

    want(&local, phase_of("m", Phase::Running)).await;
    assert!(processes.stops.lock().unwrap().is_empty());
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.gently = Some(Duration::from_secs(7));
            }
        })
        .unwrap();
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Stopped)).await;
    assert!(
        processes.stops.lock().unwrap().is_empty(),
        "an efi machine has no init to ask"
    );
    assert_eq!(
        processes.power_buttons.lock().unwrap().as_slice(),
        [Some(7.0)],
        "the vmm presses the power button and waits up to the grace the stop gave, and is not asked to stop again"
    );

    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Running,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Running)).await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.gently = None;
            }
        })
        .unwrap();
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Stopped)).await;
    assert_eq!(
        processes.power_buttons.lock().unwrap().as_slice(),
        [Some(7.0), None],
        "a stop without gently ends the machine at once"
    );

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[tokio::test]
async fn a_machine_shutting_down_holds_up_no_other_machine() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.begin = Some(begin_of("m", &[]));
            }
        })
        .unwrap();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));

    want(&local, phase_of("m", Phase::Running)).await;
    *processes.stop_takes.lock().unwrap() = Duration::from_secs(30);
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.gently = Some(Duration::from_secs(30));
            }
        })
        .unwrap();
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    for _ in 0..100 {
        if !processes.stops.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        processes.stops.lock().unwrap().as_slice(),
        [30.0],
        "init is asked to shut m down"
    );
    want(
        &local,
        Want::Volume {
            volume: "n.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "n".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.4"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "n.root".into(),
            }],
        },
    )
    .await;
    want(&local, phase_of("n", Phase::Running)).await;
    assert_eq!(
        local.state().machines[&MachineId::from("m")].phase,
        Phase::Running,
        "n started while init still shuts m down"
    );

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[tokio::test]
async fn a_later_stop_without_a_grace_ends_a_machine_init_does_not_shut_down_at_once() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.begin = Some(begin_of("m", &[]));
            }
        })
        .unwrap();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));

    want(&local, phase_of("m", Phase::Running)).await;
    *processes.stop_takes.lock().unwrap() = Duration::from_secs(30);
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.gently = Some(Duration::from_secs(30));
            }
        })
        .unwrap();
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    for _ in 0..100 {
        if !processes.stops.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        processes.stops.lock().unwrap().as_slice(),
        [30.0],
        "init is asked to shut m down, and does not"
    );
    let asked = Instant::now();
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.gently = None;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while local.state().machines[&MachineId::from("m")].phase != Phase::Stopped {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("m is ended long before the first grace");
    assert!(
        asked.elapsed() < Duration::from_secs(3),
        "it is ended at once: {:?}",
        asked.elapsed()
    );
    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[tokio::test]
async fn a_later_stop_with_a_shorter_grace_shortens_the_wait_for_init() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.begin = Some(begin_of("m", &[]));
            }
        })
        .unwrap();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));

    want(&local, phase_of("m", Phase::Running)).await;
    *processes.stop_takes.lock().unwrap() = Duration::from_secs(30);
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.gently = Some(Duration::from_secs(30));
            }
        })
        .unwrap();
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    for _ in 0..100 {
        if !processes.stops.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        processes.stops.lock().unwrap().as_slice(),
        [30.0],
        "init is asked to shut m down, and does not"
    );
    let asked = Instant::now();
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.gently = Some(Duration::from_secs(2));
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while local.state().machines[&MachineId::from("m")].phase != Phase::Stopped {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("m is ended long before the first grace");
    assert!(
        asked.elapsed() >= Duration::from_millis(1500) && asked.elapsed() < Duration::from_secs(5),
        "it is ended once the shorter grace has passed: {:?}",
        asked.elapsed()
    );
    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[tokio::test]
async fn every_call_of_another_worker_waiting_is_taken_up_before_the_next_pass() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-1".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let (asking, asked) = tokio::sync::mpsc::channel(16);
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: Arc::new(FakeProcesses::default()),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap()
    .answering(asked);
    let passes = worker.passes();
    let mut answers = Vec::new();
    for _ in 0..8 {
        let (answer, answered) = tokio::sync::oneshot::channel();
        let (redirected, _) = tokio::sync::oneshot::channel();
        asking
            .send(crate::peers::Asking {
                asked: crate::peers::Asked::Redirect {
                    request: crate::proto::RedirectRequest {
                        machine: "m".into(),
                        ..Default::default()
                    },
                    redirected,
                },
                answer,
                since: Instant::now(),
            })
            .await
            .unwrap();
        answers.push(answered);
    }
    let stop = CancellationToken::new();
    let working = tokio::spawn(worker.work(stop.clone()));
    for answered in answers {
        tokio::time::timeout(Duration::from_secs(5), answered)
            .await
            .expect("every call is taken up")
            .unwrap()
            .expect("taken up by a task of its own");
    }
    let made = passes.load(Ordering::SeqCst);
    assert!(
        made <= 2,
        "eight calls waiting are taken up together, not one a pass: {made} passes"
    );
    stop.cancel();
    working.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_moving_machine_s_calls_are_taken_up_while_the_work_loop_is_busy() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-1".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: Arc::new(FakeProcesses::default()),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let (asking, asked) = tokio::sync::mpsc::channel(16);
    let stop = CancellationToken::new();
    let mut forwarded = worker.answer_calls(asked, stop.clone());
    let (answer, answered) = tokio::sync::oneshot::channel();
    let (redirected, redirect_done) = tokio::sync::oneshot::channel();
    asking
        .send(crate::peers::Asking {
            asked: crate::peers::Asked::Redirect {
                request: crate::proto::RedirectRequest {
                    machine: "m".into(),
                    ..Default::default()
                },
                redirected,
            },
            answer,
            since: Instant::now(),
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), answered)
        .await
        .expect("taken up with no turn of the work loop")
        .unwrap()
        .expect("taken up by a task of its own");
    tokio::time::timeout(Duration::from_secs(5), redirect_done)
        .await
        .expect("its task answers with no turn of the work loop")
        .unwrap()
        .expect_err("no machine m is coming here");
    let (answer, _) = tokio::sync::oneshot::channel();
    asking
        .send(crate::peers::Asking {
            asked: crate::peers::Asked::Forget {
                machine: "m".into(),
                from: "worker-0".into(),
                attempt: None,
            },
            answer,
            since: Instant::now(),
        })
        .await
        .unwrap();
    let forget = tokio::time::timeout(Duration::from_secs(5), forwarded.recv())
        .await
        .expect("a machine's own call goes on to the work loop")
        .expect("forwarded");
    assert!(matches!(forget.asked, crate::peers::Asked::Forget { .. }));
    stop.cancel();
}

#[tokio::test]
async fn a_moving_machine_s_call_is_refused_once_the_worker_stops() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-1".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let (asking, asked) = tokio::sync::mpsc::channel(16);
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: Arc::new(FakeProcesses::default()),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap()
    .answering(asked);
    let stop = CancellationToken::new();
    let working = tokio::spawn(worker.work(stop.clone()));
    stop.cancel();
    working.await.unwrap().unwrap();
    let (answer, answered) = tokio::sync::oneshot::channel();
    let (ran, done) = tokio::sync::oneshot::channel();
    let sent = asking
        .send(crate::peers::Asking {
            asked: crate::peers::Asked::Run {
                machine: "m".into(),
                sends_again: false,
                ran,
            },
            answer,
            since: Instant::now(),
        })
        .await
        .is_ok();
    if sent {
        let answer = tokio::time::timeout(Duration::from_secs(5), answered)
            .await
            .expect("a call to a stopping worker is answered or dropped");
        assert!(
            !matches!(answer, Ok(Ok(()))),
            "a stopping worker takes up no moving machine's run"
        );
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(1), done)
            .await
            .is_ok_and(|ran| ran.is_err()),
        "a run told after the stop is never served"
    );
}

#[test]
fn a_moved_machine_s_stillness_ends_where_it_ran_there_not_at_the_answer() {
    assert_eq!(still_for(Duration::from_millis(162), 100_000), 62_000);
    assert_eq!(still_for(Duration::from_millis(50), 0), 50_000);
    assert_eq!(still_for(Duration::from_millis(5), 9_000), 0);
}

#[tokio::test]
async fn a_worker_expects_only_a_machine_moving_to_it_and_forgets_it_when_the_move_is_called_off() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-1".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-0".into());
                m.wanted = Phase::Stopped;
            }
        })
        .unwrap();
    let processes = Arc::new(FakeProcesses::default());
    let stop = CancellationToken::new();
    let (peers, asked) = crate::peers::peers();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap()
    .answering(asked);
    let working = tokio::spawn(worker.work(stop.clone()));
    let tap = crate::vmm::tap_name("vx", "m", "eth0");
    use crate::proto::workers_server::Workers;
    let expect = || {
        tonic::Request::new(crate::proto::ExpectRequest {
            assets: false,
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
    };

    let refused = peers.expect(expect()).await;
    assert!(
        refused.is_err(),
        "a machine not moving here is not expected"
    );
    assert!(processes.taps.lock().unwrap().is_empty());

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    peers
        .expect(expect())
        .await
        .expect("a machine moving here is expected");
    assert!(processes.taps.lock().unwrap().contains(&tap));
    assert!(
        processes
            .running
            .lock()
            .unwrap()
            .values()
            .any(|(_, vmm)| vmm.0.lock().unwrap().held_taps == [tap.clone()]),
        "a vmm holds the machine's taps from the moment it is expected"
    );

    let redirect = || {
        tonic::Request::new(crate::proto::RedirectRequest {
            machine: "m".into(),
            from: "worker-0".into(),
            connections: None,
            left_behind_ms: 1000,
        })
    };
    let told_since = |before: usize| -> Vec<String> {
        crate::work::redirect::flips::of("m")
            .into_iter()
            .skip(before)
            .filter(|said| said.starts_with("worker-1:"))
            .collect()
    };
    let before = crate::work::redirect::flips::of("m").len();
    peers
        .redirect(redirect())
        .await
        .expect("its packets are taken here when it is held still");
    peers
        .forget(tonic::Request::new(crate::proto::ForgetRequest {
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
        }))
        .await
        .expect("a move called off is forgotten");
    assert!(processes.taps.lock().unwrap().is_empty());
    let told = told_since(before);
    let here = told
        .iter()
        .position(|said| said == "worker-1: m 10.64.0.3 here")
        .unwrap_or_else(|| panic!("its packets come here: {told:?}"));
    assert!(
        told.iter()
            .skip(here)
            .any(|said| said == "worker-1: m 10.64.0.3 to worker-0"),
        "the forget sends its packets back to worker-0: {told:?}"
    );

    peers
        .expect(expect())
        .await
        .expect("a machine moving here again is expected again");
    let before = crate::work::redirect::flips::of("m").len();
    peers
        .redirect(redirect())
        .await
        .expect("its packets are taken here again");
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = None;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !processes.taps.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a move called off whose forget never came is forgotten once the view shows it");
    let told = told_since(before);
    let here = told
        .iter()
        .position(|said| said == "worker-1: m 10.64.0.3 here")
        .unwrap_or_else(|| panic!("its packets came here: {told:?}"));
    assert!(
        told.iter()
            .skip(here)
            .any(|said| said == "worker-1: m 10.64.0.3 to worker-0"),
        "forgotten by itself, the worker sends its packets back to worker-0: {told:?}"
    );

    stop.cancel();
    working.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_paused_machine_moves_and_is_let_go_once_it_is_paused_there() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || {
                State::new(
                    64 * MIB,
                    vec![Stretch {
                        on: "pool".into(),
                        from: 0,
                        to: 1 << 30,
                    }],
                )
            },
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    let memory = FakeMemory::default();
    let sockets = Sockets::default();
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(memory.clone()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: sockets.clone(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    want(&local, phase_of("m", Phase::Running)).await;
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Paused)).await;

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while local.state().machines[&MachineId::from("m")].on != Some("worker-1".into()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the machine is handed over to worker-1");
    let state = local.state();
    let m = &state.machines[&MachineId::from("m")];
    assert_eq!(m.moving, None);
    let point = m
        .from
        .clone()
        .expect("the machine is carried on from its own point");
    let taken = state.points[&point]
        .taken
        .clone()
        .expect("the point was taken");
    assert!(
        state.points[&point].kept_in_pool,
        "the machine's state is in the pool"
    );
    assert!(
        taken
            .memory
            .iter()
            .flat_map(|region| &region.layers)
            .all(|layer| state.memory[layer].whole),
        "all of the machine's memory is in the pool"
    );
    assert_eq!(
        state.volumes[&VolumeName::from("m.root")].frozen.len(),
        1,
        "the rounds freeze no disk: only the switch through a point freezes it, once"
    );
    assert!(
        sockets.read().unwrap().contains_key(&MachineId::from("m")),
        "it is held, not let go, until it runs there"
    );

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.phase = Phase::Paused;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while sockets.read().unwrap().contains_key(&MachineId::from("m"))
            || !memory.0.lock().unwrap().regions.is_empty()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker lets the machine go once it runs on the other worker");

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[tokio::test]
async fn a_machine_wanted_paused_is_started_paused_and_never_runs() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.begin = Some(begin_of("m", &[]));
                m.wanted = Phase::Paused;
            }
        })
        .unwrap();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));

    want(&local, phase_of("m", Phase::Paused)).await;
    assert_eq!(
        processes.ran(),
        0,
        "a machine wanted paused never runs, not even for an instant"
    );

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

/// A machine started here, not moving here, is held still by nothing:
/// no window opens for it, and nothing is synced as a window ends.
#[tokio::test]
async fn a_plain_start_opens_no_held_still_window_and_syncs_nothing_as_one_ends() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.begin = Some(begin_of("m", &[]));
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let steps = Arc::new(durable::recording::Recording::default());
    let worker = worker.with_steps(steps.clone());
    let working = tokio::spawn(worker.work(stop.clone()));

    want(&local, phase_of("m", Phase::Running)).await;
    let held = directory.path().join("held.json");
    let left = super::left_over::path(&held);
    let steps = steps.steps();
    assert!(
        steps
            .iter()
            .any(|step| matches!(step, durable::recording::Step::Rename(_, to) if *to == held)),
        "held.json is written: {steps:?}"
    );
    assert!(
        !steps.iter().any(
            |step| matches!(step, durable::recording::Step::HeldStill(_))
                || *step == durable::recording::Step::Sync(held.clone())
                || *step == durable::recording::Step::Sync(left.clone())
        ),
        "no window opens, and nothing is synced as one would end: {steps:?}"
    );

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[tokio::test]
async fn a_machine_that_writes_much_is_moved_in_rounds_until_one_leaves_little() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || {
                State::new(
                    64 * MIB,
                    vec![Stretch {
                        on: "pool".into(),
                        from: 0,
                        to: 1 << 30,
                    }],
                )
            },
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    let memory = FakeMemory::default();
    memory.0.lock().unwrap().written = vec![512 << 20, 1 << 20];
    let sockets = Sockets::default();
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(memory.clone()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: sockets.clone(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    want(&local, phase_of("m", Phase::Running)).await;

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while local.state().machines[&MachineId::from("m")].on != Some("worker-1".into()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the machine is handed over to worker-1");
    let state = local.state();
    let m = &state.machines[&MachineId::from("m")];
    assert_eq!(m.moving, None);
    let point = m
        .from
        .clone()
        .expect("the machine is carried on from its own point");
    let taken = state.points[&point]
        .taken
        .clone()
        .expect("the point was taken");
    assert!(
        state.points[&point].kept_in_pool,
        "the machine's state is in the pool"
    );
    assert!(
        taken
            .memory
            .iter()
            .flat_map(|region| &region.layers)
            .all(|layer| state.memory[layer].whole),
        "all of the machine's memory is in the pool"
    );
    assert_eq!(
        state.volumes[&VolumeName::from("m.root")].frozen.len(),
        1,
        "the rounds freeze no disk: only the switch through a point freezes it, once"
    );
    assert!(
        sockets.read().unwrap().contains_key(&MachineId::from("m")),
        "it is held, not let go, until it runs there"
    );

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.phase = Phase::Running;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while sockets.read().unwrap().contains_key(&MachineId::from("m"))
            || !memory.0.lock().unwrap().regions.is_empty()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker lets the machine go once it runs on the other worker");

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

#[tokio::test]
async fn a_live_layer_the_state_froze_under_a_running_machine_is_frozen_and_made_whole_here() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || {
                State::new(
                    64 * MIB,
                    vec![Stretch {
                        on: "pool".into(),
                        from: 0,
                        to: 1 << 30,
                    }],
                )
            },
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    let memory = FakeMemory::default();
    let sockets = Sockets::default();
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(memory.clone()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: sockets.clone(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    want(&local, phase_of("m", Phase::Running)).await;

    let old = local.state().volumes[&VolumeName::from("m.root")]
        .live
        .clone()
        .expect("a live layer");
    local
        .change(|state| {
            state.apply(&Change::Frozen {
                volume: "m.root".into(),
                live: "m.root.copied".into(),
            })
        })
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !local
            .state()
            .layers
            .get(&old)
            .is_some_and(|layer| layer.is_whole())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the layer the state froze is frozen here and whole in the pool");

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}

/// A worker of its own with a fake storage server whose answers `here` can
/// hold back.
struct Bench {
    /// The worker's state shared by its tasks, for what a test reads of it.
    shared: Arc<Shared<Local, FakeProcesses>>,
    _directory: tempfile::TempDir,
    local: Arc<Local>,
    /// What the worker knows of whether it runs each machine, as Reach.Runs
    /// reads it.
    runs: crate::work::runs::Runs,
    processes: Arc<FakeProcesses>,
    memory: FakeMemory,
    here: Arc<Mutex<Here>>,
    kept: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
}

impl Bench {
    async fn new() -> Self {
        Self::with_silences(Silences::default()).await
    }

    /// A bench whose worker waits this long on a quiet storage server.
    async fn with_silences(silences: Silences) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(
            Local::open(
                "worker-0".into(),
                directory.path().join("record.json"),
                || State::new(64 * MIB, Vec::new()),
            )
            .unwrap(),
        );
        let stop = CancellationToken::new();
        let link_at = directory.path().join("link.sock");
        let here: Arc<Mutex<Here>> = Arc::default();
        let kept: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::default();
        let storage = FakeStorage {
            cluster: local.clone(),
            kept: kept.clone(),
            here: here.clone(),
            lives: Arc::default(),
        };
        let (at, serving_stop) = (link_at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                serving_stop,
            )
            .await
        });
        let processes = Arc::new(FakeProcesses::default());
        let memory = FakeMemory::default();
        let worker = Worker::new(Parts {
            cluster: local.clone(),
            link: Link::open(link_at, local.clone()),
            memory: Arc::new(memory.clone()),
            processes: processes.clone(),
            paths: Paths {
                vmm: "virtax-vmm".into(),
                vmms: directory.path().join("vmm"),
                blocks: directory.path().join("blocks.sock"),
                held: directory.path().join("held.json"),
                taps: "vx".into(),
            },
            spare: 1,
            sockets: Sockets::default(),
            maker: None,
            network: None,
            nets: nets(),
        })
        .unwrap()
        .with_silences(silences);
        let runs = crate::work::runs::Runs::default();
        let worker = worker.with_runs(runs.clone());
        let shared = Arc::clone(&worker.shared);
        let working = tokio::spawn(worker.work(stop.clone()));
        Self {
            shared,
            _directory: directory,
            local,
            runs,
            processes,
            memory,
            here,
            kept,
            stop,
            working,
        }
    }

    async fn create(&self, machine: &str, address: &str) {
        let volume = format!("{machine}.root");
        want(
            &self.local,
            Want::Volume {
                volume: volume.as_str().into(),
                size: 64 * MIB,
                over: Vec::new(),
            },
        )
        .await;
        want(
            &self.local,
            Want::Create {
                machine: machine.into(),
                shape: Shape {
                    cpus: 1,
                    memory: 64 * MIB,
                    boot: "root".into(),
                    nets: eth0(address),
                },
                boot: Boot::Kernel {
                    kernel: "/kernel".into(),
                    command_line: String::new(),
                    assets: None,
                },
                disks: vec![Disk {
                    name: "root".into(),
                    volume: volume.as_str().into(),
                }],
            },
        )
        .await;
    }

    fn phase(&self, machine: &str) -> Phase {
        self.local.state().machines[&MachineId::from(machine)].phase
    }

    fn regions(&self) -> usize {
        self.memory.0.lock().unwrap().regions.len()
    }

    async fn end(self) {
        self.stop.cancel();
        self.working.await.unwrap().unwrap();
    }
}

/// A machine running here whose disk the cluster's state does not have open
/// here is put right by this worker itself: its phase is reported again, and
/// the disk is open here, with the machine neither stopped nor paused.
#[tokio::test]
async fn a_disk_of_a_machine_running_here_not_open_here_is_put_right_without_touching_the_machine()
{
    let bench = Bench::new().await;
    bench.create("heal-open", "10.64.0.3").await;
    want(&bench.local, phase_of("heal-open", Phase::Running)).await;
    bench
        .local
        .change(|state| {
            if let Some(volume) = state.volumes.get_mut(&VolumeName::from("heal-open.root")) {
                volume.open = None;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let open = bench.local.state().volumes[&VolumeName::from("heal-open.root")]
                .open
                .clone();
            if open == Some("worker-0".into()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the disk is open here again");
    assert_eq!(
        bench.phase("heal-open"),
        Phase::Running,
        "the machine runs on"
    );
    assert!(
        bench
            .processes
            .running
            .lock()
            .unwrap()
            .values()
            .all(|(_, vmm)| vmm
                .0
                .lock()
                .unwrap()
                .holding
                .as_ref()
                .is_none_or(|(_, phase)| *phase == machine::Phase::Running as i32)),
        "never paused"
    );
    assert_eq!(
        waiting::reason(&MachineId::from("heal-open"), waiting::Source::Open),
        None,
        "nothing waits once the disk is open here"
    );
    bench.end().await;
}

/// A disk of a machine running here that another worker still holds is not
/// taken from it by reporting the machine's phase again: the machine's
/// waiting reason says which worker has it, and the disk stays as it is.
#[tokio::test]
async fn a_disk_another_worker_still_holds_is_not_taken_from_it_and_the_machine_says_so() {
    let bench = Bench::new().await;
    bench.create("heal-held", "10.64.0.5").await;
    want(&bench.local, phase_of("heal-held", Phase::Running)).await;
    bench
        .local
        .change(|state| {
            if let Some(volume) = state.volumes.get_mut(&VolumeName::from("heal-held.root")) {
                volume.open = None;
                volume.held = Some("worker-9".into());
            }
        })
        .unwrap();
    let id = MachineId::from("heal-held");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !waiting::reason(&id, waiting::Source::Open)
            .is_some_and(|why| why.contains("worker-9"))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine says which worker still has its disk");
    let volume = bench.local.state().volumes[&VolumeName::from("heal-held.root")].clone();
    assert_eq!(
        (volume.open, volume.held),
        (None, Some("worker-9".into())),
        "the disk is not taken from the worker that has it"
    );
    bench.end().await;
}

#[tokio::test]
async fn a_start_waiting_for_its_disk_holds_up_no_other_machine_and_what_is_wanted_meanwhile_follows()
 {
    let bench = Bench::new().await;
    bench
        .here
        .lock()
        .unwrap()
        .warming_slowly
        .insert("m.root".into());
    bench.create("m", "10.64.0.3").await;
    bench.create("n", "10.64.0.4").await;
    want(&bench.local, phase_of("n", Phase::Running)).await;
    assert_eq!(
        bench.phase("m"),
        Phase::Stopped,
        "n runs while m still waits for its disk to warm"
    );
    want(
        &bench.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&bench.local, phase_of("m", Phase::Stopped)).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !bench
            .here
            .lock()
            .unwrap()
            .dropped
            .contains(&String::from("m.root"))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("m's start is left as soon as it is wanted stopped, and its disk is let go");
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.local.state().machines[&MachineId::from("m")]
            .on
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("m is on no worker once its storage server says its disk is let go");
    bench.here.lock().unwrap().warming_slowly.clear();
    assert_eq!(bench.phase("n"), Phase::Running);
    bench.end().await;
}

#[tokio::test]
async fn a_stopped_machine_is_said_stopped_only_once_its_disks_are_let_go() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    bench.here.lock().unwrap().dropping_slowly = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_ne!(
        bench.phase("m"),
        Phase::Stopped,
        "m is not said stopped while its storage server still has its disk"
    );
    bench.here.lock().unwrap().dropping_slowly = false;
    want(&bench.local, phase_of("m", Phase::Stopped)).await;
    assert!(
        bench
            .here
            .lock()
            .unwrap()
            .dropped
            .contains(&"m.root".to_owned()),
        "its disk was let go before it was said stopped"
    );
    bench.end().await;
}

#[tokio::test]
async fn a_hibernation_waiting_for_its_memory_to_be_saved_holds_up_no_other_machine() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    bench.here.lock().unwrap().saving_slowly = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    bench.create("n", "10.64.0.4").await;
    want(&bench.local, phase_of("n", Phase::Running)).await;
    assert_eq!(
        bench.phase("m"),
        Phase::Running,
        "n runs while m's memory is still being saved"
    );
    bench.here.lock().unwrap().saving_slowly = false;
    want(&bench.local, phase_of("m", Phase::Hibernated)).await;
    assert_eq!(bench.phase("n"), Phase::Running);
    bench.end().await;
}

#[tokio::test]
async fn a_hibernation_whose_state_is_not_kept_holds_the_machine_and_says_why_until_it_is() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    assert_eq!(bench.regions(), 1);
    bench.here.lock().unwrap().keeping_fails = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    let id = MachineId::from("m");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !crate::waiting::holds(&id, crate::waiting::Source::Worker) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine says why it is not hibernated");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_ne!(bench.phase("m"), Phase::Hibernated);
    assert_eq!(
        bench.regions(),
        1,
        "the machine's memory is not given up while its state is not kept"
    );
    bench.here.lock().unwrap().keeping_fails = false;
    want(&bench.local, phase_of("m", Phase::Hibernated)).await;
    assert_eq!(
        bench.regions(),
        0,
        "the memory is given up once the state is kept"
    );
    bench.end().await;
}

#[tokio::test]
async fn a_layer_of_memory_held_already_from_an_earlier_try_is_brought_again_whole() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let layer = MemoryLayerName::from("mch_a.18ed");
    local
        .change(|state| {
            state.memory.insert(
                layer.clone(),
                crate::state::MemoryLayer {
                    size: 64 * MIB,
                    segments: Vec::new(),
                    whole: true,
                    here: BTreeSet::new(),
                },
            );
        })
        .unwrap();
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let storage = FakeStorage {
        cluster: local.clone(),
        kept: Arc::default(),
        here: Arc::default(),
        lives: Arc::default(),
    };
    let (at, serving_stop) = (link_at.clone(), stop.clone());
    tokio::spawn(async move {
        virtax_program::serve_unix(
            tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
            &at,
            serving_stop,
        )
        .await
    });
    let memory = FakeMemory::default();
    memory.0.lock().unwrap().layers.insert(layer.clone());
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(memory.clone()),
        processes: Arc::new(FakeProcesses::default()),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let mut hand = Hand {
        shared: Arc::clone(&worker.shared),
        running: None,
        using: Vec::new(),
        stopping: CancellationToken::new(),
        at: 0,
        triggered: None,
        still: None,
        attempt: String::new(),
        again: 0,
        slowed: None,
        stalls: 0,
        fresh: 0,
    };
    hand.bring(None, std::slice::from_ref(&layer))
        .await
        .expect("a layer the module holds already counts as received, and is brought again");
    assert!(
        local.state().memory[&layer]
            .here
            .contains(&NodeName::from("worker-0"))
    );
    stop.cancel();
}

#[tokio::test]
async fn a_machine_that_restarted_itself_is_begun_again() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    bench
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.begin = Some(begin_of("m", &[]));
            }
        })
        .unwrap();
    want(&bench.local, phase_of("m", Phase::Running)).await;
    let vmm_of_m = || {
        bench
            .processes
            .running
            .lock()
            .unwrap()
            .values()
            .map(|(_, vmm)| vmm.0.clone())
            .find(|held| {
                held.lock()
                    .unwrap()
                    .holding
                    .as_ref()
                    .is_some_and(|(machine, _)| machine.id == "m")
            })
            .expect("m has a vmm")
    };
    let began = |held: &Arc<Mutex<Held>>| {
        held.lock()
            .unwrap()
            .did
            .iter()
            .filter(|did| matches!(did, Did::Began { .. }))
            .count()
    };
    let held = vmm_of_m();
    tokio::time::timeout(Duration::from_secs(10), async {
        while began(&held) == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("init is told to begin");
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(
        began(&held),
        1,
        "nothing is begun again while the machine has not restarted"
    );
    held.lock().unwrap().boots += 1;
    tokio::time::timeout(Duration::from_secs(15), async {
        while began(&held) < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a machine that booted again is begun again");
    bench.end().await;
}

#[tokio::test]
async fn a_machine_woken_where_its_assets_come_out_other_is_carried_on_over_its_own_from_the_pool()
{
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    let first = bench.processes.assets.own();
    want(
        &bench.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&bench.local, phase_of("m", Phase::Hibernated)).await;
    {
        let here = bench.here.lock().unwrap();
        assert_eq!(
            here.seen
                .values()
                .map(|seen| seen.assets.as_str())
                .collect::<Vec<_>>(),
            [first.as_str()],
            "the hibernation keeps the assets the machine saw beside its state"
        );
        assert_eq!(here.fetched_seen, 0);
    }
    *bench.processes.assets.own.lock().unwrap() = "b".repeat(64);
    want(
        &bench.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Running,
        },
    )
    .await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    assert_eq!(bench.here.lock().unwrap().fetched_seen, 1);
    assert_eq!(
        bench.processes.assets.shown.lock().unwrap().get("m"),
        Some(&first),
        "the machine is carried on over the assets it was hibernated on"
    );
    bench.end().await;
}

/// A hibernation whose machine's vmm cannot say what assets the machine sees
/// is refused, not kept without them (a point that could wake nowhere else):
/// the machine runs on; once the vmm can say, it is hibernated with them.
#[tokio::test]
async fn a_hibernation_whose_assets_cannot_be_said_is_refused_and_the_machine_runs_on() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    bench
        .processes
        .assets
        .unsayable
        .lock()
        .unwrap()
        .insert("m".into());
    want(
        &bench.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        bench.phase("m"),
        Phase::Running,
        "a hibernation whose assets cannot be said is not done, and the machine runs on"
    );
    assert!(
        bench.here.lock().unwrap().seen.is_empty(),
        "no point is kept without the assets it was taken on"
    );
    bench.processes.assets.unsayable.lock().unwrap().clear();
    tokio::time::timeout(Duration::from_secs(90), async {
        while bench.phase("m") != Phase::Hibernated {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("once the vmm can say, the machine is hibernated");
    assert_eq!(
        bench
            .here
            .lock()
            .unwrap()
            .seen
            .values()
            .map(|seen| seen.assets.clone())
            .collect::<Vec<_>>(),
        [bench.processes.assets.own()],
        "once the vmm can say, the hibernation keeps the assets beside its state"
    );
    bench.end().await;
}

#[tokio::test]
async fn a_machine_woken_where_its_assets_come_out_the_same_fetches_none() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    want(
        &bench.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&bench.local, phase_of("m", Phase::Hibernated)).await;
    want(
        &bench.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Running,
        },
    )
    .await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    assert_eq!(bench.here.lock().unwrap().fetched_seen, 0);
    bench.end().await;
}

#[tokio::test]
async fn a_block_its_vmm_cannot_get_back_is_the_machines_trouble_until_it_has_it_again() {
    let bench = Bench::new().await;
    bench.create("lost-block", "10.64.0.5").await;
    want(&bench.local, phase_of("lost-block", Phase::Running)).await;
    let id = MachineId::from("lost-block");
    let lose = |lost: Vec<String>| {
        for (_, vmm) in bench.processes.running.lock().unwrap().values() {
            let mut held = vmm.0.lock().unwrap();
            if held
                .holding
                .as_ref()
                .is_some_and(|(machine, _)| machine.id == "lost-block")
            {
                held.lost.clone_from(&lost);
            }
        }
    };
    lose(vec!["root".into()]);
    let said = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(said) = crate::waiting::reason(&id, crate::waiting::Source::Lost) {
                break said;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a lost block is shown as the machine's trouble");
    assert!(said.contains("block root cannot be had back"), "{said}");

    lose(Vec::new());
    tokio::time::timeout(Duration::from_secs(20), async {
        while crate::waiting::holds(&id, crate::waiting::Source::Lost) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the trouble is over once the vmm has the block again");
    bench.stop.cancel();
    bench.working.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_device_its_machine_left_needing_a_reset_is_the_machines_trouble_until_it_is_reset() {
    let bench = Bench::new().await;
    bench.create("reset-device", "10.64.0.6").await;
    want(&bench.local, phase_of("reset-device", Phase::Running)).await;
    let id = MachineId::from("reset-device");
    let leave = |reset: Vec<String>| {
        for (_, vmm) in bench.processes.running.lock().unwrap().values() {
            let mut held = vmm.0.lock().unwrap();
            if held
                .holding
                .as_ref()
                .is_some_and(|(machine, _)| machine.id == "reset-device")
            {
                held.reset.clone_from(&reset);
            }
        }
    };
    leave(vec!["net eth0".into()]);
    let said = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(said) = crate::waiting::reason(&id, crate::waiting::Source::Reset) {
                break said;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a device needing a reset is shown as the machine's trouble");
    assert_eq!(
        said,
        "the machine set up its net eth0 so that it cannot run: it needs a restart from inside"
    );
    assert!(
        !crate::waiting::holds(&id, crate::waiting::Source::Lost),
        "it is not shown as a lost block"
    );
    want(&bench.local, phase_of("reset-device", Phase::Running)).await;

    leave(Vec::new());
    tokio::time::timeout(Duration::from_secs(20), async {
        while crate::waiting::holds(&id, crate::waiting::Source::Reset) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the trouble is over once the machine reset the device");
    bench.stop.cancel();
    bench.working.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_machine_carried_on_from_its_point_is_running_once_its_vmm_runs_it_though_init_does_not_answer()
 {
    let bench = Bench::new().await;
    bench.create("carried", "10.64.0.7").await;
    bench
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("carried")) {
                m.begin = Some(begin_of("carried", &[]));
            }
        })
        .unwrap();
    want(&bench.local, phase_of("carried", Phase::Running)).await;
    want(
        &bench.local,
        Want::Want {
            machine: "carried".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&bench.local, phase_of("carried", Phase::Hibernated)).await;

    bench
        .processes
        .silent
        .store(true, std::sync::atomic::Ordering::Release);
    want(
        &bench.local,
        Want::Want {
            machine: "carried".into(),
            phase: Phase::Running,
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.phase("carried") != Phase::Running {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a machine woken from its point is running though its init does not answer the begin told again");
    let state = bench.local.state();
    let carried = &state.machines[&MachineId::from("carried")];
    assert_eq!(carried.on, Some(NodeName::from("worker-0")));
    assert_eq!(carried.moving, None, "it is not left as moving");
    drop(state);

    bench.stop.cancel();
    bench.working.await.unwrap().unwrap();
}

/// Answers a stand-in worker's request to take a moving machine's packets as
/// taken, and gives back every other request: for the tests of a move that
/// look at something else.
fn took_packets(asking: crate::peers::Asking) -> Option<crate::peers::Asking> {
    match asking.asked {
        crate::peers::Asked::Redirect { redirected, .. } => {
            let _ = redirected.send(Ok(0));
            let _ = asking.answer.send(Ok(()));
            None
        }
        asked => Some(crate::peers::Asking { asked, ..asking }),
    }
}

/// A worker's program reports what its storage server keeps at once as it
/// starts, not a minute later: that is its first report, and once the
/// cluster agrees it, the view has caught up with everything agreed before
/// the program started, which a storage server's open waits for.
#[tokio::test]
async fn a_worker_reports_what_its_storage_keeps_at_once_as_it_starts() {
    let started = Instant::now();
    let bench = Bench::new().await;
    let reported = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if bench
                .local
                .registered()
                .iter()
                .any(|change| matches!(change, Change::Local { .. }))
            {
                return started.elapsed();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("what the storage server keeps is reported within seconds of the start");
    println!(
        "virtax-try: the first report, what the storage server keeps, {reported:?} after the start"
    );
    assert!(reported < Duration::from_secs(5));
    bench.end().await;
}

/// The pass that gives up unused layers of memory goes on past a layer it
/// cannot forget, tells the cluster that each layer it lists here and that
/// was forgotten is gone, and orders the storage server to forget every
/// layer forgotten, those the cluster lists and then those saved for
/// nothing it knows, in one order; the first failure is answered last.
#[tokio::test]
async fn layers_of_memory_given_up_unused_are_told_gone_and_ordered_forgotten_in_one_order() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = recorded(directory.path());
    let listed = ["m.listed-a", "m.listed-b"].map(MemoryLayerName::from);
    let unlisted = ["m.saved-c", "m.saved-d"].map(MemoryLayerName::from);
    cluster
        .local
        .change(|state| {
            for layer in &listed {
                state.memory.insert(
                    layer.clone(),
                    crate::state::MemoryLayer {
                        size: 4096,
                        segments: Vec::new(),
                        whole: true,
                        here: ["worker-0".into()].into(),
                    },
                );
            }
        })
        .unwrap();
    let (here, at, stop) = storage_hearing(directory.path());
    let memory = FakeMemory::default();
    {
        let mut module = memory.0.lock().unwrap();
        module
            .layers
            .extend(listed.iter().chain(&unlisted).cloned());
        module.forget_fails.insert(listed[1].clone());
        module.forget_fails.insert(unlisted[0].clone());
    }
    let maker = Arc::new(CountingMaker::default());
    let mut worker = maker_worker(directory.path(), cluster.clone(), maker);
    worker.shared_mut().parts.link = Link::open(at, cluster.clone());
    worker.shared_mut().parts.memory = Arc::new(memory.clone());
    for layer in &unlisted {
        lock(&worker.shared().saving).insert(layer.clone());
        crate::link::saved_for_test(&worker.shared().parts.link.heard, layer.clone());
    }
    assert!(
        worker.shared().give_up_unused().is_err(),
        "the pass answers the first failure"
    );
    let memory_layer = |layer: &MemoryLayerName| wire::AnyLayer {
        kind: Some(wire::any_layer::Kind::Memory(layer.0.clone())),
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while here.lock().unwrap().forgotten.len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the storage server is ordered to forget them");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let told = here.lock().unwrap();
    assert_eq!(
        told.forgotten,
        vec![memory_layer(&listed[0]), memory_layer(&unlisted[1])],
        "the layers forgotten, listed then saved for nothing, past the ones that failed"
    );
    assert_eq!(told.forget_orders, 1, "in one order");
    let state = cluster.local.state();
    let listed_here = |layer: &MemoryLayerName| {
        state.memory[layer]
            .here
            .contains(&NodeName::from("worker-0"))
    };
    assert!(
        !listed_here(&listed[0]),
        "the listed layer forgotten is told gone"
    );
    assert!(listed_here(&listed[1]), "the one that failed is not");
    let saving = lock(&worker.shared().saving).clone();
    assert!(
        !saving.contains(&unlisted[1]) && saving.contains(&unlisted[0]),
        "the layer saved for nothing that was forgotten is no longer being saved, the one that failed still is"
    );
    stop.cancel();
}

/// A storage server that hears the worker's orders, at the socket answered,
/// until the token is cancelled.
fn storage_hearing(directory: &std::path::Path) -> (Arc<Mutex<Here>>, PathBuf, CancellationToken) {
    let here = Arc::new(Mutex::new(Here::default()));
    let storage = FakeStorage {
        cluster: Arc::new(
            Local::open("worker-0".into(), directory.join("fake.json"), || {
                State::new(64 * MIB, Vec::new())
            })
            .unwrap(),
        ),
        kept: Arc::default(),
        here: here.clone(),
        lives: Arc::default(),
    };
    let stop = CancellationToken::new();
    let at = directory.join("link.sock");
    tokio::spawn({
        let (at, stop) = (at.clone(), stop.clone());
        async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        }
    });
    (here, at, stop)
}

/// A give-up pass that forgets nothing orders the storage server nothing:
/// a layer saved for nothing that the module keeps (a region over it) is not
/// ordered forgotten, and no empty order is sent.
#[tokio::test]
async fn a_give_up_pass_that_forgets_nothing_orders_the_storage_server_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = recorded(directory.path());
    let (here, at, stop) = storage_hearing(directory.path());
    let held = MemoryLayerName::from("m.saved-held");
    let memory = FakeMemory::default();
    {
        let mut module = memory.0.lock().unwrap();
        module.layers.insert(held.clone());
        module.regions.insert(
            RegionName::from("m-region"),
            (vec![held.clone()], MemoryLayerName::from("m-region.own")),
        );
    }
    let maker = Arc::new(CountingMaker::default());
    let mut worker = maker_worker(directory.path(), cluster.clone(), maker);
    worker.shared_mut().parts.link = Link::open(at, cluster.clone());
    worker.shared_mut().parts.memory = Arc::new(memory.clone());
    lock(&worker.shared().saving).insert(held.clone());
    crate::link::saved_for_test(&worker.shared().parts.link.heard, held.clone());
    worker.shared().give_up_unused().unwrap();
    assert!(
        memory.0.lock().unwrap().layers.contains(&held),
        "the module keeps it"
    );
    // Orders arrive in the order given: one given after the pass shows that
    // the pass gave none.
    let after = MemoryLayerName::from("m.after-the-pass");
    worker
        .shared()
        .parts
        .link
        .order(Order::Forget(vec![crate::link::LocalLayer::Memory(
            after.clone(),
        )]));
    tokio::time::timeout(Duration::from_secs(5), async {
        while here.lock().unwrap().forget_orders == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the order after the pass comes");
    let told = here.lock().unwrap();
    assert_eq!(
        (told.forget_orders, told.forgotten.clone()),
        (
            1,
            vec![wire::AnyLayer {
                kind: Some(wire::any_layer::Kind::Memory(after.0.clone())),
            }]
        ),
        "the pass ordered nothing"
    );
    drop(told);
    stop.cancel();
}

#[test]
fn a_move_carries_each_net_with_its_own_scope_and_never_guesses_one() {
    let net = |name: &str, address: &str, scope: Option<u32>| crate::state::Net {
        name: name.into(),
        address: address.into(),
        scope,
    };
    let machine = Machine {
        most: None,
        shape: Shape {
            cpus: 1,
            memory: 64 * MIB,
            boot: "root".into(),
            nets: vec![
                net("own", "10.9.0.7", None),
                net("connected", "10.9.0.7", Some(10042)),
                net("unreadable", "10.9.0.8", Some(0)),
            ],
        },
        boot: Boot::Kernel {
            kernel: "/kernel".into(),
            command_line: String::new(),
            assets: None,
        },
        disks: Vec::new(),
        on: None,
        phase: Phase::Running,
        wanted: Phase::Running,
        from: None,
        begin: None,
        regions: Vec::new(),
        moving: None,
        gently: None,
        held_still_at_most: None,
        arriving: None,
    };
    let id = MachineId::from("m");
    let nets = crate::work::nets_with_scopes("vx-", &id, &machine);
    let scopes: Vec<(std::net::Ipv4Addr, virtax_network::Scope)> = nets
        .iter()
        .map(|(_, address, scope)| (*address, *scope))
        .collect();
    let shared = std::net::Ipv4Addr::new(10, 9, 0, 7);
    assert_eq!(
        scopes,
        [
            (shared, virtax_network::Scope::Cluster),
            (
                shared,
                virtax_network::Scope::Evpn(virtax_network::Vni::new(10042).expect("a number"))
            ),
        ],
        "two nets of two scopes at one address each keep their own, and one whose scope cannot be read is left out"
    );
    assert_ne!(nets[0].0, nets[1].0, "each its own tap");
}

#[test]
fn connections_are_carried_only_for_the_machines_own_nets_of_the_clusters_scope() {
    let id = MachineId::from("m");
    let own = vec![
        (
            String::from("vx-own"),
            std::net::Ipv4Addr::new(10, 9, 0, 7),
            virtax_network::Scope::Cluster,
        ),
        (
            String::from("vx-connected"),
            std::net::Ipv4Addr::new(10, 9, 0, 8),
            virtax_network::Scope::Evpn(virtax_network::Vni::new(10042).expect("a number")),
        ),
    ];
    let sent = ["10.9.0.7", "10.9.0.8", "10.9.0.9", "no address"].map(String::from);
    assert_eq!(
        super::redirect::carried_for(&id, "w2", &sent, &own),
        [std::net::Ipv4Addr::new(10, 9, 0, 7)]
    );
}

#[test]
fn a_machine_with_a_net_on_a_connected_network_is_named_for_a_host_without_an_endpoint() {
    let net = |name: &str, scope: Option<u32>| crate::state::Net {
        name: NetName::from(name),
        address: String::from("10.0.0.2"),
        scope,
    };
    assert_eq!(super::connected_net(&[net("own", None)]), None);
    assert_eq!(
        super::connected_net(&[net("own", None), net("routed", Some(4001))]),
        Some("routed")
    );
}

#[test]
fn a_worker_whose_state_moved_a_thousand_positions_with_no_net_changed_applies_none() {
    use virtax_network::{Egress, NetRoute, NetworkId, Place, Position, Routes, Scope};
    let routes = |at: u64, address: [u8; 4]| Routes {
        nets: vec![NetRoute {
            scope: Scope::Cluster,
            address: std::net::Ipv4Addr::from(address),
            network: NetworkId::new("net_a"),
            place: Place::On {
                worker: std::net::Ipv4Addr::new(192, 168, 0, 2),
            },
            egress: Egress::Everything,
            at: Position(at),
            owner: String::from("m"),
            name: String::from("eth0"),
        }],
        ..Routes::default()
    };
    let applied = routes(1, [10, 64, 0, 3]);
    assert!(
        super::applies(None, &applied, false),
        "the first routes are applied"
    );
    let took_the_lock = (2..1002)
        .filter(|at| super::applies(Some(&applied), &routes(*at, [10, 64, 0, 3]), false))
        .count();
    assert_eq!(
        took_the_lock, 0,
        "no pass of a thousand takes the network's lock"
    );
    assert!(
        super::applies(Some(&applied), &routes(1002, [10, 64, 0, 3]), true),
        "a move's entry waiting, or the links unwritten, applies all the same"
    );
    assert!(
        super::applies(Some(&applied), &routes(1003, [10, 64, 0, 4]), false),
        "a net changed is applied"
    );
}
