use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use super::cluster::{
    AnyLayer, Asking, LayerName, LiveLeft, LocalLayer, MemoryLayerName, PointId, PoolName, Segment,
    Told, Use, VolumeName,
};
use super::disk::{Chain, Disk};
use super::extents::ExtentMap;
use super::format::{BLOCK, BLOCK_U64, LayerState, MapHeader, Pushed, decode_extents, tag};
use super::layer::{
    KEPT_FOR_FOLLOWER, Layer, Log, LogStats, Phase, keep_clean, newest_checkpoint, push,
    referenced, replay,
};
use super::place::{Found, PoolPlace, Stream};
use super::shared::Shared;
use super::store::{LayerStore, Opening, StoreError, escaped, unescaped};
use super::{EngineConfig, EngineError};

#[path = "follow.rs"]
mod follow;

pub use follow::{Followed, Released, Tail};

type Slot = Arc<Mutex<Option<Arc<Disk>>>>;

const CHUNKS_EVERY: Duration = Duration::from_secs(10);
/// What a warm read of a frozen layer from the pool before opening it, with
/// the engine's leave to hold it until the layer is opened.
struct Read {
    found: Found,
    map: Option<MapRead>,
    _ahead: Ahead,
}

/// A frozen layer's map as read from the pool: its head, and its body when
/// the head is the layer's.
struct MapRead {
    head: Result<Vec<u8>, EngineError>,
    body: Option<Result<Vec<u8>, EngineError>>,
}

/// The largest map body a warm reads ahead of opening its layer: a larger
/// one is read as its layer is opened, so that a layer read ahead holds at
/// most this.
const AHEAD_BODY: u64 = 1 << 20;

/// How many frozen layers this engine reads ahead of opening them, across
/// every warm at once. A layer read ahead has at most its segment headers,
/// then its map, in flight in the pool's queues, and holds at most
/// [`AHEAD_BODY`]: 16 keeps the read-ahead to a quarter of a controller's
/// 2 queues of depth 32 for layers of one segment, so running machines'
/// reads keep most of them, and to about 16 MiB of maps for the engine. A
/// warm that finds none free reads its layers at their turns, as one did
/// before reading ahead.
const READ_AHEAD: usize = 16;

/// The engine's leave to read layers ahead of opening them: how many are
/// held now, the most held at once, and how many were ever given.
#[derive(Debug)]
struct ReadingAhead {
    held: Mutex<Held>,
    limit: std::sync::atomic::AtomicUsize,
}

#[derive(Debug, Default)]
struct Held {
    now: usize,
    most: usize,
    given: usize,
}

impl ReadingAhead {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            held: Mutex::new(Held::default()),
            limit: std::sync::atomic::AtomicUsize::new(limit),
        })
    }

    /// As many of `wanted` leaves as are free, never waiting.
    fn take(self: &Arc<Self>, wanted: usize) -> Vec<Ahead> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let limit = self.limit.load(std::sync::atomic::Ordering::Relaxed);
        let given = wanted.min(limit.saturating_sub(held.now));
        held.now += given;
        held.most = held.most.max(held.now);
        held.given += given;
        (0..given).map(|_| Ahead(Arc::clone(self))).collect()
    }
}

/// One layer's leave to be read ahead, given back when it is let go.
#[derive(Debug)]
struct Ahead(Arc<ReadingAhead>);

impl Drop for Ahead {
    fn drop(&mut self) {
        let mut held = self.0.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.now -= 1;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InUse {
    Served,
    Pushed,
    Saved,
    Brought,
}

impl fmt::Display for InUse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            InUse::Served => "served here",
            InUse::Pushed => "being pushed to the pool",
            InUse::Saved => "being saved to the pool",
            InUse::Brought => "being brought from the pool",
        })
    }
}

/// What a Drop is for, which decides a volume this server does not serve:
/// a removal of its machine lets it go, anything else leaves it refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropFor {
    Stop,
    Removal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub layer: LocalLayer,
    pub by: InUse,
}

/// A held live layer and its places that hold no header of it.
type HeldStrays = (LayerName, Vec<(PoolName, u64)>);

/// A volume as the worker answered for it: its record and the segments the
/// cluster has for it.
type Answered = (super::cluster::Volume, Vec<Segment>);

pub struct Engine {
    pub(super) shared: Arc<Shared>,
    volumes: Arc<Mutex<HashMap<VolumeName, Slot>>>,
    layers: Mutex<HashMap<LayerName, Arc<Layer>>>,
    followers: Mutex<HashMap<VolumeName, Arc<follow::Follower>>>,
    doors: Mutex<HashMap<LayerName, Arc<Mutex<()>>>>,
    pushing: Mutex<Vec<Arc<Layer>>>,
    /// The worker's room as last answered: free, kept, the band then, and
    /// when.
    last_room: Mutex<Option<(u64, u64, u64, Instant)>>,
    /// The places granted to a held live layer that hold no header of it, by
    /// volume: given back once it is resumed, as the worker it came from may
    /// still write them until then.
    held_strays: Mutex<HashMap<VolumeName, HeldStrays>>,
    forgetting: RwLock<()>,
    /// How many times `forgetting` was held for writing: an open that asked
    /// the worker for its volume before it took the lock for reading asks
    /// again when this moved meanwhile.
    forgot: std::sync::atomic::AtomicU64,
    pub(super) memory_work: Mutex<HashMap<MemoryLayerName, InUse>>,
    pub(super) keeping: Mutex<BTreeSet<PointId>>,
    pub(super) saves: Mutex<HashMap<MemoryLayerName, Arc<super::memory::OneSave>>>,
    pub(super) tight: Arc<std::sync::atomic::AtomicBool>,
    pub(super) wanted: Arc<(Mutex<u64>, std::sync::Condvar)>,
    pub(super) kept_room: Arc<super::room::KeptRoom>,
    /// The leave to read frozen layers ahead of opening them, shared by every
    /// warm of this engine.
    reading_ahead: Arc<ReadingAhead>,
}

impl From<StoreError> for EngineError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Pool(failure) => EngineError::Pool(failure),
            StoreError::Io { what, source } => EngineError::Io { what, source },
            StoreError::Stopped => EngineError::Stopped,
            other => EngineError::Invalid(other.to_string()),
        }
    }
}

impl Engine {
    /// How many pieces of memory exist now, and the most that were ever out at
    /// once: neither goes past the pieces the engine was given.
    pub fn pieces(&self) -> (usize, usize) {
        self.shared.pieces.counts()
    }

    pub fn new(config: EngineConfig) -> Result<Arc<Engine>, EngineError> {
        let EngineConfig {
            node,
            local,
            pools,
            chunk,
            segment,
            cluster,
            pieces,
        } = config;
        let valid = chunk >= BLOCK_U64
            && chunk.is_multiple_of(BLOCK_U64)
            && segment >= 4 * BLOCK_U64
            && segment.is_multiple_of(chunk);
        if !valid {
            return Err(EngineError::Invalid(format!(
                "chunks of {chunk} bytes in segments of {segment}: a chunk is a multiple of 4096 that divides a segment"
            )));
        }
        let layers_root = local.join("layers");
        let memory_root = local.join("memory");
        for dir in [&layers_root, &memory_root] {
            fs::create_dir_all(dir).map_err(|source| EngineError::Io {
                what: format!("creating {}", dir.display()),
                source,
            })?;
        }
        let pools = super::place::Pools::new(node, segment, pools)?;
        let tight = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = super::store::chunk_writer(Arc::clone(&tight));
        let volumes: Arc<Mutex<HashMap<VolumeName, Slot>>> = Arc::default();
        let engine = Arc::new(Engine {
            shared: Arc::new(Shared::new(
                layers_root,
                memory_root,
                pools,
                cluster,
                chunk,
                writer,
                super::pieces::Pieces::new(pieces.max(3), super::format::PIECE as usize),
            )),
            volumes: Arc::clone(&volumes),
            layers: Mutex::new(HashMap::new()),
            followers: Mutex::new(HashMap::new()),
            doors: Mutex::new(HashMap::new()),
            pushing: Mutex::new(Vec::new()),
            last_room: Mutex::new(None),
            held_strays: Mutex::default(),
            forgetting: RwLock::new(()),
            forgot: std::sync::atomic::AtomicU64::new(0),
            memory_work: Mutex::new(HashMap::new()),
            keeping: Mutex::new(BTreeSet::new()),
            saves: Mutex::new(HashMap::new()),
            tight,
            wanted: Arc::new((Mutex::new(0), std::sync::Condvar::new())),
            kept_room: Arc::default(),
            reading_ahead: ReadingAhead::new(READ_AHEAD),
        });
        let shared = Arc::clone(&engine.shared);
        engine
            .shared
            .spawn("virtax-chunks-log".to_owned(), move || {
                while !shared.pause(CHUNKS_EVERY) {
                    let disks: Vec<Arc<Disk>> = volumes
                        .lock()
                        .map(|volumes| volumes.values().cloned().collect::<Vec<Slot>>())
                        .unwrap_or_default()
                        .iter()
                        .filter_map(|slot| slot.try_lock().ok()?.clone())
                        .collect();
                    for disk in disks {
                        disk.chunk_lines(true);
                    }
                }
            });
        engine.clear_dropped();
        engine.put_back_held()?;
        Engine::keep_room(&engine);
        let weak = Arc::downgrade(&engine);
        engine
            .shared
            .spawn("virtax-room".to_owned(), move || watch_room(&weak));
        Ok(engine)
    }

    /// Looks at the worker's room for live layers, and says the pool short
    /// to every live layer here while it is within a band over what the
    /// worker keeps for what is new: what the layers' tails still need, and
    /// a segment each. Grants go on until the reserve itself, so the tails
    /// that exist are placed by ordinary grants while the guest's writes wait
    /// to run ahead (Layer::wait_for_room). It is said no longer once the
    /// room passes the band by half as much again, and at least two
    /// segments: a pool that hovers at the line does not flap. A worker that
    /// does not say its room leaves it unsaid, as before.
    fn look_at_room(&self) {
        let layers: Vec<Arc<Layer>> = self
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        if layers.is_empty() {
            return;
        }
        let Some((free, kept)) = self.shared.cluster.room() else {
            for layer in &layers {
                layer
                    .pool_short
                    .store(false, std::sync::atomic::Ordering::Release);
                layer
                    .may_begin
                    .store(u64::MAX, std::sync::atomic::Ordering::Release);
            }
            return;
        };
        // The layers that write: they began a segment since the last look,
        // have a tail with no place, or a write waits for room. Only they
        // count in the band, a segment each beside their tails, and share
        // the room above it: a hot disk among many idle ones is not held to
        // a share of all of them, and idle disks do not make the pool short.
        let mut band = 0u64;
        let (mut writing, mut idle) = (0u64, 0u64);
        let mut writes: Vec<(&Arc<Layer>, bool)> = Vec::new();
        for layer in layers.iter().filter(|layer| layer.is_live()) {
            let begun = layer
                .begun_since_look
                .swap(0, std::sync::atomic::Ordering::AcqRel);
            let tail = layer.unplaced_tail();
            let writes_now = begun > 0 || tail > 0 || layer.wants_room();
            match writes_now {
                true => {
                    band += tail + 1;
                    writing += 1;
                }
                false => {
                    band += tail;
                    idle += 1;
                }
            }
            writes.push((layer, writes_now));
        }
        let was = layers
            .iter()
            .any(|layer| layer.pool_short.load(std::sync::atomic::Ordering::Acquire));
        if let Ok(mut seen) = self.last_room.lock() {
            *seen = Some((free, kept, band, Instant::now()));
        }
        let short = match was {
            false => free <= kept + band,
            true => free <= kept + band + (band / 2).max(2),
        };
        if short != was {
            tracing::info!(
                free,
                kept,
                band,
                short,
                "the worker's room for live layers is within the band over what it keeps, or no longer"
            );
        }
        // Until the next look each live layer may begin its share of the
        // room above the band in new segments: the band holds between looks.
        // An idle layer may begin one, when the room has one for each, so
        // that a write after a quiet while does not wait for a look.
        let room = free.saturating_sub(kept + band);
        let idle_share = u64::from(room > writing + idle);
        // With any room above the band each writer may begin at least one:
        // what that takes past the room is at most a segment a writer, which
        // the band keeps for each. With none, the pool is short, and a
        // waiting write's room is asked for as it frees.
        let writer_share = match room.saturating_sub(idle * idle_share) {
            0 => 0,
            left => (left / writing.max(1)).max(1),
        };
        for (layer, writes_now) in &writes {
            let share = match writes_now {
                true => writer_share,
                false => idle_share,
            };
            let before = layer
                .may_begin
                .swap(share, std::sync::atomic::Ordering::AcqRel);
            if before == 0 && share > 0 {
                layer.wake();
            }
        }
        for layer in &layers {
            let before = layer
                .pool_short
                .swap(short, std::sync::atomic::Ordering::AcqRel);
            if short && !before {
                layer
                    .short_spells
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            }
            // A write waiting for room is looked at again once the pool is
            // no longer short, not every look.
            if was && !short {
                layer.wake();
            }
        }
    }

    fn slot(&self, volume: &VolumeName) -> Result<Slot, EngineError> {
        let mut volumes = self.volumes.lock().map_err(|_| EngineError::Stopped)?;
        Ok(Arc::clone(volumes.entry(volume.clone()).or_default()))
    }

    /// The warm volumes whose machine's writes have waited at least `long`
    /// for the live layer's log to come within its bound in the pool.
    pub fn waiting_volumes(&self, long: Duration) -> Vec<VolumeName> {
        let names: Vec<VolumeName> = self
            .volumes
            .lock()
            .map(|volumes| volumes.keys().cloned().collect())
            .unwrap_or_default();
        let mut waiting: Vec<VolumeName> = names
            .into_iter()
            .filter(|volume| {
                self.disk(volume)
                    .and_then(|disk| disk.chain().live.clone())
                    .is_some_and(|live| live.waiting_for(long))
            })
            .collect();
        waiting.sort();
        waiting
    }

    /// The volumes warm here, in order; none answered from a poisoned lock.
    pub fn warm_volumes(&self) -> Result<Vec<VolumeName>, crate::engine::Poisoned> {
        let mut warm: Vec<VolumeName> = self
            .volumes
            .lock()
            .map_err(|_| crate::engine::Poisoned("warm volumes"))?
            .keys()
            .cloned()
            .collect();
        warm.sort();
        Ok(warm)
    }

    /// Takes `identity` as the local store's: from then on a live layer
    /// it refused, or one open here that is not in a new store, whatever the
    /// pool has of it, is not served.
    pub fn keep_identity(&self, identity: Arc<crate::identity::Identity>) {
        let _ = self.shared.identity.set(identity);
    }

    /// A worker ordered the store named `id` known, with the volumes the
    /// record has open on it: while the store is new, each that is not open
    /// here and whose live layer is not in the store is not
    /// served from then on. Answers whether `id` is this store's, which is
    /// then no longer new.
    pub fn known_store(&self, id: &str, volumes: &[VolumeName]) -> Result<bool, EngineError> {
        let Some(identity) = self.shared.identity.get() else {
            return Ok(false);
        };
        if identity.id() != id {
            return Ok(false);
        }
        if identity.fresh() {
            for volume in volumes {
                self.refuse_if_not_held(identity, volume)?;
            }
        }
        identity.known(id).map_err(|source| EngineError::Io {
            what: String::from("keeping the store's identity"),
            source,
        })
    }

    fn refuse_if_not_held(
        &self,
        identity: &crate::identity::Identity,
        volume: &VolumeName,
    ) -> Result<(), EngineError> {
        if self.disk(volume).is_some() {
            return Ok(());
        }
        let (record, segments) = match self.shared.cluster.volume(volume) {
            Ok(found) => found,
            Err(Asking::No(_)) => return Ok(()),
            Err(Asking::Unanswered(why)) => return Err(EngineError::Unanswered(why)),
        };
        self.refuse_unless_held(identity, volume, &record, &segments)
            .map(drop)
    }

    /// The live layer of `volume` a store new to this server does not serve:
    /// the record has it open here, not left by another worker, with no local
    /// record of it and no map of it in the pool. None when the store is not
    /// new or the layer is refused already.
    fn not_served_here(
        &self,
        identity: &crate::identity::Identity,
        record: &super::cluster::Volume,
        segments: &[Segment],
    ) -> Result<Option<LayerName>, EngineError> {
        let Some(live) = record.chain.live.clone() else {
            return Ok(None);
        };
        let open_here = record.open.as_ref() == Some(&self.shared.pools.node);
        if !identity.fresh()
            || !open_here
            || record.left.is_some()
            || identity.is_behind(&live)
            || LayerStore::exists(&self.shared.layers_root, live.as_str())
        {
            return Ok(None);
        }
        let any = AnyLayer::Disk(live.clone());
        if !self
            .shared
            .pools
            .find(&any, segments)?
            .map_writers
            .is_empty()
        {
            return Ok(None);
        }
        Ok(Some(live))
    }

    /// Refuses `volume`, not warm here, from then on, when the store is new
    /// to this server and does not serve its live layer (see
    /// [`Self::not_served_here`]); tells the worker so. Answers the live layer
    /// refused.
    fn refuse_unless_held(
        &self,
        identity: &crate::identity::Identity,
        volume: &VolumeName,
        record: &super::cluster::Volume,
        segments: &[Segment],
    ) -> Result<Option<LayerName>, EngineError> {
        let Some(live) = self.not_served_here(identity, record, segments)? else {
            return Ok(None);
        };
        tracing::error!(%volume, layer = %live, store = identity.id(), "a live layer the volume's record has open on this worker is not in this store, which is new to this server: what the pool has of it may lack its newest writes, so it is not served here");
        identity
            .refuse(volume, &live)
            .map_err(|source| EngineError::Io {
                what: String::from("keeping the store's identity"),
                source,
            })?;
        self.shared.tell(Told::Behind {
            volume: volume.clone(),
            live: live.clone(),
        });
        Ok(Some(live))
    }

    /// The layer the writes of `volume`, warm here, go to.
    pub fn live_of(&self, volume: &VolumeName) -> Option<LayerName> {
        self.disk(volume)?
            .chain()
            .live
            .as_ref()
            .map(|live| live.name.clone())
    }

    /// Keeps `volume`'s log from `from` on, not given back, for a worker
    /// that follows it for a move and has read its live layer `live` up to
    /// there; whether `live` is still the volume's live layer here, which
    /// is when it is kept.
    pub fn keep_log(&self, volume: &VolumeName, live: &LayerName, from: u64) -> bool {
        self.keep_log_for(volume, live, from, KEPT_FOR_FOLLOWER)
    }

    /// As [`Engine::keep_log`], kept `kept` from now rather than
    /// [`KEPT_FOR_FOLLOWER`].
    #[doc(hidden)]
    pub fn keep_log_for(
        &self,
        volume: &VolumeName,
        live: &LayerName,
        from: u64,
        kept: Duration,
    ) -> bool {
        let Some(disk) = self.disk(volume) else {
            return false;
        };
        let chain = disk.chain();
        let Some(layer) = chain.live.as_ref().filter(|layer| layer.name == *live) else {
            return false;
        };
        layer.keep_for_follower(from, Instant::now() + kept);
        true
    }

    pub fn disk(&self, volume: &VolumeName) -> Option<Arc<Disk>> {
        let slot = self.volumes.lock().ok()?.get(volume).cloned()?;
        slot.lock().ok()?.clone()
    }

    pub fn warm(&self, volume: &VolumeName) -> Result<Arc<Disk>, EngineError> {
        self.warm_as(volume, false)
    }

    /// Warms `volume` for a machine on its way here that has not run here: a
    /// live layer this opens is held released until [`Engine::resume`], as
    /// one taken over is, and nothing of it is given back. A volume warm here
    /// already is answered as it is.
    pub fn warm_until_resumed(&self, volume: &VolumeName) -> Result<Arc<Disk>, EngineError> {
        self.warm_as(volume, true)
    }

    fn warm_as(&self, volume: &VolumeName, until_resumed: bool) -> Result<Arc<Disk>, EngineError> {
        if self.shared.is_stopped() {
            return Err(EngineError::Stopped);
        }
        {
            let _opening = self.forgetting.read().map_err(|_| EngineError::Stopped)?;
            let slot = self.slot(volume)?;
            let slot = slot.lock().map_err(|_| EngineError::Stopped)?;
            if let Some(disk) = slot.as_ref() {
                return Ok(Arc::clone(disk));
            }
        }
        let started = Instant::now();
        let ((record, segments), opening) = self.volume_then_opening(volume)?;
        let slot = self.slot(volume)?;
        let mut slot = slot.lock().map_err(|_| EngineError::Stopped)?;
        if let Some(disk) = slot.as_ref() {
            return Ok(Arc::clone(disk));
        }
        if let Some(on) = &record.open
            && *on != self.shared.pools.node
        {
            return Err(EngineError::OpenElsewhere {
                volume: volume.clone(),
                on: on.clone(),
            });
        }
        let mut chain = record.chain.clone();
        // A live layer made here and now is new by construction: nothing of
        // it was ever in a store this server had, and a store new to it does
        // not refuse it.
        let mut made_here = false;
        if let Some(live) = &record.chain.live
            && self.froze_here(live, &segments)?
        {
            made_here = true;
            let fresh = fresh_live(volume);
            tracing::warn!(%volume, layer = %live, %fresh, "this worker froze the volume's live layer and the cluster did not hear of it; it is told again");
            self.shared.tell(Told::Frozen {
                volume: volume.clone(),
                live: fresh.clone(),
            });
            chain.frozen.push(live.clone());
            chain.live = Some(fresh);
        }
        let mut frozen = Vec::with_capacity(chain.frozen.len());
        for together in chain.frozen.chunks(READ_AHEAD) {
            let mut read = self.read_ahead_of_opening(together, &segments);
            for name in together {
                frozen.push(self.frozen_layer(name, &segments, read.remove(name))?);
            }
        }
        let live = match &chain.live {
            Some(name) => Some(self.live_layer(
                volume,
                name,
                record.left.as_ref(),
                &segments,
                until_resumed,
                record.open.as_ref() == Some(&self.shared.pools.node)
                    && record.left.is_none()
                    && !made_here,
            )?),
            None => None,
        };
        let extents: usize = frozen
            .iter()
            .chain(live.iter())
            .map(|layer| layer.extents())
            .sum();
        let disk = Arc::new(Disk::new(
            volume.clone(),
            record.size,
            Chain::new(live, frozen),
        ));
        tracing::info!(
            %volume,
            layers = disk.layers().len(),
            extents,
            took = ?started.elapsed(),
            "a volume is warm"
        );
        *slot = Some(Arc::clone(&disk));
        drop(slot);
        drop(opening);
        self.unfollow(volume);
        Ok(disk)
    }

    /// What the log of `name` holds, while this engine has the layer.
    pub fn log_stats(&self, name: &LayerName) -> Option<LogStats> {
        self.known(name).map(|layer| layer.stats())
    }

    fn known(&self, name: &LayerName) -> Option<Arc<Layer>> {
        self.layers.lock().ok()?.get(name).cloned()
    }

    fn remember(&self, layer: &Arc<Layer>) {
        if let Ok(mut layers) = self.layers.lock() {
            layers.insert(layer.name.clone(), Arc::clone(layer));
        }
        // A layer opened here may already be whole in the pool, or pushed
        // in part, with its local copy here: the room keeper may let it go.
        self.shared.may_drop();
    }

    fn start_pushing(&self, layer: &Arc<Layer>) {
        layer.owe_what_it_would_give_back();
        let before = self
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        let whole: Vec<*const Layer> = before
            .iter()
            .filter(|held| held.phase() == Phase::Whole)
            .map(Arc::as_ptr)
            .collect();
        if let Ok(mut pushing) = self.pushing.lock() {
            pushing.retain(|held| !whole.contains(&Arc::as_ptr(held)));
            pushing.push(Arc::clone(layer));
        }
        if !whole.is_empty() {
            self.shared.may_drop();
        }
        let shared = Arc::clone(&self.shared);
        let pushed = Arc::clone(layer);
        self.shared
            .spawn(format!("virtax-push-{}", layer.name), move || {
                virtax_pool::in_background(|| push(&shared, &pushed));
            });
        if layer.phase() == Phase::Live {
            let shared = Arc::clone(&self.shared);
            let cleaned = Arc::clone(layer);
            self.shared
                .spawn(format!("virtax-clean-{}", layer.name), move || {
                    keep_clean(&shared, &cleaned)
                });
        }
    }

    fn holds_all(&self, found: &Found) -> bool {
        found.held_elsewhere == 0 && found.sealed == 0
    }

    /// Whether this worker's local copy of layer `name` may be read as the
    /// layer: its record names the layer, and no segment of the layer's log
    /// in the pool was written by another node at or after where this copy
    /// began to be its own (`local_from`). A copy left from before another
    /// worker wrote the layer is never read; the layer is read from the pool.
    /// For a live layer, also nothing of the log in the pool from there on
    /// lies past this copy's last segment.
    fn local_store_fits(&self, name: &LayerName, found: &Found, live: bool) -> Result<(), String> {
        let dir = self.shared.layers_root.join(escaped(name.as_str()));
        let Some(state) = fs::read(dir.join("layer"))
            .ok()
            .and_then(|record| LayerState::decode(&record).ok())
            .filter(|state| state.layer == name.as_str() && state.segment == self.shared.segment)
        else {
            return Err("its record does not name this layer".to_owned());
        };
        let own_from = match state.local_from {
            u64::MAX => u64::MAX,
            from => from / self.shared.segment,
        };
        let here = self.shared.pools.node.as_str();
        if let Some((ordinal, writer)) = found
            .log_writers
            .iter()
            .find(|(ordinal, writer)| writer.as_str() != here && u64::from(**ordinal) >= own_from)
        {
            return Err(format!(
                "{writer} wrote segment {ordinal} of its log, at or after where this copy began to be this worker's own ({})",
                state.local_from
            ));
        }
        if !live {
            return Ok(());
        }
        let last_local = fs::read_dir(&dir).ok().and_then(|entries| {
            entries
                .filter_map(Result::ok)
                .filter_map(|entry| entry.file_name().to_str()?.parse::<u64>().ok())
                .max()
        });
        match found
            .log
            .keys()
            .map(|ordinal| u64::from(*ordinal))
            .filter(|ordinal| *ordinal >= own_from)
            .find(|ordinal| last_local.is_none_or(|last| *ordinal > last))
        {
            Some(ordinal) => Err(format!(
                "the pool has segment {ordinal} of its log, past this copy's last ({last_local:?})"
            )),
            None => Ok(()),
        }
    }

    /// Moves this worker's copy of live layer `name`, which may not be read
    /// as the layer, out of the way while the layer is read from the pool;
    /// none when this worker has no copy.
    fn hold(&self, name: &LayerName) -> Result<Option<std::path::PathBuf>, EngineError> {
        let dir = self.shared.layers_root.join(escaped(name.as_str()));
        if !dir.exists() {
            return Ok(None);
        }
        let holding = self.shared.layers_root.join(HELD);
        let held = holding.join(escaped(name.as_str()));
        fs::create_dir_all(&holding)
            .and_then(|()| fs::rename(&dir, &held))
            .map_err(|source| EngineError::Io {
                what: format!("holding {} aside", dir.display()),
                source,
            })?;
        Ok(Some(held))
    }

    /// Puts this worker's copy of `name` back where it was, as no layer was
    /// opened in its place.
    fn put_held_back(&self, name: &LayerName, held: &Path) -> Result<(), EngineError> {
        let dir = self.shared.layers_root.join(escaped(name.as_str()));
        fs::rename(held, &dir).map_err(|source| EngineError::Io {
            what: format!("putting {} back", dir.display()),
            source,
        })
    }

    /// Puts back, as this engine starts, every copy an open that a crash cut
    /// short left held aside, in place of whatever that open made from the
    /// pool: only an open holds a copy aside, and it puts it back or deletes
    /// it before it ends, so nothing else can have been made in its place.
    fn put_back_held(&self) -> Result<(), EngineError> {
        let holding = self.shared.layers_root.join(HELD);
        let entries = match fs::read_dir(&holding) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(source) => {
                return Err(EngineError::Io {
                    what: format!("listing {}", holding.display()),
                    source,
                });
            }
        };
        for entry in entries.filter_map(Result::ok) {
            let file = entry.file_name();
            let Some(name) = file.to_str().and_then(unescaped).map(LayerName::from) else {
                continue;
            };
            remove_dir(&self.shared.layers_root.join(&file), &name)?;
            tracing::warn!(layer = %name, "this worker's copy of a layer, held aside by an open a crash cut short, is put back");
            self.put_held_back(&name, &entry.path())?;
        }
        Ok(())
    }

    /// Deletes this worker's copy of `name` once the layer is opened from
    /// the pool in its place.
    fn drop_held(
        &self,
        name: &LayerName,
        held: std::path::PathBuf,
        why: Option<String>,
    ) -> Result<(), EngineError> {
        static DROPPED_HELD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let aside = self.shared.layers_root.join(super::room::DROPPED);
        let away = aside.join(format!(
            "held-{}-{}",
            DROPPED_HELD.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            escaped(name.as_str())
        ));
        tracing::warn!(layer = %name, why, "this worker's copy of a layer is set aside, and the layer is read from the pool");
        match fs::create_dir_all(&aside).and_then(|()| fs::rename(&held, &away)) {
            Ok(()) => {
                super::room::deleted(&[away]);
                Ok(())
            }
            Err(error) => {
                tracing::warn!(layer = %name, %error, "this worker's copy of a layer cannot be set aside to be deleted; it is deleted where it is");
                fs::remove_file(held.join("layer"))
                    .or_else(|error| match error.kind() {
                        std::io::ErrorKind::NotFound => Ok(()),
                        _ => Err(error),
                    })
                    .and_then(|()| fs::remove_dir_all(&held))
                    .map_err(|source| EngineError::Io {
                        what: format!("deleting {}", held.display()),
                        source,
                    })
            }
        }
    }

    /// Refuses to make live layer `name` of `volume` here while a copy of it
    /// is held aside: only an open whose last step failed leaves one while
    /// the engine runs, and it is put back as the engine starts again, so
    /// nothing may be made or written in its place before then.
    pub(super) fn refuse_while_held(
        &self,
        volume: &VolumeName,
        name: &LayerName,
    ) -> Result<(), EngineError> {
        let held = self
            .shared
            .layers_root
            .join(HELD)
            .join(escaped(name.as_str()));
        if !held.exists() {
            return Ok(());
        }
        tracing::error!(%volume, layer = %name, "this worker's copy of a live layer is held aside by an open that did not finish; the layer is not opened here until the storage server starts again");
        Err(EngineError::Invalid(format!(
            "this worker's copy of live layer {name} of volume {volume} is held aside by an open that did not finish; it is opened here again once the storage server has started again"
        )))
    }

    /// Sets aside this worker's copy of `name` when it may not be read as the
    /// layer, so that the layer is opened from the pool.
    fn set_aside_unless_fits(
        &self,
        name: &LayerName,
        found: &Found,
        live: bool,
    ) -> Result<bool, EngineError> {
        if !LayerStore::exists(&self.shared.layers_root, name.as_str()) {
            return Ok(false);
        }
        let why = match self.local_store_fits(name, found, live) {
            Ok(()) => return Ok(true),
            Err(why) => why,
        };
        let dir = self.shared.layers_root.join(escaped(name.as_str()));
        let aside = self.shared.layers_root.join(super::room::DROPPED);
        static ASIDE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let away = aside.join(format!(
            "aside-{}-{}",
            ASIDE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            escaped(name.as_str())
        ));
        tracing::warn!(layer = %name, why, "this worker's copy of a layer is set aside, and the layer is read from the pool");
        fs::create_dir_all(&aside)
            .and_then(|()| fs::rename(&dir, &away))
            .map_err(|source| EngineError::Io {
                what: format!("setting aside {}", dir.display()),
                source,
            })?;
        super::room::deleted(&[away]);
        Ok(false)
    }

    /// Runs `open` for layer `name` while no other opening of that layer
    /// runs here: two volumes over the same layer warmed at once open it
    /// once, the second finding it known, and never write its local copy at
    /// the same time.
    fn opening<T>(&self, name: &LayerName, open: impl FnOnce() -> T) -> T {
        let door = {
            let mut doors = self.doors.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(doors.entry(name.clone()).or_default())
        };
        let opened = {
            let _open = door.lock().unwrap_or_else(PoisonError::into_inner);
            open()
        };
        let mut doors = self.doors.lock().unwrap_or_else(PoisonError::into_inner);
        if Arc::strong_count(&door) == 2 {
            doors.remove(name);
        }
        opened
    }

    /// What the pool holds of each of `names` that this engine has not open,
    /// read together, for as many of them as the engine gives leave to (the
    /// rest are read at their turns): the warm then opens `names` one after
    /// another as before, each from what was read for it, so that a long
    /// chain waits for the pool about once a chunk, not once a layer. Only
    /// reads are made here; what each layer's opening tells and keeps happens
    /// there, in the chain's order. Each layer read holds its leave until it
    /// is opened, or dropped unopened.
    fn read_ahead_of_opening(
        &self,
        names: &[LayerName],
        segments: &[Segment],
    ) -> HashMap<LayerName, Result<Read, EngineError>> {
        let unknown: Vec<&LayerName> = names
            .iter()
            .filter(|name| self.known(name).is_none())
            .collect();
        let leaves = self.reading_ahead.take(unknown.len());
        let mut read = HashMap::with_capacity(leaves.len());
        std::thread::scope(|scope| {
            let reading: Vec<_> = unknown
                .iter()
                .zip(leaves)
                .map(|(name, ahead)| {
                    let any = AnyLayer::Disk((*name).clone());
                    let reading = scope.spawn(move || {
                        let found = self.shared.pools.find_all(&any, segments)?;
                        let map = (!found.map.is_empty())
                            .then(|| self.read_map(name, &found, AHEAD_BODY));
                        Ok((found, map))
                    });
                    (name, ahead, reading)
                })
                .collect();
            for (name, ahead, reading) in reading {
                if let Ok(found) = reading.join() {
                    read.insert(
                        (*name).clone(),
                        found.map(|(found, map)| Read {
                            found,
                            map,
                            _ahead: ahead,
                        }),
                    );
                }
            }
        });
        read
    }

    /// Sets how many frozen layers this engine reads ahead of opening them
    /// (0: each at its turn), for the tests that compare a warm both ways.
    #[cfg(feature = "testing")]
    pub fn read_ahead_at_most(&self, layers: usize) {
        self.reading_ahead
            .limit
            .store(layers, std::sync::atomic::Ordering::Relaxed);
    }

    /// The most frozen layers this engine has held read ahead at once, and
    /// how many leaves to read one ahead it has given in all.
    #[cfg(feature = "testing")]
    pub fn read_ahead_held_most_and_given(&self) -> (usize, usize) {
        let held = self
            .reading_ahead
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        (held.most, held.given)
    }

    /// The layers this engine has open, by name.
    #[cfg(feature = "testing")]
    pub fn known_layers(&self) -> Vec<LayerName> {
        let mut names: Vec<LayerName> = self
            .layers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        names.sort();
        names
    }

    /// Gives back the places of the checkpoint slot `volume`'s live layer
    /// writes next, as a layer of the build before had none there until it
    /// first wrote that slot: how many.
    #[cfg(feature = "testing")]
    pub fn give_back_next_checkpoint_slot(&self, volume: &VolumeName) -> usize {
        let Some(live) = self.disk(volume).and_then(|disk| disk.chain().live.clone()) else {
            return 0;
        };
        super::layer::give_back_next_checkpoint_slot(&self.shared, &live)
    }

    /// The worker's room as last answered: free, kept, the band then, and
    /// how long ago.
    pub fn last_room(&self) -> Option<(u64, u64, u64, Duration)> {
        self.last_room
            .lock()
            .ok()
            .and_then(|seen| *seen)
            .map(|(free, kept, band, at)| (free, kept, band, at.elapsed()))
    }

    /// Runs `hook` between an order's first look at the store's marks and
    /// its second, for a test that has a KnownStore come between them.
    #[cfg(feature = "testing")]
    pub fn between_store_reads(
        &self,
        hook: impl Fn(&crate::identity::Identity) + Send + Sync + 'static,
    ) {
        *self
            .shared
            .between_store_reads
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(hook));
    }

    /// Holds every live layer's cleaning, or lets it go on, for a test that
    /// builds a log over its bound while the pool has room.
    #[cfg(feature = "testing")]
    pub fn hold_cleaning(&self, held: bool) {
        self.shared
            .cleaning_held
            .store(held, std::sync::atomic::Ordering::Release);
    }

    fn frozen_layer(
        &self,
        name: &LayerName,
        segments: &[Segment],
        read: Option<Result<Read, EngineError>>,
    ) -> Result<Arc<Layer>, EngineError> {
        self.opening(name, || self.frozen_layer_once(name, segments, read))
    }

    fn frozen_layer_once(
        &self,
        name: &LayerName,
        segments: &[Segment],
        read: Option<Result<Read, EngineError>>,
    ) -> Result<Arc<Layer>, EngineError> {
        if let Some(layer) = self.known(name) {
            if layer.phase() == Phase::Live {
                return Err(EngineError::Invalid(format!(
                    "layer {name} is frozen in the volume's chain but still takes writes on this worker"
                )));
            }
            if layer.phase() == Phase::Whole {
                self.tell_whole_unless_agreed(&layer, segments);
            }
            return Ok(layer);
        }
        let any = AnyLayer::Disk(name.clone());
        // The leave a layer read ahead holds goes back once it is opened.
        let (found, map, _ahead) = match read {
            Some(read) => {
                let Read { found, map, _ahead } = read?;
                (found, map, Some(_ahead))
            }
            None => (self.shared.pools.find_all(&any, segments)?, None, None),
        };
        self.give_back_strays(name, &found);
        let end = found
            .log
            .keys()
            .next_back()
            .map_or(0, |last| (u64::from(*last) + 1) * self.shared.segment);
        if !found.map.is_empty()
            && let Some(layer) = self.whole_layer(
                name,
                &found,
                end,
                map.unwrap_or_else(|| self.read_map(name, &found, u64::MAX)),
            )?
        {
            self.remember(&layer);
            self.tell_whole_unless_agreed(&layer, segments);
            return Ok(layer);
        }
        found.refuse_overwritten(&any)?;
        let mine = self.holds_all(&found);
        if self.set_aside_unless_fits(name, &found, true)? {
            let layer = self.recovered(name, &found, Phase::Sealed)?;
            self.remember(&layer);
            self.start_pushing(&layer);
            return Ok(layer);
        }
        if mine && !found.log.is_empty() {
            let layer = self.replayed(name, &found, end, Phase::Sealed)?;
            self.remember(&layer);
            self.start_pushing(&layer);
            return Ok(layer);
        }
        Err(EngineError::NotWhole(any))
    }

    /// Tells that `layer`, whole in the pool, is whole when this storage
    /// server has not told it since it started and the cluster still has
    /// places held for it: its whole was told before and never agreed (the
    /// worker told stopped first), and nothing else lets go of those places.
    fn tell_whole_unless_agreed(&self, layer: &Layer, segments: &[Segment]) {
        let name = &layer.name;
        if self.shared.told_whole(name) {
            return;
        }
        let any = AnyLayer::Disk(name.clone());
        let held: Vec<(&PoolName, u64)> = segments
            .iter()
            .filter(|segment| matches!(&segment.usage, Use::Held { layer, .. } if *layer == any))
            .map(|segment| (&segment.on, segment.at))
            .collect();
        if held.is_empty() {
            return;
        }
        tracing::warn!(layer = %name, ?held, "a layer whole in the pool still has places held for it: it is told whole again");
        self.shared.tell(Told::Whole {
            layer: any,
            of: layer.whole_places(),
        });
    }

    /// Tells again that each of `layers` that is whole here is whole, when
    /// the cluster still holds places of it for this worker: its whole was
    /// told once and never agreed (refused, or lost by the cluster), and
    /// once `volume` is let go no other worker would seal it, so it would be
    /// readable here only. Told before the volume is told dropped, so the
    /// cluster agrees it first.
    pub(super) fn whole_again_before_letting_go(&self, volume: &VolumeName, layers: &[Arc<Layer>]) {
        let Ok((_, segments)) = self.shared.cluster.volume(volume) else {
            return;
        };
        let here = &self.shared.pools.node;
        for layer in layers.iter().filter(|layer| layer.phase() == Phase::Whole) {
            let any = AnyLayer::Disk(layer.name.clone());
            let held_here = segments.iter().any(|segment| {
                matches!(&segment.usage, Use::Held { by, layer: held } if by == here && *held == any)
            });
            if held_here {
                tracing::warn!(%volume, layer = %layer.name, "a layer this worker made whole still has places held for it as the volume is let go: it is told whole again");
                self.shared.tell(Told::Whole {
                    layer: any,
                    of: layer.whole_places(),
                });
            }
        }
    }

    /// Gives back the places the cluster holds by this worker for layer
    /// `name` that hold no header of it: grants whose header was never
    /// written, before a crash or because the write failed. Were they kept,
    /// sealing the layer would seal them for it, and a reader would find a
    /// place sealed for the layer that holds another.
    /// Gives back the strays kept when `volume`'s live layer was opened held,
    /// now that it is resumed here.
    pub(super) fn give_back_held_strays(&self, volume: &VolumeName) {
        let kept = self
            .held_strays
            .lock()
            .ok()
            .and_then(|mut held| held.remove(volume));
        if let Some((layer, segments)) = kept {
            tracing::warn!(%volume, %layer, places = ?segments, "places granted to a held layer hold no header of it; it is resumed here, so they are given back");
            self.shared.tell(Told::GivenBack {
                layer: AnyLayer::Disk(layer),
                segments,
            });
        }
    }

    /// Forgets the strays kept for `volume`'s held live layer: it is given up
    /// here, and they are the next writer's.
    pub(super) fn forget_held_strays_of(&self, volume: &VolumeName) {
        if let Ok(mut held) = self.held_strays.lock() {
            held.remove(volume);
        }
    }

    fn give_back_strays(&self, name: &LayerName, found: &Found) {
        if found.strays.is_empty() {
            return;
        }
        tracing::warn!(layer = %name, places = ?found.strays, "places granted to the layer hold no header of it; they are given back");
        self.shared.tell(Told::GivenBack {
            layer: AnyLayer::Disk(name.clone()),
            segments: found.strays.clone(),
        });
    }

    /// Gives back the places granted to a memory or state layer that its
    /// writing, now done, did not use.
    pub(super) fn give_back_unused(&self, layer: &AnyLayer, places: &[PoolPlace]) {
        if places.is_empty() {
            return;
        }
        let segments: Vec<(PoolName, u64)> = places
            .iter()
            .map(|place| (place.name.clone(), place.at))
            .collect();
        tracing::warn!(%layer, places = ?segments, "places granted to the layer that it did not use are given back");
        self.shared.tell(Told::GivenBack {
            layer: layer.clone(),
            segments,
        });
    }

    /// Gives back, once a memory or state layer is written and before it is
    /// told whole, the places `unused` and every other place the cluster
    /// (`asked`, asked again now) holds by this worker for the layer that
    /// `written` does not have: a grant agreed whose answer never came here,
    /// as when the worker was started again between the two. Nothing else
    /// asks for this layer and its writing is done, so none of them is
    /// written; so its whole seals only the layer's own places, never one
    /// that holds another layer's old header.
    pub(super) fn give_back_unwritten(
        &self,
        layer: &AnyLayer,
        asked: Option<Vec<Segment>>,
        written: &BTreeMap<u32, PoolPlace>,
        unused: &[PoolPlace],
    ) {
        self.give_back_unused(layer, unused);
        let Some(asked) = asked else {
            return;
        };
        let node = &self.shared.pools.node;
        let beyond: Vec<(PoolName, u64)> = asked
            .into_iter()
            .filter(|segment| {
                matches!(&segment.usage, Use::Held { by, layer: of } if by == node && of == layer)
            })
            .map(|segment| (segment.on, segment.at))
            .filter(|(on, at)| {
                !written
                    .values()
                    .chain(unused)
                    .any(|place| place.name == *on && place.at == *at)
            })
            .collect();
        if beyond.is_empty() {
            return;
        }
        tracing::warn!(%layer, places = ?beyond, "places the cluster holds by this worker for the layer that its writing never had (a grant whose answer was lost) are given back before it is whole");
        self.shared.tell(Told::GivenBack {
            layer: layer.clone(),
            segments: beyond,
        });
    }

    /// The map of a frozen layer as the pool holds it in `found`: its head,
    /// and, when the head is the layer's and its body is at most `body_at_most`
    /// bytes, its body (a larger one is read when the layer is opened).
    fn read_map(&self, name: &LayerName, found: &Found, body_at_most: u64) -> MapRead {
        let layout = Stream {
            segment: self.shared.segment,
        };
        let mut head = vec![0; BLOCK];
        if let Err(error) = layout.read(&found.map, 0, &mut head) {
            return MapRead {
                head: Err(error),
                body: None,
            };
        }
        let body = match MapHeader::decode(&head) {
            Ok(header)
                if header.tag == tag(name.as_str())
                    && header.stream_bytes() - BLOCK_U64 <= body_at_most =>
            {
                let mut body = vec![0; (header.stream_bytes() - BLOCK_U64) as usize];
                Some(layout.read(&found.map, BLOCK_U64, &mut body).map(|()| body))
            }
            Ok(_) | Err(_) => None,
        };
        MapRead {
            head: Ok(head),
            body,
        }
    }

    fn whole_layer(
        &self,
        name: &LayerName,
        found: &Found,
        end: u64,
        map: MapRead,
    ) -> Result<Option<Arc<Layer>>, EngineError> {
        let head = map.head?;
        let header = match MapHeader::decode(&head) {
            Ok(header) if header.tag == tag(name.as_str()) => header,
            Ok(_) | Err(_) => {
                tracing::info!(layer = %name, "a frozen layer's map is not whole in the pool");
                return Ok(None);
            }
        };
        let readable = match map.body {
            Some(read) => read,
            None => {
                let layout = Stream {
                    segment: self.shared.segment,
                };
                let mut body = vec![0; (header.stream_bytes() - BLOCK_U64) as usize];
                layout.read(&found.map, BLOCK_U64, &mut body).map(|()| body)
            }
        };
        let extents = match readable.map(|body| decode_extents(&header, &body)) {
            Ok(Ok(extents)) => extents,
            Ok(Err(error)) => {
                tracing::info!(layer = %name, %error, "a frozen layer's map is not whole in the pool");
                return Ok(None);
            }
            Err(EngineError::Invalid(why)) => {
                tracing::info!(layer = %name, why, "a frozen layer's map is not whole in the pool");
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if !found.overwritten.is_empty() {
            let missing: Vec<u32> = referenced(&extents, self.shared.segment)
                .into_iter()
                .filter(|ordinal| !found.log.contains_key(ordinal))
                .collect();
            if !missing.is_empty() {
                tracing::error!(layer = %name, overwritten = ?found.overwritten, ?missing, "a place sealed for the layer holds another layer, and the layer's map needs segments it does not find");
                found.refuse_overwritten(&AnyLayer::Disk(name.clone()))?;
            }
            tracing::error!(layer = %name, overwritten = ?found.overwritten, "places sealed for the layer hold another layer; the layer's map reaches none of them, so they are passed over");
        }
        self.set_aside_unless_fits(name, found, false)?;
        let store = LayerStore::open(
            &self.shared.layers_root,
            name.as_str(),
            self.shared.segment,
            self.shared.chunk,
            Opening::Pooled { end },
            self.shared.writer()?,
        )?
        .ok_or(EngineError::Stopped)?;
        for (ordinal, place) in &found.log {
            store.set_place(*ordinal, place.clone());
        }
        let log = Log {
            end: header.log_end,
            seq: header.next_seq,
            phase: Phase::Whole,
            ends: BTreeMap::new(),
            dirty: BTreeSet::new(),
            pushed: header.log_end,
            failure: None,
            dropped: false,
            released: false,
            held: false,
            quiet: false,
        };
        let layer = Layer::new(name.clone(), store, ExtentMap::from_extents(&extents), log);
        layer.set_map_places(found.map.clone());
        let unfound = referenced(&extents, self.shared.segment)
            .into_iter()
            .filter(|ordinal| !found.log.contains_key(ordinal))
            .count();
        match unfound {
            0 => layer.found_whole_at(found_places(found)),
            unfound => tracing::warn!(
                layer = %name,
                unfound,
                "segments of the log a whole layer's map reaches are not among the places the cluster names for it (a view behind, or a damaged layer): its whole names no place"
            ),
        }
        Ok(Some(layer))
    }

    fn recovered(
        &self,
        name: &LayerName,
        found: &Found,
        phase: Phase,
    ) -> Result<Arc<Layer>, EngineError> {
        let store = LayerStore::open(
            &self.shared.layers_root,
            name.as_str(),
            self.shared.segment,
            self.shared.chunk,
            Opening::Recover,
            self.shared.writer()?,
        )?
        .ok_or(EngineError::Stopped)?;
        for (ordinal, place) in &found.log {
            store.set_place(*ordinal, place.clone());
        }
        let layer_tag = tag(name.as_str());
        let newest = newest_checkpoint(
            Some(store.dir()),
            &found.checkpoint,
            self.shared.segment,
            layer_tag,
        );
        let replayed = replay(&store, layer_tag, newest.as_ref())?;
        let pooled = match store.local_from() {
            0 => BLOCK_U64,
            from => from + BLOCK_U64,
        };
        let mut ends = replayed.ends;
        let mut end = replayed.end;
        if let Some(own) = store.local_from().checked_sub(1).filter(|_| end < pooled) {
            ends.insert(store.ordinal(own), end);
            end = pooled;
        }
        let segment = self.shared.segment;
        if phase == Phase::Live && end % segment > BLOCK_U64 {
            let last = store.ordinal(end - 1);
            ends.insert(last, end);
            end = (u64::from(last) + 1) * segment + BLOCK_U64;
        }
        let pushed = fs::read(store.dir().join("pushed"))
            .ok()
            .and_then(|record| Pushed::decode(&record).ok())
            .filter(|marker| marker.tag == layer_tag)
            .map_or(pooled, |marker| marker.through.max(pooled))
            .max(replayed.from)
            .min(end);
        tracing::info!(layer = %name, end, batches = replayed.seq, from = replayed.from, pushed, "a layer's log was read back from this worker's disk");
        let log = Log {
            end,
            seq: replayed.seq,
            phase,
            ends,
            dirty: BTreeSet::new(),
            pushed,
            failure: None,
            dropped: false,
            released: false,
            held: false,
            quiet: false,
        };
        let from = replayed.from;
        let layer = Layer::new(name.clone(), store, replayed.map, log);
        layer.set_map_places(found.map.clone());
        layer.set_checkpoints(&found.checkpoint, newest.as_ref(), from);
        Ok(layer)
    }

    fn replayed(
        &self,
        name: &LayerName,
        found: &Found,
        end: u64,
        phase: Phase,
    ) -> Result<Arc<Layer>, EngineError> {
        let store = LayerStore::open(
            &self.shared.layers_root,
            name.as_str(),
            self.shared.segment,
            self.shared.chunk,
            Opening::Fresh { local_from: end },
            self.shared.writer()?,
        )?
        .ok_or(EngineError::Stopped)?;
        for (ordinal, place) in &found.log {
            store.set_place(*ordinal, place.clone());
        }
        let newest = newest_checkpoint(
            None,
            &found.checkpoint,
            self.shared.segment,
            tag(name.as_str()),
        )
        .filter(|checkpoint| checkpoint.at <= end + BLOCK_U64);
        let replayed = match replay(&store, tag(name.as_str()), newest.as_ref()) {
            Ok(replayed) => replayed,
            Err(error) => {
                store.fetches_ended();
                return Err(error.into());
            }
        };
        tracing::info!(layer = %name, end = replayed.end, batches = replayed.seq, from = replayed.from, "a layer's log was read back from the pool");
        let from = replayed.from;
        let mut ends = replayed.ends;
        let (log_end, pushed) = match phase {
            Phase::Live if end > 0 => {
                let last = u32::try_from(end / self.shared.segment - 1).unwrap_or(u32::MAX);
                ends.insert(last, replayed.end.min(end));
                (end + BLOCK_U64, end + BLOCK_U64)
            }
            Phase::Live | Phase::Sealing | Phase::Sealed | Phase::Whole => {
                (replayed.end, replayed.end)
            }
        };
        let log = Log {
            end: log_end,
            seq: replayed.seq,
            phase,
            ends,
            dirty: BTreeSet::new(),
            pushed,
            failure: None,
            dropped: false,
            released: false,
            held: false,
            quiet: false,
        };
        let layer = Layer::new(name.clone(), store, replayed.map, log);
        layer.set_map_places(found.map.clone());
        layer.set_checkpoints(&found.checkpoint, newest.as_ref(), from);
        Ok(layer)
    }

    /// The live layer `name` of `volume`, opened here only when it has every
    /// batch the worker that had it `left` at a switch: a layer that has
    /// fewer is neither kept nor pushed nor cleaned here, so that nothing of
    /// it is written before the volume is opened.
    /// `open_here` when the volume's record has it open on this worker
    /// already, as it has once a machine of it ran here, and no switch left
    /// its live layer here (that case `short_of_left` judges).
    fn live_layer(
        &self,
        volume: &VolumeName,
        name: &LayerName,
        left: Option<&LiveLeft>,
        segments: &[Segment],
        until_resumed: bool,
        open_here: bool,
    ) -> Result<Arc<Layer>, EngineError> {
        self.opening(name, || {
            self.live_layer_once(volume, name, left, segments, until_resumed, open_here)
        })
    }

    fn live_layer_once(
        &self,
        volume: &VolumeName,
        name: &LayerName,
        left: Option<&LiveLeft>,
        segments: &[Segment],
        until_resumed: bool,
        open_here: bool,
    ) -> Result<Arc<Layer>, EngineError> {
        if let Some(layer) = self.known(name) {
            short_of_left(volume, &layer, left)?;
            if until_resumed && !layer.is_released() {
                layer.hold_released();
            }
            return Ok(layer);
        }
        self.refuse_while_held(volume, name)?;
        let identity = self.shared.identity.get();
        if identity.is_some_and(|identity| identity.is_behind(name)) {
            return Err(EngineError::Behind {
                volume: volume.clone(),
                layer: name.clone(),
            });
        }
        let any = AnyLayer::Disk(name.clone());
        let found = self.shared.pools.find(&any, segments)?;
        if let Some(by) = found.map_writers.values().next() {
            tracing::error!(layer = %name, by, "a layer the volume's record has live is whole in the pool; it is not opened");
            return Err(EngineError::FrozenInPool {
                layer: name.clone(),
                by: by.clone(),
            });
        }
        let end = found
            .log
            .keys()
            .next_back()
            .map_or(0, |last| (u64::from(*last) + 1) * self.shared.segment);
        let recorded = LayerStore::exists(&self.shared.layers_root, name.as_str());
        if let Some(identity) = identity {
            self.shared.between_store_reads(identity);
        }
        if let Some(identity) = identity
            && identity.fresh()
            && open_here
            && !recorded
        {
            tracing::error!(%volume, layer = %name, store = identity.id(), "a live layer the volume's record has open on this worker is not in this store, which is new to this server: what the pool has of it may lack its newest writes, so it is not served here");
            identity
                .refuse(volume, name)
                .map_err(|source| EngineError::Io {
                    what: String::from("keeping the store's identity"),
                    source,
                })?;
            self.shared.tell(Told::Behind {
                volume: volume.clone(),
                live: name.clone(),
            });
            return Err(EngineError::Behind {
                volume: volume.clone(),
                layer: name.clone(),
            });
        }
        // A KnownStore since the first look marks the layer before the store
        // is no longer new: read again, past the pool's answer.
        if identity.is_some_and(|identity| identity.is_behind(name)) {
            return Err(EngineError::Behind {
                volume: volume.clone(),
                layer: name.clone(),
            });
        }
        let fits = match recorded {
            true => self.local_store_fits(name, &found, true),
            false => Err("it has no record".to_owned()),
        };
        let held = match &fits {
            Ok(()) => None,
            Err(_) => self.hold(name)?,
        };
        let opened = match fits {
            Ok(()) => self.recovered(name, &found, Phase::Live),
            Err(_) if !found.log.is_empty() => self.replayed(name, &found, end, Phase::Live),
            Err(_) => {
                if open_here && !segments.iter().any(|segment| segment.layer() == Some(&any)) {
                    tracing::warn!(%volume, layer = %name, "a live layer the volume's record has open on this worker is opened with nothing in it: this worker holds no record of it and the cluster names no place of it; if it held anything, that is lost");
                }
                self.fresh(name)
            }
        };
        let refused = match &opened {
            Ok(layer) => short_of_left(volume, layer, left).err(),
            Err(_) => None,
        };
        let opened_from_pool = fits.is_err();
        match (&opened, &refused, held) {
            (Ok(_), None, Some(held)) => self.drop_held(name, held, fits.err())?,
            (Ok(layer), Some(_), held) if opened_from_pool => {
                layer.store.fetches_ended();
                remove_layer_dir(layer)?;
                if let Some(held) = held {
                    self.put_held_back(name, &held)?;
                }
            }
            (Err(_), _, Some(held)) => {
                remove_dir(&self.shared.layers_root.join(escaped(name.as_str())), name)?;
                self.put_held_back(name, &held)?;
            }
            _ => {}
        }
        let layer = opened?;
        if let Some(refused) = refused {
            return Err(refused);
        }
        match until_resumed {
            true => {
                layer.hold_released();
                if !found.strays.is_empty()
                    && let Ok(mut held) = self.held_strays.lock()
                {
                    held.insert(volume.clone(), (name.clone(), found.strays.clone()));
                }
            }
            false => self.give_back_strays(name, &found),
        }
        self.remember(&layer);
        self.start_pushing(&layer);
        Ok(layer)
    }

    /// Whether layer `name`, which the volume's record has live, is whole in
    /// the pool from a map this worker wrote: this worker froze it, and the
    /// cluster did not hear so.
    fn froze_here(&self, name: &LayerName, segments: &[Segment]) -> Result<bool, EngineError> {
        let found = self
            .shared
            .pools
            .find(&AnyLayer::Disk(name.clone()), segments)?;
        let here = self.shared.pools.node.as_str();
        Ok(!found.map_writers.is_empty()
            && found.map_writers.values().all(|by| by.as_str() == here))
    }

    pub(super) fn fresh_layer(&self, name: &LayerName) -> Result<Arc<Layer>, EngineError> {
        let layer = self.fresh(name)?;
        layer.began_here();
        Ok(layer)
    }

    pub(super) fn keep(&self, layer: &Arc<Layer>) {
        self.remember(layer);
    }

    fn fresh(&self, name: &LayerName) -> Result<Arc<Layer>, EngineError> {
        let store = LayerStore::open(
            &self.shared.layers_root,
            name.as_str(),
            self.shared.segment,
            self.shared.chunk,
            Opening::Fresh { local_from: 0 },
            self.shared.writer()?,
        )?
        .ok_or(EngineError::Stopped)?;
        let log = Log {
            end: BLOCK_U64,
            seq: 0,
            phase: Phase::Live,
            ends: BTreeMap::new(),
            dirty: BTreeSet::new(),
            pushed: BLOCK_U64,
            failure: None,
            dropped: false,
            released: false,
            held: false,
            quiet: false,
        };
        Ok(Layer::new(name.clone(), store, ExtentMap::default(), log))
    }

    pub fn freeze(&self, volume: &VolumeName, live: LayerName) -> Result<(), EngineError> {
        let _opening = self.forgetting.read().map_err(|_| EngineError::Stopped)?;
        let disk = self
            .disk(volume)
            .ok_or_else(|| EngineError::NotWarm(volume.clone()))?;
        let chain = disk.chain();
        let Some(old) = chain.live.clone() else {
            return Err(EngineError::NoLiveLayer(volume.clone()));
        };
        if old.is_released() {
            return Err(EngineError::Invalid(format!(
                "the live layer {} of volume {volume} is let go for a switch: it is taken back or given up, never frozen",
                old.name
            )));
        }
        if old.name == live {
            self.shared.tell(Told::Frozen {
                volume: volume.clone(),
                live,
            });
            return Ok(());
        }
        if self.known(&live).is_some() || chain.frozen.iter().any(|layer| layer.name == live) {
            return Err(EngineError::Invalid(format!(
                "layer {live} is already a layer on this worker and cannot be a new live layer"
            )));
        }
        let fresh = self.fresh(&live)?;
        fresh.began_here();
        let started = Instant::now();
        let mut frozen = chain.frozen.clone();
        frozen.push(Arc::clone(&old));
        disk.replace(Chain::new(Some(Arc::clone(&fresh)), frozen));
        let end = old.seal();
        let took = started.elapsed();
        self.remember(&fresh);
        self.start_pushing(&fresh);
        tracing::info!(%volume, frozen = %old.name, live = %live, end, ?took, "a volume's live layer is frozen");
        self.shared.tell(Told::Frozen {
            volume: volume.clone(),
            live,
        });
        old.sealed();
        Ok(())
    }

    /// Freezes `volume`'s live layer, written or not, for as long as the
    /// cluster's record has it among the volume's frozen layers, into the
    /// layer that follows it there: a capture or a hibernation agreed while
    /// this worker was behind or its program was down froze it in the record
    /// and not here. Each layer frozen so is made whole in the pool, empty as
    /// it may be, before the volume is let go; given up as it is, the record
    /// would name a frozen layer that is nowhere whole, and the volume could
    /// never be opened again. The record is asked again at every turn, since
    /// a capture can be agreed while a freeze is under way (a machine whose
    /// command ended is let go here before its stop is reported).
    ///
    /// What is left is the instant between the last answer and the give-up
    /// itself, which nothing on this worker can close: a freeze agreed in it
    /// leaves an empty frozen layer, with no place in the pool, that is not
    /// whole. `virtax-control layers --not-whole` lists it, and `virtax-control
    /// empty` records it whole once the volume's Dropped has cleared what
    /// this worker held of it.
    fn freeze_as_recorded(&self, volume: &VolumeName) -> Result<(), EngineError> {
        loop {
            let record = match self.shared.cluster.volume(volume) {
                Ok((record, _)) => record,
                Err(Asking::No(_)) => return Ok(()),
                Err(Asking::Unanswered(why)) => return Err(EngineError::Unanswered(why)),
            };
            let Some(live) = self.disk(volume).and_then(|disk| disk.chain().live.clone()) else {
                return Ok(());
            };
            let Some(at) = record
                .chain
                .frozen
                .iter()
                .position(|frozen| *frozen == live.name)
            else {
                return Ok(());
            };
            let Some(next) = record
                .chain
                .frozen
                .get(at + 1)
                .or(record.chain.live.as_ref())
                .cloned()
            else {
                return Ok(());
            };
            tracing::warn!(%volume, frozen = %live.name, live = %next, written = live.written(), "the cluster's record has frozen the volume's live layer and this worker had not: it is frozen here and made whole before the volume is let go");
            self.freeze(volume, next)?;
        }
    }

    pub fn grow(&self, volume: &VolumeName, size: u64) -> Result<bool, EngineError> {
        let Some(disk) = self.disk(volume) else {
            return Ok(false);
        };
        match disk.grow(size) {
            Ok(from) if from < size => {
                tracing::info!(%volume, from, to = size, "the volume grew");
                Ok(true)
            }
            Ok(_) => Ok(false),
            Err(from) => Err(EngineError::Invalid(format!(
                "volume {volume} is {from} bytes and does not shrink to {size}"
            ))),
        }
    }

    /// Drops `volume` for a stop of its machine: see [`Self::drop_volume_for`].
    pub fn drop_volume(&self, volume: &VolumeName) -> Result<(), EngineError> {
        self.drop_volume_for(volume, DropFor::Stop)
    }

    /// Freezes what `volume` holds whole into the pool and lets it go. A
    /// volume this server does not serve, its live layer not in its store,
    /// is let go without opening it for a removal of its machine, and
    /// refused for anything else, whether KnownStore refused it before or
    /// it would refuse it now: the worker keeps such a disk held.
    pub fn drop_volume_for(
        &self,
        volume: &VolumeName,
        dropping: DropFor,
    ) -> Result<(), EngineError> {
        if self.disk(volume).is_none() && self.is_followed(volume) {
            tracing::info!(%volume, "a volume this worker only follows is let go as it is: it is not opened here and nothing of it is frozen here; its follow is left to the worker");
            self.shared.tell(Told::Dropped(volume.clone()));
            return Ok(());
        }
        if self.disk(volume).is_none() {
            let (record, segments) = match self.shared.cluster.volume(volume) {
                Ok(found) => found,
                Err(Asking::No(_)) => {
                    self.shared.tell(Told::Dropped(volume.clone()));
                    return Ok(());
                }
                Err(Asking::Unanswered(why)) => return Err(EngineError::Unanswered(why)),
            };
            if let Some(live) = &record.chain.live
                && self.froze_here(live, &segments)?
            {
                let fresh = fresh_live(volume);
                tracing::warn!(%volume, layer = %live, %fresh, "this worker froze the volume's live layer and the cluster did not hear of it; it is told again");
                self.shared.tell(Told::Frozen {
                    volume: volume.clone(),
                    live: fresh,
                });
                self.shared.tell(Told::Dropped(volume.clone()));
                return Ok(());
            }
            if let Some(identity) = self.shared.identity.get() {
                let marked = || {
                    record
                        .chain
                        .live
                        .clone()
                        .filter(|live| identity.is_behind(live))
                };
                let not_served = match marked() {
                    Some(live) => Some(live),
                    None => {
                        self.shared.between_store_reads(identity);
                        let refused = match dropping {
                            DropFor::Stop => {
                                self.refuse_unless_held(identity, volume, &record, &segments)?
                            }
                            DropFor::Removal => {
                                self.not_served_here(identity, &record, &segments)?
                            }
                        };
                        // A KnownStore between the two looks marks the layer
                        // before the store is no longer new: read again.
                        refused.or_else(marked)
                    }
                };
                match (dropping, not_served) {
                    (DropFor::Removal, Some(live)) => {
                        tracing::info!(%volume, layer = %live, "a volume not served here, its live layer not in this store, is dropped without opening it: its machine is removed");
                        self.shared.tell(Told::Dropped(volume.clone()));
                        return Ok(());
                    }
                    (DropFor::Stop, Some(live)) => {
                        tracing::warn!(%volume, layer = %live, "a Drop not for a removal of a volume not served here is refused: the disk stays held on this worker until its machine is removed");
                        self.shared.tell(Told::Behind {
                            volume: volume.clone(),
                            live: live.clone(),
                        });
                        return Err(EngineError::Behind {
                            volume: volume.clone(),
                            layer: live,
                        });
                    }
                    (_, None) => {}
                }
            }
            let open_here = record.open.as_ref() == Some(&self.shared.pools.node);
            let left_here = record
                .chain
                .frozen
                .iter()
                .chain(&record.chain.live)
                .any(|layer| LayerStore::exists(&self.shared.layers_root, layer.as_str()));
            if !open_here || !left_here {
                if left_here {
                    tracing::info!(%volume, open = ?record.open, "a volume that is not open here is let go without opening it again");
                }
                self.shared.tell(Told::Dropped(volume.clone()));
                return Ok(());
            }
            self.warm(volume)?;
        }
        if self
            .disk(volume)
            .and_then(|disk| disk.chain().live.clone())
            .is_some_and(|live| live.is_released())
        {
            tracing::warn!(%volume, "a volume let go for a switch is dropped: its live layer is given up as it is, never frozen, as another worker may write it now");
            return self.give_up_volume(volume);
        }
        self.freeze_as_recorded(volume)?;
        if let Some(disk) = self.disk(volume)
            && let Some(live) = disk.chain().live.clone()
            && live.written()
        {
            self.freeze(volume, fresh_live(volume))?;
        }
        self.freeze_as_recorded(volume)?;
        let slot = self
            .volumes
            .lock()
            .map_err(|_| EngineError::Stopped)?
            .remove(volume);
        let disk = slot.and_then(|slot| slot.lock().ok()?.take());
        if let Some(disk) = disk {
            disk.log_chunks();
            let chain = disk.chain();
            let layers: Vec<Arc<Layer>> = chain
                .live
                .iter()
                .chain(chain.frozen.iter().rev())
                .cloned()
                .collect();
            self.give_up_unused(&layers)?;
            self.whole_again_before_letting_go(volume, &layers);
        }
        tracing::info!(%volume, "a volume is dropped from this worker");
        self.shared.tell(Told::Dropped(volume.clone()));
        // Its layers are no longer used here: their directories may go.
        self.shared.may_drop();
        Ok(())
    }

    pub(super) fn forgetting(&self) -> std::sync::RwLockWriteGuard<'_, ()> {
        let forgetting = self
            .forgetting
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.forgot
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        forgetting
    }

    /// Asks the worker for `volume`, and then takes the opening lock for
    /// reading. The question can wait long, as long as a just-started
    /// worker's view takes to catch up, so no lock of the engine is held
    /// across it: a forget or a drop waiting for the lock meanwhile would
    /// hold up every order queued behind it, the report the view waits for
    /// among them. A forget, give-up or drop that took the lock between the
    /// answer and the lock may have removed from this worker a layer the
    /// answer names: the volume is then asked for again.
    pub(super) fn volume_then_opening(
        &self,
        volume: &VolumeName,
    ) -> Result<(Answered, std::sync::RwLockReadGuard<'_, ()>), EngineError> {
        loop {
            let seen = self.forgot.load(std::sync::atomic::Ordering::SeqCst);
            let answer = self.shared.cluster.volume(volume)?;
            let opening = self.forgetting.read().map_err(|_| EngineError::Stopped)?;
            if self.forgot.load(std::sync::atomic::Ordering::SeqCst) == seen {
                return Ok((answer, opening));
            }
            drop(opening);
            tracing::info!(%volume, "layers were forgotten here while the volume was asked for: it is asked for again");
        }
    }

    pub(super) fn open_layers(&self) -> Vec<Arc<Layer>> {
        let mut open: Vec<Arc<Layer>> = self
            .layers
            .lock()
            .map(|layers| layers.values().cloned().collect())
            .unwrap_or_default();
        if let Ok(pushing) = self.pushing.lock() {
            open.extend(pushing.iter().cloned());
        }
        open.sort_by(|a, b| a.name.cmp(&b.name));
        open.dedup_by(|a, b| a.name == b.name);
        open
    }

    pub(super) fn layers_in_use(&self) -> BTreeSet<LayerName> {
        let slots: Vec<Slot> = self
            .volumes
            .lock()
            .map(|volumes| volumes.values().cloned().collect())
            .unwrap_or_default();
        let mut used: BTreeSet<LayerName> = slots
            .iter()
            .filter_map(|slot| slot.lock().ok()?.clone())
            .flat_map(|disk| {
                let chain = disk.chain();
                chain
                    .live
                    .iter()
                    .chain(&chain.frozen)
                    .map(|layer| layer.name.clone())
                    .collect::<Vec<_>>()
            })
            .collect();
        used.extend(self.followed_layers());
        used
    }

    /// Gives up each of `layers` that no volume here uses, once it is in the
    /// pool. Which are used is decided, and they are given up, with the
    /// engine's opening lock held for writing: no warm or follow opens a
    /// layer meanwhile, so none finds a layer of its own half removed from
    /// this worker's disk, or keeps one given up from under it.
    fn give_up_unused(&self, layers: &[Arc<Layer>]) -> Result<(), EngineError> {
        for layer in layers {
            self.settle_to_give_up(layer)?;
        }
        let _closing = self.forgetting();
        let used = self.layers_in_use();
        for layer in layers {
            if !used.contains(&layer.name) {
                self.give_up(layer)?;
            }
        }
        Ok(())
    }

    fn settle_to_give_up(&self, layer: &Arc<Layer>) -> Result<(), EngineError> {
        let started = Instant::now();
        while !layer.settled(Instant::now() + Duration::from_secs(1)) {
            if self.shared.is_stopped() {
                return Err(EngineError::Stopped);
            }
            if started.elapsed() > Duration::from_secs(10)
                && let Some(failure) = layer.failure()
            {
                tracing::warn!(layer = %layer.name, %failure, "a dropped volume's layer is not in the pool yet");
            }
        }
        Ok(())
    }

    fn give_up(&self, layer: &Arc<Layer>) -> Result<(), EngineError> {
        let started = Instant::now();
        self.settle_to_give_up(layer)?;
        layer.dropped();
        layer.store.fetches_ended();
        if let Ok(mut layers) = self.layers.lock() {
            layers.remove(&layer.name);
        }
        if let Ok(mut pushing) = self.pushing.lock() {
            pushing.retain(|held| !Arc::ptr_eq(held, layer));
        }
        remove_layer_dir(layer)?;
        tracing::info!(layer = %layer.name, took = ?started.elapsed(), "a layer is in the pool and given up here");
        Ok(())
    }

    /// Every layer this worker keeps or is putting into the pool. The saves
    /// and keeps under way are read before what is on this worker's disk, so
    /// a layer whose first place was asked for before the call is among them.
    pub fn in_hand(&self) -> Result<Vec<AnyLayer>, EngineError> {
        self.tell_in_hand(|layers| layers)
    }

    /// Hands [`Engine::in_hand`] to `tell` while no save or keep can begin,
    /// so that a layer missing from it asks for its first place only after
    /// `tell` has returned.
    pub fn tell_in_hand<T>(&self, tell: impl FnOnce(Vec<AnyLayer>) -> T) -> Result<T, EngineError> {
        let work = self.memory_work.lock().map_err(|_| EngineError::Stopped)?;
        let keeping = self.keeping.lock().map_err(|_| EngineError::Stopped)?;
        let mut layers: Vec<AnyLayer> = work.keys().cloned().map(AnyLayer::Memory).collect();
        layers.extend(keeping.iter().cloned().map(AnyLayer::State));
        layers.extend(self.local_layers()?.into_iter().map(AnyLayer::from));
        let mut seen = HashSet::new();
        layers.retain(|layer| seen.insert(layer.clone()));
        Ok(tell(layers))
    }

    pub fn local_layers(&self) -> Result<Vec<LocalLayer>, EngineError> {
        let mut local: Vec<LocalLayer> = kept_names(&self.shared.layers_root)?
            .into_iter()
            .map(|name| LocalLayer::Disk(LayerName::from(name)))
            .collect();
        let mut memory: Vec<String> = kept_names(&self.shared.memory_root)?;
        memory.dedup();
        local.extend(
            memory
                .into_iter()
                .filter_map(|name| MemoryLayerName::try_from(name).ok())
                .map(LocalLayer::Memory),
        );
        Ok(local)
    }

    pub fn forget(&self, layers: &[LocalLayer]) -> Result<Vec<Refused>, EngineError> {
        let _forgetting = self.forgetting();
        let served = self.layers_in_use();
        let pushed: BTreeSet<LayerName> = self.left_to_push().into_iter().collect();
        let mut refused = Vec::new();
        for layer in layers {
            let by = match layer {
                LocalLayer::Disk(name) if served.contains(name) => Some(InUse::Served),
                LocalLayer::Disk(name) if pushed.contains(name) => Some(InUse::Pushed),
                LocalLayer::Disk(name) => {
                    self.forget_disk(name)?;
                    None
                }
                LocalLayer::Memory(name) => self.forget_memory(name)?,
            };
            match by {
                Some(by) => {
                    tracing::info!(%layer, %by, "a layer the cluster has forgotten is still in use here");
                    refused.push(Refused {
                        layer: layer.clone(),
                        by,
                    });
                }
                None => {
                    tracing::info!(%layer, "a layer the cluster has forgotten is forgotten here")
                }
            }
        }
        Ok(refused)
    }

    fn forget_disk(&self, name: &LayerName) -> Result<(), EngineError> {
        let known = self
            .layers
            .lock()
            .map_err(|_| EngineError::Stopped)?
            .remove(name);
        let Some(layer) = known else {
            return remove_dir(&self.shared.layers_root.join(escaped(name.as_str())), name);
        };
        layer.dropped();
        layer.store.fetches_ended();
        if let Ok(mut pushing) = self.pushing.lock() {
            pushing.retain(|held| !Arc::ptr_eq(held, &layer));
        }
        remove_layer_dir(&layer)
    }

    pub fn write_out(&self) {
        let layers: Vec<Arc<Layer>> = self
            .layers
            .lock()
            .map(|layers| layers.values().cloned().collect())
            .unwrap_or_default();
        for layer in layers {
            if let Err(error) = layer.sync() {
                tracing::warn!(layer = %layer.name, %error, "a layer was not written out to this worker's disk");
            }
        }
    }

    pub fn left_to_push(&self) -> Vec<LayerName> {
        self.pushing
            .lock()
            .map(|pushing| {
                pushing
                    .iter()
                    .filter(|layer| !layer.in_the_pool())
                    .map(|layer| layer.name.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn is_tight(&self) -> bool {
        self.tight.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Where every layer's log ends now: what a stop told now is to push.
    pub fn mark(&self) -> Marks {
        let pushing = self
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        Marks(
            pushing
                .into_iter()
                .map(|layer| {
                    let (_, end) = layer.pushed_and_end();
                    (layer, end)
                })
                .collect(),
        )
    }

    /// Every layer marked past its log's end, so that only a layer dropped
    /// since settles: for tests of what a dropped layer does to a stop.
    #[cfg(feature = "testing")]
    pub fn mark_past_the_end(&self) -> Marks {
        Marks(
            self.mark()
                .0
                .into_iter()
                .map(|(layer, _)| (layer, u64::MAX))
                .collect(),
        )
    }

    /// Waits at most `timeout` for every layer marked to be in the pool as
    /// far as its mark; what was written since is not waited for. Answers
    /// whether it is.
    pub fn settle_to(&self, marks: &Marks, timeout: Duration) -> bool {
        let until = Instant::now() + timeout;
        marks
            .0
            .iter()
            .all(|(layer, mark)| layer.settled_to(*mark, until))
    }

    /// As [`Self::push_then_stop`], pushing only as far as `marks`, then
    /// writing out what was written since, on this worker's disk.
    pub fn push_to_then_stop(&self, marks: &Marks, deadline: Duration) -> bool {
        let started = Instant::now();
        let pushed = self.settle_to(marks, deadline);
        self.write_out();
        match pushed {
            true => {
                tracing::info!(took = ?started.elapsed(), "what was written when the stop was told is in the pool; the engine stops")
            }
            false => tracing::warn!(
                ?deadline,
                "the engine stops with what was written when the stop was told not all in the pool; it is on this worker's disk and is pushed when opened here again"
            ),
        }
        self.stop();
        pushed
    }

    pub fn settle(&self, timeout: Duration) -> bool {
        let until = Instant::now() + timeout;
        let pushing = self
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        pushing.iter().all(|layer| layer.settled(until))
    }

    /// Stops once everything written is in the pool, or `deadline` has
    /// passed; answers whether everything is in the pool. What is not stays
    /// on this worker's disk and is pushed when the layer is opened again.
    pub fn push_then_stop(&self, deadline: Duration) -> bool {
        let started = Instant::now();
        let pushed = self.settle(deadline);
        match pushed {
            true => {
                tracing::info!(took = ?started.elapsed(), "everything written is in the pool; the engine stops")
            }
            false => {
                let unpushed: Vec<(LayerName, u64)> = self
                    .pushing
                    .lock()
                    .map(|pushing| {
                        pushing
                            .iter()
                            .map(|layer| (layer.name.clone(), layer.unpushed()))
                            .filter(|(_, unpushed)| *unpushed > 0)
                            .collect()
                    })
                    .unwrap_or_default();
                tracing::warn!(
                    ?deadline,
                    ?unpushed,
                    "the engine stops with layers not yet in the pool; they are pushed when opened here again"
                );
            }
        }
        self.stop();
        pushed
    }

    /// Stops the engine: see [`Self::stop_within`], with [`STOP_WAITS_MOST`].
    pub fn stop(&self) {
        self.stop_within(STOP_WAITS_MOST);
    }

    /// Stops the engine, waiting at most `within` for its threads: one held
    /// in a pool write that never answers is left to end with the program.
    pub fn stop_within(&self, within: Duration) {
        self.shared.halt();
        let pushing = self
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        for layer in &pushing {
            layer.wake();
        }
        self.shared.join(within);
    }
}

/// How long a stop waits for the engine's threads after it halts them:
/// within the storage server's own stop (systemd's `TimeoutStopSec`), so a
/// pool that stops answering costs a stop this much and no more.
/// Where each layer's log ended when a stop was told.
pub struct Marks(Vec<(Arc<Layer>, u64)>);

pub const STOP_WAITS_MOST: Duration = Duration::from_secs(10);

const WRITING: &str = ".new";
/// Where a copy of a live layer that may not be read as the layer waits while
/// the layer is read from the pool, until the layer is opened in its place.
const HELD: &str = "%held";

fn kept_names(root: &Path) -> Result<Vec<String>, EngineError> {
    let entries = fs::read_dir(root).map_err(|source| EngineError::Io {
        what: format!("listing {}", root.display()),
        source,
    })?;
    let mut names: Vec<String> = entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let file = entry.file_name().into_string().ok()?;
            unescaped(file.strip_suffix(WRITING).unwrap_or(&file))
        })
        .collect();
    names.sort();
    Ok(names)
}

fn remove_dir(dir: &Path, name: &LayerName) -> Result<(), EngineError> {
    match fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(EngineError::Io {
            what: format!("removing layer {name} from this worker's disk"),
            source,
        }),
    }
}

/// Refuses live layer `layer` of `volume` when it has fewer batches than the
/// worker that had it `left` at a switch.
fn short_of_left(
    volume: &VolumeName,
    layer: &Layer,
    left: Option<&LiveLeft>,
) -> Result<(), EngineError> {
    let Some(left) = left.filter(|left| left.layer == layer.name) else {
        return Ok(());
    };
    let read = layer.next_seq();
    if read >= left.sequence {
        return Ok(());
    }
    tracing::error!(%volume, layer = %left.layer, read, left = left.sequence, end = left.end, "the pool has less of a live layer than the worker that had it left at a switch; the volume is not opened");
    Err(EngineError::Invalid(format!(
        "the pool has live layer {} of volume {volume} up to batch {read}, and the worker that had it left it at batch {} (at {})",
        left.layer, left.sequence, left.end
    )))
}

fn fresh_live(volume: &VolumeName) -> LayerName {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    LayerName::from(format!("{volume}.{nanos:x}"))
}

fn remove_layer_dir(layer: &Layer) -> Result<(), EngineError> {
    let mut tries = 0;
    loop {
        match fs::remove_dir_all(layer.store.dir()) {
            Ok(()) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty && tries < 100 => {
                tries += 1;
                layer.store.fetches_ended();
            }
            Err(source) => {
                return Err(EngineError::Io {
                    what: format!("removing layer {} from this worker's disk", layer.name),
                    source,
                });
            }
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Every place a whole disk layer was found to be made of: each place the
/// cluster has for it whose header is the layer's, log, map and checkpoint.
fn found_places(found: &Found) -> Vec<(PoolName, u64)> {
    let mut places: Vec<(PoolName, u64)> = found
        .log
        .values()
        .chain(found.map.values())
        .chain(found.checkpoint.values())
        .map(|place| (place.name.clone(), place.at))
        .collect();
    places.sort();
    places.dedup();
    places
}

/// Looks at the worker's room every ROOM_EVERY for as long as the engine
/// runs.
fn watch_room(engine: &std::sync::Weak<Engine>) {
    loop {
        let Some(running) = engine.upgrade() else {
            return;
        };
        if running.shared.is_stopped() {
            return;
        }
        running.look_at_room();
        let shared = Arc::clone(&running.shared);
        drop(running);
        if shared.pause(ROOM_EVERY) {
            return;
        }
    }
}

/// How often the worker's room for live layers is looked at.
const ROOM_EVERY: Duration = Duration::from_millis(50);
