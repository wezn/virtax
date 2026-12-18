use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write as _;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard};
use std::time::{Duration, Instant};

use super::EngineError;
use super::cluster::{AnyLayer, LayerName, PoolName, Segment, Told};
use super::extents::{ExtentMap, Piece, Place};
use super::format::{
    BLOCK, BLOCK_U64, Descriptor, EXTENT_BYTES, Entry, EntryKind, Extent, MAX_ENTRIES, MapHeader,
    Pushed, SegmentKind, data_crc, decode_extents, encode_map, tag,
};
use super::place::{PoolPlace, Stream, flush_all};
use super::shared::Shared;
use super::store::{LayerStore, StoreError};

/// How long the log a follower has not read is kept after it last said how
/// far it read: a move tells it every round, so a move called off or ended
/// stops keeping it this long after.
pub const KEPT_FOR_FOLLOWER: Duration = Duration::from_secs(10);
/// The most segments of the log kept for a follower before the newest
/// checkpoint: a follower further behind reads again from the checkpoint,
/// as one that is not kept for does.
pub const KEPT_FOR_FOLLOWER_MOST: u32 = 8;
/// The most bytes of the log kept for a follower before the newest
/// checkpoint, whatever its segments' size: with the pool's segments larger
/// than [`KEPT_FOR_FOLLOWER_MOST`] of them hold, fewer are kept.
pub const KEPT_FOR_FOLLOWER_BYTES: u64 = 256 << 20;
const MAX_PAYLOAD: u64 = 4 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Live,
    Sealing,
    Sealed,
    Whole,
}

#[derive(Debug)]
pub struct Log {
    pub end: u64,
    pub seq: u64,
    pub phase: Phase,
    pub ends: BTreeMap<u32, u64>,
    pub dirty: BTreeSet<u32>,
    pub pushed: u64,
    pub failure: Option<String>,
    pub dropped: bool,
    /// Let go for a switch: the log takes no write, the cleaner moves nothing
    /// and no checkpoint is begun, until it is resumed or given up.
    pub released: bool,
    /// Taken over and held until its machine runs here: released, and the
    /// push thread pushes nothing further either, until it is resumed.
    pub held: bool,
    /// The push thread has nothing left to do and waits: no push, checkpoint
    /// or give-back of it is under way.
    pub quiet: bool,
}

pub struct Layer {
    pub name: LayerName,
    pub tag: u64,
    pub store: Arc<LayerStore>,
    map: RwLock<ExtentMap>,
    log: Mutex<Log>,
    changed: Condvar,
    map_places: Mutex<BTreeMap<u32, PoolPlace>>,
    checkpoints: Mutex<Checkpoints>,
    readers: RwLock<()>,
    given_back: Mutex<BTreeSet<u32>>,
    /// Where a worker following this live layer for a move has read its log
    /// up to, and when it said so: the log from there is kept, not given
    /// back, while that is recent and not far behind (see [`give_back`]).
    kept_for_follower: Mutex<Option<(u64, Instant)>>,
    /// How many times the pool had no free segment and what was kept for a
    /// follower was given back for it.
    kept_given_back_for_room: std::sync::atomic::AtomicU64,
    last_read: std::sync::atomic::AtomicU64,
    written: std::sync::atomic::AtomicU64,
    spent: [std::sync::atomic::AtomicU64; 4],
    throttled: std::sync::atomic::AtomicBool,
    /// Whether the push waits for the pool to grant the log a segment.
    starved: std::sync::atomic::AtomicBool,
    /// Whether the last segment the push asked for was refused: the
    /// worker's share of the pool is short. Cleared by the next one granted.
    short: std::sync::atomic::AtomicBool,
    /// Whether the worker's room is within the band over what it keeps for
    /// what is new (see Engine::look_at_room): the guest's writes wait for
    /// room before grants are refused, so that no tail outruns what the
    /// layer could borrow.
    pub(super) pool_short: std::sync::atomic::AtomicBool,
    /// How many times a look has found the pool short for this layer.
    pub(super) short_spells: std::sync::atomic::AtomicU64,
    /// Segments with no place a guest's append began while the layer saw
    /// the pool short: C keeps this at none.
    guest_begun_while_short: std::sync::atomic::AtomicU64,
    /// Segments with no place the cleaner began while the layer saw the
    /// pool short, moving what it empties.
    cleaner_begun_while_short: std::sync::atomic::AtomicU64,
    /// How many segments with no place yet the guest's writes may begin
    /// before the worker's room is looked at again (Engine::look_at_room):
    /// the band holds between looks, whatever the load. u64::MAX while the
    /// worker does not say its room.
    pub(super) may_begin: std::sync::atomic::AtomicU64,
    /// Segments with no place the guest's writes began since the room was
    /// last looked at: whether the layer is writing.
    pub(super) begun_since_look: std::sync::atomic::AtomicU64,
    /// What the push last needed and the layer would have given back when
    /// it was lent nothing: (needed, would give back).
    unlent: Mutex<Option<(u32, u32)>>,
    /// One past the last segment a guest's write waits for room in, or 0.
    room_wanted: std::sync::atomic::AtomicU64,
    /// When room for a waiting write may be asked again, and the wait after
    /// that while it is refused: doubled up to a second, reset by a grant.
    room_asked: Mutex<(Instant, Duration)>,
    /// Segments lent to the layer at a short pool and not given back yet.
    owed: std::sync::atomic::AtomicU64,
    /// Segments ever lent to the layer here.
    borrowed: std::sync::atomic::AtomicU64,
    /// Of those, lent to a checkpoint for its place.
    borrowed_for_checkpoints: std::sync::atomic::AtomicU64,
    escapes: std::sync::atomic::AtomicU64,
    waiting_since: std::sync::atomic::AtomicU64,
    queued: Mutex<Vec<Arc<Queued>>>,
    /// Whether this storage server has known every place of the layer from
    /// its first: it began the layer, was not started again since, and never
    /// let it go to another worker.
    knows_all: std::sync::atomic::AtomicBool,
    /// Every place the layer is made of once it is whole, when this storage
    /// server knows them all.
    whole_places: Mutex<Option<Vec<(PoolName, u64)>>>,
}

/// A guest's writes that wait for the thread that holds the log to append
/// them with its own, in one batch.
struct Queued {
    writes: Vec<Owned>,
    outcome: Mutex<Option<Outcome>>,
    ready: Condvar,
}

enum Owned {
    Data { sector: u64, data: Vec<u8> },
    Zero { sector: u64, sectors: u64 },
}

impl Owned {
    fn of(write: &Write<'_>) -> Self {
        match *write {
            Write::Data { sector, data } => Self::Data {
                sector,
                data: data.to_vec(),
            },
            Write::Zero { sector, sectors } => Self::Zero { sector, sectors },
        }
    }

    fn write(&self) -> Write<'_> {
        match self {
            Self::Data { sector, data } => Write::Data {
                sector: *sector,
                data,
            },
            Self::Zero { sector, sectors } => Write::Zero {
                sector: *sector,
                sectors: *sectors,
            },
        }
    }
}

#[derive(Clone)]
enum Outcome {
    Done,
    Sealed,
    Failed(String),
}

impl Outcome {
    fn of(appended: &Result<(), AppendError>) -> Self {
        match appended {
            Ok(()) => Self::Done,
            Err(AppendError::Sealed) => Self::Sealed,
            Err(error) => Self::Failed(error.to_string()),
        }
    }

    fn result(self) -> Result<(), AppendError> {
        match self {
            Self::Done => Ok(()),
            Self::Sealed => Err(AppendError::Sealed),
            Self::Failed(why) => Err(AppendError::Store(StoreError::Io {
                what: "appending writes together with others".to_owned(),
                source: std::io::Error::other(why),
            })),
        }
    }
}

/// The most a write's data may hold to be appended by another thread with
/// its own: a larger one waits for the log itself.
const QUEUED_MOST: usize = 256 << 10;

/// How long a queued write waits to be appended before it tries for the log
/// itself.
const QUEUED_WAIT: Duration = Duration::from_micros(50);
/// The first wait before room refused a waiting write is asked again.
const ROOM_ASKED_FIRST: Duration = Duration::from_millis(50);
/// How often a write that waits for room in the pool is said in the log.
const ROOM_SAID_EVERY: Duration = Duration::from_secs(10);

fn now_ms() -> u64 {
    static EPOCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let epoch = *EPOCH.get_or_init(Instant::now);
    u64::try_from(epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// A map of a live layer's log as far as `at`, from which the log is read
/// back instead of from its start.
#[derive(Debug, Clone)]
pub struct Checkpoint {
    pub extents: Vec<Extent>,
    pub at: u64,
    pub seq: u64,
    pub slot: u8,
}

/// The checkpoint a layer's writer last wrote whole: the slot it is in and
/// where its log begins. The next checkpoint goes into the other slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewestCheckpoint {
    pub slot: u8,
    pub at: u64,
}

/// A released live layer as it is left for another worker: the end of its log
/// and the next batch's sequence, all of it in the pool, its newest
/// checkpoint, and every place of the pool it holds.
#[derive(Debug, Clone)]
pub struct ReleasedLog {
    pub end: u64,
    pub seq: u64,
    pub newest: Option<NewestCheckpoint>,
    pub held: Vec<PoolPlace>,
}

#[derive(Debug, Default)]
struct Checkpoints {
    next_slot: u8,
    at: u64,
    replayed_from: u64,
    pending: Option<Snapshot>,
    places: [BTreeMap<u32, PoolPlace>; 2],
    refs: [Option<Refs>; 2],
}

/// The segments of the log a checkpoint's map reaches, and where the
/// checkpoint's log begins.
#[derive(Debug, Clone)]
struct Refs {
    at: u64,
    ordinals: BTreeSet<u32>,
}

#[derive(Debug)]
/// A copy of the layer's map for a checkpoint. The copy is taken a piece at
/// a time while writes go on, so it holds the map as it was at `end`, with
/// some of what was written after `end` and before `safe` already in it:
/// replaying the log from `end` puts every one of those writes in place
/// again, in order. It is written only once the pool has the log up to
/// `safe`, so every place it names is there.
struct Snapshot {
    extents: Vec<Extent>,
    end: u64,
    seq: u64,
    safe: u64,
}

/// How many runs a checkpoint copies of the map while it holds the map's
/// lock: the longest a write waits for a checkpoint.
const SNAPSHOT_PIECE: usize = 2048;

/// How many runs the cleaner looks up in the map while it holds the map's
/// lock.
const CLEAN_LOOKUP_PIECE: usize = 256;

/// The most the cleaner writes again of a layer under the log's lock at once.
const RELOCATE_STEP: u64 = 256 << 10;

fn copied(layer: &Layer) -> Vec<Extent> {
    let mut all = Vec::new();
    let mut after = 0;
    loop {
        let (piece, next) = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extents_from(after, SNAPSHOT_PIECE);
        all.extend(piece);
        match next {
            Some(next) => after = next,
            None => return all,
        }
    }
}

/// What a layer's log holds, and how much of each of its segments a read can
/// still reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogStats {
    pub end: u64,
    pub pushed: u64,
    pub live: BTreeMap<u32, u64>,
    pub checkpoint: u64,
    pub replayed_from: u64,
    pub given_back: BTreeSet<u32>,
    /// The segments of the log kept for a follower that nothing else keeps:
    /// not counted toward the log's bound.
    pub kept_for_follower: u64,
    /// How many times the pool had no free segment and what was kept for a
    /// follower was given back for it.
    pub kept_given_back_for_room: u64,
    /// Where the newest written checkpoint is; nothing at or after it is
    /// given back.
    pub older_checkpoint: Option<u64>,
    /// The pool's segments that hold the two checkpoints.
    pub checkpoint_segments: u64,
    /// The segments of the log the newest checkpoint reaches that the map
    /// does not.
    pub pinned: BTreeSet<u32>,
    /// How long the push thread spent pushing, writing checkpoints, giving
    /// back and cleaning.
    pub spent: [Duration; 4],
    /// How many of the guest's writes waited the longest a write waits for
    /// the log to come within its bound, and went on over it.
    pub escapes: u64,
    pub throttled: bool,
    /// Whether the last segment the push asked for was refused.
    pub short: bool,
    /// Segments lent at a short pool and not given back yet.
    pub owed: u64,
    /// Segments ever lent to the layer here.
    pub borrowed: u64,
    /// Of those, lent to a checkpoint for its place.
    pub borrowed_for_checkpoints: u64,
    /// Segments of the log the layer holds below what is pushed that its map
    /// no longer reaches: room a checkpoint gives back.
    pub unreached: u64,
    /// One past the last segment a guest's write waits for room in, or 0.
    pub room_wanted: u64,
    /// Whether the worker's room is within the band over what it keeps.
    pub pool_short: bool,
    /// How many times a look has found the pool short: a spell of being
    /// short is the same while this does not change.
    pub short_spells: u64,
    /// Segments with no place a guest's append began while the layer saw
    /// the pool short.
    pub guest_begun_while_short: u64,
    /// Segments with no place the cleaner began while the layer saw the
    /// pool short.
    pub cleaner_begun_while_short: u64,
    /// Whether the push waits for a segment the pool has none of.
    pub starved: bool,
    /// Segments the log has written into, past what is pushed, that hold
    /// no place in the pool yet: what a loan would be for.
    pub unplaced: u64,
    /// When a guest's write began to wait (ms since the epoch), or 0.
    pub waiting_since: u64,
    /// What the push last needed and the layer would have given back, when
    /// it was lent nothing and waits.
    pub unlent: Option<(u32, u32)>,
}

/// A run of the map to move: `sectors` from `sector`, at `from` in the log,
/// read into a buffer at `offset`.
#[derive(Debug, Clone, Copy)]
pub struct Moving {
    pub sector: u64,
    pub sectors: u64,
    pub from: u64,
    pub offset: usize,
}

#[derive(Clone, Copy)]
pub enum Write<'a> {
    Data { sector: u64, data: &'a [u8] },
    Zero { sector: u64, sectors: u64 },
}

struct Batcher<'a> {
    batches: Vec<Vec<Write<'a>>>,
    payload: u64,
    max_payload: u64,
}

impl<'a> Batcher<'a> {
    fn push(&mut self, write: Write<'a>, bytes: u64) {
        let full = self.batches.last().is_some_and(|batch| {
            batch.len() >= MAX_ENTRIES || self.payload + bytes > self.max_payload
        });
        if full {
            self.batches.push(Vec::new());
            self.payload = 0;
        }
        self.payload += bytes;
        if let Some(batch) = self.batches.last_mut() {
            batch.push(write);
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AppendError {
    #[error("the layer is frozen")]
    Sealed,
    #[error(transparent)]
    Store(#[from] StoreError),
}

pub struct Replayed {
    pub map: ExtentMap,
    pub end: u64,
    pub seq: u64,
    pub ends: BTreeMap<u32, u64>,
    pub from: u64,
}

impl Layer {
    pub fn new(name: LayerName, store: Arc<LayerStore>, mut map: ExtentMap, log: Log) -> Arc<Self> {
        map.count_in(store.segment_size());
        Arc::new(Self {
            tag: tag(name.as_str()),
            name,
            store,
            map: RwLock::new(map),
            log: Mutex::new(log),
            changed: Condvar::new(),
            map_places: Mutex::new(BTreeMap::new()),
            checkpoints: Mutex::new(Checkpoints::default()),
            readers: RwLock::new(()),
            given_back: Mutex::new(BTreeSet::new()),
            kept_for_follower: Mutex::new(None),
            kept_given_back_for_room: std::sync::atomic::AtomicU64::new(0),
            last_read: std::sync::atomic::AtomicU64::new(now_ms()),
            written: std::sync::atomic::AtomicU64::new(0),
            spent: Default::default(),
            throttled: std::sync::atomic::AtomicBool::new(false),
            starved: std::sync::atomic::AtomicBool::new(false),
            short: std::sync::atomic::AtomicBool::new(false),
            pool_short: std::sync::atomic::AtomicBool::new(false),
            short_spells: std::sync::atomic::AtomicU64::new(0),
            guest_begun_while_short: std::sync::atomic::AtomicU64::new(0),
            cleaner_begun_while_short: std::sync::atomic::AtomicU64::new(0),
            may_begin: std::sync::atomic::AtomicU64::new(u64::MAX),
            begun_since_look: std::sync::atomic::AtomicU64::new(0),
            unlent: Mutex::new(None),
            room_wanted: std::sync::atomic::AtomicU64::new(0),
            room_asked: Mutex::new((Instant::now(), ROOM_ASKED_FIRST)),
            owed: std::sync::atomic::AtomicU64::new(0),
            borrowed: std::sync::atomic::AtomicU64::new(0),
            borrowed_for_checkpoints: std::sync::atomic::AtomicU64::new(0),
            escapes: std::sync::atomic::AtomicU64::new(0),
            waiting_since: std::sync::atomic::AtomicU64::new(0),
            queued: Mutex::new(Vec::new()),
            knows_all: std::sync::atomic::AtomicBool::new(false),
            whole_places: Mutex::new(None),
        })
    }

    /// Says that this storage server began the layer, and so knows every
    /// place it is ever given: only a freeze's new live layer and an import,
    /// never a layer an open finds nothing of, since the view that answered
    /// the open may lag behind places already written for it.
    pub fn began_here(&self) {
        self.knows_all
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Every place of the layer, whole, when this storage server knows them
    /// all: none at all when it does not, never a part of them.
    pub fn whole_places(&self) -> Option<Vec<(PoolName, u64)>> {
        self.whole_places
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Records the places a layer whole in the pool was found to be made of,
    /// by reading the header of every place the cluster has for it.
    pub fn found_whole_at(&self, places: Vec<(PoolName, u64)>) {
        *self
            .whole_places
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(places);
    }

    /// When a read last went into the layer, in milliseconds of this process.
    pub fn last_read(&self) -> u64 {
        self.last_read.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How far the layer's local copies may go: all of a layer that is whole
    /// in the pool, and of a live one the segments wholly pushed. None while
    /// it is sealing or dropped.
    pub fn droppable_to(&self) -> Option<u64> {
        let segment = self.store.segment_size();
        let log = self.log();
        match log.phase {
            _ if log.dropped => None,
            Phase::Whole => Some(log.end.div_ceil(segment).saturating_mul(segment)),
            Phase::Live => Some(log.pushed / segment * segment),
            Phase::Sealing | Phase::Sealed => None,
        }
    }

    /// Lets go of the local copies below `to` (see `droppable_to`) while no
    /// read is in the layer, and answers the files to delete, which the
    /// caller deletes after this, with no lock held.
    pub fn drop_local(&self, to: u64) -> Result<Vec<std::path::PathBuf>, StoreError> {
        let _writing = self
            .readers
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match self.droppable_to() {
            Some(allowed) => self.store.drop_below(to.min(allowed)),
            None => Ok(Vec::new()),
        }
    }

    /// Held while a read goes from the map to the log, so that no segment it
    /// was sent to is given back under it.
    pub fn reading(&self) -> RwLockReadGuard<'_, ()> {
        self.last_read
            .store(now_ms(), std::sync::atomic::Ordering::Relaxed);
        self.readers
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Appends again at the log's end each run in `runs`, whose bytes lie in
    /// `data` from its offset, for the sectors whose map still sends them to
    /// the run's place: what was written over since is left as it is. Answers
    /// how many bytes it moved. It goes a step of at most [`RELOCATE_STEP`]
    /// bytes at a time, so a guest's write waits behind at most one step.
    pub fn relocate(&self, runs: &[Moving], data: &[u8]) -> Result<u64, AppendError> {
        let mut moved = 0;
        let mut start = 0;
        while start < runs.len() {
            let mut end = start + 1;
            let mut bytes = runs[start].sectors * 512;
            while end < runs.len() && bytes + runs[end].sectors * 512 <= RELOCATE_STEP {
                bytes += runs[end].sectors * 512;
                end += 1;
            }
            moved += self.relocate_step(&runs[start..end], data)?;
            start = end;
        }
        Ok(moved)
    }

    fn relocate_step(&self, runs: &[Moving], data: &[u8]) -> Result<u64, AppendError> {
        let mut log = self.log();
        if log.phase != Phase::Live || log.released {
            return Err(AppendError::Sealed);
        }
        let mut pieces = Vec::new();
        let mut writes = Vec::new();
        let mut moved = 0;
        for run in runs {
            pieces.clear();
            self.pieces(run.sector, run.sectors, &mut pieces);
            for piece in &pieces {
                if let Piece::Found {
                    sector: at,
                    sectors: count,
                    place: Place::Data(place),
                } = *piece
                    && place == run.from + (at - run.sector) * 512
                {
                    let offset = run.offset + ((at - run.sector) * 512) as usize;
                    let len = (count * 512) as usize;
                    writes.push(Write::Data {
                        sector: at,
                        data: &data[offset..offset + len],
                    });
                    moved += count * 512;
                }
            }
        }
        if writes.is_empty() {
            return Ok(0);
        }
        // While the pool is short the guest's writes are appended only by
        // their own, which wait for room (Layer::wait_for_room).
        let short = self.is_short();
        let drained = match self.throttled.load(std::sync::atomic::Ordering::Acquire) || short {
            true => Vec::new(),
            false => self.drained(),
        };
        writes.extend(
            drained
                .iter()
                .flat_map(|queued| queued.writes.iter().map(Owned::write)),
        );
        if short {
            let (_, begun) = self.reach(&log, &writes);
            self.cleaner_begun_while_short
                .fetch_add(begun, std::sync::atomic::Ordering::AcqRel);
        }
        let appended = self.append_locked(&mut log, &writes);
        Self::answer(&drained, &appended);
        drop(log);
        self.changed.notify_all();
        appended.map(|()| moved)
    }

    /// Keeps the log from `from` on, not given back, until `until`, for a
    /// worker that follows the layer for a move and has read it up to there.
    pub fn keep_for_follower(&self, from: u64, until: Instant) {
        *self
            .kept_for_follower
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some((from, until));
    }

    /// Keeps nothing for a follower any more; whether something was kept.
    fn keep_nothing_for_follower(&self) -> bool {
        self.kept_for_follower
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .is_some()
    }

    /// The first segment of the log kept for a follower, if one is: it said
    /// where it read up to recently enough (see [`KEPT_FOR_FOLLOWER`]), that
    /// is at most [`KEPT_FOR_FOLLOWER_MOST`] segments and
    /// [`KEPT_FOR_FOLLOWER_BYTES`] before `before`, and the push does not
    /// wait for the pool's room: then nothing is kept for a follower.
    fn kept_from(&self, before: u32) -> Option<u32> {
        if self.starved.load(std::sync::atomic::Ordering::Acquire) || self.is_short() {
            // At a short pool what is kept for a follower goes first.
            if self.keep_nothing_for_follower() {
                self.kept_given_back_for_room
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::info!(layer = %self.name, "the pool is short: the log kept for a follower is given back");
            }
            return None;
        }
        let kept = *self
            .kept_for_follower
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (from, until) = kept?;
        let from = self.store.ordinal(from);
        let most = u32::try_from(KEPT_FOR_FOLLOWER_BYTES / self.store.segment_size().max(1))
            .unwrap_or(u32::MAX)
            .min(KEPT_FOR_FOLLOWER_MOST);
        (Instant::now() < until && before.saturating_sub(from) <= most).then_some(from)
    }

    fn given_back(&self) -> MutexGuard<'_, BTreeSet<u32>> {
        self.given_back
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn checkpoints(&self) -> MutexGuard<'_, Checkpoints> {
        self.checkpoints
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Takes up the checkpoints found for the layer: their segments in the
    /// pool are written again in turn, and the next one goes into the slot
    /// the newest is not in.
    pub fn set_checkpoints(
        &self,
        pooled: &BTreeMap<u32, PoolPlace>,
        newest: Option<&Checkpoint>,
        replayed_from: u64,
    ) {
        self.set_newest_checkpoint(
            pooled,
            newest.map(|checkpoint| NewestCheckpoint {
                slot: checkpoint.slot,
                at: checkpoint.at,
            }),
            replayed_from,
        );
    }

    /// As [`Self::set_checkpoints`], for a newest checkpoint known by where
    /// it is rather than read back.
    pub fn set_newest_checkpoint(
        &self,
        pooled: &BTreeMap<u32, PoolPlace>,
        newest: Option<NewestCheckpoint>,
        replayed_from: u64,
    ) {
        let mut held = self.checkpoints();
        held.places = slots(pooled);
        held.refs = [None, None];
        held.next_slot = newest.map_or(0, |checkpoint| 1 - checkpoint.slot);
        held.at = newest.map_or(0, |checkpoint| checkpoint.at);
        held.replayed_from = replayed_from;
    }

    /// Whether the layer's log takes, or is about to take, more of the pool
    /// than its bound: what the map reaches and a quarter again, the segment
    /// the log's end is in and the one cleaning copies into, and the
    /// checkpoints'. It counts every place the log holds, the dead segments a
    /// checkpoint still reaches among them, and each segment of the unpushed
    /// tail that has no place yet, since the push gives it one, unless the
    /// push is failing or waits for the pool to grant a segment. The guest's
    /// writes wait while it does.
    fn over_bound(&self) -> bool {
        let log = self.log();
        self.over_bound_at(&log)
    }

    fn over_bound_at(&self, log: &Log) -> bool {
        let segment = self.store.segment_size();
        let starved = self.starved.load(std::sync::atomic::Ordering::Acquire);
        let unplaced = match (&log.failure, starved) {
            (None, false) => self.unplaced(log.end, log.pushed),
            (Some(_), _) | (_, true) => 0,
        };
        let held = self.store.places_held() + unplaced;
        let (checkpoints, newest) = {
            let held = self.checkpoints();
            (
                (held.places[0].len() + held.places[1].len()) as u64,
                held.refs
                    .iter()
                    .flatten()
                    .max_by_key(|refs| refs.at)
                    .map(|refs| (refs.at, refs.ordinals.clone())),
            )
        };
        let (reached, live): (u64, BTreeSet<u32>) = {
            let map = self
                .map
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (
                map.live().values().sum(),
                map.live().keys().copied().collect(),
            )
        };
        let bound = bound_segments(reached, segment, LOG_BOUND_PERCENT);
        let kept = newest.map_or(0, |(at, reached)| {
            self.kept_unreached(self.store.ordinal(at), &live, &reached)
        });
        THROTTLE && held.saturating_sub(kept) > bound + checkpoints
    }

    /// The segments of the log before the newest checkpoint, at `before`,
    /// that are kept for a follower only: the map reaches none of them, and
    /// they would have been given back. They do not count toward the log's
    /// bound, so that keeping them never makes the guest's writes wait.
    /// The newest checkpoint's own segments (`reached`) are never given
    /// back, and are not counted here either.
    fn kept_unreached(&self, before: u32, live: &BTreeSet<u32>, reached: &BTreeSet<u32>) -> u64 {
        let Some(from) = self.kept_from(before) else {
            return 0;
        };
        let given_back = self.given_back().clone();
        (from..before)
            .filter(|ordinal| {
                !live.contains(ordinal)
                    && !reached.contains(ordinal)
                    && !given_back.contains(ordinal)
                    && (self.store.has_ordinal(*ordinal) || self.store.place(*ordinal).is_some())
            })
            .count() as u64
    }

    /// The segments of the log between `pushed` and `end` that have no place
    /// in the pool yet.
    fn unplaced(&self, end: u64, pushed: u64) -> u64 {
        if end <= pushed {
            return 0;
        }
        let first = self.store.ordinal(pushed);
        let last = self.store.ordinal(end - 1);
        u64::from(last - first + 1) - self.store.placed_between(first, last)
    }

    /// Whether a write has waited at least `long` for the log to come within
    /// its bound in the pool, and waits still.
    pub fn waiting_for(&self, long: Duration) -> bool {
        let since = self
            .waiting_since
            .load(std::sync::atomic::Ordering::Relaxed);
        since != 0 && now_ms().saturating_sub(since) >= long.as_millis() as u64
    }

    fn judge(&self) {
        let over = self.over_bound();
        if self
            .throttled
            .swap(over, std::sync::atomic::Ordering::AcqRel)
            && !over
        {
            self.changed.notify_all();
        }
    }

    fn spend(&self, on: usize, since: Instant) {
        let nanos = u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.spent[on].fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn stats(&self) -> LogStats {
        let (end, pushed) = {
            let log = self.log();
            (log.end, log.pushed)
        };
        let live = match self.map.read() {
            Ok(map) => map.live().clone(),
            Err(poisoned) => poisoned.into_inner().live().clone(),
        };
        let (checkpoint, replayed_from, older_checkpoint, checkpoint_segments, pinned) = {
            let held = self.checkpoints();
            let newest = held.refs.iter().flatten().max_by_key(|refs| refs.at);
            let older = newest.map(|refs| refs.at);
            let pinned: BTreeSet<u32> = newest
                .into_iter()
                .flat_map(|refs| refs.ordinals.iter().copied())
                .filter(|ordinal| !live.contains_key(ordinal))
                .collect();
            (
                held.at,
                held.replayed_from,
                older,
                (held.places[0].len() + held.places[1].len()) as u64,
                pinned,
            )
        };
        let kept_for_follower = older_checkpoint.map_or(0, |at| {
            let reaching: BTreeSet<u32> = live.keys().copied().collect();
            let reached: BTreeSet<u32> = {
                let held = self.checkpoints();
                held.refs
                    .iter()
                    .flatten()
                    .max_by_key(|refs| refs.at)
                    .map(|refs| refs.ordinals.clone())
                    .unwrap_or_default()
            };
            self.kept_unreached(self.store.ordinal(at), &reaching, &reached)
        });
        let unreached = {
            let before = self.store.ordinal(pushed);
            self.store
                .placed()
                .into_iter()
                .filter(|placed| *placed < before && !live.contains_key(placed))
                .count() as u64
        };
        let unplaced = self.unplaced_tail();
        LogStats {
            end,
            pushed,
            live,
            checkpoint,
            replayed_from,
            kept_for_follower,
            kept_given_back_for_room: self
                .kept_given_back_for_room
                .load(std::sync::atomic::Ordering::Relaxed),
            given_back: self.given_back().clone(),
            older_checkpoint,
            checkpoint_segments,
            pinned,
            escapes: self.escapes.load(std::sync::atomic::Ordering::Relaxed),
            short: self.short.load(std::sync::atomic::Ordering::Acquire),
            owed: self.owed.load(std::sync::atomic::Ordering::Acquire),
            borrowed: self.borrowed.load(std::sync::atomic::Ordering::Acquire),
            borrowed_for_checkpoints: self
                .borrowed_for_checkpoints
                .load(std::sync::atomic::Ordering::Acquire),
            unreached,
            room_wanted: self.room_wanted.load(std::sync::atomic::Ordering::Acquire),
            pool_short: self.pool_short.load(std::sync::atomic::Ordering::Acquire),
            short_spells: self.short_spells.load(std::sync::atomic::Ordering::Acquire),
            guest_begun_while_short: self
                .guest_begun_while_short
                .load(std::sync::atomic::Ordering::Acquire),
            cleaner_begun_while_short: self
                .cleaner_begun_while_short
                .load(std::sync::atomic::Ordering::Acquire),
            starved: self.starved.load(std::sync::atomic::Ordering::Acquire),
            unplaced,
            waiting_since: self
                .waiting_since
                .load(std::sync::atomic::Ordering::Relaxed),
            unlent: *self
                .unlent
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            throttled: self.throttled.load(std::sync::atomic::Ordering::Relaxed),
            spent: std::array::from_fn(|at| {
                Duration::from_nanos(self.spent[at].load(std::sync::atomic::Ordering::Relaxed))
            }),
        }
    }

    pub fn set_map_places(&self, places: BTreeMap<u32, PoolPlace>) {
        if let Ok(mut held) = self.map_places.lock() {
            *held = places;
        }
    }

    fn log(&self) -> MutexGuard<'_, Log> {
        self.log
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn phase(&self) -> Phase {
        self.log().phase
    }

    pub fn pieces(&self, sector: u64, sectors: u64, out: &mut Vec<Piece>) {
        match self.map.read() {
            Ok(map) => map.pieces(sector, sectors, out),
            Err(poisoned) => poisoned.into_inner().pieces(sector, sectors, out),
        }
    }

    pub fn extents(&self) -> usize {
        self.map.read().map(|map| map.len()).unwrap_or(0)
    }

    /// Appends a guest's writes. When another thread holds the log, small
    /// writes wait to be appended by it, in the same batch as its own and
    /// every other that waits: one hold of the log and one write of the local
    /// segment for all of them.
    pub fn append(&self, writes: &[Write<'_>]) -> Result<(), AppendError> {
        let bytes: usize = writes
            .iter()
            .map(|write| match write {
                Write::Data { data, .. } => data.len(),
                Write::Zero { .. } => 0,
            })
            .sum();
        if bytes > QUEUED_MOST {
            return self.append_leading(self.log(), writes, None);
        }
        let mut mine: Option<Arc<Queued>> = None;
        loop {
            match self.log.try_lock() {
                Ok(log) => return self.append_leading(log, writes, mine),
                Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                    return self.append_leading(poisoned.into_inner(), writes, mine);
                }
                Err(std::sync::TryLockError::WouldBlock) => {}
            }
            let queued = mine.get_or_insert_with(|| {
                let queued = Arc::new(Queued {
                    writes: writes.iter().map(Owned::of).collect(),
                    outcome: Mutex::new(None),
                    ready: Condvar::new(),
                });
                self.queued
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(Arc::clone(&queued));
                queued
            });
            let outcome = queued
                .outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let (mut outcome, _) = queued
                .ready
                .wait_timeout_while(outcome, QUEUED_WAIT, |outcome| outcome.is_none())
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(outcome) = outcome.take() {
                return outcome.result();
            }
        }
    }

    /// Takes every write that waits to be appended by whoever holds the log.
    fn drained(&self) -> Vec<Arc<Queued>> {
        std::mem::take(
            &mut *self
                .queued
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        )
    }

    /// Tells each write taken from the queue how its append went, while the
    /// log is still held, so none of them can be appended again.
    fn answer(drained: &[Arc<Queued>], appended: &Result<(), AppendError>) {
        let outcome = Outcome::of(appended);
        for queued in drained {
            *queued
                .outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(outcome.clone());
            queued.ready.notify_all();
        }
    }

    fn append_leading(
        &self,
        mut log: MutexGuard<'_, Log>,
        writes: &[Write<'_>],
        mine: Option<Arc<Queued>>,
    ) -> Result<(), AppendError> {
        let started = Instant::now();
        let mut waited = false;
        while self.throttled.load(std::sync::atomic::Ordering::Acquire)
            && log.phase == Phase::Live
            && !log.dropped
        {
            if !waited {
                self.waiting_since
                    .store(now_ms().max(1), std::sync::atomic::Ordering::Relaxed);
            }
            waited = true;
            if started.elapsed() > THROTTLE_MOST {
                self.escapes
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(layer = %self.name, waited = ?started.elapsed(), "a write waited its longest for the log to come within its bound in the pool, and goes on over it");
                crate::metered::waited(started, true);
                waited = false;
                break;
            }
            log = match self.changed.wait_timeout(log, Duration::from_millis(20)) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        if waited {
            crate::metered::waited(started, false);
        }
        if let Some(mine) = &mine
            && let Some(outcome) = mine
                .outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take()
        {
            return outcome.result();
        }
        let drained = self.drained();
        let mut all: Vec<Write<'_>> = Vec::new();
        let queued_mine = mine
            .as_ref()
            .is_some_and(|mine| drained.iter().any(|queued| Arc::ptr_eq(queued, mine)));
        if !queued_mine {
            all.extend_from_slice(writes);
        }
        for queued in &drained {
            all.extend(queued.writes.iter().map(Owned::write));
        }
        let (mut log, saw_short) = self.wait_for_room(log, &all);
        self.waiting_since
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.spend_begun(&log, &all, saw_short);
        let appended = if log.phase == Phase::Live && !log.released {
            let before = log.end;
            let appended = self.append_locked(&mut log, &all);
            self.written.fetch_add(
                log.end.saturating_sub(before),
                std::sync::atomic::Ordering::Relaxed,
            );
            if self.store.ordinal(log.end) != self.store.ordinal(before) && self.over_bound_at(&log)
            {
                self.throttled
                    .store(true, std::sync::atomic::Ordering::Release);
            }
            appended
        } else {
            Err(AppendError::Sealed)
        };
        Self::answer(&drained, &appended);
        drop(log);
        self.changed.notify_all();
        appended
    }

    fn append_locked(&self, log: &mut Log, writes: &[Write<'_>]) -> Result<(), AppendError> {
        for batch in self
            .batches(writes)
            .iter()
            .filter(|batch| !batch.is_empty())
        {
            self.append_batch(log, batch)?;
        }
        Ok(())
    }

    /// The batches `writes` are appended in.
    fn batches<'a>(&self, writes: &[Write<'a>]) -> Vec<Vec<Write<'a>>> {
        let segment = self.store.segment_size();
        let max_payload = MAX_PAYLOAD.min(segment - 2 * BLOCK_U64);
        let mut batcher = Batcher {
            batches: vec![Vec::new()],
            payload: 0,
            max_payload,
        };
        for write in writes {
            match *write {
                Write::Data { sector, data } => {
                    let step = (max_payload / 512 * 512) as usize;
                    for (index, part) in data.chunks(step).enumerate() {
                        let sector = sector + (index * step / 512) as u64;
                        batcher.push(Write::Data { sector, data: part }, part.len() as u64);
                    }
                }
                Write::Zero { sector, sectors } => {
                    let mut done = 0;
                    while done < sectors {
                        let step = (sectors - done).min(u64::from(u32::MAX) / 8 * 8);
                        let zero = Write::Zero {
                            sector: sector + done,
                            sectors: step,
                        };
                        batcher.push(zero, 0);
                        done += step;
                    }
                }
            }
        }
        batcher.batches
    }

    /// Whether the pool is short for this layer: a grant was refused it, or
    /// the worker's room is within the band.
    fn is_short(&self) -> bool {
        self.short.load(std::sync::atomic::Ordering::Acquire)
            || self.pool_short.load(std::sync::atomic::Ordering::Acquire)
    }

    /// How many segments of the log below what is pushed the layer holds
    /// that its map no longer reaches: what a checkpoint gives back.
    pub(super) fn unreached_below_pushed(&self) -> u64 {
        let before = self.store.ordinal(self.log().pushed);
        let map = self
            .map
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let live = map.live();
        self.store
            .placed()
            .into_iter()
            .filter(|placed| *placed < before && !live.contains_key(placed))
            .count() as u64
    }

    /// Counts as owed, at an open, every segment the layer holds below its
    /// log's end that its map no longer reaches: a loan made before the open
    /// (before a restart, or by the worker it was taken over from) is
    /// repaid by them, and they may not back another until a checkpoint has
    /// given them back.
    pub(super) fn owe_what_it_would_give_back(&self) {
        let unreached = {
            let end = self.store.ordinal(self.log().end);
            let map = self
                .map
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let live = map.live();
            self.store
                .placed()
                .into_iter()
                .filter(|placed| *placed < end && !live.contains_key(placed))
                .count() as u64
        };
        self.owed
            .fetch_max(unreached, std::sync::atomic::Ordering::AcqRel);
    }

    /// Whether a guest's write waits for room the layer holds no place for.
    pub(super) fn wants_room(&self) -> bool {
        self.room_wanted.load(std::sync::atomic::Ordering::Acquire) != 0
    }

    /// Whether the layer takes the guest's writes here.
    pub(super) fn is_live(&self) -> bool {
        let log = self.log();
        log.phase == Phase::Live && !log.released && !log.dropped
    }

    /// How many segments the log has written into, past what is pushed, that
    /// hold no place in the pool yet.
    pub(super) fn unplaced_tail(&self) -> u64 {
        let log = self.log();
        // Nothing written past what is pushed: no tail, even in a segment
        // the log has not been given a place for yet.
        if log.phase != Phase::Live || log.released || log.dropped || log.pushed >= log.end {
            return 0;
        }
        let first = self.store.ordinal(log.pushed.min(log.end));
        let last = self
            .store
            .ordinal(log.end.saturating_sub(BLOCK_U64 + 1).max(log.pushed));
        drop(log);
        (first..=last)
            .filter(|ordinal| self.store.place(*ordinal).is_none())
            .count() as u64
    }

    /// The last segment the guest's `writes`, appended at the log's end,
    /// would go into with no place in the pool, and how many such segments
    /// they would begin past the one the log ends in: where each batch would
    /// go, as [`Layer::append_batch`] places it.
    fn reach(&self, log: &Log, writes: &[Write<'_>]) -> (Option<u32>, u64) {
        let segment = self.store.segment_size();
        let current = self.store.ordinal(log.end);
        let mut end = log.end;
        let mut unheld = None;
        let mut begun = std::collections::BTreeSet::new();
        for batch in self
            .batches(writes)
            .iter()
            .filter(|batch| !batch.is_empty())
        {
            let data: usize = batch
                .iter()
                .map(|write| match write {
                    Write::Data { data, .. } => data.len(),
                    Write::Zero { .. } => 0,
                })
                .sum();
            let bytes = BLOCK_U64 * (1 + data.div_ceil(BLOCK) as u64);
            if end % segment + bytes > segment {
                end = (end / segment + 1) * segment + BLOCK_U64;
            }
            let ordinal = self.store.ordinal(end);
            if self.store.place(ordinal).is_none() {
                unheld = Some(ordinal);
                if ordinal > current {
                    begun.insert(ordinal);
                }
            }
            end += bytes;
            if end.is_multiple_of(segment) {
                end += BLOCK_U64;
            }
        }
        (unheld, begun.len() as u64)
    }

    /// The last segment the guest's `writes` may not go into yet, if any.
    /// While the pool is short: any the layer holds no place for. Else,
    /// when they would begin a segment with no place and the layer has spent
    /// what it may begin before the worker's room is looked at again. With room, none:
    /// the guest's writes never wait for the pool.
    /// Also answers whether the layer saw the pool short.
    fn guest_waits_through(&self, log: &Log, writes: &[Write<'_>]) -> (Option<u32>, bool) {
        let short = self.is_short();
        let budget = self.may_begin.load(std::sync::atomic::Ordering::Acquire);
        if !short && budget == u64::MAX {
            return (None, short);
        }
        let (unheld, begun) = self.reach(log, writes);
        let through = match short {
            true => unheld,
            // A budget not yet spent lets a write begin what it begins: a
            // write that begins more than is left would else wait at every
            // look for a share it never gets.
            false => unheld.filter(|_| begun > 0 && budget == 0),
        };
        (through, short)
    }

    /// Counts against the layer's budget the segments with no place that
    /// `writes`, about to be appended, begin.
    fn spend_begun(&self, log: &Log, writes: &[Write<'_>], saw_short: bool) {
        let (_, begun) = self.reach(log, writes);
        if saw_short {
            self.guest_begun_while_short
                .fetch_add(begun, std::sync::atomic::Ordering::AcqRel);
        }
        self.begun_since_look
            .fetch_add(begun, std::sync::atomic::Ordering::AcqRel);
        if self.may_begin.load(std::sync::atomic::Ordering::Acquire) == u64::MAX {
            return;
        }
        if begun > 0 {
            let _ = self.may_begin.try_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |left| {
                    Some(if left == u64::MAX {
                        left
                    } else {
                        left.saturating_sub(begun)
                    })
                },
            );
        }
    }

    /// Waits, while the pool is short, as long as the guest's `writes` would
    /// reach past what the layer holds in the pool: the unpushed tail stays a
    /// segment or two, and a loan with it. The push asks for room again as
    /// the layer gives some back. The wait is said as the bound's is (the
    /// volume is waiting), and in the log every ROOM_SAID_EVERY. Also answers
    /// whether the layer saw the pool short when the write went on.
    fn wait_for_room<'g>(
        &self,
        mut log: MutexGuard<'g, Log>,
        writes: &[Write<'_>],
    ) -> (MutexGuard<'g, Log>, bool) {
        let mut since: Option<(Instant, Instant)> = None;
        let mut saw_short = false;
        while log.phase == Phase::Live && !log.dropped && !log.released {
            let (through, short) = self.guest_waits_through(&log, writes);
            saw_short = short;
            let Some(through) = through else {
                break;
            };
            let (began, said) = since.get_or_insert_with(|| {
                self.waiting_since
                    .store(now_ms().max(1), std::sync::atomic::Ordering::Relaxed);
                let now = Instant::now();
                (now, now)
            });
            self.room_wanted
                .fetch_max(u64::from(through) + 1, std::sync::atomic::Ordering::AcqRel);
            self.changed.notify_all();
            if said.elapsed() >= ROOM_SAID_EVERY {
                *said = Instant::now();
                tracing::warn!(layer = %self.name, waited_ms = began.elapsed().as_millis(), "a write waits for room in the pool: the worker's share of the pool is short, and the live layer holds no place for where the write would go");
            }
            log = match self.changed.wait_timeout(log, Duration::from_millis(20)) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        if let Some((began, _)) = since
            && began.elapsed() >= ROOM_SAID_EVERY
        {
            tracing::info!(layer = %self.name, waited_ms = began.elapsed().as_millis(), "a write that waited for room in the pool is written");
        }
        (log, saw_short)
    }

    fn append_batch(&self, log: &mut Log, writes: &[Write<'_>]) -> Result<(), AppendError> {
        let mut entries = Vec::with_capacity(writes.len());
        let mut data_len = 0usize;
        for write in writes {
            match *write {
                Write::Data { sector, data } => {
                    entries.push(Entry {
                        sector,
                        sectors: (data.len() / 512) as u32,
                        kind: EntryKind::Data {
                            crc: data_crc(data),
                        },
                    });
                    data_len += data.len();
                }
                Write::Zero { sector, sectors } => entries.push(Entry {
                    sector,
                    sectors: sectors as u32,
                    kind: EntryKind::Zero,
                }),
            }
        }
        let payload_blocks = data_len.div_ceil(BLOCK);
        let descriptor = Descriptor {
            tag: self.tag,
            seq: log.seq,
            payload_blocks: payload_blocks as u32,
            entries,
        };
        let mut batch = descriptor.encode().map_err(|error| StoreError::Io {
            what: format!("encoding a batch of layer {}", self.name),
            source: std::io::Error::other(error),
        })?;
        batch.reserve(payload_blocks * BLOCK);
        for write in writes {
            if let Write::Data { data, .. } = write {
                batch.extend_from_slice(data);
            }
        }
        batch.resize((1 + payload_blocks) * BLOCK, 0);
        let segment = self.store.segment_size();
        let bytes = batch.len() as u64;
        if log.end % segment + bytes > segment {
            let ordinal = self.store.ordinal(log.end);
            log.ends.insert(ordinal, log.end);
            log.end = (u64::from(ordinal) + 1) * segment + BLOCK_U64;
        }
        let at = log.end;
        self.store.write_local(at, &batch)?;
        {
            let mut map = self
                .map
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut offset = at + BLOCK_U64;
            for write in writes {
                match *write {
                    Write::Data { sector, data } => {
                        map.set(sector, (data.len() / 512) as u64, Place::Data(offset));
                        offset += data.len() as u64;
                    }
                    Write::Zero { sector, sectors } => map.set(sector, sectors, Place::Zero),
                }
            }
        }
        log.dirty.insert(self.store.ordinal(at));
        log.end = at + bytes;
        log.seq += 1;
        if log.end.is_multiple_of(segment) {
            log.ends.insert(self.store.ordinal(at), log.end);
            log.end += BLOCK_U64;
        }
        Ok(())
    }

    pub fn sync(&self) -> Result<(), StoreError> {
        let dirty = std::mem::take(&mut self.log().dirty);
        for ordinal in &dirty {
            if let Err(error) = self.store.sync(*ordinal) {
                self.log().dirty.extend(dirty.iter().copied());
                return Err(error);
            }
        }
        Ok(())
    }

    pub fn seal(&self) -> u64 {
        let mut log = self.log();
        if log.phase == Phase::Live {
            log.phase = Phase::Sealing;
        }
        log.end
    }

    pub fn sealed(&self) {
        let mut log = self.log();
        if matches!(log.phase, Phase::Live | Phase::Sealing) {
            log.phase = Phase::Sealed;
        }
        drop(log);
        self.changed.notify_all();
    }

    pub fn wake(&self) {
        self.changed.notify_all();
    }

    pub fn dropped(&self) {
        self.log().dropped = true;
        self.changed.notify_all();
    }

    /// Lets the live layer go for a switch, still live, and waits until the
    /// pool has its log through its end and its push thread is quiet: from
    /// then on nothing of it changes here until it is resumed. A layer not
    /// let go by `until` is resumed, and answers none.
    pub fn release(&self, until: Instant) -> Option<ReleasedLog> {
        {
            let mut log = self.log();
            if log.phase != Phase::Live || log.dropped {
                return None;
            }
            log.released = true;
            log.quiet = false;
        }
        self.knows_all
            .store(false, std::sync::atomic::Ordering::Release);
        self.changed.notify_all();
        let mut log = self.log();
        loop {
            if log.dropped {
                return None;
            }
            if log.pushed >= log.end && log.quiet {
                break;
            }
            let now = Instant::now();
            if now >= until {
                log.released = false;
                drop(log);
                self.changed.notify_all();
                return None;
            }
            log = match self.changed.wait_timeout(log, until - now) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        let (end, seq) = (log.end, log.seq);
        drop(log);
        let checkpoints = self.checkpoints();
        let newest = (checkpoints.at > 0).then(|| NewestCheckpoint {
            slot: 1 - checkpoints.next_slot,
            at: checkpoints.at,
        });
        let mut held: Vec<PoolPlace> = self.store.places();
        held.extend(
            checkpoints
                .places
                .iter()
                .flat_map(|slot| slot.values().cloned()),
        );
        Some(ReleasedLog {
            end,
            seq,
            newest,
            held,
        })
    }

    /// Holds a layer taken over as released: it takes no write, is not
    /// cleaned and gives nothing back until it is resumed.
    pub fn hold_released(&self) {
        {
            let mut log = self.log();
            log.released = true;
            log.held = true;
        }
        self.changed.notify_all();
    }

    /// Lets a released layer take writes again, clean and checkpoint.
    pub fn resume(&self) {
        {
            let mut log = self.log();
            log.released = false;
            log.held = false;
        }
        self.changed.notify_all();
    }

    pub fn is_released(&self) -> bool {
        self.log().released
    }

    pub fn is_dropped(&self) -> bool {
        self.log().dropped
    }

    /// Whether the layer was taken over and is held until its machine runs
    /// here.
    pub fn is_held(&self) -> bool {
        self.log().held
    }

    /// Waits at most `within` while the layer is released and not dropped:
    /// answers as soon as it is resumed or given up.
    pub fn wait_released(&self, within: Duration) {
        let until = Instant::now() + within;
        let mut log = self.log();
        while log.released && !log.dropped {
            let now = Instant::now();
            if now >= until {
                return;
            }
            log = match self.changed.wait_timeout(log, until - now) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }

    pub fn settled(&self, until: Instant) -> bool {
        let mut log = self.log();
        loop {
            let done = match log.phase {
                Phase::Live => log.pushed >= log.end,
                Phase::Sealing | Phase::Sealed => false,
                Phase::Whole => true,
            };
            if done {
                return true;
            }
            let now = Instant::now();
            if now >= until {
                return false;
            }
            log = match self.changed.wait_timeout(log, until - now) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }

    /// Waits until `until` for the log to be in the pool as far as `mark`,
    /// or the layer to be whole: what is written past the mark is not
    /// waited for. Answers whether it is.
    pub fn settled_to(&self, mark: u64, until: Instant) -> bool {
        let mut log = self.log();
        loop {
            // A layer dropped since the mark (given up for a switch, its
            // log the next holder's) has nothing more to push here.
            if log.phase == Phase::Whole || log.dropped || log.pushed >= mark {
                return true;
            }
            let now = Instant::now();
            if now >= until {
                return false;
            }
            log = match self.changed.wait_timeout(log, until - now) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }

    pub fn unpushed(&self) -> u64 {
        let log = self.log();
        log.end.saturating_sub(log.pushed)
    }

    /// How far the pool has the log, and the log's end.
    pub fn pushed_and_end(&self) -> (u64, u64) {
        let log = self.log();
        (log.pushed, log.end)
    }

    /// The sequence of the next batch of the log.
    pub fn next_seq(&self) -> u64 {
        self.log().seq
    }

    pub fn written(&self) -> bool {
        self.log().end > BLOCK_U64
    }

    pub fn in_the_pool(&self) -> bool {
        let log = self.log();
        match log.phase {
            Phase::Live => log.pushed >= log.end,
            Phase::Sealing | Phase::Sealed => false,
            Phase::Whole => true,
        }
    }

    pub fn failure(&self) -> Option<String> {
        self.log().failure.clone()
    }
}

/// Where a replay reads a layer's log: this worker's store, or the pool's
/// places of a layer another worker writes.
pub trait LogBytes {
    fn has(&self, ordinal: u32) -> bool;
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), StoreError>;
    /// Reads the payload of a batch whose descriptor read back whole: where
    /// a reader may read on ahead, as more batches likely follow.
    fn read_payload(&self, at: u64, into: &mut [u8]) -> Result<(), StoreError> {
        self.read(at, into)
    }
}

impl LogBytes for Arc<LayerStore> {
    fn has(&self, ordinal: u32) -> bool {
        self.has_ordinal(ordinal)
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), StoreError> {
        LayerStore::read(self, at, into)
    }
}

/// Why a replay bounded by what the pool has stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stopped {
    /// It read every batch up to the bound.
    Caught,
    /// It needs segment `ordinal` of the log, which it has no place for.
    Lacks(u32),
    /// Before the bound, at `at`, the log holds no batch of this layer that
    /// reads back whole: what it read is not the layer's log any more.
    Broken(u64),
}

enum Batch {
    Whole(Descriptor),
    Unpushed,
    Torn,
    Absent,
}

/// A replay of a layer's log that can be taken further as the log grows.
pub struct Replay {
    pub map: ExtentMap,
    pub at: u64,
    pub seq: u64,
    pub ends: BTreeMap<u32, u64>,
    pub from: u64,
    tag: u64,
    segment: u64,
}

impl Replay {
    pub fn starting(layer_tag: u64, segment: u64, from: Option<&Checkpoint>) -> Self {
        let (map, at, seq) = match from {
            Some(checkpoint) => (
                ExtentMap::from_extents(&checkpoint.extents),
                checkpoint.at,
                checkpoint.seq,
            ),
            None => (ExtentMap::default(), BLOCK_U64, 0),
        };
        Self {
            map,
            at,
            seq,
            ends: BTreeMap::new(),
            from: at,
            tag: layer_tag,
            segment,
        }
    }

    fn ordinal(&self, at: u64) -> u32 {
        u32::try_from(at / self.segment).unwrap_or(u32::MAX)
    }

    fn batch(&self, log: &dyn LogBytes, through: Option<u64>) -> Result<Batch, StoreError> {
        if !log.has(self.ordinal(self.at)) {
            return Ok(Batch::Absent);
        }
        let mut block = vec![0; BLOCK];
        log.read(self.at, &mut block)?;
        let descriptor = match Descriptor::decode(&block) {
            Ok(descriptor)
                if descriptor.tag == self.tag
                    && descriptor.seq == self.seq
                    && self.at % self.segment + descriptor.bytes() <= self.segment =>
            {
                descriptor
            }
            _ => return Ok(Batch::Absent),
        };
        if through.is_some_and(|through| self.at + descriptor.bytes() > through) {
            return Ok(Batch::Unpushed);
        }
        let mut payload = vec![0; descriptor.payload_blocks as usize * BLOCK];
        log.read_payload(self.at + BLOCK_U64, &mut payload)?;
        let mut offset = 0usize;
        let sound = descriptor.entries.iter().all(|entry| match entry.kind {
            EntryKind::Data { crc } => {
                let len = entry.sectors as usize * 512;
                let fits = offset + len <= payload.len();
                let good = fits && data_crc(&payload[offset..offset + len]) == crc;
                offset += len;
                good
            }
            EntryKind::Zero => true,
        });
        Ok(match sound {
            true => Batch::Whole(descriptor),
            false => Batch::Torn,
        })
    }

    fn apply(&mut self, descriptor: &Descriptor) {
        let mut offset = self.at + BLOCK_U64;
        for entry in &descriptor.entries {
            let sectors = u64::from(entry.sectors);
            match entry.kind {
                EntryKind::Data { .. } => {
                    self.map.set(entry.sector, sectors, Place::Data(offset));
                    offset += sectors * 512;
                }
                EntryKind::Zero => self.map.set(entry.sector, sectors, Place::Zero),
            }
        }
        self.at += descriptor.bytes();
        self.seq += 1;
        if self.at.is_multiple_of(self.segment) {
            self.ends.insert(self.ordinal(self.at - 1), self.at);
            self.at += BLOCK_U64;
        }
    }

    /// Reads on while the log holds batches that read back whole: up to where
    /// its writer stopped, which it finds by a batch missing in a segment and
    /// in the next.
    pub fn through_end(&mut self, log: &dyn LogBytes) -> Result<(), StoreError> {
        let mut turned = false;
        loop {
            match self.batch(log, None)? {
                Batch::Whole(descriptor) => {
                    self.apply(&descriptor);
                    turned = false;
                }
                Batch::Unpushed | Batch::Torn | Batch::Absent if turned => {
                    let ordinal = self.ordinal(self.at) - 1;
                    self.at = self.ends.remove(&ordinal).unwrap_or(self.at);
                    return Ok(());
                }
                Batch::Unpushed | Batch::Torn | Batch::Absent => {
                    let ordinal = self.ordinal(self.at);
                    self.ends.insert(ordinal, self.at);
                    self.at = (u64::from(ordinal) + 1) * self.segment + BLOCK_U64;
                    turned = true;
                }
            }
        }
    }

    /// Reads on up to `through`, the end of what the pool has of a log another
    /// worker writes, and never past it.
    pub fn up_to(&mut self, log: &dyn LogBytes, through: u64) -> Result<Stopped, StoreError> {
        loop {
            if self.at >= through || self.at + BLOCK_U64 > through {
                return Ok(Stopped::Caught);
            }
            let ordinal = self.ordinal(self.at);
            if !log.has(ordinal) {
                return Ok(Stopped::Lacks(ordinal));
            }
            match self.batch(log, Some(through))? {
                Batch::Whole(descriptor) => self.apply(&descriptor),
                Batch::Unpushed => return Ok(Stopped::Caught),
                Batch::Torn => return Ok(Stopped::Broken(self.at)),
                Batch::Absent => {
                    let next = (u64::from(ordinal) + 1) * self.segment + BLOCK_U64;
                    if through < next {
                        return Ok(Stopped::Broken(self.at));
                    }
                    self.ends.insert(ordinal, self.at);
                    self.at = next;
                }
            }
        }
    }

    pub fn replayed(self) -> Replayed {
        Replayed {
            map: self.map,
            end: self.at,
            seq: self.seq,
            ends: self.ends,
            from: self.from,
        }
    }
}

pub fn replay(
    store: &Arc<LayerStore>,
    layer_tag: u64,
    from: Option<&Checkpoint>,
) -> Result<Replayed, StoreError> {
    let mut replay = Replay::starting(layer_tag, store.segment_size(), from);
    replay.through_end(store)?;
    Ok(replay.replayed())
}

fn slots(pooled: &BTreeMap<u32, PoolPlace>) -> [BTreeMap<u32, PoolPlace>; 2] {
    let mut slots = [BTreeMap::new(), BTreeMap::new()];
    for (ordinal, place) in pooled {
        slots[(ordinal % 2) as usize].insert(ordinal / 2, place.clone());
    }
    slots
}

fn local_slot(dir: &Path, slot: u8) -> std::path::PathBuf {
    dir.join(format!("checkpoint-{slot}"))
}

fn decoded(
    layer_tag: u64,
    slot: u8,
    read: impl Fn(u64, &mut [u8]) -> Option<()>,
) -> Option<Checkpoint> {
    let mut head = vec![0; BLOCK];
    read(0, &mut head)?;
    let header = MapHeader::decode(&head).ok()?;
    if header.tag != layer_tag || header.log_end < BLOCK_U64 {
        return None;
    }
    let mut body = vec![0; usize::try_from(header.stream_bytes() - BLOCK_U64).ok()?];
    read(BLOCK_U64, &mut body)?;
    let extents = decode_extents(&header, &body).ok()?;
    Some(Checkpoint {
        extents,
        at: header.log_end,
        seq: header.next_seq,
        slot,
    })
}

/// The newest of the layer's checkpoints that reads back whole, on this
/// worker's disk (`dir`) or in the pool; none for a log written before
/// checkpoints were, which is read back from its start.
pub fn newest_checkpoint(
    dir: Option<&Path>,
    pooled: &BTreeMap<u32, PoolPlace>,
    segment: u64,
    layer_tag: u64,
) -> Option<Checkpoint> {
    let mut found = Vec::new();
    if let Some(dir) = dir {
        for slot in 0..2u8 {
            let Ok(stream) = fs::read(local_slot(dir, slot)) else {
                continue;
            };
            found.extend(decoded(layer_tag, slot, |from, into| {
                let from = usize::try_from(from).ok()?;
                into.copy_from_slice(stream.get(from..from + into.len())?);
                Some(())
            }));
        }
    }
    let layout = Stream { segment };
    for (slot, places) in slots(pooled).iter().enumerate() {
        if places.is_empty() {
            continue;
        }
        found.extend(decoded(layer_tag, slot as u8, |from, into| {
            layout.read(places, from, into).ok()
        }));
    }
    found.into_iter().max_by_key(|checkpoint| checkpoint.seq)
}

/// Takes a snapshot of the map once the log has grown enough since the last
/// checkpoint, and writes it as the next checkpoint once the push has passed
/// its end: with the log on this worker's disk synced through that end
/// first, then into the pool, then onto this worker's disk. The snapshot is
/// copied a piece at a time while writes go on, and at once while they wait
/// for the log to come within its bound, so that the dead segments it reaches
/// are given back as soon as the push passes the log's end of that moment.
fn checkpoint(shared: &Arc<Shared>, layer: &Arc<Layer>, pushed: u64) {
    let begun = {
        let log = layer.log();
        if log.phase != Phase::Live || log.dropped || log.released {
            return;
        }
        let mut held = layer.checkpoints();
        let map = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let stream = BLOCK_U64 + map.len() as u64 * EXTENT_BYTES as u64;
        let gap = shared.segment.max(4 * stream);
        let throttled = layer.throttled.load(std::sync::atomic::Ordering::Acquire);
        // While the pool is short, what a checkpoint frees is the room the
        // guest's writes wait for, and what repays a loan: due at once.
        // So is one that repays what the layer was lent.
        let short = layer.is_short() || layer.owed.load(std::sync::atomic::Ordering::Acquire) > 0;
        // Only a layer that wrote since: a fresh one that wrote nothing has
        // nothing to give back.
        let due = log.end.saturating_sub(held.at) >= gap
            || ((throttled || short) && log.end > held.at.max(BLOCK_U64));
        match (held.pending.is_none() && due, throttled) {
            (true, true) => {
                held.pending = Some(Snapshot {
                    extents: map.extents(),
                    end: log.end,
                    seq: log.seq,
                    safe: log.end,
                });
                None
            }
            (true, false) => Some((log.end, log.seq)),
            (false, _) => None,
        }
    };
    if let Some((end, seq)) = begun {
        let extents = copied(layer);
        let safe = layer.log().end;
        layer.checkpoints().pending = Some(Snapshot {
            extents,
            end,
            seq,
            safe,
        });
    }
    let due = {
        let mut held = layer.checkpoints();
        match &held.pending {
            Some(snapshot) if snapshot.safe <= pushed => held.pending.take(),
            Some(_) | None => None,
        }
    };
    let Some(snapshot) = due else {
        return;
    };
    match write_checkpoint(shared, layer, &snapshot) {
        Ok(slot) => {
            tracing::debug!(layer = %layer.name, at = snapshot.end, extents = snapshot.extents.len(), slot, "a checkpoint of the layer's log is written");
            let ordinals = referenced(&snapshot.extents, shared.segment);
            let mut held = layer.checkpoints();
            held.at = snapshot.end;
            held.next_slot = 1 - slot;
            held.refs[usize::from(slot)] = Some(Refs {
                at: snapshot.end,
                ordinals,
            });
        }
        Err(error) => {
            tracing::warn!(layer = %layer.name, %error, "a checkpoint of the layer's log was not written; trying again later");
            layer.checkpoints().pending = Some(snapshot);
        }
    }
}

fn write_checkpoint(
    shared: &Arc<Shared>,
    layer: &Arc<Layer>,
    snapshot: &Snapshot,
) -> Result<u8, EngineError> {
    let since = layer.checkpoints().at.max(layer.store.local_from());
    let first = layer.store.ordinal(since);
    let last = layer.store.ordinal(snapshot.safe.saturating_sub(1));
    for ordinal in first..=last {
        if u64::from(ordinal + 1) * shared.segment > layer.store.local_from()
            && layer.store.has_ordinal(ordinal)
        {
            layer
                .store
                .sync(ordinal)
                .map_err(|error| EngineError::Invalid(error.to_string()))?;
        }
    }
    let mark = shared.pools.mark();
    let stream = encode_map(layer.tag, snapshot.end, snapshot.seq, &snapshot.extents);
    let layout = Stream {
        segment: shared.segment,
    };
    let any = AnyLayer::Disk(layer.name.clone());
    let slot = layer.checkpoints().next_slot;
    for index in 0..layout.segments_for(stream.len() as u64) {
        if layer.checkpoints().places[usize::from(slot)].contains_key(&index) {
            continue;
        }
        let segment = checkpoint_segment(shared, layer, &any)?;
        let place = taken(
            shared,
            &layer.name,
            segment,
            SegmentKind::Checkpoint,
            index * 2 + u32::from(slot),
        )?;
        layer.checkpoints().places[usize::from(slot)].insert(index, place);
    }
    // The other slot's first place is taken now, while the pool has room,
    // without waiting: a checkpoint at a short pool then needs a place it
    // does not hold only when the map outgrows a segment.
    let other = 1 - slot;
    if !layer.checkpoints().places[usize::from(other)].contains_key(&0)
        && let Ok(segment) = shared.cluster.segment(any.clone())
        && let Ok(place) = taken(
            shared,
            &layer.name,
            segment,
            SegmentKind::Checkpoint,
            u32::from(other),
        )
    {
        layer.checkpoints().places[usize::from(other)].insert(0, place);
    }
    let places = layer.checkpoints().places[usize::from(slot)].clone();
    layout.write(&places, 0, &stream)?;
    let all: Vec<&PoolPlace> = places.values().collect();
    flush_all(&all, mark)?;
    let path = local_slot(layer.store.dir(), slot);
    let temporary = layer.store.dir().join(format!("checkpoint-{slot}.new"));
    let local = fs::File::create(&temporary)
        .and_then(|mut file| {
            file.write_all(&stream)?;
            file.sync_data()
        })
        .and_then(|()| fs::rename(&temporary, &path));
    if let Err(error) = local {
        tracing::warn!(layer = %layer.name, %error, "a checkpoint was not kept on this worker's disk; the pool has it");
    }
    Ok(slot)
}

pub fn push(shared: &Arc<Shared>, layer: &Arc<Layer>) {
    let segment = shared.segment;
    let mut told_at = Instant::now();
    let mut wait = Duration::from_millis(50);
    loop {
        let mut crossed = false;
        let range = {
            let mut log = layer.log();
            loop {
                if shared.is_stopped() {
                    return;
                }
                if log.held && !log.dropped {
                    if !log.quiet {
                        log.quiet = true;
                        layer.changed.notify_all();
                    }
                    log = match layer.changed.wait_timeout(log, Duration::from_secs(1)) {
                        Ok((log, _)) => log,
                        Err(poisoned) => poisoned.into_inner().0,
                    };
                    continue;
                }
                if log.pushed.is_multiple_of(segment) {
                    log.pushed += BLOCK_U64;
                    continue;
                }
                let ordinal = layer.store.ordinal(log.pushed);
                if let Some(&ordinal_end) = log.ends.get(&ordinal)
                    && log.pushed >= ordinal_end
                    && log.end > ordinal_end
                {
                    log.pushed = (u64::from(ordinal) + 1) * segment + BLOCK_U64;
                    crossed = true;
                    continue;
                }
                if log.pushed < log.end {
                    let until = log.ends.get(&ordinal).copied().unwrap_or(log.end);
                    log.quiet = false;
                    break Some((log.pushed, until.min(log.pushed + segment)));
                }
                if log.phase == Phase::Sealed {
                    break None;
                }
                if log.dropped {
                    return;
                }
                let throttled = layer.throttled.load(std::sync::atomic::Ordering::Acquire);
                let short =
                    layer.is_short() || layer.owed.load(std::sync::atomic::Ordering::Acquire) > 0;
                if (throttled || short) && !log.released {
                    let pushed = log.pushed;
                    drop(log);
                    checkpoint(shared, layer, pushed);
                    give_back(shared, layer);
                    layer.judge();
                    room_for_waiting(shared, layer);
                    log = layer.log();
                }
                let idle = match (throttled, short) {
                    (true, _) => Duration::from_millis(20),
                    // Asked again for room a write waits for no more often
                    // than this: a pool with nothing to give does not spin.
                    (false, true) => Duration::from_millis(100),
                    (false, false) => Duration::from_secs(1),
                };
                // A segment pushed through by a jump is said before the
                // loop idles, with the log let go of, not once it breaks.
                if std::mem::take(&mut crossed) {
                    drop(log);
                    shared.may_drop();
                    log = layer.log();
                    // What was written or sealed while the log was let go of
                    // is looked at before any wait.
                    continue;
                }
                if !log.quiet {
                    log.quiet = true;
                    layer.changed.notify_all();
                }
                log = match layer.changed.wait_timeout(log, idle) {
                    Ok((log, _)) => log,
                    Err(poisoned) => poisoned.into_inner().0,
                };
            }
        };
        // Past a sealed segment's end, the whole segment is pushed: more of
        // the local copy is droppable.
        if crossed {
            shared.may_drop();
        }
        let done = match range {
            Some((from, to)) => {
                let started = std::time::Instant::now();
                let res = push_range(shared, layer, from, to);
                layer.spend(0, started);
                crate::metered::pushed(
                    match &res {
                        Ok(()) => crate::metered::Moved::Bytes(to.saturating_sub(from)),
                        Err(_) => crate::metered::Moved::Failed,
                    },
                    started,
                );
                res.map(|()| Some(to))
            }
            None => finish(shared, layer).map(|()| None),
        };
        match done {
            Ok(Some(to)) => {
                wait = Duration::from_millis(50);
                let marker = Pushed {
                    tag: layer.tag,
                    through: to,
                };
                let path = layer.store.dir().join("pushed");
                let temporary = layer.store.dir().join("pushed.new");
                if let Err(error) = fs::write(&temporary, marker.encode())
                    .and_then(|()| fs::rename(&temporary, &path))
                {
                    tracing::warn!(layer = %layer.name, %error, "the push marker was not written");
                }
                let end = layer.log().end;
                shared.tell(Told::Pushed {
                    layer: layer.name.clone(),
                    through: to,
                    end,
                });
                let segment = layer.store.segment_size();
                let further = {
                    let mut log = layer.log();
                    let further = to / segment > log.pushed / segment;
                    log.pushed = to;
                    log.failure = None;
                    further
                };
                layer.changed.notify_all();
                // Only a push through another whole segment makes more of the
                // layer's local copy droppable.
                if further {
                    shared.may_drop();
                }
                let started = Instant::now();
                checkpoint(shared, layer, to);
                layer.spend(1, started);
                let started = Instant::now();
                give_back(shared, layer);
                layer.judge();
                layer.spend(2, started);

                if told_at.elapsed() >= Duration::from_secs(60) {
                    told_at = Instant::now();
                    let stats = layer.stats();
                    tracing::info!(
                        layer = %layer.name,
                        log_end = stats.end,
                        segments_reached = stats.live.len(),
                        bytes_reached = stats.live.values().sum::<u64>(),
                        given_back = stats.given_back.len(),
                        checkpoint = stats.checkpoint,
                        "the layer's log"
                    );
                }
            }
            Ok(None) => return,
            Err(EngineError::Stopped) => return,
            Err(error) => {
                tracing::warn!(layer = %layer.name, %error, "pushing a layer failed; trying again");
                layer.log().failure = Some(error.to_string());
                layer.judge();
                if shared.pause(wait) {
                    return;
                }
                wait = (wait * 2).min(Duration::from_secs(5));
            }
        }
    }
}

/// How large the log may grow in the pool next to what its map reaches, in
/// hundredths: the guest's writes wait while it is larger, and beyond it
/// mostly live segments are cleaned too, whatever it costs.
pub const LOG_BOUND_PERCENT: u64 = 125;

/// The bytes the log may take of the pool when its map reaches `reached`,
/// at a bound of `percent` hundredths.
fn bounded(reached: u64, percent: u64) -> u64 {
    reached / 100 * percent
}

/// The segments the log may hold before the guest's writes wait: its bound,
/// the segment the log's end is in and the one cleaning copies into.
fn bound_segments(reached: u64, segment: u64, percent: u64) -> u64 {
    bounded(reached, percent).div_ceil(segment) + 2
}

#[cfg(test)]
#[path = "bound_tests.rs"]
mod bound_tests;
/// Whether the guest's writes wait while the log is over its bound.
const THROTTLE: bool = true;
/// The longest a guest's write waits for the log to come within its bound.
const THROTTLE_MOST: Duration = Duration::from_secs(10);
/// The most a cleaning pass copies for each byte written, over the bound.
const CLEAN_MOST: u64 = 8;
/// What a pass may take as written over the bound, as a share of a segment,
/// when the guest wrote less: a log left over its bound by a restart, or by
/// writes that stopped, comes back within it.
const CLEAN_FLOOR: u64 = 16;
/// The most a cleaning pass reads at once.
const CLEAN_READ: u64 = 4 << 20;

/// A segment the pool grants the layer's log; while the push waits for one,
/// the log's unpushed tail does not hold the guest's writes back.
fn segment_for(
    shared: &Arc<Shared>,
    layer: &Arc<Layer>,
    any: &AnyLayer,
) -> Result<Segment, EngineError> {
    if let Ok(segment) = shared.cluster.segment(any.clone()) {
        return Ok(segment);
    }
    // The pool is short: what is kept for a follower goes first, and its
    // segments are given back before the push waits for any.
    if layer.keep_nothing_for_follower() {
        layer
            .kept_given_back_for_room
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::info!(layer = %layer.name, "the pool has no free segment: the log kept for a follower is given back");
        give_back(shared, layer);
        if let Ok(segment) = shared.cluster.segment(any.clone()) {
            return Ok(segment);
        }
    }
    layer
        .starved
        .store(true, std::sync::atomic::Ordering::Release);
    layer.judge();
    let granted = shared.segment_waiting(any);
    layer
        .starved
        .store(false, std::sync::atomic::Ordering::Release);
    granted
}

/// A place granted to disk layer `layer` made its `kind` segment `ordinal`:
/// its header written. A grant whose header is not written is given back at
/// once, so that it is never sealed for the layer while holding another's.
fn taken(
    shared: &Shared,
    layer: &LayerName,
    segment: Segment,
    kind: SegmentKind,
    ordinal: u32,
) -> Result<PoolPlace, EngineError> {
    let (on, at) = (segment.on.clone(), segment.at);
    let made = shared
        .pools
        .take(segment, kind, ordinal, &AnyLayer::Disk(layer.clone()));
    if let Err(error) = &made {
        tracing::warn!(%layer, %on, at, %error, "a place granted to the layer was not made its own; it is given back");
        shared.tell(Told::GivenBack {
            layer: AnyLayer::Disk(layer.clone()),
            segments: vec![(on, at)],
        });
    }
    made
}

pub(super) fn referenced(extents: &[Extent], segment: u64) -> BTreeSet<u32> {
    let mut ordinals = BTreeSet::new();
    for extent in extents {
        if let Some(at) = extent.place {
            let first = at / segment;
            let last = (at + extent.sectors * 512 - 1) / segment;
            for ordinal in first..=last {
                ordinals.insert(u32::try_from(ordinal).unwrap_or(u32::MAX));
            }
        }
    }
    ordinals
}

/// The segment of the log to clean next: of those wholly pushed, the one
/// with the fewest live bytes, once it is less than half live, or less than
/// nine tenths live while the segments holding live bytes come to more than
/// a quarter over what the map reaches.
fn victim(shared: &Shared, layer: &Layer) -> Option<Victim> {
    let log = layer.log();
    if log.phase != Phase::Live || log.dropped {
        return None;
    }
    let tail = layer.store.ordinal(log.end);
    let pushed = layer.store.ordinal(log.pushed.min(log.end));
    drop(log);
    let map = layer
        .map
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let live = map.live();
    let reached: u64 = live.values().sum();
    let holding = live.len() as u64 * shared.segment;
    let over = holding > bounded(reached, LOG_BOUND_PERCENT) + 2 * shared.segment;
    // While the pool is short and a guest's write waits for room, the
    // segment the fewest bytes are read from is cleaned whatever its share:
    // the room it frees is what the layer can make itself.
    let for_room =
        layer.is_short() && layer.room_wanted.load(std::sync::atomic::Ordering::Acquire) != 0;
    let most = match (for_room, over) {
        (true, _) => shared.segment,
        (false, true) => shared.segment / 10 * 9,
        (false, false) => shared.segment / 2,
    };
    live.range(..pushed.min(tail))
        .min_by_key(|(_, bytes)| **bytes)
        .filter(|(_, bytes)| **bytes < most)
        .map(|(ordinal, bytes)| Victim {
            ordinal: *ordinal,
            live: *bytes,
            over,
            for_room,
        })
}

struct Victim {
    ordinal: u32,
    live: u64,
    over: bool,
    /// Cleaned for room a guest's write waits for, at a short pool.
    for_room: bool,
}

/// What cleaning may copy for `written` bytes the guest appended since the
/// last pass (never for its own copies, so that within its bound cleaning
/// cannot feed itself): as much while the log is within its bound; over it,
/// what freeing `victim` costs for each byte it frees, at most
/// [`CLEAN_MOST`] times as much, and at least for [`CLEAN_FLOOR`].
fn allowance(written: u64, segment: u64, victim: &Victim) -> u64 {
    if victim.for_room {
        return victim.live.max(1);
    }
    if !victim.over {
        return written;
    }
    let freed = segment.saturating_sub(victim.live).max(1);
    let cost = victim.live.div_ceil(freed).clamp(1, CLEAN_MOST);
    written.max(segment / CLEAN_FLOOR) * cost
}

/// Copies what a read can still reach in mostly dead segments to the log's
/// end, for the `written` bytes the guest wrote since the last pass (see
/// [`allowance`]), so that the segments hold nothing a read needs and can be
/// given back behind a checkpoint.
/// Cleans the live layer's log as the guest writes, on a thread of its own,
/// so that pushing the log, and so the checkpoints that free its dead
/// segments, never wait for cleaning.
pub fn keep_clean(shared: &Arc<Shared>, layer: &Arc<Layer>) {
    loop {
        {
            let log = layer.log();
            if shared.is_stopped() || log.dropped || log.phase != Phase::Live {
                return;
            }
            if log.released {
                drop(layer.changed.wait_timeout(log, Duration::from_millis(100)));
                continue;
            }
            if layer.written.load(std::sync::atomic::Ordering::Relaxed) == 0
                && !layer.throttled.load(std::sync::atomic::Ordering::Acquire)
                && layer.room_wanted.load(std::sync::atomic::Ordering::Acquire) == 0
            {
                drop(layer.changed.wait_timeout(log, Duration::from_millis(100)));
            }
        }
        if shared.is_stopped() {
            return;
        }
        if shared
            .cleaning_held
            .load(std::sync::atomic::Ordering::Acquire)
        {
            let log = layer.log();
            drop(layer.changed.wait_timeout(log, Duration::from_millis(100)));
            continue;
        }
        let started = Instant::now();
        let cleaned = clean(
            shared,
            layer,
            layer.written.swap(0, std::sync::atomic::Ordering::Relaxed),
        );
        layer.judge();
        layer.spend(3, started);
        if !cleaned {
            let log = layer.log();
            drop(layer.changed.wait_timeout(log, Duration::from_millis(20)));
        }
    }
}

/// Cleans what [`allowance`] lets a pass copy; whether it cleaned anything.
fn clean(shared: &Arc<Shared>, layer: &Arc<Layer>, written: u64) -> bool {
    let mut budget = None;
    let mut cleaned = false;
    loop {
        if shared.is_stopped() {
            return cleaned;
        }
        let Some(chosen) = victim(shared, layer) else {
            return cleaned;
        };
        let left = budget.get_or_insert_with(|| allowance(written, shared.segment, &chosen));
        if *left == 0 {
            return cleaned;
        }
        let ordinal = chosen.ordinal;
        let started = Instant::now();
        match clean_segment(shared, layer, ordinal, left) {
            Ok(moved) => {
                cleaned = true;
                tracing::debug!(layer = %layer.name, ordinal, moved, took = ?started.elapsed(), "a segment of the log is cleaned");
            }
            Err(AppendError::Sealed) => return cleaned,
            Err(AppendError::Store(error)) => {
                tracing::warn!(layer = %layer.name, ordinal, %error, "cleaning a segment of the log failed; trying again later");
                return cleaned;
            }
        }
    }
}

fn clean_segment(
    shared: &Shared,
    layer: &Layer,
    ordinal: u32,
    budget: &mut u64,
) -> Result<u64, AppendError> {
    let from = u64::from(ordinal) * shared.segment;
    let to = from + shared.segment;
    let mut runs: Vec<Extent> = Vec::new();
    let mut cursor = (from, 0);
    loop {
        let (piece, next) = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extents_placed_from(cursor, to, CLEAN_LOOKUP_PIECE);
        runs.extend(piece);
        match next {
            Some(next) => cursor = next,
            None => break,
        }
    }
    let mut moved = 0;
    let mut data = Vec::new();
    let mut moving = Vec::new();
    for run in runs {
        let Some(place) = run.place else {
            continue;
        };
        let mut done = 0;
        while done < run.sectors {
            let sectors = (run.sectors - done).min(RELOCATE_STEP / 512);
            let offset = data.len();
            data.resize(offset + (sectors * 512) as usize, 0);
            {
                let _reading = layer.reading();
                layer
                    .store
                    .read_through(place + done * 512, &mut data[offset..])?;
            }
            moving.push(Moving {
                sector: run.sector + done,
                sectors,
                from: place + done * 512,
                offset,
            });
            done += sectors;
            *budget = budget.saturating_sub(sectors * 512);
            if data.len() as u64 >= CLEAN_READ || *budget == 0 {
                moved += layer.relocate(&moving, &data)?;
                moving.clear();
                data.clear();
                if *budget == 0 {
                    return Ok(moved);
                }
            }
        }
    }
    if !moving.is_empty() {
        moved += layer.relocate(&moving, &data)?;
    }
    Ok(moved)
}

/// Gives back the segments of the log that lie wholly before the newest
/// written checkpoint and that neither it nor the map reaches: their local
/// files are deleted and the pool's segments told given back. The older
/// checkpoint is not needed: the next one is written over its slot, and
/// should that write be torn, the newest is read back. A segment the
/// pool still holds for the layer is offered again after a restart though
/// its local file is gone: the tell that gave it back may not have arrived.
fn give_back(shared: &Arc<Shared>, layer: &Arc<Layer>) {
    let candidates: Vec<u32> = {
        let held = layer.checkpoints();
        let Some(newest) = held.refs.iter().flatten().max_by_key(|refs| refs.at) else {
            return;
        };
        let before = layer.store.ordinal(newest.at);
        let before = layer
            .kept_from(before)
            .map_or(before, |kept| kept.min(before));
        let given_back = layer.given_back().clone();
        let live: BTreeSet<u32> = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .live()
            .keys()
            .copied()
            .collect();
        (0..before)
            .filter(|ordinal| {
                !given_back.contains(ordinal)
                    && !live.contains(ordinal)
                    && !newest.ordinals.contains(ordinal)
                    && (layer.store.has_ordinal(*ordinal) || layer.store.place(*ordinal).is_some())
            })
            .collect()
    };
    if candidates.is_empty() {
        return;
    }
    let _writing = layer
        .readers
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    {
        let log = layer.log();
        if log.phase != Phase::Live || log.dropped || log.released {
            return;
        }
    }
    let mut segments = Vec::new();
    for ordinal in candidates {
        let live = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .live()
            .contains_key(&ordinal);
        if live {
            continue;
        }
        match layer.store.give_back(ordinal) {
            Ok(place) => {
                layer.given_back().insert(ordinal);
                segments.extend(place.map(|place| (place.name, place.at)));
            }
            Err(error) => {
                tracing::warn!(layer = %layer.name, ordinal, %error, "a segment of the log was not given back");
            }
        }
    }
    if segments.is_empty() {
        return;
    }
    tracing::info!(layer = %layer.name, segments = segments.len(), "segments of the log nothing reads any more are given back");
    repaid(layer, segments.len());
    shared.tell(Told::GivenBack {
        layer: AnyLayer::Disk(layer.name.clone()),
        segments,
    });
}

/// Counts `given` segments given back against what the layer was lent.
fn repaid(layer: &Layer, given: usize) {
    let given = given as u64;
    let _ = layer.owed.try_update(
        std::sync::atomic::Ordering::AcqRel,
        std::sync::atomic::Ordering::Acquire,
        |owed| Some(owed.saturating_sub(given)),
    );
}

/// A layer made whole while it owes segments it was lent gives back the
/// segments of its log its map no longer reaches: what the checkpoints of a
/// live layer would have given back, and what repays the loan.
fn give_back_unreached(shared: &Shared, layer: &Layer) {
    if layer.owed.load(std::sync::atomic::Ordering::Acquire) == 0 {
        return;
    }
    let live: BTreeSet<u32> = layer
        .map
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .live()
        .keys()
        .copied()
        .collect();
    // What is kept for a follower stays, as give_back keeps it, unless the
    // pool is short: then it goes first.
    let kept = match layer.is_short() {
        true => None,
        false => layer.kept_from(layer.store.ordinal(layer.log().end)),
    };
    let mut segments = Vec::new();
    for ordinal in layer.store.placed() {
        if live.contains(&ordinal) || kept.is_some_and(|kept| ordinal >= kept) {
            continue;
        }
        match layer.store.give_back(ordinal) {
            Ok(place) => {
                layer.given_back().insert(ordinal);
                segments.extend(place.map(|place| (place.name, place.at)));
            }
            Err(error) => {
                tracing::warn!(layer = %layer.name, ordinal, %error, "a segment of the log was not given back");
            }
        }
    }
    if segments.is_empty() {
        return;
    }
    tracing::info!(layer = %layer.name, segments = segments.len(), "a layer made whole gives back what its map no longer reaches, repaying what it was lent");
    repaid(layer, segments.len());
    shared.tell(Told::GivenBack {
        layer: AnyLayer::Disk(layer.name.clone()),
        segments,
    });
}

/// A place for segment `ordinal` of the log, which the push has reached: a
/// grant, at once while the pool has room. At a short pool, what is kept for
/// a follower goes first; then the layer is lent what its log lacks up to its
/// end, when it holds at least as many segments its map no longer reaches
/// (see [`borrow`]); else it asks again, no more than once a second.
fn log_place(
    shared: &Arc<Shared>,
    layer: &Arc<Layer>,
    ordinal: u32,
) -> Result<PoolPlace, EngineError> {
    let any = AnyLayer::Disk(layer.name.clone());
    let mut wait = Duration::from_millis(50);
    let segment = loop {
        match shared.cluster.segment(any.clone()) {
            Ok(segment) => break segment,
            // A question not answered is not a short pool: asked again.
            Err(super::cluster::Asking::Unanswered(why)) => {
                tracing::warn!(layer = %layer.name, why, "no answer to a segment asked for; asking again");
            }
            Err(super::cluster::Asking::No(_)) => {
                layer
                    .short
                    .store(true, std::sync::atomic::Ordering::Release);
                layer.changed.notify_all();
                if layer.keep_nothing_for_follower() {
                    layer
                        .kept_given_back_for_room
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::info!(layer = %layer.name, "the pool has no free segment: the log kept for a follower is given back");
                    give_back(shared, layer);
                    continue;
                }
                // Asked again at every turn: what the layer could give back
                // grows as the cleaner and the guest's overwrites empty more
                // of its segments.
                if let Some(place) = borrow(shared, layer, ordinal)? {
                    layer
                        .starved
                        .store(false, std::sync::atomic::Ordering::Release);
                    return Ok(place);
                }
                let unlent = *layer
                    .unlent
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match unlent {
                    Some((needed, returns)) => {
                        tracing::warn!(layer = %layer.name, needed, returns, "the pool has no free segment: the layer needs more segments than it would give back once pushed, is lent none, and waits for room")
                    }
                    None => {
                        tracing::warn!(layer = %layer.name, "the pool has no free segment, and the layer is lent none; asking again")
                    }
                }
            }
        }
        layer
            .starved
            .store(true, std::sync::atomic::Ordering::Release);
        layer.judge();
        if shared.pause(wait) {
            layer
                .starved
                .store(false, std::sync::atomic::Ordering::Release);
            return Err(EngineError::Stopped);
        }
        wait = (wait * 2).min(Duration::from_secs(1));
    };
    layer
        .starved
        .store(false, std::sync::atomic::Ordering::Release);
    layer
        .short
        .store(false, std::sync::atomic::Ordering::Release);
    let place = taken(shared, &layer.name, segment, SegmentKind::Log, ordinal)?;
    layer.store.set_place(ordinal, place.clone());
    layer.changed.notify_all();
    Ok(place)
}

/// Gives back the places of the checkpoint slot `layer` writes next, for a
/// test of a layer of the build before: how many.
#[cfg(feature = "testing")]
pub(super) fn give_back_next_checkpoint_slot(shared: &Shared, layer: &Layer) -> usize {
    let places: Vec<PoolPlace> = {
        let mut held = layer.checkpoints();
        let slot = usize::from(held.next_slot);
        std::mem::take(&mut held.places[slot])
            .into_values()
            .collect()
    };
    if !places.is_empty() {
        shared.tell(Told::GivenBack {
            layer: AnyLayer::Disk(layer.name.clone()),
            segments: places
                .iter()
                .map(|place| (place.name.clone(), place.at))
                .collect(),
        });
    }
    places.len()
}

/// A place for a checkpoint: a grant without waiting. At a short pool a
/// checkpoint is what gives room back, so it is a second kind of loan, under
/// the same rule as the push's: lent its place only when the layer holds
/// more segments its map no longer reaches than it owes already, and counted
/// as owed until what the checkpoint frees is given back. It is never left
/// open: let go for a switch, the place is the layer's like any of its
/// checkpoint places and goes with it; dropped, the layer is made whole and
/// gives back what its map no longer reaches; at a crash before the
/// checkpoint is written, the place is found at the next open as the
/// layer's checkpoint place (its header written) or as a stray given back
/// (not). Lent nothing, the checkpoint waits for its next turn: it never
/// holds up the push.
fn checkpoint_segment(
    shared: &Shared,
    layer: &Layer,
    any: &AnyLayer,
) -> Result<Segment, EngineError> {
    if let Ok(segment) = shared.cluster.segment(any.clone()) {
        return Ok(segment);
    }
    layer
        .short
        .store(true, std::sync::atomic::Ordering::Release);
    let returns = layer.unreached_below_pushed();
    let owed = layer.owed.load(std::sync::atomic::Ordering::Acquire);
    if owed < returns {
        let mut lent = shared.cluster.lend(
            any.clone(),
            1,
            u32::try_from(returns - owed).unwrap_or(u32::MAX),
        );
        if lent.len() == 1 {
            layer.owed.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            layer
                .borrowed
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            layer
                .borrowed_for_checkpoints
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            tracing::info!(layer = %layer.name, returns, "the pool is short: a checkpoint is lent its place, and repays it with what it gives back");
            return Ok(lent.remove(0));
        }
        if !lent.is_empty() {
            shared.tell(Told::GivenBack {
                layer: any.clone(),
                segments: lent
                    .into_iter()
                    .map(|segment| (segment.on, segment.at))
                    .collect(),
            });
        }
    }
    Err(EngineError::Invalid(format!(
        "the pool has no free segment for a checkpoint of {}, and the layer is lent none; it is written at its next turn",
        layer.name
    )))
}

/// At a short pool, borrows the segments the log lacks from `ordinal` up to
/// the last it has written into, all of them or none, out of what the worker
/// keeps for what is new: only as many as the segments it holds that its map
/// no longer reaches, which a checkpoint past what is borrowed for gives back.
/// None when the worker lends none, or not all.
fn borrow(shared: &Shared, layer: &Layer, ordinal: u32) -> Result<Option<PoolPlace>, EngineError> {
    let (wanted, returns) = {
        let log = layer.log();
        let last = layer
            .store
            .ordinal(log.end.saturating_sub(BLOCK_U64 + 1).max(log.pushed));
        let wanted: Vec<u32> = (ordinal..=last)
            .filter(|ordinal| layer.store.place(*ordinal).is_none())
            .collect();
        let before = layer.store.ordinal(log.pushed);
        drop(log);
        let map = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let live = map.live();
        let returns = layer
            .store
            .placed()
            .into_iter()
            .filter(|placed| *placed < before && !live.contains_key(placed))
            .count();
        (wanted, returns)
    };
    let (Ok(count), Ok(returns)) = (u32::try_from(wanted.len()), u32::try_from(returns)) else {
        return Ok(None);
    };
    let owed =
        u32::try_from(layer.owed.load(std::sync::atomic::Ordering::Acquire)).unwrap_or(u32::MAX);
    let returns = returns.saturating_sub(owed);
    if count == 0 || count > returns {
        // A tail longer than what the layer gives back is a layer that
        // grows: lent nothing, it waits for room, and says by how much.
        *layer
            .unlent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((count, returns));
        return Ok(None);
    }
    let any = AnyLayer::Disk(layer.name.clone());
    let lent = shared.cluster.lend(any.clone(), count, returns);
    if lent.len() != wanted.len() {
        if !lent.is_empty() {
            tracing::info!(layer = %layer.name, asked = count, lent = lent.len(), "a loan lent in part is given back");
            shared.tell(Told::GivenBack {
                layer: any,
                segments: lent
                    .into_iter()
                    .map(|segment| (segment.on, segment.at))
                    .collect(),
            });
        }
        return Ok(None);
    }
    for (at, segment) in wanted.iter().zip(lent) {
        let place = taken(shared, &layer.name, segment, SegmentKind::Log, *at)?;
        layer.store.set_place(*at, place);
    }
    layer
        .owed
        .fetch_add(u64::from(count), std::sync::atomic::Ordering::AcqRel);
    layer
        .borrowed
        .fetch_add(u64::from(count), std::sync::atomic::Ordering::AcqRel);
    *layer
        .unlent
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    tracing::info!(layer = %layer.name, borrowed = count, returns, "the pool is short: the layer borrows what its log lacks, and gives back what its map no longer reaches once it is pushed and checkpointed");
    layer.changed.notify_all();
    Ok(layer.store.place(ordinal))
}

/// Asks again, without waiting, for room a guest's write waits for at a
/// short pool: a place for each segment it needs, from the one the log ends
/// in. What the layer gave back meanwhile is among what the pool has.
fn room_for_waiting(shared: &Shared, layer: &Layer) {
    let wanted = layer.room_wanted.load(std::sync::atomic::Ordering::Acquire);
    if wanted == 0 {
        return;
    }
    let first = {
        let log = layer.log();
        if log.phase != Phase::Live || log.released || log.dropped {
            return;
        }
        layer.store.ordinal(log.end)
    };
    let last = u32::try_from(wanted - 1).unwrap_or(u32::MAX);
    let any = AnyLayer::Disk(layer.name.clone());
    {
        let asked = layer
            .room_asked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if Instant::now() < asked.0 {
            return;
        }
    }
    for ordinal in first..=last {
        if layer.store.place(ordinal).is_some() {
            continue;
        }
        let Ok(segment) = shared.cluster.segment(any.clone()) else {
            let mut asked = layer
                .room_asked
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *asked = (
                Instant::now() + asked.1,
                (asked.1 * 2).min(Duration::from_secs(1)),
            );
            return;
        };
        let Ok(place) = taken(shared, &layer.name, segment, SegmentKind::Log, ordinal) else {
            return;
        };
        layer.store.set_place(ordinal, place);
    }
    layer
        .short
        .store(false, std::sync::atomic::Ordering::Release);
    *layer
        .unlent
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    *layer
        .room_asked
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = (Instant::now(), ROOM_ASKED_FIRST);
    layer
        .room_wanted
        .store(0, std::sync::atomic::Ordering::Release);
    layer.changed.notify_all();
}

fn push_range(
    shared: &Arc<Shared>,
    layer: &Arc<Layer>,
    from: u64,
    to: u64,
) -> Result<(), EngineError> {
    let mark = shared.pools.mark();
    let ordinal = layer.store.ordinal(from);
    let place = match layer.store.place(ordinal) {
        Some(place) => place,
        None => log_place(shared, layer, ordinal)?,
    };
    let mut data = vec![0; (to - from) as usize];
    layer
        .store
        .read_local(from, &mut data)
        .map_err(|error| EngineError::Invalid(error.to_string()))?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let pieces = data.chunks(super::format::PIECE as usize).count();
    let base = place.at + from % shared.segment;
    for (index, piece) in data.chunks(super::format::PIECE as usize).enumerate() {
        let sender = sender.clone();
        place.pool.write_then(
            base + (index as u64) * super::format::PIECE,
            Arc::from(piece),
            Box::new(move |written| {
                let _ = sender.send(written);
            }),
        );
    }
    drop(sender);
    for _ in 0..pieces {
        receiver
            .recv()
            .map_err(|_| EngineError::Invalid("a write to the pool was dropped".to_owned()))??;
    }
    flush_all(&[&place], mark)?;
    Ok(())
}

/// Every place a frozen layer this storage server wrote from its first is
/// made of: each segment its log still holds, each place of both checkpoint
/// slots, and the map's places just written. The same as a switch names
/// for a live layer, with the map.
fn made_of(layer: &Layer, map: &BTreeMap<u32, PoolPlace>) -> Vec<(PoolName, u64)> {
    let checkpoints = layer.checkpoints();
    let mut places: Vec<(PoolName, u64)> = layer
        .store
        .places()
        .iter()
        .chain(checkpoints.places.iter().flat_map(|slot| slot.values()))
        .chain(map.values())
        .map(|place| (place.name.clone(), place.at))
        .collect();
    places.sort();
    places.dedup();
    places
}

fn finish(shared: &Arc<Shared>, layer: &Arc<Layer>) -> Result<(), EngineError> {
    let mark = shared.pools.mark();
    let (end, seq) = {
        let log = layer.log();
        (log.end, log.seq)
    };
    let extents = layer
        .map
        .read()
        .map(|map| map.extents())
        .unwrap_or_default();
    let stream = encode_map(layer.tag, end, seq, &extents);
    let layout = Stream {
        segment: shared.segment,
    };
    let any = AnyLayer::Disk(layer.name.clone());
    let mut places = layer
        .map_places
        .lock()
        .map(|places| places.clone())
        .unwrap_or_default();
    for ordinal in 0..layout.segments_for(stream.len() as u64) {
        if let std::collections::btree_map::Entry::Vacant(vacant) = places.entry(ordinal) {
            let segment = segment_for(shared, layer, &any)?;
            vacant.insert(taken(
                shared,
                &layer.name,
                segment,
                SegmentKind::Map,
                ordinal,
            )?);
            layer.set_map_places(places.clone());
        }
    }
    layout.write(&places, 0, &stream)?;
    let all: Vec<&PoolPlace> = places.values().collect();
    flush_all(&all, mark)?;
    give_back_unreached(shared, layer);
    let of = layer
        .knows_all
        .load(std::sync::atomic::Ordering::Acquire)
        .then(|| made_of(layer, &places));
    if let Some(of) = &of {
        layer.found_whole_at(of.clone());
    }
    tracing::info!(layer = %layer.name, extents = extents.len(), end, places = of.as_ref().map(Vec::len), "a frozen layer is whole in the pool");
    shared.tell(Told::Whole { layer: any, of });
    layer.log().phase = Phase::Whole;
    layer.changed.notify_all();
    shared.may_drop();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn over_its_bound_cleaning_copies_what_freeing_a_segment_costs_and_no_more_than_eight_times() {
        let segment = 64 << 20;
        let victim = |live: u64, over: bool| Victim {
            ordinal: 0,
            live,
            over,
            for_room: false,
        };
        let written = 32 << 20;
        assert_eq!(
            allowance(written, segment, &victim(48 << 20, false)),
            written
        );
        assert_eq!(
            allowance(written, segment, &victim(32 << 20, true)),
            written
        );
        assert_eq!(
            allowance(written, segment, &victim(48 << 20, true)),
            3 * written
        );
        assert_eq!(
            allowance(written, segment, &victim(51 << 20, true)),
            4 * written,
            "a segment four fifths live costs four bytes copied for each byte freed"
        );
        assert_eq!(
            allowance(written, segment, &victim(63 << 20, true)),
            8 * written
        );
        assert_eq!(
            allowance(0, segment, &victim(48 << 20, false)),
            0,
            "within its bound nothing is cleaned for a layer nothing is written to"
        );
        assert_eq!(
            allowance(0, segment, &victim(48 << 20, true)),
            3 * (4 << 20),
            "over its bound a layer nothing is written to is still cleaned"
        );
    }

    fn extents(count: u64) -> Vec<Extent> {
        (0..count)
            .map(|index| Extent {
                sector: index * 16,
                sectors: 8,
                place: (index % 3 != 0).then_some(8192 + index * 4096),
            })
            .collect()
    }

    #[test]
    fn the_newest_checkpoint_that_reads_back_whole_is_taken_and_a_torn_one_is_not() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let layer_tag = tag("v-0");
        let older = encode_map(layer_tag, 5 * 4096, 5, &extents(10));
        let newer = encode_map(layer_tag, 9 * 4096, 9, &extents(20));
        fs::write(local_slot(dir.path(), 0), &older).expect("slot 0");
        fs::write(local_slot(dir.path(), 1), &newer).expect("slot 1");
        let none = BTreeMap::new();
        let found =
            newest_checkpoint(Some(dir.path()), &none, 1 << 26, layer_tag).expect("a checkpoint");
        assert_eq!((found.slot, found.at, found.seq), (1, 9 * 4096, 9));
        assert_eq!(found.extents, extents(20));
        let mut torn = newer.clone();
        torn[BLOCK + 30] ^= 0xff;
        fs::write(local_slot(dir.path(), 1), &torn).expect("a torn slot 1");
        let found = newest_checkpoint(Some(dir.path()), &none, 1 << 26, layer_tag)
            .expect("the other checkpoint");
        assert_eq!((found.slot, found.at, found.seq), (0, 5 * 4096, 5));
        fs::write(local_slot(dir.path(), 1), &newer[..BLOCK]).expect("a short slot 1");
        let found = newest_checkpoint(Some(dir.path()), &none, 1 << 26, layer_tag);
        assert_eq!(found.map(|found| found.slot), Some(0));
        assert!(newest_checkpoint(Some(dir.path()), &none, 1 << 26, tag("other")).is_none());
    }
}
