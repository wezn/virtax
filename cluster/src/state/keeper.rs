//! The state kept row by row in a store of its own: a keyspace for each kind
//! kept row by row ([`super::keys`]), named by the kind's field, and the
//! keyspace `#meta`, which holds the position the rows stand for and the
//! rest of the state (with every kind held but not yet kept row by row)
//! written whole. A keep is one write of the store: the rows its changes
//! touched, the rest and the position, synced before it is said kept, so
//! that a store read back is the state at one position, never a part of
//! two.
//!
//! What `#meta` holds, each value led by one byte that names its form:
//! `position`, form 1, then the position as JSON (`applied` and
//! `membership`, as openraft's serde writes them); `rest`, form 1, then the
//! rest written as the whole agreed state is ([`State::encode`]) with no
//! row of a kind kept row by row; `check`, where the check of the store a
//! part at a time goes on ([`check`]). A store whose position is not there
//! holds nothing yet.
//!
//! The store keeps no order but the keys': read back, every kind stands in
//! the order of its keys, so the store holds the state only from rules 5,
//! where every kind stands so in memory too.
//!
//! Driven by tests alone: no node keeps its state here yet.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use fjall::{AbstractTree, Database, Keyspace, KeyspaceCreateOptions, PersistMode, Readable};
use openraft::type_config::alias::{LogIdOf, StoredMembershipOf};

use super::keys::Kept;
use super::keys::{
    EachKept, KEPT, KeptRows, KeyUnread, NotHeld, each_kept, from_key_bytes, from_record,
    key_bytes, record,
};
use super::streamed::Summed;
use super::{Registered, Rows, State, Touched, Unreadable};
use crate::raft::Types;

mod bounds;
mod check;
mod places;

#[cfg(test)]
pub(crate) use bounds::each_put_key;
pub(crate) use bounds::{LONGEST_KEY, Unkeepable, unkeepable_key};

/// The keyspace of the pools' places, for the tests that name the kinds a
/// keep writes.
#[cfg(test)]
pub(crate) const PLACES: &str = places::PLACES;

/// The keyspace of what is not a kind's row.
pub(crate) const META: &str = "#meta";
/// The keyspace of a snapshot of the leader's state this node's build could
/// not follow, kept as it came until a build that can installs it: made
/// only when one is set aside.
pub(crate) const ASIDE: &str = "#aside";
/// The key in [`ASIDE`] of what the snapshot says of itself.
const ASIDE_META: &[u8] = b"meta";
/// The key in [`ASIDE`] of the snapshot's state, encoded whole.
const ASIDE_STATE: &[u8] = b"state";
/// The key in [`META`] of the position the store stands for.
const POSITION: &[u8] = b"position";
/// The key in [`META`] of the rest, written whole.
pub(crate) const REST: &[u8] = b"rest";
/// The first byte of the position's value: its form.
pub(crate) const POSITION_FORM: u8 = 1;
/// The first byte of the rest's value: its form.
pub(crate) const REST_FORM: u8 = 1;

/// The first rules under which every kind stands in the order of its keys,
/// in memory as in the store: a store, which keeps no other order, holds
/// the state only from them.
pub(crate) const KEY_ORDER: u32 = 5;

/// Which states a read takes.
#[derive(Clone, Copy)]
enum Taking {
    /// Only those at [`KEY_ORDER`] or higher: what a node reads.
    FromKeyOrder,
    /// Any, each kind's rows in the order of their keys whatever order the
    /// state they were kept from had them in: for the tests of rules below
    /// [`KEY_ORDER`], which compare each kind's rows as a set, and for the
    /// power-cut rig, which keeps their logs.
    #[cfg(any(test, feature = "keeper-rig"))]
    InKeyOrder,
}

/// `place` with `suffix` after its name, beside it.
fn beside(place: &Path, suffix: &str) -> std::path::PathBuf {
    let mut name = place.file_name().unwrap_or_default().to_owned();
    name.push(suffix);
    place.with_file_name(name)
}

/// How many rows one write of the raise's first fill holds, at most.
const FILL_ROWS: u64 = 10_000;

/// How much journal the store keeps before what holds it is flushed to the
/// store's tables and the journal let go of. fjall weighs its own bound only
/// when a flush runs, and a flush runs only when one kind's memtable passes
/// 64 MiB: with the rows spread over every kind kept, none may ever pass it,
/// and the journal and the memtables grow without end. So a keep that finds
/// the journal past this flushes every kind itself ([`Keeper::bound_journal`]).
pub(crate) const JOURNAL: u64 = 64 << 20;

/// How long after the kinds were last flushed a sealed journal still held
/// has those with something in memory flushed again, at the soonest.
#[cfg(not(test))]
const HELD_AGAIN: Duration = Duration::from_secs(10);
#[cfg(test)]
pub(crate) const HELD_AGAIN: Duration = Duration::from_secs(1);

/// How long the oldest sealed journal is held before it is taken for stuck.
#[cfg(not(test))]
const STUCK: Duration = Duration::from_secs(60);
#[cfg(test)]
pub(crate) const STUCK: Duration = Duration::from_secs(4);

/// How many journals on disk, the one written included, are taken for
/// stuck however long they were held.
const STUCK_JOURNALS: usize = 3;

/// The key a keep writes in a keyspace that holds a stuck journal back with
/// nothing to flush: taken out, or put back as it is when a row is kept
/// under it, so that no row changes.
const MARK: &[u8] = b"\xffjournal";

#[cfg(test)]
thread_local! {
    /// The bound fjall weighs itself for the stores this thread opens: the
    /// tests of a kind flushed late set it past reach, so that only a keep's
    /// bound lets a journal go.
    pub(crate) static FJALL_JOURNAL: std::cell::Cell<u64> = const { std::cell::Cell::new(JOURNAL) };
}

/// The position a keep stands for: the last entry applied, and the
/// membership as of it.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KeptAt {
    pub applied: Option<LogIdOf<Types>>,
    pub membership: StoredMembershipOf<Types>,
}

/// What a keep wrote.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Wrote {
    /// Rows put, new or replacing the row kept under their key.
    pub(crate) put: u64,
    /// Rows taken out.
    pub(crate) removed: u64,
    /// The bytes of the rest, written whole.
    pub(crate) rest: u64,
}

/// What the rounds for the journal did, for the tests that count it.
#[cfg(test)]
#[derive(Debug, Clone, Default)]
pub(crate) struct Rounds {
    /// Keyspaces flushed, each with something in memory.
    pub(crate) rotated: u64,
    /// Rounds for a stuck journal.
    pub(crate) stuck: u64,
    /// The kinds each round for a stuck journal found holding it with
    /// nothing to flush and marked, and how many keyspaces it flushed.
    pub(crate) marked: Vec<(Vec<&'static str>, u64)>,
    /// Why each round for a stuck journal took it for stuck.
    pub(crate) by: Vec<Stuck>,
    /// How many keyspaces each round for a stuck journal marked, every one
    /// with nothing in memory when the journal survived two rounds.
    pub(crate) wrote: Vec<usize>,
}

/// Why a sealed journal is taken for stuck.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stuck {
    /// [`STUCK_JOURNALS`] on disk.
    Count,
    /// The oldest held for [`STUCK`].
    Time,
}

/// Why a store is not read: it is not opened, and nothing is made anew over
/// it.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StoreUnreadable {
    #[error("the store cannot be read: {0}")]
    Store(#[from] fjall::Error),
    #[error("the store holds {what} but no position")]
    NoPosition { what: String },
    #[error("the store holds a position but no rest")]
    NoRest,
    #[error("the store's {what} is in form {form:?}, which this build does not read")]
    Form {
        what: &'static str,
        form: Option<u8>,
    },
    #[error("the store's position cannot be read: {0}")]
    Position(#[from] serde_json::Error),
    #[error("the store's rest: {0}")]
    Rest(Unreadable),
    #[error(
        "the store holds a state at rules {rules}; a store is read only from rules {KEY_ORDER}, where every kind stands in the order of its keys"
    )]
    BeforeKeyOrder { rules: u32 },
    #[error(
        "the store keeps the rows of {field} whole with the rest, and this build keeps them row by row"
    )]
    WholeAndRows { field: &'static str },
    #[error("the store keeps {name} row by row, which this build does not")]
    Unknown { name: String },
    #[error("{field}: a key cannot be read: {error}")]
    Key {
        field: &'static str,
        error: KeyUnread,
    },
    #[error("{field}: the row under key {key} cannot be read: {error}")]
    Record {
        field: &'static str,
        key: String,
        error: prost::DecodeError,
    },
    #[error("{field}: {error}")]
    Rows { field: &'static str, error: NotHeld },
    #[error("the pool's places: the run kept under key {key} cannot be read: {why}")]
    Run { key: String, why: &'static str },
}

/// What the rest written whole leaves out: every kind kept row by row, and
/// the pool's places, kept as runs.
/// A row as a store keeps it: its key and its value.
pub(crate) type KeptRow = (Vec<u8>, Vec<u8>);

/// The rest of a state sent row by row, as a keep writes it, and the rows of
/// the pool's places a keep writes apart from it. A leader of a build before
/// this one sends the places inside the rest: they are taken out of it and
/// written as a keep of this build writes them, so that a node takes the
/// state from a leader of either build.
fn rest_apart(value: &[u8]) -> io::Result<(Vec<u8>, Vec<KeptRow>)> {
    let rest = State::decode(unformed("rest", REST_FORM, value).map_err(io::Error::from)?)
        .map_err(|unread| io::Error::other(format!("the rest sent: {unread}")))?;
    if rest.rows_of(places::PLACES).is_none_or(|rows| rows == 0) {
        return Ok((value.to_vec(), Vec::new()));
    }
    let places = places::rows(&rest);
    Ok((formed(REST_FORM, &rest.encode_but(&apart())), places))
}

/// The rows of the state's places as a keep writes them, under the name
/// of their keyspace: what a state sent row by row carries of them.
pub(crate) fn place_rows(state: &State) -> (&'static str, Vec<KeptRow>) {
    (places::PLACES, places::rows(state))
}

pub(crate) fn apart() -> Vec<&'static str> {
    KEPT.iter().copied().chain([places::PLACES]).collect()
}

impl From<StoreUnreadable> for io::Error {
    fn from(unreadable: StoreUnreadable) -> Self {
        io::Error::other(format!(
            "{unreadable}; it is not opened, and a person must look at it"
        ))
    }
}

/// The state's store, kept row by row.
pub(crate) struct Keeper {
    database: Database,
    meta: Keyspace,
    kinds: BTreeMap<&'static str, Keyspace>,
    #[cfg(test)]
    fail_before_commit: bool,
    /// The oldest sealed journal held, by the number of its file, and since
    /// when it is held.
    held: Option<(u64, Instant)>,
    /// When the kinds were last flushed for the journal's bound.
    flushed: Option<Instant>,
    /// Where the store is, to find its oldest journal.
    place: PathBuf,
    /// How many rounds for a stuck journal the oldest journal held has
    /// survived.
    survived: u32,
    /// How long the oldest journal is held before it is taken for stuck:
    /// [`STUCK`], but for the tests of a journal taken for stuck by count.
    #[cfg(test)]
    stuck_after: Duration,
    /// The highest seqno of each kind's own writes, meta's included: a kind
    /// with nothing in memory whose tables stop short of it lost them to
    /// compaction, and may hold a sealed journal that no flush lets go.
    written: BTreeMap<&'static str, u64>,
    /// What the rounds for the journal did, for the tests that count it.
    #[cfg(test)]
    rounds: Rounds,
    /// The kinds the flushes of every kind leave out until the test lets
    /// them go, as ones whose memtable was empty then.
    #[cfg(test)]
    late: Vec<&'static str>,
    /// Whether the next flushes of every kind fail.
    #[cfg(test)]
    fail_bound: bool,
    /// How a keep's write is made durable before it is said kept: synced,
    /// but for the power-cut rig's seeded fault.
    durability: PersistMode,
}

fn io(error: fjall::Error) -> io::Error {
    io::Error::other(error)
}

/// `error`, of a keep at `at`: a row the store cannot keep is said with the
/// position the keep was at, and what to do.
fn said_at(error: io::Error, at: &KeptAt) -> io::Error {
    let Some(unkeepable) = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<Unkeepable>())
    else {
        return error;
    };
    let position = at.applied.as_ref().map_or(0, |id| id.index);
    io::Error::other(format!(
        "{unkeepable}, made by a change at or before log position {position}: delete that thing through the API, and the next keep goes through"
    ))
}

struct Opening<'a> {
    database: &'a Database,
    kinds: BTreeMap<&'static str, Keyspace>,
    /// How many keyspaces the open made: kinds a build before this one did
    /// not keep row by row.
    made: usize,
}

impl EachKept for Opening<'_> {
    type Error = fjall::Error;

    fn kind<K: Kept>(&mut self) -> Result<(), fjall::Error> {
        if !self.database.keyspace_exists(K::FIELD) {
            self.made += 1;
        }
        let keyspace = self
            .database
            .keyspace(K::FIELD, KeyspaceCreateOptions::default)?;
        self.kinds.insert(K::FIELD, keyspace);
        Ok(())
    }
}

impl Keeper {
    /// Opens the store at `at`, made whole beside its place first when there
    /// is none. A store that keeps rows of a kind this build does not keep
    /// row by row is refused.
    pub(crate) fn open(at: &Path) -> io::Result<Self> {
        crate::raft::made::whole(at, |making| Self::found(making).map(drop))?;
        let keeper = Self::found(at)?;
        keeper.unknown()?;
        Ok(keeper)
    }

    fn found(at: &Path) -> io::Result<Self> {
        #[cfg(test)]
        let journaling = FJALL_JOURNAL.get();
        #[cfg(not(test))]
        let journaling = JOURNAL;
        let database = Database::builder(at)
            .max_journaling_size(journaling)
            .open()
            .map_err(io)?;
        let meta = database
            .keyspace(META, KeyspaceCreateOptions::default)
            .map_err(io)?;
        let mut opening = Opening {
            database: &database,
            kinds: BTreeMap::new(),
            made: 0,
        };
        each_kept(&mut opening).map_err(io)?;
        if !database.keyspace_exists(places::PLACES) {
            opening.made += 1;
        }
        let runs = database
            .keyspace(places::PLACES, KeyspaceCreateOptions::default)
            .map_err(io)?;
        opening.kinds.insert(places::PLACES, runs);
        let (kinds, made) = (opening.kinds, opening.made);
        if made > 0 {
            database.persist(PersistMode::SyncAll).map_err(io)?;
            tracing::info!(at = %at.display(), made, "keyspaces this build keeps are made in a store kept before it, and synced before any keep");
        }
        Ok(Self {
            database,
            meta,
            kinds,
            durability: PersistMode::SyncAll,
            #[cfg(test)]
            fail_before_commit: false,
            held: None,
            flushed: None,
            place: at.to_path_buf(),
            survived: 0,
            #[cfg(test)]
            stuck_after: STUCK,
            written: BTreeMap::new(),
            #[cfg(test)]
            rounds: Rounds::default(),
            #[cfg(test)]
            late: Vec::new(),
            #[cfg(test)]
            fail_bound: false,
        })
    }

    /// The raise's first fill: every row of `state` and its rest, kept at
    /// `at`, written into a store made beside its place in as many writes as
    /// it takes, the position in the last, and only then put at its place.
    /// A fill stopped part way leaves nothing at the place, and what it left
    /// beside is removed by the next fill: until a store is at its place the
    /// node keeps its state elsewhere, so nothing in it was ever said kept.
    pub(crate) fn fill(place: &Path, at: &KeptAt, state: &State) -> io::Result<Self> {
        let rest = formed(REST_FORM, &state.encode_but(&apart()));
        bounds::whole(state, &rest).map_err(|unkeepable| said_at(unkeepable.into(), at))?;
        let making = crate::raft::made::making(place)?;
        if !crate::raft::made::finished(place)? && making.try_exists()? {
            std::fs::remove_dir_all(&making)?;
        }
        crate::raft::made::whole(place, |making| {
            let keeper = Self::found(making)?;
            let mut filling = Filling {
                database: &keeper.database,
                kinds: &keeper.kinds,
                state,
                batch: keeper
                    .database
                    .batch()
                    .durability(Some(PersistMode::SyncAll)),
                rows: 0,
            };
            each_kept(&mut filling)?;
            filling.places(&keeper.kinds[places::PLACES])?;
            let mut last = filling.batch;
            last.insert(&keeper.meta, REST, rest);
            let position = serde_json::to_vec(at).map_err(io::Error::other)?;
            last.insert(&keeper.meta, POSITION, formed(POSITION_FORM, &position));
            last.commit().map_err(io)
        })?;
        Self::open(place)
    }

    /// A store holding `state` whole at `at` in place of this one, as a
    /// snapshot installed asks: filled beside under the name `<place>.next`
    /// in as many writes as it takes ([`Keeper::fill`]), then put at the
    /// place while this one is moved to `<place>.old` and removed. A stop
    /// between the two moves leaves no store at the place and the old one
    /// beside it, which [`Keeper::recovered`] puts back.
    pub(crate) fn replaced(self, place: &Path, at: &KeptAt, state: &State) -> io::Result<Self> {
        drop(self);
        let (next, old) = (beside(place, ".next"), beside(place, ".old"));
        if next.try_exists()? {
            std::fs::remove_dir_all(&next)?;
        }
        drop(Self::fill(&next, at, state)?);
        std::fs::rename(place, &old)?;
        std::fs::rename(&next, place)?;
        if let Some(parent) = place.parent() {
            std::fs::File::open(parent)?.sync_all()?;
        }
        if let Err(error) = std::fs::remove_dir_all(&old) {
            tracing::warn!(at = %old.display(), %error, "a store replaced could not be removed");
        }
        Self::open(place)
    }

    /// Puts the store at `received` (a state sent row by row, written whole
    /// and checked) at `place` in place of the one there, as
    /// [`Keeper::replaced`] puts a store it filled: the one there is moved to
    /// `<place>.old` and removed, so that a stop between the two moves is
    /// put right by [`Keeper::recovered`].
    pub(crate) fn installed_from(place: &Path, received: &Path) -> io::Result<Self> {
        let old = beside(place, ".old");
        if old.try_exists()? {
            std::fs::remove_dir_all(&old)?;
        }
        if place.try_exists()? {
            std::fs::rename(place, &old)?;
        }
        std::fs::rename(received, place)?;
        if let Some(parent) = place.parent() {
            std::fs::File::open(parent)?.sync_all()?;
        }
        if old.try_exists()?
            && let Err(error) = std::fs::remove_dir_all(&old)
        {
            tracing::warn!(at = %old.display(), %error, "a store replaced could not be removed");
        }
        Self::open(place)
    }

    /// Whether a store is being put in place of the one at `place`: a
    /// replacement stopped part way left its new or its old store beside it,
    /// which [`Keeper::recovered`] finishes.
    pub(crate) fn replacing(place: &Path) -> io::Result<bool> {
        Ok(beside(place, ".next").try_exists()? || beside(place, ".old").try_exists()?)
    }

    /// Puts back a store a replacement moved aside and was stopped before
    /// it put the new one at its place, and removes a replacement filled
    /// part way: what a stop in [`Keeper::replaced`] leaves.
    pub(crate) fn recovered(place: &Path) -> io::Result<()> {
        let (next, old) = (beside(place, ".next"), beside(place, ".old"));
        if !crate::raft::made::finished(place)? && crate::raft::made::finished(&old)? {
            std::fs::rename(&old, place)?;
            if let Some(parent) = place.parent() {
                std::fs::File::open(parent)?.sync_all()?;
            }
            tracing::warn!(at = %place.display(), "a store whose replacement was stopped is put back");
        }
        for leftover in [next, old] {
            if leftover.try_exists()? {
                std::fs::remove_dir_all(&leftover)?;
            }
        }
        Ok(())
    }

    /// A store at `place` to write a state sent row by row into: whatever
    /// a receiving stopped part way left there is removed first. Nothing
    /// in it is read until [`Receiving::finish`] has written its position.
    pub(crate) fn receive(place: &Path) -> io::Result<Receiving> {
        if place.try_exists()? {
            std::fs::remove_dir_all(place)?;
        }
        let keeper = Self::found(place)?;
        Ok(Receiving {
            keeper,
            counts: BTreeMap::new(),
            summed: Summed::new(),
        })
    }

    /// Refuses a store that holds rows in a keyspace this build does not
    /// write: a kind kept row by row by a build after it. An empty one, a
    /// kind that starts empty, is let be.
    fn unknown(&self) -> Result<(), StoreUnreadable> {
        for name in self.database.list_keyspace_names() {
            let name: &str = &name;
            if name == META || name == ASIDE || self.kinds.contains_key(name) {
                continue;
            }
            let keyspace = self
                .database
                .keyspace(name, KeyspaceCreateOptions::default)?;
            if !keyspace.is_empty()? {
                return Err(StoreUnreadable::Unknown {
                    name: name.to_owned(),
                });
            }
        }
        Ok(())
    }

    /// The snapshot set aside, if any: what it says of itself, and its
    /// state encoded whole, both from one write.
    pub(crate) fn aside(&self) -> io::Result<Option<(Vec<u8>, Vec<u8>)>> {
        if !self.database.keyspace_exists(ASIDE) {
            return Ok(None);
        }
        let aside = self
            .database
            .keyspace(ASIDE, KeyspaceCreateOptions::default)
            .map_err(io)?;
        let snapshot = self.database.snapshot();
        let meta = snapshot.get(&aside, ASIDE_META).map_err(io)?;
        let state = snapshot.get(&aside, ASIDE_STATE).map_err(io)?;
        match (meta, state) {
            (Some(meta), Some(state)) => Ok(Some((meta.to_vec(), state.to_vec()))),
            (None, None) => Ok(None),
            _ => Err(io::Error::other(
                "the snapshot set aside is kept in part: it is not read, and a person must look at it",
            )),
        }
    }

    /// Sets a snapshot aside, `meta` and `state` in one write synced to disk,
    /// in place of any set aside before.
    pub(crate) fn set_aside(&self, meta: &[u8], state: &[u8]) -> io::Result<()> {
        let aside = self
            .database
            .keyspace(ASIDE, KeyspaceCreateOptions::default)
            .map_err(io)?;
        bounds::row(ASIDE, ASIDE_META, meta)?;
        bounds::row(ASIDE, ASIDE_STATE, state)?;
        let mut batch = self.database.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(&aside, ASIDE_META, meta);
        batch.insert(&aside, ASIDE_STATE, state);
        batch.commit().map_err(io)
    }

    /// Lets the snapshot set aside go, in one write synced to disk.
    pub(crate) fn forget_aside(&self) -> io::Result<()> {
        if !self.database.keyspace_exists(ASIDE) {
            return Ok(());
        }
        let aside = self
            .database
            .keyspace(ASIDE, KeyspaceCreateOptions::default)
            .map_err(io)?;
        let mut batch = self.database.batch().durability(Some(PersistMode::SyncAll));
        batch.remove(&aside, ASIDE_META);
        batch.remove(&aside, ASIDE_STATE);
        batch.commit().map_err(io)
    }

    /// The names of the keyspaces this build writes.
    #[cfg(test)]
    pub(crate) fn names(&self) -> Vec<&str> {
        std::iter::once(META)
            .chain(self.kinds.keys().copied())
            .collect()
    }

    /// What the store holds now, in figures.
    pub(crate) fn store(&self) -> crate::figures::Store {
        crate::figures::Store::of(&self.database)
    }

    /// Keeps `state`, which stands at `at`, in one write of the store
    /// synced to disk: the rows `touched` names for each kind kept row by
    /// row (all that `state` holds of a kind taken in whole, and the taking
    /// out of what the store has beyond them), the rest whole and the
    /// position. `touched` is what the changes since the last keep touched,
    /// laid over one another ([`Touched::then`]); `state` is the state after
    /// the last of them.
    pub(crate) fn keep(
        &mut self,
        at: &KeptAt,
        touched: &Touched,
        state: &State,
    ) -> io::Result<Wrote> {
        self.written(at, touched, state)
            .map_err(|error| said_at(error, at))
    }

    fn written(&mut self, at: &KeptAt, touched: &Touched, state: &State) -> io::Result<Wrote> {
        let mut batch = self.database.batch().durability(Some(self.durability));
        let mut writing = Writing {
            kinds: &self.kinds,
            batch: &mut batch,
            touched,
            state,
            wrote: Wrote::default(),
        };
        each_kept(&mut writing)?;
        writing.places(&self.kinds[places::PLACES])?;
        let mut wrote = writing.wrote;
        let rest = state.encode_but(&apart());
        wrote.rest = rest.len() as u64;
        let rest = formed(REST_FORM, &rest);
        bounds::row(META, REST, &rest)?;
        batch.insert(&self.meta, REST, rest);
        let position = serde_json::to_vec(at).map_err(io::Error::other)?;
        batch.insert(&self.meta, POSITION, formed(POSITION_FORM, &position));
        #[cfg(test)]
        if self.fail_before_commit {
            return Err(io::Error::other(
                "the keep fails before its write, for a test",
            ));
        }
        batch.commit().map_err(io)?;
        self.note_written();
        if let Err(error) = self.bound_journal() {
            tracing::warn!(%error, "the store's journal is past its bound and its kinds could not be flushed: the keep is kept, and the next keep flushes them");
        }
        Ok(wrote)
    }

    /// Notes the highest seqno of each kind's own writes, as its memtables
    /// hold it right after a write.
    fn note_written(&mut self) {
        for (name, keyspace) in self.kinds.iter().chain([(&META, &self.meta)]) {
            if let Some(seqno) = keyspace.tree.get_highest_memtable_seqno() {
                let written = self.written.entry(name).or_default();
                *written = (*written).max(seqno);
            }
        }
    }

    /// Keeps the journal bounded.
    ///
    /// - With no sealed journal and the journal written past [`JOURNAL`],
    ///   every keyspace with something in memory is flushed, so that fjall
    ///   seals the journal: fjall flushes on its own only a memtable past
    ///   64 MiB, and with the rows spread over every kind none may reach it.
    /// - A sealed journal is let go of once every keyspace written in it
    ///   holds a table as late as its last write there. While one is held,
    ///   the keyspaces with something in memory are flushed again, at most
    ///   once in [`HELD_AGAIN`] since the last flush of them, the one that
    ///   sealed it included; one with nothing in memory is left be.
    /// - The oldest sealed journal held for [`STUCK`], or [`STUCK_JOURNALS`]
    ///   on disk, is stuck: held by what no flush lets go, a kind with
    ///   nothing in memory whose tables compaction took past its last write
    ///   ([`Keeper::stuck_kinds`]). Those kinds alone are given one write
    ///   that changes no row, and flushed with every keyspace that holds
    ///   something. When the same oldest journal has survived two such
    ///   rounds, every keyspace in the store with nothing in memory is
    ///   marked, a later build's included. A round for a stuck journal, as
    ///   a round for one held, runs at most once in [`HELD_AGAIN`]; it warns
    ///   only when it marks something, and says whether the journal was
    ///   taken for stuck by count or by time.
    ///
    /// Nothing is asked while a flush waits to be run.
    fn bound_journal(&mut self) -> io::Result<()> {
        let journals = self.database.journal_count();
        let oldest = if journals > 1 {
            self.oldest_journal()?
        } else {
            None
        };
        let since = match (oldest, self.held) {
            (None, _) => {
                self.held = None;
                self.survived = 0;
                None
            }
            (Some(oldest), Some((held, since))) if held == oldest => Some(since),
            (Some(oldest), _) => {
                let now = Instant::now();
                self.held = Some((oldest, now));
                self.survived = 0;
                Some(now)
            }
        };
        if self.database.outstanding_flushes() > 0 {
            return Ok(());
        }
        #[cfg(test)]
        if std::mem::take(&mut self.fail_bound) {
            return Err(io::Error::other("the flushes fail, for a test"));
        }
        let Some(since) = since else {
            if self.database.journal_disk_space().map_err(io)? > JOURNAL {
                self.flushed = Some(Instant::now());
                self.rotate_held()?;
            }
            return Ok(());
        };
        if self.flushed.is_some_and(|at| at.elapsed() < HELD_AGAIN) {
            return Ok(());
        }
        #[cfg(test)]
        let stuck_after = self.stuck_after;
        #[cfg(not(test))]
        let stuck_after = STUCK;
        if journals < STUCK_JOURNALS && since.elapsed() < stuck_after {
            self.flushed = Some(Instant::now());
            return self.rotate_held();
        }
        if let Some((oldest, _)) = self.held {
            self.held = Some((oldest, Instant::now()));
        }
        self.flushed = Some(Instant::now());
        let by = if journals >= STUCK_JOURNALS {
            Stuck::Count
        } else {
            Stuck::Time
        };
        let stuck = self.stuck_kinds();
        let marked = if self.survived >= 2 {
            self.keyspaces()?
                .into_iter()
                .filter(|(_, keyspace)| keyspace.tree.get_highest_memtable_seqno().is_none())
                .map(|(_, keyspace)| keyspace)
                .collect::<Vec<_>>()
        } else {
            stuck
                .iter()
                .map(|name| self.keyspace_of(name).clone())
                .collect()
        };
        let survived = self.survived;
        if marked.is_empty() {
            tracing::info!(?by, journals, held = ?since.elapsed(), survived, "a sealed journal is stuck, and no keyspace holds it with nothing to flush: what holds something is flushed");
        } else {
            tracing::warn!(?by, journals, held = ?since.elapsed(), survived, ?stuck, marked = marked.len(), "a sealed journal is stuck: the keyspaces that hold it with nothing to flush are marked, and flushed with what holds something");
            self.mark(&marked)?;
            self.note_written();
        }
        self.survived += 1;
        #[cfg(test)]
        let before = self.rounds.rotated;
        self.rotate_held()?;
        #[cfg(test)]
        {
            self.rounds.stuck += 1;
            let flushed = self.rounds.rotated - before;
            self.rounds.marked.push((stuck, flushed));
            self.rounds.by.push(by);
            self.rounds.wrote.push(marked.len());
        }
        Ok(())
    }

    /// The number of the oldest journal file in the store, `None` when
    /// there is none.
    fn oldest_journal(&self) -> io::Result<Option<u64>> {
        let mut oldest: Option<u64> = None;
        for entry in std::fs::read_dir(&self.place)? {
            let path = entry?.path();
            if path.extension().is_some_and(|extension| extension == "jnl")
                && let Some(number) = path
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .and_then(|stem| stem.parse::<u64>().ok())
            {
                oldest = Some(oldest.map_or(number, |oldest| oldest.min(number)));
            }
        }
        Ok(oldest)
    }

    /// The kinds with nothing in memory whose tables stop short of their
    /// last write: compaction took what was taken out with what it shadowed.
    fn stuck_kinds(&self) -> Vec<&'static str> {
        self.kinds
            .iter()
            .chain([(&META, &self.meta)])
            .filter(|(name, keyspace)| {
                keyspace.tree.get_highest_memtable_seqno().is_none()
                    && self.written.get(*name).is_some_and(|written| {
                        keyspace
                            .tree
                            .get_highest_persisted_seqno()
                            .is_none_or(|persisted| persisted < *written)
                    })
            })
            .map(|(name, _)| *name)
            .collect()
    }

    fn keyspace_of(&self, name: &str) -> &Keyspace {
        if name == META {
            &self.meta
        } else {
            &self.kinds[name]
        }
    }

    /// Flushes every keyspace in the store with something in memory.
    fn rotate_held(&mut self) -> io::Result<()> {
        let keyspaces = self.keyspaces()?;
        #[cfg(test)]
        let late = self.late.clone();
        #[cfg(test)]
        let keyspaces = keyspaces
            .into_iter()
            .filter(|(name, _)| !late.contains(&name.as_str()))
            .collect::<Vec<_>>();
        for (_, keyspace) in keyspaces {
            if keyspace.tree.get_highest_memtable_seqno().is_none() {
                continue;
            }
            #[cfg(test)]
            {
                self.rounds.rotated += 1;
            }
            keyspace.rotate_memtable().map_err(io)?;
        }
        Ok(())
    }

    /// Every keyspace in the store: the kinds this build keeps, meta, and
    /// any a later build made.
    fn keyspaces(&self) -> io::Result<Vec<(String, Keyspace)>> {
        self.database
            .list_keyspace_names()
            .into_iter()
            .map(|name| {
                let keyspace = self
                    .database
                    .keyspace(&name, KeyspaceCreateOptions::default)
                    .map_err(io)?;
                Ok((String::from(&*name), keyspace))
            })
            .collect()
    }

    /// One write of [`MARK`] in each of `keyspaces`, which changes no row.
    fn mark(&self, keyspaces: &[Keyspace]) -> io::Result<()> {
        let mut batch = self.database.batch();
        for keyspace in keyspaces {
            match keyspace.get(MARK).map_err(io)? {
                Some(value) => batch.insert(keyspace, MARK, value),
                None => batch.remove(keyspace, MARK),
            }
        }
        batch.commit().map_err(io)
    }

    /// How many tables each keyspace in the store holds, for the tests of
    /// what the rounds for the journal flush.
    #[cfg(test)]
    pub(crate) fn every_table_count(&self) -> io::Result<BTreeMap<String, usize>> {
        Ok(self
            .keyspaces()?
            .into_iter()
            .map(|(name, keyspace)| (name, keyspace.table_count()))
            .collect())
    }

    /// What the rounds for the journal did so far, for the tests that count
    /// it.
    #[cfg(test)]
    pub(crate) fn rounds(&self) -> &Rounds {
        &self.rounds
    }

    /// Writes `value` under `key` in the keyspace `name`, made when there is
    /// none, or takes `key` out when `value` is `None`; then, when `compact`,
    /// flushes it and compacts it into its last level: the tests of a
    /// later build's keyspace write what no keep of this build writes.
    #[cfg(test)]
    pub(crate) fn write_raw(&self, name: &str, key: &[u8], value: Option<&[u8]>) -> io::Result<()> {
        let keyspace = self
            .database
            .keyspace(name, KeyspaceCreateOptions::default)
            .map_err(io)?;
        match value {
            Some(value) => keyspace.insert(key, value),
            None => keyspace.remove(key),
        }
        .map_err(io)
    }

    /// Flushes the keyspace `name` and compacts it into its last level.
    #[cfg(test)]
    pub(crate) fn compact_raw(&self, name: &str) -> io::Result<()> {
        let keyspace = self
            .database
            .keyspace(name, KeyspaceCreateOptions::default)
            .map_err(io)?;
        keyspace.rotate_memtable_and_wait().map_err(io)?;
        keyspace.major_compact().map_err(io)
    }

    /// Flushes the memtable of `field` alone, as fjall does when it fills,
    /// for the tests of a journal sealed by a flush of one kind.
    #[cfg(test)]
    pub(crate) fn rotate_one(&self, field: &str) -> io::Result<()> {
        self.kinds[field].rotate_memtable().map(drop).map_err(io)
    }

    /// How many tables the keyspace of `field` holds, for the tests of a
    /// kind's tables compacted away.
    #[cfg(test)]
    pub(crate) fn tables(&self, field: &str) -> usize {
        self.kinds[field].table_count()
    }

    /// Compacts the keyspace of `field` into its last level, where what was
    /// taken out is dropped, for the tests of a kind's tables compacted away.
    #[cfg(test)]
    pub(crate) fn compact(&self, field: &str) -> io::Result<()> {
        self.kinds[field].major_compact().map_err(io)
    }

    /// Makes a journal held taken for stuck by time only after `after`, for
    /// the tests of a journal taken for stuck by count.
    #[cfg(test)]
    pub(crate) fn stuck_after(&mut self, after: Duration) {
        self.stuck_after = after;
    }

    /// Makes the flushes of every kind leave `field` out, with any other
    /// left out so, until [`Keeper::letting_go_late`]: for the tests of a
    /// kind flushed late.
    #[cfg(test)]
    pub(crate) fn flushing_late(&mut self, field: &'static str) {
        self.late.push(field);
    }

    /// Makes the flushes of every kind leave none out again.
    #[cfg(test)]
    pub(crate) fn letting_go_late(&mut self) {
        self.late.clear();
    }

    /// Flushes every keyspace in the store, those left out of the keeps'
    /// flushes included, and waits for each; then runs fjall's journal
    /// maintenance once they are all in, as a rotation runs it, so that
    /// every sealed journal no keyspace holds is let go of. How many
    /// journals are left: the tests of a journal held by a keyspace with
    /// nothing to flush make sure that it holds it, alone.
    #[cfg(test)]
    pub(crate) fn settled_journals(&self) -> io::Result<usize> {
        for (_, keyspace) in self.keyspaces()? {
            keyspace.rotate_memtable_and_wait().map_err(io)?;
        }
        self.meta.remove(MARK).map_err(io)?;
        self.meta.rotate_memtable_and_wait().map_err(io)?;
        Ok(self.database.journal_count())
    }

    /// Makes the next flushes of every kind fail, for the tests of a keep
    /// after them.
    #[cfg(test)]
    pub(crate) fn failing_flushes(&mut self) {
        self.fail_bound = true;
    }

    /// Makes the next keeps fail before their write is made, for the tests
    /// of a keep cut off.
    #[cfg(test)]
    pub(crate) fn failing(&mut self) {
        self.fail_before_commit = true;
    }

    /// Makes the next keeps say they are kept before their write is synced:
    /// the power-cut rig's seeded fault, which its run must find.
    #[cfg(feature = "keeper-rig")]
    pub(crate) fn unsynced(&mut self) {
        self.durability = PersistMode::Buffer;
    }

    /// Writes what the memtables hold into the store's tables, for the
    /// tests that spoil a value there.
    #[cfg(test)]
    pub(crate) fn flush(&self) -> io::Result<()> {
        for keyspace in self.kinds.values().chain([&self.meta]) {
            keyspace.rotate_memtable_and_wait().map_err(io)?;
        }
        Ok(())
    }

    /// The position the store stands for, `None` when it holds nothing yet.
    pub(crate) fn position(&self) -> Result<Option<KeptAt>, StoreUnreadable> {
        let snapshot = self.database.snapshot();
        Self::position_in(&snapshot, &self.meta)
    }

    fn position_in(
        snapshot: &fjall::Snapshot,
        meta: &Keyspace,
    ) -> Result<Option<KeptAt>, StoreUnreadable> {
        let Some(value) = snapshot.get(meta, POSITION)? else {
            return Ok(None);
        };
        let position = unformed("position", POSITION_FORM, &value)?;
        Ok(Some(serde_json::from_slice(position)?))
    }

    /// The state the store holds and the position it stands for, read from
    /// one snapshot of the store; `None` when it holds nothing yet. Every
    /// kind comes in the order of its keys, as a state stands from rules
    /// [`KEY_ORDER`], and the store keeps no other order: a state at lower
    /// rules is refused, as is anything in the store that a keep does not
    /// write, in words.
    pub(crate) fn read(&self) -> Result<Option<(KeptAt, State)>, StoreUnreadable> {
        self.read_taking(Taking::FromKeyOrder)
    }

    /// [`Keeper::read`] at any rules, each kind's rows in the order of their
    /// keys whatever order the state that was kept had them in: equal to that
    /// state only when each kind's rows are compared as a set.
    #[cfg(any(test, feature = "keeper-rig"))]
    pub(crate) fn read_in_key_order(&self) -> Result<Option<(KeptAt, State)>, StoreUnreadable> {
        self.read_taking(Taking::InKeyOrder)
    }

    fn read_taking(&self, taking: Taking) -> Result<Option<(KeptAt, State)>, StoreUnreadable> {
        let snapshot = self.database.snapshot();
        let Some(at) = Self::position_in(&snapshot, &self.meta)? else {
            return match self.holding_anything(&snapshot)? {
                Some(what) => Err(StoreUnreadable::NoPosition { what }),
                None => Ok(None),
            };
        };
        let Some(rest) = snapshot.get(&self.meta, REST)? else {
            return Err(StoreUnreadable::NoRest);
        };
        let rest =
            State::decode(unformed("rest", REST_FORM, &rest)?).map_err(StoreUnreadable::Rest)?;
        let rules = crate::rules_of(&rest);
        match taking {
            Taking::FromKeyOrder if !crate::rules::fifth_number(rules) => {
                return Err(StoreUnreadable::BeforeKeyOrder { rules });
            }
            Taking::FromKeyOrder => {}
            #[cfg(any(test, feature = "keeper-rig"))]
            Taking::InKeyOrder => {}
        }
        for field in apart() {
            if rest.rows_of(field).is_some_and(|rows| rows > 0) {
                return Err(StoreUnreadable::WholeAndRows { field });
            }
        }
        let state = rest.with_holdings(|tables| {
            each_kept(&mut Reading {
                kinds: &self.kinds,
                snapshot: &snapshot,
                tables,
            })?;
            let runs = places::read(&snapshot, &self.kinds[places::PLACES])?;
            *<crate::state::PoolPlaces as super::Registered>::holding_mut(tables) =
                runs.places().collect();
            Ok::<(), StoreUnreadable>(())
        })?;
        Ok(Some((at, state)))
    }

    /// What the store holds beside a position, in words: the rest, or the
    /// first kind with a row.
    fn holding_anything(
        &self,
        snapshot: &fjall::Snapshot,
    ) -> Result<Option<String>, StoreUnreadable> {
        if snapshot.get(&self.meta, REST)?.is_some() {
            return Ok(Some(String::from("the rest")));
        }
        for (field, keyspace) in &self.kinds {
            if !snapshot.is_empty(keyspace)? {
                return Ok(Some(format!("rows of {field}")));
            }
        }
        Ok(None)
    }
}

pub(super) fn formed(form: u8, value: &[u8]) -> Vec<u8> {
    let mut formed = Vec::with_capacity(value.len() + 1);
    formed.push(form);
    formed.extend_from_slice(value);
    formed
}

fn unformed<'a>(
    what: &'static str,
    form: u8,
    value: &'a [u8],
) -> Result<&'a [u8], StoreUnreadable> {
    match value.split_first() {
        Some((first, value)) if *first == form => Ok(value),
        found => Err(StoreUnreadable::Form {
            what,
            form: found.map(|(first, _)| *first),
        }),
    }
}

struct Writing<'a> {
    kinds: &'a BTreeMap<&'static str, Keyspace>,
    batch: &'a mut fjall::OwnedWriteBatch,
    touched: &'a Touched,
    state: &'a State,
    wrote: Wrote,
}

impl EachKept for Writing<'_> {
    type Error = io::Error;

    fn kind<K: Kept>(&mut self) -> io::Result<()> {
        let keyspace = &self.kinds[K::FIELD];
        match self.touched.of::<K>() {
            None => {}
            Some(Rows::Changed(written)) => {
                for (key, wrote) in written {
                    let key = key_bytes(key);
                    match &wrote.after {
                        Some(placed) => {
                            let record = record(&placed.row);
                            bounds::row(K::FIELD, &key, &record)?;
                            self.batch.insert(keyspace, key, record);
                            self.wrote.put += 1;
                        }
                        None if bounds::could_be_kept(&key) => {
                            self.batch.remove(keyspace, key);
                            self.wrote.removed += 1;
                        }
                        None => {}
                    }
                }
            }
            Some(Rows::Whole) => {
                let holding = self.state.holding::<K>();
                let mut held = BTreeSet::new();
                for (key, row) in holding.keyed() {
                    let key = key_bytes(&key);
                    let record = record(row);
                    bounds::row(K::FIELD, &key, &record)?;
                    self.batch.insert(keyspace, key.clone(), record);
                    held.insert(key);
                    self.wrote.put += 1;
                }
                for kept in keyspace.iter() {
                    let key = kept.key().map_err(io)?;
                    if !held.contains(&*key) {
                        self.batch.remove(keyspace, key);
                        self.wrote.removed += 1;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Every row of every kind kept row by row, written [`FILL_ROWS`] at a time.
struct Filling<'a> {
    database: &'a Database,
    kinds: &'a BTreeMap<&'static str, Keyspace>,
    state: &'a State,
    batch: fjall::OwnedWriteBatch,
    rows: u64,
}

impl EachKept for Filling<'_> {
    type Error = io::Error;

    fn kind<K: Kept>(&mut self) -> io::Result<()> {
        let keyspace = &self.kinds[K::FIELD];
        for (key, row) in self.state.holding::<K>().keyed() {
            let (key, record) = (key_bytes(&key), record(row));
            bounds::row(K::FIELD, &key, &record)?;
            self.batch.insert(keyspace, key, record);
            self.rows += 1;
            if self.rows.is_multiple_of(FILL_ROWS) {
                let full = std::mem::replace(
                    &mut self.batch,
                    self.database.batch().durability(Some(PersistMode::SyncAll)),
                );
                full.commit().map_err(io)?;
            }
        }
        Ok(())
    }
}

struct Reading<'a> {
    kinds: &'a BTreeMap<&'static str, Keyspace>,
    snapshot: &'a fjall::Snapshot,
    tables: &'a mut super::Tables,
}

impl EachKept for Reading<'_> {
    type Error = StoreUnreadable;

    fn kind<K: Kept>(&mut self) -> Result<(), StoreUnreadable> {
        let field = K::FIELD;
        let mut rows = Vec::new();
        for kept in self.snapshot.iter(&self.kinds[field]) {
            let (key, value) = kept.into_inner()?;
            let key: K::Key =
                from_key_bytes(&key).map_err(|error| StoreUnreadable::Key { field, error })?;
            let row = from_record(&value).map_err(|error| StoreUnreadable::Record {
                field,
                key: format!("{key:?}"),
                error,
            })?;
            rows.push((key, row));
        }
        let holding = <K::Holding as KeptRows>::from_keyed(rows)
            .map_err(|error| StoreUnreadable::Rows { field, error })?;
        *<K as Registered>::holding_mut(self.tables) = holding;
        Ok(())
    }
}

/// A store being written from a state sent row by row.
pub(crate) struct Receiving {
    keeper: Keeper,
    counts: BTreeMap<String, u64>,
    summed: Summed,
}

impl Receiving {
    /// Writes one piece of rows, each `(kind, key, record)`, in one write of
    /// the store. A kind this build does not keep row by row is refused.
    pub(crate) fn rows(
        &mut self,
        rows: impl IntoIterator<Item = (String, Vec<u8>, Vec<u8>)>,
    ) -> io::Result<()> {
        let mut batch = self.keeper.database.batch();
        for (kind, key, value) in rows {
            self.summed.add(&kind, &key, &value);
            if kind == META && key == REST {
                let (rest, places) = rest_apart(&value)?;
                bounds::row(META, REST, &rest)?;
                for (key, run) in places {
                    bounds::row(places::PLACES, &key, &run)?;
                    batch.insert(&self.keeper.kinds[places::PLACES], key, run);
                }
                batch.insert(&self.keeper.meta, key, rest);
                *self.counts.entry(kind).or_default() += 1;
                continue;
            }
            let keyspace = match self.keeper.kinds.get(kind.as_str()) {
                Some(keyspace) => keyspace,
                None => {
                    return Err(io::Error::other(format!(
                        "the state sent holds rows of {kind}, which this build does not keep row by row"
                    )));
                }
            };
            bounds::row(&kind, &key, &value)?;
            batch.insert(keyspace, key, value);
            *self.counts.entry(kind).or_default() += 1;
        }
        batch.commit().map_err(io)
    }

    /// Checks what was written against the trailer's `counts` and
    /// `sha256`, then writes the position `at` and syncs the store: only
    /// then does it hold a state.
    pub(crate) fn finish(
        self,
        at: &KeptAt,
        counts: &BTreeMap<String, u64>,
        sha256: &[u8],
    ) -> io::Result<()> {
        let mut written = self.counts;
        written.retain(|_, rows| *rows > 0);
        let mut told = counts.clone();
        told.retain(|_, rows| *rows > 0);
        if written != told {
            return Err(io::Error::other(format!(
                "the state sent says it holds {told:?} rows, and {written:?} came"
            )));
        }
        if self.summed.finish() != sha256 {
            return Err(io::Error::other(
                "the rows sent do not sum to what the state sent says",
            ));
        }
        let position = serde_json::to_vec(at).map_err(io::Error::other)?;
        let mut last = self
            .keeper
            .database
            .batch()
            .durability(Some(PersistMode::SyncAll));
        last.insert(
            &self.keeper.meta,
            POSITION,
            formed(POSITION_FORM, &position),
        );
        last.commit().map_err(io)
    }
}
