use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use openraft::storage::RaftLogStorage;
use openraft::storage::{EntryResponder, RaftStateMachine};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf,
};
use openraft::{EntryPayload, RaftLogReader, RaftSnapshotBuilder};
use prost::Message;
use tokio::sync::watch;
use tokio_stream::StreamExt;

use super::{Applied, Log, Types, io};
use crate::proto::Change;
use crate::state::{Keeper, KeptAt, State, Touched};
use crate::{Agreed, Position, apply};

mod keeping;

/// A snapshot of the state, as openraft hands it between the machine and
/// the network: what a sender sends and a receiver installs.
#[derive(Debug, Clone)]
pub enum Snapshot {
    /// A version of the state as applied, which never changes: what a node
    /// sends row by row.
    Version(Arc<State>),
    /// A store written from a state sent row by row, at this path, whole
    /// and checked: what the receiver installs.
    Received(PathBuf),
}

/// Where a node writes a state sent to it row by row, beside the store it
/// keeps its state in: `keep` is the directory the node keeps in.
pub(crate) fn receiving_place(keep: &Path) -> PathBuf {
    store_place(&keep.join("state.sqlite")).with_extension("receiving")
}

#[derive(Debug, Clone, Default)]
pub struct Current {
    pub at: Position,
    pub state: Arc<State>,
    /// Which copy this is, and what the changes since the copies handed
    /// before touched.
    pub lineage: crate::lineage::Lineage,
}

pub struct Shared {
    current: watch::Sender<Current>,
    /// What holds this node up, when its build cannot apply what the cluster
    /// agreed: it applies nothing from there on.
    held: watch::Sender<Option<String>>,
    agreed: crate::agreed::Sender,
    /// Whether the state machine has stopped, its state kept.
    stopped: watch::Sender<bool>,
    /// Why this node cannot keep its state, while it cannot: it says so, and
    /// goes on applying.
    unkept: watch::Sender<Option<String>>,
    /// What each node's newest stamped reports came to, as this node applied
    /// them: beside the state, for the answers to reports sent again.
    told: crate::told::Told,
    /// How many snapshots this node has installed since it started: each
    /// replaces the state whole, and the changes it covers are not announced.
    installed: std::sync::atomic::AtomicU64,
    /// The rows' store, as its keeper last said it.
    rows_store: std::sync::Mutex<Option<crate::figures::Store>>,
    /// The log's store, followed through the log's own handle once given.
    log: std::sync::OnceLock<super::log::Figured>,
}

impl Shared {
    /// Says what the rows' store holds now: from its keeper.
    pub(crate) fn say_rows_store(&self, store: crate::figures::Store) {
        *self
            .rows_store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(store);
    }

    /// What the rows' store held when its keeper last said it.
    pub(crate) fn rows_store(&self) -> Option<crate::figures::Store> {
        *self
            .rows_store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Follows the log's store through `figured`, once.
    pub(crate) fn follow_log(&self, figured: super::log::Figured) {
        let _ = self.log.set(figured);
    }

    /// What the log's store holds now.
    pub(crate) fn log_store(&self) -> Option<crate::figures::Store> {
        self.log.get().and_then(super::log::Figured::store)
    }

    /// A shared state that holds `state` as agreed, for tests that read it.
    #[cfg(test)]
    pub(crate) fn holding(state: impl Into<State>) -> Self {
        Self {
            current: watch::Sender::new(Current {
                at: Position(1),
                state: Arc::new(state.into()),
                lineage: crate::lineage::Lineage::alone(),
            }),
            agreed: crate::agreed::Sender::new(),
            stopped: watch::Sender::new(false),
            unkept: watch::Sender::new(None),
            told: crate::told::Told::default(),
            held: watch::Sender::new(None),
            installed: std::sync::atomic::AtomicU64::new(0),
            rows_store: std::sync::Mutex::new(None),
            log: std::sync::OnceLock::new(),
        }
    }

    pub fn current(&self) -> Current {
        self.current.borrow().clone()
    }

    /// How many snapshots this node has installed since it started.
    pub fn installed(&self) -> u64 {
        self.installed.load(Ordering::Acquire)
    }

    /// Hands readers `state` as agreed at `at`, as the machine does, for tests.
    #[cfg(test)]
    pub(crate) fn hand(&self, at: u64, state: impl Into<State>) {
        self.current.send_replace(Current {
            at: Position(at),
            state: Arc::new(state.into()),
            lineage: crate::lineage::Lineage::alone(),
        });
    }

    pub fn watch(&self) -> watch::Receiver<Current> {
        self.current.subscribe()
    }

    pub fn agreed(&self) -> crate::agreed::Receiver {
        self.agreed.subscribe()
    }

    /// What holds this node up, in plain words, while its build cannot apply
    /// what the cluster agreed; none while nothing does.
    pub fn held(&self) -> Option<String> {
        self.held.borrow().clone()
    }

    /// Why this node cannot keep its state, in plain words; none while it
    /// keeps it. Nothing waits for it.
    pub fn unkept(&self) -> Option<String> {
        self.unkept.borrow().clone()
    }

    /// Says `why` what is applied is not kept, or that it is kept again,
    /// when that changed.
    pub(super) fn say_unkept(&self, why: Option<String>) {
        let words = why.map(|why| format!("this node cannot keep its state: {why}"));
        if *self.unkept.borrow() == words {
            return;
        }
        match &words {
            Some(words) => {
                tracing::error!(
                    "{words}; it goes on applying, and its log is kept from its last keep"
                );
            }
            None => tracing::info!("this node keeps its state again"),
        }
        self.unkept.send_replace(words);
    }

    /// What each node's newest stamped reports came to, as this node applied
    /// them.
    pub fn told(&self) -> &crate::told::Told {
        &self.told
    }

    /// Follows what holds this node up.
    pub fn watch_held(&self) -> watch::Receiver<Option<String>> {
        self.held.subscribe()
    }

    /// Waits until the state machine has stopped and kept its state, for at
    /// most `patience`.
    pub async fn stopped(&self, patience: Duration) -> bool {
        let mut stopped = self.stopped.subscribe();
        tokio::time::timeout(patience, stopped.wait_for(|stopped| *stopped))
            .await
            .is_ok_and(|seen| seen.is_ok())
    }
}

struct Kept {
    applied: Option<LogIdOf<Types>>,
    membership: StoredMembershipOf<Types>,
    /// Boxed, so that the machine that holds it, moved by value through
    /// the futures that start raft, stays small.
    state: Box<State>,
    /// What the changes applied since the state was last kept touched, laid
    /// over one another: what the next keep into the store writes.
    touched: Touched,
}

impl Kept {
    /// The state `state` at `applied`, taken in whole: its next keep into
    /// the store writes every row.
    fn whole(
        applied: Option<LogIdOf<Types>>,
        membership: StoredMembershipOf<Types>,
        mut state: State,
    ) -> Self {
        let touched = state.take_touched();
        Self {
            applied,
            membership,
            state: Box::new(state),
            touched,
        }
    }
}

/// Where a node keeps its state row by row, beside `at`, the file a build
/// before rules 5 kept it whole in: this build never opens, writes or
/// removes that file.
pub(super) fn store_place(at: &Path) -> PathBuf {
    at.with_extension("rows")
}

/// How many entries a node applies before it keeps its state again, at most.
const KEEP_AFTER_ENTRIES: usize = 500;

/// How long after a keep of the state whole failed it is tried first again,
/// doubled after each that fails, up to [`WHOLE_AGAIN_MOST`].
const WHOLE_AGAIN_FIRST: Duration = Duration::from_millis(250);
const WHOLE_AGAIN_MOST: Duration = Duration::from_secs(10);

/// How long a node goes on applying before it keeps its state again, at most.
const KEEP_AFTER: Duration = Duration::from_secs(1);

/// How many replaced states may wait for the dropper, at most; past that a
/// replaced state is dropped where it is replaced.
const DROPPING_AT_MOST: usize = 2;

struct Dropper(Option<mpsc::SyncSender<Arc<State>>>);

impl Dropper {
    fn start() -> Self {
        let (hand, replaced) = mpsc::sync_channel::<Arc<State>>(DROPPING_AT_MOST);
        let started = std::thread::Builder::new()
            .name(String::from("state-dropper"))
            .spawn(move || replaced.into_iter().for_each(drop));
        match started {
            Ok(_) => Self(Some(hand)),
            Err(error) => {
                tracing::warn!(%error, "replaced states are dropped where they are replaced");
                Self(None)
            }
        }
    }

    fn hand(&self, replaced: Arc<State>) {
        if let Some(hand) = &self.0 {
            let _ = hand.try_send(replaced);
        }
    }
}

pub struct Machine {
    /// Where the state is kept row by row.
    store_at: PathBuf,
    /// The store, while the keeper's thread does not hold it.
    store: Option<Keeper>,
    /// Whether the next keep puts a store filled anew in place of the one
    /// there, as after a snapshot installed or once a keeper's thread has
    /// ended: never one write of it all. While it is due, nothing is handed
    /// to a keeper.
    store_anew: bool,
    /// When a keep of the state whole that failed is tried again, and the
    /// back-off it was given.
    whole_again: Option<(std::time::Instant, Duration)>,
    /// The state as applied, which is kept on disk only now and then: held
    /// apart, so that the futures that carry the machine stay small.
    kept: Box<Kept>,
    shared: Arc<Shared>,
    /// The position of the state last kept on disk.
    on_disk: Option<LogIdOf<Types>>,
    since_kept: usize,
    keep_after_entries: usize,
    kept_when: Instant,
    /// Tells the log how far it may be purged: one past the position kept.
    kept_at: Arc<AtomicU64>,
    /// Tells the log and the network the rules of the state as applied.
    rules: Arc<std::sync::atomic::AtomicU32>,
    /// How far the log is on disk: an entry is applied only once it is.
    flushed: watch::Receiver<u64>,
    dropper: Dropper,
    /// The rules this node's build can apply.
    applies: crate::proto::Applies,
    /// Why this node applies nothing more, from the entry its build could
    /// not apply on.
    held: Option<String>,
    /// A snapshot of the leader's state this node's build could not follow,
    /// kept in the store as it came and told as applied, so that the log
    /// purged up to it is never missed: a build that can installs it when it
    /// opens.
    set_aside: Option<(SnapshotMetaOf<Types>, Arc<State>)>,
    /// What the state as applied lacks: readers are handed the state itself
    /// when a batch is applied, and the copy they held before comes back to be
    /// brought up to date after the batch is answered.
    behind: bool,
    /// Copies readers were handed before, each with the position it shows,
    /// oldest first, at most [`SPARES`]: one no reader holds any longer is
    /// brought up to date to be the state as applied again.
    spares: Vec<(u64, Arc<State>)>,
    /// The batches applied after the oldest spare, each with the position it
    /// ended at, oldest first.
    batches: std::collections::VecDeque<(u64, Vec<(Change, apply::Collected)>)>,
    /// The changes applied since readers were last handed the state, the
    /// batch [`Machine::hand_over`] hands over next: kept across an apply
    /// that ended on an error, so that no change applied is ever left out of
    /// the batches a spare is brought up by.
    unpublished: Vec<(Change, apply::Collected)>,
    /// What each change of [`Machine::unpublished`] touched, in order.
    touched: Vec<crate::state::Touched>,
    /// The lineage of the copies readers are handed.
    following: crate::lineage::Following,
    /// How large the state was encoded when it was last kept, for
    /// [`compares`].
    kept_bytes: usize,
    /// When a copy brought up to date was last compared with what readers
    /// have.
    compared: Option<Instant>,
    /// Whether spares are still brought up to date: never again on this node
    /// once one came out different, until it is started again.
    bringing_up: bool,
    /// How many copies were brought up to date.
    brought_up: u64,
    /// How many times the state was copied whole.
    copied: u64,
    /// The keeper of the store, once the store is filled: from then on the
    /// state is kept there on the keeper's thread, off the apply step.
    keeping: Option<keeping::Keeping>,
}

/// A state under this many bytes encoded has every copy brought up to date
/// compared with what readers have, in a release build too.
const COMPARE_ALWAYS_UNDER: usize = 1 << 20;
/// How often a copy brought up to date is compared at least, over that size.
const COMPARE_EVERY: Duration = Duration::from_secs(1);

/// Whether a copy brought up to date is compared with what readers have:
/// always in a debug build; in a release build while the state as last kept
/// is smaller than [`COMPARE_ALWAYS_UNDER`], and otherwise when the last
/// compare is [`COMPARE_EVERY`] old, or there was none. A wrong copy that is
/// not compared would become the node's state for good, and every later copy
/// would come from it.
fn compares(debug: bool, kept_bytes: usize, since_compared: Option<Duration>) -> bool {
    debug
        || kept_bytes < COMPARE_ALWAYS_UNDER
        || since_compared.is_none_or(|since| since >= COMPARE_EVERY)
}

/// How many copies readers were handed the machine keeps to bring up to date:
/// readers that hold the copy before the newest (as control's events do, to
/// compare it with the next) leave the one before that free.
const SPARES: usize = 3;

/// How far the log may be purged: one past the kept state.
fn purge_bound(kept: Option<&LogIdOf<Types>>) -> u64 {
    kept.map_or(0, |id| id.index + 1)
}

use crate::rules::founding;

/// Whether a build that applies `applies` can work on `state`: a new
/// cluster's state before its founding raise it can.
fn can_hold(applies: crate::proto::Applies, state: &State) -> Result<(), String> {
    if founding(state) {
        return Ok(());
    }
    can_follow(applies, crate::rules_of(state))
}

/// Whether a build that applies `applies` can work on a state at `rules`.
fn can_follow(applies: crate::proto::Applies, rules: u32) -> Result<(), String> {
    if applies.from <= rules && rules <= applies.to {
        return Ok(());
    }
    Err(format!(
        "the cluster applies changes by rules {rules}, and this node's build applies rules {} to {}: it applies nothing more until it is given a build that can",
        applies.from, applies.to
    ))
}

/// Why this node's build cannot apply `entry` to `state`: it is of a kind
/// the build does not know, it raises the rules past what the build applies,
/// or `state` is a new cluster's and it is not the raise that founds it, as
/// a change the cluster applied by rules older than the build knows would
/// be. A part of a change the build does not know cannot be seen; it is
/// never proposed before the rules that know it are agreed.
fn unappliable(
    applies: crate::proto::Applies,
    state: &State,
    entry: &EntryOf<Types>,
) -> Option<String> {
    let EntryPayload::Normal(proposal) = &entry.payload else {
        return None;
    };
    let Ok(change) = Change::decode(proposal.change.as_slice()) else {
        return None;
    };
    if founding(state) {
        return match change.change {
            None if proposal.change.is_empty() => None,
            Some(crate::proto::change::Change::RaiseRules(raise)) => {
                can_follow(applies, raise.to).err()
            }
            _ => Some(format!(
                "the cluster agreed this change by rules older than {}, the oldest this node's build knows: it applies nothing more until it is given a build that knows them",
                applies.from
            )),
        };
    }
    match change.change {
        None if !proposal.change.is_empty() => Some(String::from(
            "the cluster sent this node a change of a kind its build does not know: it applies nothing more until it is given a build that can",
        )),
        Some(crate::proto::change::Change::RaiseRules(raise)) => past(applies, raise.to),
        _ => None,
    }
}

/// Why a raise to `to` holds a node whose build applies `applies`: it raises
/// past the newest rules the build knows. A raise to rules it knows, or to
/// rules older than the agreed ones, is left to the apply, which refuses
/// the latter as every build does.
fn past(applies: crate::proto::Applies, to: u32) -> Option<String> {
    (to > applies.to).then(|| {
        format!(
            "the cluster applies changes by rules {to}, and this node's build applies rules {} to {}: it applies nothing more until it is given a build that can",
            applies.from, applies.to
        )
    })
}

/// Applies one entry to `kept`: what it came to and, for a change, how it
/// is told as agreed.
fn applied_one(
    kept: &mut Kept,
    told: &crate::told::Told,
    entry: EntryOf<Types>,
) -> io::Result<(Option<apply::Outcome>, Option<Agreed>)> {
    applied_one_noting(kept, told, entry).map(|(outcome, agreed, _, _)| (outcome, agreed))
}

/// Applies one entry as [`applied_one`] does, and says whether the
/// collection that ended its change changed anything.
fn applied_one_noting(
    kept: &mut Kept,
    told: &crate::told::Told,
    entry: EntryOf<Types>,
) -> io::Result<(
    Option<apply::Outcome>,
    Option<Agreed>,
    apply::Collected,
    crate::state::Touched,
)> {
    let at = entry.log_id.index;
    let applied = match entry.payload {
        EntryPayload::Blank => (
            None,
            None,
            apply::Collected::Nothing,
            crate::state::Touched::default(),
        ),
        EntryPayload::Membership(membership) => {
            kept.membership = StoredMembershipOf::<Types>::new(Some(entry.log_id), membership);
            (
                None,
                None,
                apply::Collected::Nothing,
                crate::state::Touched::default(),
            )
        }
        EntryPayload::Normal(proposal) => {
            let change = Change::decode(proposal.change.as_slice()).map_err(io)?;
            let repeats = crate::told::repeats(&kept.state, &change);
            let apply::Noted {
                outcome,
                collected,
                touched,
            } = apply::apply_noting(&mut kept.state, change.clone());
            kept.touched.then(touched.clone());
            (
                Some(told.answered(&change, &repeats, outcome)),
                Some(Agreed {
                    change,
                    at: Position(at),
                    trace: proposal.trace.map(Into::into),
                }),
                collected,
                touched,
            )
        }
    };
    kept.applied = Some(entry.log_id);
    Ok(applied)
}

impl Machine {
    /// Opens the state last kept at `at` and applies to it every committed
    /// entry of `log` after it, before anything follows the state: the state
    /// a node starts with is what it had applied, never an older one.
    pub async fn open(at: &Path, log: &mut Log) -> io::Result<Self> {
        Self::open_applying(at, log, crate::APPLIES).await
    }

    /// `open`, for a build that applies `applies`: it applies nothing from an
    /// entry it cannot apply on, and says why. A keep with no state yet, a
    /// new node's, starts from a new cluster's state.
    pub(crate) async fn open_applying(
        at: &Path,
        log: &mut Log,
        applies: crate::proto::Applies,
    ) -> io::Result<Self> {
        let store_at = store_place(at);
        Keeper::recovered(&store_at)?;
        let store = Keeper::open(&store_at)?;
        let mut kept = match store.read() {
            Ok(Some((position, mut state))) => {
                state.take_touched();
                Kept {
                    applied: position.applied,
                    membership: position.membership,
                    state: Box::new(state),
                    touched: Touched::default(),
                }
            }
            Ok(None) => Kept::whole(
                None,
                StoredMembershipOf::<Types>::default(),
                State::default(),
            ),
            Err(unreadable) => {
                return Err(io::Error::other(format!(
                    "the state kept at {} cannot be read: {unreadable}; it is not opened, and a person must look at it",
                    store_at.display()
                )));
            }
        };
        let mut set_aside = None;
        let mut installed_aside = false;
        if let Some((meta, snapshot)) = store.aside()? {
            let meta: SnapshotMetaOf<Types> = serde_json::from_slice(&meta).map_err(io)?;
            let state = State::decode(&snapshot).map_err(|unread| {
                io::Error::other(format!(
                    "the snapshot set aside at {} cannot be read: {unread}; it is not opened, and a person must look at it",
                    store_at.display()
                ))
            })?;
            if can_hold(applies, &state).is_ok() {
                kept = Kept::whole(meta.last_log_id, meta.last_membership.clone(), state);
                installed_aside = true;
            } else {
                set_aside = Some((meta, Arc::new(state)));
            }
        }
        let on_disk = if installed_aside { None } else { kept.applied };
        let committed = log.read_committed().await?;
        let told = crate::told::Told::default();
        let mut replayed = 0;
        let mut held = match &set_aside {
            Some((_, state)) => can_hold(applies, state).err(),
            None => None,
        }
        .or_else(|| can_hold(applies, &kept.state).err());
        if held.is_none()
            && let Some(committed) = committed
            && kept
                .applied
                .as_ref()
                .is_none_or(|applied| applied.index < committed.index)
        {
            let from = kept.applied.as_ref().map_or(0, |applied| applied.index + 1);
            for entry in log.try_get_log_entries(from..=committed.index).await? {
                if let Some(why) = unappliable(applies, &kept.state, &entry) {
                    held = Some(why);
                    break;
                }
                applied_one(&mut kept, &told, entry)?;
                replayed += 1;
            }
            tracing::info!(
                from,
                to = kept.applied.as_ref().map(|applied| applied.index),
                replayed,
                "the state is brought from where it was kept to what was applied"
            );
        }
        let following = crate::lineage::Following::default();
        let (current, _) = watch::channel(Current {
            at: Position(kept.applied.as_ref().map_or(0, |id| id.index)),
            state: Arc::new(State::clone(&kept.state)),
            lineage: following.lineage(),
        });
        let kept_at = log.kept();
        let rules = log.rules();
        rules.store(crate::rules_of(&kept.state), Ordering::Release);
        kept_at.store(purge_bound(on_disk.as_ref()), Ordering::Release);
        let mut machine = Self {
            store_at,
            store: Some(store),
            store_anew: installed_aside,
            whole_again: None,
            kept: Box::new(kept),
            shared: Arc::new(Shared {
                current,
                agreed: crate::agreed::Sender::new(),
                stopped: watch::Sender::new(false),
                unkept: watch::Sender::new(None),
                held: watch::Sender::new(held.clone()),
                told,
                installed: std::sync::atomic::AtomicU64::new(0),
                rows_store: std::sync::Mutex::new(None),
                log: std::sync::OnceLock::new(),
            }),
            on_disk,
            since_kept: 0,
            keep_after_entries: KEEP_AFTER_ENTRIES,
            kept_when: Instant::now(),
            kept_at,
            rules,
            flushed: log.flushed(),
            dropper: Dropper::start(),
            applies,
            held,
            set_aside,
            behind: false,
            spares: Vec::new(),
            batches: std::collections::VecDeque::new(),
            unpublished: Vec::new(),
            touched: Vec::new(),
            following,
            kept_bytes: 0,
            compared: None,
            bringing_up: true,
            brought_up: 0,
            copied: 0,
            keeping: None,
        };
        if machine.held.is_none() && !founding(&machine.kept.state) && !installed_aside {
            machine.start_keeping()?;
        }
        if let Some(why) = &machine.held {
            tracing::error!(at = ?machine.kept.applied, "this node is held up: {why}");
        }
        if replayed > 0 || installed_aside {
            machine.keep()?;
        }
        if installed_aside {
            machine.forget_aside()?;
            tracing::info!(at = ?machine.kept.applied, "the snapshot this node had set aside is installed: its build can follow it");
        }
        Ok(machine)
    }

    /// `open`, on a keep whose store, when it has none yet, starts with an
    /// empty state at the newest rules this build applies, as a new
    /// cluster's is once raised: for the tests of what a node does with the
    /// changes it applies.
    #[cfg(test)]
    pub(crate) async fn open_raised(at: &Path, log: &mut Log) -> io::Result<Self> {
        Self::open_raised_applying(at, log, crate::APPLIES).await
    }

    /// [`Machine::open_raised`], for a build that applies `applies`.
    #[cfg(test)]
    pub(crate) async fn open_raised_applying(
        at: &Path,
        log: &mut Log,
        applies: crate::proto::Applies,
    ) -> io::Result<Self> {
        let store_at = store_place(at);
        if !crate::raft::made::finished(&store_at)? {
            let mut state = State::default();
            crate::rules::fifth::raised(&mut state);
            drop(Keeper::fill(&store_at, &KeptAt::default(), &state)?);
        }
        Self::open_applying(at, log, applies).await
    }

    pub fn shared(&self) -> Arc<Shared> {
        Arc::clone(&self.shared)
    }

    /// Keeps the state in its store: on the keeper's thread, waiting until
    /// the keep is durable, or filled anew in place of the store after a
    /// snapshot was installed. A new cluster's state before its founding
    /// raise is not kept: a node started again applies its log again.
    fn keep(&mut self) -> io::Result<()> {
        self.ready();
        if founding(&self.kept.state) {
            return Ok(());
        }
        let at = KeptAt {
            applied: self.kept.applied,
            membership: self.kept.membership.clone(),
        };
        if self.store_anew {
            if let Some(mut keeping) = self.keeping.take() {
                keeping.stop();
            }
            let store = match self.store.take() {
                Some(store) => store,
                None => Keeper::open(&self.store_at)?,
            };
            match store.replaced(&self.store_at, &at, &self.kept.state) {
                Ok(store) => self.store = Some(store),
                Err(error) => {
                    let after = self.whole_again.map_or(WHOLE_AGAIN_FIRST, |(_, after)| {
                        (after * 2).min(WHOLE_AGAIN_MOST)
                    });
                    self.whole_again = Some((std::time::Instant::now() + after, after));
                    Keeper::recovered(&self.store_at)?;
                    self.store = Some(Keeper::open(&self.store_at)?);
                    return Err(error);
                }
            }
            self.whole_again = None;
            self.store_anew = false;
            self.kept.touched = Touched::default();
            self.kept_on_disk();
            self.start_keeping()?;
            return Ok(());
        }
        if self.keeping.is_none() {
            if self.store.is_none() {
                self.store = Some(Keeper::open(&self.store_at)?);
            }
            self.start_keeping()?;
        }
        self.hand();
        if let Some(keeping) = &mut self.keeping {
            keeping.kept(&at)?;
        }
        self.kept_on_disk();
        Ok(())
    }

    /// Says whether what is applied is kept, where a node's trouble is
    /// shown: "this node cannot keep its state: …" while the last keep
    /// failed or the keeper's thread has ended. Nothing waits for it: every
    /// change applied is in the log, which is not let go of past the last
    /// keep, and a node that starts again applies it again. A keeper whose
    /// thread ended is replaced by a keep of the state whole into a store
    /// opened anew, tried again with a back-off up to [`WHOLE_AGAIN_MOST`].
    fn say_kept(&mut self) {
        if self
            .keeping
            .as_ref()
            .is_some_and(|keeping| !keeping.running())
        {
            let why = self.keeping.as_mut().and_then(keeping::Keeping::trouble);
            if let Some(mut ended) = self.keeping.take() {
                ended.stop();
            }
            self.store_anew = true;
            self.say_unkept(why);
        }
        let trouble = match self.store_anew && !founding(&self.kept.state) {
            true => {
                let due = self
                    .whole_again
                    .is_none_or(|(when, _)| std::time::Instant::now() >= when);
                if !due {
                    return;
                }
                match self.keep() {
                    Ok(()) => None,
                    Err(error) => Some(error.to_string()),
                }
            }
            false => self.keeping.as_mut().and_then(keeping::Keeping::trouble),
        };
        self.say_unkept(trouble);
    }

    fn say_unkept(&self, why: Option<String>) {
        self.shared.say_unkept(why);
    }

    /// Starts keeping the state in its store on the keeper's thread: from
    /// now on a keep is handed there, and applying never waits for one.
    fn start_keeping(&mut self) -> io::Result<()> {
        let Some(store) = self.store.take() else {
            return Ok(());
        };
        let durable = store.position().map_err(io::Error::from)?;
        self.keeping = Some(keeping::Keeping::start(
            store,
            durable,
            Arc::clone(&self.kept_at),
            Arc::clone(&self.shared),
        )?);
        Ok(())
    }

    /// Hands the keeper what the changes since the last hand touched, with
    /// the version readers hold when it stands where the state as applied
    /// does (always, right after a batch is handed over), else a copy of the
    /// state as applied. Never waits.
    fn hand(&mut self) {
        let Some(keeping) = &mut self.keeping else {
            return;
        };
        let at = self.kept.applied.as_ref().map_or(0, |id| id.index);
        let published = {
            let current = self.shared.current.borrow();
            (current.at.0 == at).then(|| Arc::clone(&current.state))
        };
        let state = published.unwrap_or_else(|| Arc::new(State::clone(&self.kept.state)));
        keeping.hand(keeping::Hand {
            at: KeptAt {
                applied: self.kept.applied,
                membership: self.kept.membership.clone(),
            },
            touched: std::mem::take(&mut self.kept.touched),
            state,
        });
    }

    /// Says the state as applied is kept: the log may be purged up to it.
    fn kept_on_disk(&mut self) {
        self.on_disk = self.kept.applied;
        self.kept_at
            .store(purge_bound(self.on_disk.as_ref()), Ordering::Release);
        self.since_kept = 0;
        self.kept_when = Instant::now();
    }

    /// The store, taken back from the keeper's thread when it holds it,
    /// after every keep handed to it is written.
    fn store_in_hand(&mut self) -> io::Result<&Keeper> {
        if let Some(mut keeping) = self.keeping.take() {
            keeping.stop();
        }
        if self.store.is_none() {
            self.store = Some(Keeper::open(&self.store_at)?);
        }
        self.store
            .as_ref()
            .ok_or_else(|| io::Error::other("the state's store is not open"))
    }

    /// Keeps `state`, a snapshot's, aside in the store as it came, for a
    /// build that can follow it.
    fn set_snapshot_aside(&mut self, meta: &SnapshotMetaOf<Types>, state: State) -> io::Result<()> {
        let told = serde_json::to_vec(meta).map_err(io)?;
        let encoded = state.encode_to_vec();
        self.store_in_hand()?.set_aside(&told, &encoded)?;
        self.set_aside = Some((meta.clone(), Arc::new(state)));
        Ok(())
    }

    fn forget_aside(&mut self) -> io::Result<()> {
        self.store_in_hand()?.forget_aside()?;
        self.set_aside = None;
        if self.held.is_none() {
            self.start_keeping()?;
        }
        Ok(())
    }

    fn unkept(&self) -> bool {
        self.on_disk != self.kept.applied
    }

    /// Hands readers a copy of the state as applied, which replaced it whole:
    /// the copies readers held before show another state and are let go.
    fn publish(&mut self) {
        self.behind = false;
        self.batches.clear();
        self.unpublished.clear();
        self.touched.clear();
        for (_, spare) in self.spares.drain(..) {
            self.dropper.hand(spare);
        }
        self.rules
            .store(crate::rules_of(&self.kept.state), Ordering::Release);
        let replaced = self.shared.current.send_replace(Current {
            at: Position(self.kept.applied.as_ref().map_or(0, |id| id.index)),
            state: Arc::new(State::clone(&self.kept.state)),
            lineage: self.following.anew(),
        });
        self.dropper.hand(replaced.state);
    }

    /// Hands readers the state as applied itself, after `batch` was applied
    /// to it, and keeps the copy they had before as a spare.
    ///
    /// The machine has no state of its own until [`Machine::ready`] makes it
    /// again once the batch is answered: from the newest spare no reader holds
    /// any longer, given the batches it lacks, or else as a copy of what
    /// readers have. The machine takes no next batch before it returns from
    /// applying this one, and it makes its state ready before then, so a next
    /// batch that arrives meanwhile waits for it: the second apply never
    /// interleaves with the next batch. It does start only after the tasks
    /// the answers woke have had their turn: a caller's task woken from the
    /// machine's own thread runs on that thread, and would otherwise wait
    /// for the second apply before it saw its answer.
    fn hand_over(&mut self) {
        let batch = std::mem::take(&mut self.unpublished);
        let lineage = self.following.stepped(std::mem::take(&mut self.touched));
        let at = self.kept.applied.as_ref().map_or(0, |id| id.index);
        self.rules
            .store(crate::rules_of(&self.kept.state), Ordering::Release);
        let state = Arc::new(*std::mem::take(&mut self.kept.state));
        let replaced = self.shared.current.send_replace(Current {
            at: Position(at),
            state,
            lineage,
        });
        self.spares.push((replaced.at.0, replaced.state));
        if self.spares.len() > SPARES {
            let (_, oldest) = self.spares.remove(0);
            self.dropper.hand(oldest);
        }
        self.batches.push_back((at, batch));
        let oldest = self.spares.first().map_or(at, |(from, _)| *from);
        while self
            .batches
            .front()
            .is_some_and(|(ended, _)| *ended <= oldest)
        {
            self.batches.pop_front();
        }
        self.behind = true;
    }

    /// Makes the state as applied again, as [`Machine::hand_over`] says. A
    /// spare is brought up to date by applying the batches it lacks again,
    /// with [`apply::apply_again`] alone and without a word, which runs a
    /// change's collection only where it changed something the first time.
    /// That function changes nothing but the state it is handed (the record
    /// of told reports, the agreed changes sent to watchers and the answers
    /// are made once, by the first apply), and depends on nothing but the
    /// change, the state and the rules, so the spare ends where the state
    /// did; a batch's notes go with it, and a snapshot installed drops both
    /// with the spares. One that does not end there,
    /// compared as [`compares`] says, is an error and a counter, and is thrown
    /// away for a copy of what readers have, after which this node copies the
    /// state whole until it is started again; a spare is never handed to readers before it is
    /// brought up to date.
    fn ready(&mut self) {
        if !std::mem::take(&mut self.behind) {
            return;
        }
        let current = Arc::clone(&self.shared.current.borrow().state);
        let free = self
            .spares
            .iter()
            .rposition(|(_, spare)| Arc::strong_count(spare) == 1)
            .filter(|_| self.bringing_up);
        let Some(free) = free else {
            self.copy(&current);
            return;
        };
        let older: Vec<(u64, Arc<State>)> = self.spares.drain(..free).collect();
        for (_, old) in older {
            self.dropper.hand(old);
        }
        let (from, spare) = self.spares.remove(0);
        let Ok(mut state) = Arc::try_unwrap(spare) else {
            self.copy(&current);
            return;
        };
        let lacking: Vec<(Change, apply::Collected)> = self
            .batches
            .iter()
            .filter(|(ended, _)| *ended > from)
            .flat_map(|(_, batch)| batch.iter().cloned())
            .collect();
        tracing::dispatcher::with_default(&crate::quiet::QUIET, || {
            for (change, collected) in lacking {
                apply::apply_again(&mut state, change, collected);
            }
        });
        self.brought_up += 1;
        crate::raft::metrics::copy_brought_up();
        tracing::debug!(
            at = self.kept.applied.as_ref().map(|id| id.index),
            from,
            "a copy of the state is brought up to date"
        );
        let since = self.compared.map(|compared| compared.elapsed());
        if compares(cfg!(debug_assertions), self.kept_bytes, since) {
            self.compared = Some(Instant::now());
            if *current != state {
                tracing::error!(
                    at = self.kept.applied.as_ref().map(|id| id.index),
                    from,
                    "a batch applied again ended elsewhere than the first time: apply is not the same on two runs, so two nodes could disagree too; the copy is thrown away for a copy of what readers have, and this node brings no copy up again until it is started again"
                );
                crate::raft::metrics::copy_differed();
                self.bringing_up = false;
                self.spares.clear();
                self.batches.clear();
                debug_assert!(
                    false,
                    "applying a batch again ends where it did the first time"
                );
                self.dropper.hand(Arc::new(state));
                self.copy(&current);
                return;
            }
        }
        *self.kept.state = state;
    }

    /// Makes the state as applied a copy of what readers have.
    fn copy(&mut self, current: &State) {
        *self.kept.state = current.clone();
        self.copied += 1;
        crate::raft::metrics::copy_copied();
        tracing::debug!(
            at = self.kept.applied.as_ref().map(|id| id.index),
            "a copy of the state is made from what readers have"
        );
    }

    /// A snapshot of the state as kept, a version of it sent row by row. One
    /// set aside goes as it came.
    fn snapshot(&self) -> SnapshotOf<Types, Snapshot> {
        if let Some((meta, state)) = &self.set_aside {
            return SnapshotOf::<Types, Snapshot> {
                meta: meta.clone(),
                snapshot: Snapshot::Version(Arc::clone(state)),
            };
        }
        SnapshotOf::<Types, Snapshot> {
            meta: SnapshotMetaOf::<Types> {
                last_log_id: self.kept.applied,
                last_membership: self.kept.membership.clone(),
            },
            snapshot: Snapshot::Version(Arc::new(State::clone(&self.kept.state))),
        }
    }

    /// Installs the store a state sent row by row was written into at
    /// `received`: it takes the place of the store this node keeps its
    /// state in, which is let go of, and its state becomes the state as
    /// applied, kept as it is.
    fn install_received(
        &mut self,
        meta: &SnapshotMetaOf<Types>,
        received: &Path,
    ) -> io::Result<Option<State>> {
        let store = Keeper::open(received)?;
        let Some((at, mut state)) = store.read().map_err(io::Error::from)? else {
            return Err(io::Error::other(
                "the store received holds no state: it is not installed",
            ));
        };
        if at.applied != meta.last_log_id {
            return Err(io::Error::other(format!(
                "the store received stands at {:?}, and the snapshot says {:?}",
                at.applied, meta.last_log_id
            )));
        }
        if let Err(why) = can_follow(self.applies, crate::rules_of(&state)) {
            tracing::error!(at = ?meta.last_log_id, "this node is held up: the snapshot it was sent is set aside for a build that can follow it: {why}");
            drop(store);
            self.set_snapshot_aside(meta, state)?;
            self.shared.held.send_replace(Some(why.clone()));
            self.held = Some(why);
            return Ok(None);
        }
        drop(store);
        if let Some(mut keeping) = self.keeping.take() {
            keeping.stop();
        }
        drop(self.store.take());
        self.store = Some(Keeper::installed_from(&self.store_at, received)?);
        state.take_touched();
        Ok(Some(state))
    }
}

pub struct Builder(SnapshotOf<Types, Snapshot>);

impl RaftSnapshotBuilder<Types> for Builder {
    type SnapshotData = Snapshot;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<Types, Snapshot>, io::Error> {
        Ok(self.0.clone())
    }
}

impl RaftStateMachine<Types> for Machine {
    type SnapshotData = Snapshot;
    type SnapshotBuilder = Builder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<Types>>, StoredMembershipOf<Types>), io::Error> {
        if let Some((meta, _)) = &self.set_aside {
            return Ok((meta.last_log_id, meta.last_membership.clone()));
        }
        Ok((self.kept.applied, self.kept.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: tokio_stream::Stream<Item = Result<EntryResponder<Types>, io::Error>>
            + Unpin
            + openraft::OptionalSend,
    {
        self.ready();
        self.say_kept();
        let mut answers = Vec::new();
        let mut agreed = Vec::new();
        while let Some(next) = entries.next().await {
            let (entry, responder) = next?;
            let at = entry.log_id.index;
            self.flushed
                .wait_for(|flushed| *flushed > at)
                .await
                .map_err(|_| io::Error::other("the log is closed"))?;
            if self.held.is_none()
                && let Some(why) = unappliable(self.applies, &self.kept.state, &entry)
            {
                tracing::error!(at, "this node is held up: {why}");
                self.shared.held.send_replace(Some(why.clone()));
                self.held = Some(why);
            }
            if self.held.is_some() {
                if let Some(responder) = responder {
                    answers.push((responder, Applied { at, outcome: None }));
                }
                continue;
            }
            let (outcome, told, collected, touched) =
                applied_one_noting(&mut self.kept, &self.shared.told, entry)?;
            if let Some(told) = &told {
                self.unpublished.push((told.change.clone(), collected));
            }
            self.touched.push(touched);
            agreed.extend(told);
            self.since_kept += 1;
            if let Some(responder) = responder {
                answers.push((responder, Applied { at, outcome }));
            }
        }
        self.hand_over();
        if self.keeping.is_none()
            && self.store.is_some()
            && self.held.is_none()
            && !self.store_anew
            && !founding(&self.shared.current.borrow().state)
        {
            self.start_keeping()?;
        }
        self.hand();
        for agreed in agreed {
            self.shared.agreed.send(agreed);
        }
        for (responder, applied) in answers {
            responder.send(applied);
        }
        tokio::task::yield_now().await;
        self.ready();
        if self.keeping.is_none()
            && !self.store_anew
            && (self.since_kept >= self.keep_after_entries
                || self.kept_when.elapsed() >= KEEP_AFTER)
            && let Err(error) = self.keep()
        {
            tracing::warn!(%error, "the state could not be kept: the node goes on applying, and its log is kept from its last keep");
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.ready();
        if self.unkept()
            && let Err(error) = self.keep()
        {
            tracing::warn!(%error, "the state could not be kept before a snapshot of it");
        }
        Builder(self.snapshot())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Types>,
        snapshot: Snapshot,
    ) -> Result<(), io::Error> {
        let (state, received) = match snapshot {
            Snapshot::Received(at) => match self.install_received(meta, &at)? {
                Some(state) => (state, true),
                None => return Ok(()),
            },
            Snapshot::Version(state) => {
                let state = Arc::unwrap_or_clone(state);
                if let Err(why) = can_follow(self.applies, crate::rules_of(&state)) {
                    tracing::error!(at = ?meta.last_log_id, "this node is held up: the snapshot it was sent is set aside for a build that can follow it: {why}");
                    self.set_snapshot_aside(meta, state)?;
                    self.shared.held.send_replace(Some(why.clone()));
                    self.held = Some(why);
                    return Ok(());
                }
                (state, false)
            }
        };
        if self.set_aside.is_some() {
            self.forget_aside()?;
        }
        *self.kept = Kept::whole(meta.last_log_id, meta.last_membership.clone(), state);
        self.store_anew = !received;
        self.behind = false;
        match received {
            true => {
                self.kept.touched = Touched::default();
                self.kept_on_disk();
                if self.store.is_some() && self.held.is_none() {
                    self.start_keeping()?;
                }
            }
            false => {
                if let Err(error) = self.keep() {
                    tracing::warn!(%error, at = ?meta.last_log_id, "the snapshot installed could not be kept: the node goes on, and keeps it again");
                }
            }
        }
        self.shared.installed.fetch_add(1, Ordering::AcqRel);
        self.publish();
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<Types, Snapshot>>, io::Error> {
        self.ready();
        if self.unkept()
            && let Err(error) = self.keep()
        {
            tracing::warn!(%error, "the state could not be kept before a snapshot of it: the snapshot is sent from memory");
        }
        Ok(self.kept.applied.is_some().then(|| self.snapshot()))
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        if self.unkept()
            && let Err(error) = self.keep()
        {
            tracing::warn!(%error, "the state could not be kept as the node stops");
        }
        self.shared.stopped.send_replace(true);
    }
}

#[cfg(test)]
mod logged;

#[cfg(test)]
mod agreed_tests;

#[cfg(test)]
mod sixth_tests;

#[cfg(test)]
mod keeping_tests;

#[cfg(test)]
mod versions_tests;

#[cfg(test)]
mod held_tests;

#[cfg(test)]
mod replay_tests;

#[cfg(test)]
mod replaced_tests;

#[cfg(test)]
mod copies_tests;

#[cfg(test)]
mod same_tests;

#[cfg(test)]
mod across_tests;
