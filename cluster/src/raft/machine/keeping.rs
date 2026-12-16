//! Keeps the state in its store of rows on a thread of its own, so that
//! applying never waits for a keep. Applying hands each batch's position,
//! what its changes touched and the version readers were handed with it;
//! the keeper takes what is waiting, lays every waiting hand over the first
//! into one keep, and writes it. Readers are handed a version before it is
//! kept, so they never wait for a keep either; the log is let go of only up
//! to the last keep that is durable.
//!
//! The hands wait in a channel of [`WAITING`] at most. When it is full,
//! applying does not wait: it lays what it hands over what it could not hand
//! the last time, and hands the two as one when the channel has room. What
//! waits is bounded by the rows the changes since the last keep touched,
//! merged by key, never by how many changes there were.

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, TrySendError};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::state::{Keeper, KeptAt, State, Touched};

/// How often a wait for a durable keep looks again whether the keeper's
/// thread still runs: a thread that ended is found within this.
pub(super) const LOOK_AGAIN: Duration = Duration::from_millis(100);

/// How many hands wait for the keeper, at most.
pub(super) const WAITING: usize = 4;

/// How long the keeper waits before it writes again after a keep failed:
/// what that keep held is written with the next, never dropped.
pub(super) const AFTER_A_FAILED_KEEP: Duration = Duration::from_millis(100);

/// How often a keep that fails again in the same words is logged again.
const SAID_AGAIN: Duration = Duration::from_secs(60);
/// How often, at most, the keeper says what its store holds after a keep.
const FIGURED_EVERY: Duration = Duration::from_secs(10);

/// A batch applied: where it ends, what its changes touched, and the
/// version readers were handed with it, shared and never copied for a keep.
pub(super) struct Hand {
    pub(super) at: KeptAt,
    pub(super) touched: Touched,
    pub(super) state: Arc<State>,
}

impl Hand {
    /// This and then `later`, as one keep over both.
    fn then(&mut self, later: Hand) {
        self.touched.then(later.touched);
        self.at = later.at;
        self.state = later.state;
    }
}

/// What the keeper has made durable, and what stops it.
#[derive(Default)]
struct Kept {
    /// The position of the last keep that is durable.
    durable: Option<KeptAt>,
    /// Why the last keep failed, while no keep after it has ended well.
    failed: Option<String>,
    /// Up to which entry the last keep that failed would have kept: a wait
    /// for a later one waits for the keep that holds it.
    failed_up_to: Option<u64>,
    /// How many keeps were tried: a wait says the failure of one tried
    /// after it began, never an older one.
    tried: u64,
    /// Whether the keeper writes nothing for now: for the tests of a keeper
    /// that falls behind.
    stalled: bool,
    /// Whether the keeper ends without writing what it holds: for the tests
    /// of a node killed between applying and keeping.
    killed: bool,
    /// Why the keeper's thread ended, once it has.
    ended: Option<String>,
    /// Whether every keep fails before its write: for the tests of a node
    /// that cannot keep its state.
    #[cfg(test)]
    failing: bool,
    /// Whether the next keep panics in the store: for the tests of a store
    /// that panics.
    #[cfg(test)]
    panicking: bool,
}

struct Shared {
    kept: Mutex<Kept>,
    moved: Condvar,
}

impl Shared {
    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// How far the log may be purged once a keep at `durable` is durable: one
/// past it.
pub(super) fn purge_bound(durable: Option<&KeptAt>) -> u64 {
    durable
        .and_then(|at| at.applied.as_ref())
        .map_or(0, |id| id.index + 1)
}

pub(super) struct Keeping {
    hand: Option<SyncSender<Hand>>,
    /// What applying could not hand while the channel was full, laid over
    /// one another.
    unhanded: Option<Hand>,
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

impl Keeping {
    /// Starts the keeper over `keeper`, whose store stands at `durable`. It
    /// tells the log how far it may be purged through `kept_at`, and only
    /// once a keep is durable.
    pub(super) fn start(
        keeper: Keeper,
        durable: Option<KeptAt>,
        kept_at: Arc<AtomicU64>,
        machine: Arc<super::Shared>,
    ) -> io::Result<Self> {
        kept_at.store(purge_bound(durable.as_ref()), Ordering::Release);
        let shared = Arc::new(Shared {
            kept: Mutex::new(Kept {
                durable,
                ..Kept::default()
            }),
            moved: Condvar::new(),
        });
        let (hand, hands) = std::sync::mpsc::sync_channel(WAITING);
        let keeping = Arc::clone(&shared);
        let thread = std::thread::Builder::new()
            .name(String::from("state-keeper"))
            .spawn(move || keep(keeper, &hands, &keeping, &kept_at, &machine))?;
        Ok(Self {
            hand: Some(hand),
            unhanded: None,
            shared,
            thread: Some(thread),
        })
    }

    /// Hands a batch applied to the keeper without waiting: laid over what
    /// could not be handed before, and kept back again when the channel is
    /// full.
    pub(super) fn hand(&mut self, hand: Hand) {
        let hand = match self.unhanded.take() {
            Some(mut unhanded) => {
                unhanded.then(hand);
                unhanded
            }
            None => hand,
        };
        let Some(sender) = &self.hand else {
            self.unhanded = Some(hand);
            return;
        };
        match sender.try_send(hand) {
            Ok(()) => {}
            Err(TrySendError::Full(hand)) => self.unhanded = Some(hand),
            Err(TrySendError::Disconnected(hand)) => {
                tracing::error!("the state's keeper is gone: what is applied is no longer kept");
                self.hand = None;
                self.unhanded = Some(hand);
            }
        }
    }

    /// Hands what applying kept back, waiting for room if it must: before a
    /// snapshot, a snapshot installed and a stop, never in applying.
    fn flush(&mut self) {
        if let (Some(sender), Some(hand)) = (&self.hand, self.unhanded.take())
            && let Err(failed) = sender.send(hand)
        {
            self.unhanded = Some(failed.0);
        }
    }

    /// Hands what waits and waits until a keep at `at` or later is durable;
    /// an error when the keeper is gone, or when a keep failed and none
    /// after it ended well.
    pub(super) fn kept(&mut self, at: &KeptAt) -> io::Result<()> {
        self.flush();
        if self.hand.is_none() {
            return Err(io::Error::other(
                "the state's keeper is gone: what is applied is no longer kept",
            ));
        }
        let index = |kept: Option<&KeptAt>| {
            kept.and_then(|kept| kept.applied.as_ref())
                .map(|id| id.index)
        };
        let wanted = index(Some(at));
        let mut kept = self.shared.kept();
        let since = kept.tried;
        while index(kept.durable.as_ref()) < wanted {
            if let Some(failed) = &kept.failed
                && kept.failed_up_to >= wanted
                && kept.tried > since
            {
                return Err(io::Error::other(failed.clone()));
            }
            if let Some(ended) = &kept.ended {
                return Err(io::Error::other(ended.clone()));
            }
            if self.thread.as_ref().is_none_or(JoinHandle::is_finished) {
                drop(kept);
                return Err(io::Error::other(self.ended()));
            }
            kept = self
                .shared
                .moved
                .wait_timeout(kept, LOOK_AGAIN)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        Ok(())
    }

    /// Why what is applied is not kept now, in words: the last keep failed
    /// and none after it ended well, or the keeper's thread has ended.
    pub(super) fn trouble(&mut self) -> Option<String> {
        {
            let kept = self.shared.kept();
            if let Some(why) = kept.failed.as_ref().or(kept.ended.as_ref()) {
                return Some(why.clone());
            }
        }
        if self.hand.is_none() {
            return Some(String::from(
                "the state's keeper is gone: what is applied is no longer kept",
            ));
        }
        self.thread
            .as_ref()
            .is_none_or(JoinHandle::is_finished)
            .then(|| self.ended())
    }

    /// Whether the keeper's thread still runs, with applying's hold on it.
    pub(super) fn running(&self) -> bool {
        self.hand.is_some()
            && self
                .thread
                .as_ref()
                .is_some_and(|thread| !thread.is_finished())
            && self.shared.kept().ended.is_none()
    }

    /// Why the keeper's thread ended, in words, once it has: what it said
    /// as it ended, else its panic's.
    fn ended(&mut self) -> String {
        let said = self.shared.kept().ended.clone();
        if let Some(ended) = said {
            return ended;
        }
        let said = match self.thread.take().map(JoinHandle::join) {
            Some(Err(panic)) => format!(": it panicked: {}", panicked(panic.as_ref())),
            _ => String::new(),
        };
        let ended = format!(
            "the state's keeper ended before a keep was durable{said}: what is applied is no longer kept"
        );
        tracing::error!("{ended}");
        self.shared.kept().ended = Some(ended.clone());
        ended
    }

    /// The position of the last keep that is durable.
    #[cfg(test)]
    pub(super) fn durable(&self) -> Option<KeptAt> {
        self.shared.kept().durable.clone()
    }

    /// Stops the keeper writing until [`Keeping::go_on`]: for the tests of
    /// a keeper that falls behind.
    #[cfg(test)]
    pub(super) fn stall(&self) {
        self.shared.kept().stalled = true;
    }

    #[cfg(test)]
    pub(super) fn go_on(&self) {
        self.shared.kept().stalled = false;
        self.shared.moved.notify_all();
    }

    /// Makes every keep fail before its write, or no longer: for the tests
    /// of a node that cannot keep its state.
    #[cfg(test)]
    pub(super) fn fail(&self, failing: bool) {
        self.shared.kept().failing = failing;
        self.shared.moved.notify_all();
    }

    /// Makes the next keep panic in the store, as a store whose lock is
    /// poisoned would.
    #[cfg(test)]
    pub(super) fn panic_next(&self) {
        self.shared.kept().panicking = true;
    }

    /// Ends the keeper without writing what it holds or what applying held
    /// back, as a node killed between applying and keeping would.
    #[cfg(test)]
    pub(super) fn kill(&mut self) {
        self.unhanded = None;
        self.hand = None;
        self.shared.kept().killed = true;
        self.shared.moved.notify_all();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }

    /// Whether applying holds back a hand the channel had no room for.
    #[cfg(test)]
    pub(super) fn holds_back(&self) -> bool {
        self.unhanded.is_some()
    }

    /// Writes what was handed and ends the thread.
    pub(super) fn stop(&mut self) {
        self.flush();
        self.hand = None;
        self.go_on_for_good();
        if let Some(thread) = self.thread.take()
            && let Err(panic) = thread.join()
        {
            tracing::error!(
                "the state's keeper ended in a panic: {}",
                panicked(panic.as_ref())
            );
        }
    }

    fn go_on_for_good(&self) {
        self.shared.kept().stalled = false;
        self.shared.moved.notify_all();
    }
}

impl Drop for Keeping {
    fn drop(&mut self) {
        self.stop();
    }
}

/// What a panic said, in words.
fn panicked(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|said| (*said).to_owned()))
        .unwrap_or_else(|| String::from("it said nothing"))
}

/// Says, as the keeper's thread ends, whatever ends it, why: in the log,
/// and to whoever waits for a keep.
struct Ending<'a> {
    shared: &'a Shared,
    machine: &'a super::Shared,
    why: Option<String>,
    /// Whether it ends for trouble: then the node says so.
    trouble: bool,
}

impl Drop for Ending<'_> {
    fn drop(&mut self) {
        let ended = match &self.why {
            Some(why) => format!("the state's keeper ended: {why}"),
            None => String::from(
                "the state's keeper ended in a panic: what is applied is no longer kept",
            ),
        };
        let trouble = self.trouble || self.why.is_none();
        match trouble {
            true => tracing::error!("{ended}"),
            false => tracing::info!("{ended}"),
        }
        let mut kept = self.shared.kept();
        if trouble || kept.failed.is_some() {
            kept.ended = Some(ended.clone());
        }
        drop(kept);
        self.shared.moved.notify_all();
        if trouble {
            self.machine.say_unkept(Some(ended));
        }
    }
}

/// The keeper's thread: takes a hand, lays every hand waiting over it, and
/// writes them as one keep, until applying lets go of the channel. A keep
/// that fails, in words or in a panic of the store, is written again with
/// what comes after it; once applying has let go, a keep that fails is the
/// last tried. Its end is logged, whatever ends it.
fn keep(
    mut keeper: Keeper,
    hands: &Receiver<Hand>,
    shared: &Shared,
    kept_at: &AtomicU64,
    machine: &super::Shared,
) {
    let mut ending = Ending {
        shared,
        machine,
        why: None,
        trouble: false,
    };
    let mut writing: Option<Hand> = None;
    let mut said = Instant::now();
    let mut figured: Option<Instant> = None;
    loop {
        let mut hand = match writing.take() {
            Some(hand) => hand,
            None => match hands.recv() {
                Ok(hand) => hand,
                Err(_) => {
                    ending.why = Some(String::from(
                        "applying let go of it, with every keep handed written",
                    ));
                    return;
                }
            },
        };
        let mut let_go = merged(&mut hand, hands);
        {
            let mut kept = shared.kept();
            while kept.stalled && !kept.killed {
                kept = shared
                    .moved
                    .wait(kept)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            if kept.killed {
                ending.why = Some(String::from("killed, for a test"));
                return;
            }
        }
        let_go |= merged(&mut hand, hands);
        match kept_once(&mut keeper, &hand, shared) {
            Once::Panicked(why) => {
                tracing::error!(at = ?hand.at.applied, "the store panicked in a keep: this keeper ends, and the node keeps its state whole into the store opened anew: {why}");
                ending.why = Some(format!("the store panicked in a keep: {why}"));
                ending.trouble = true;
                return;
            }
            Once::Kept => {
                machine.say_unkept(None);
                if figured.is_none_or(|figured| figured.elapsed() >= FIGURED_EVERY) {
                    machine.say_rows_store(keeper.store());
                    figured = Some(Instant::now());
                }
                if let Err(error) = keeper.check(&hand.at, &hand.state) {
                    tracing::warn!(%error, at = ?hand.at.applied, "a part of the store could not be checked after its keep");
                }
                kept_at.store(purge_bound(Some(&hand.at)), Ordering::Release);
                let mut kept = shared.kept();
                kept.durable = Some(hand.at);
                kept.tried += 1;
                kept.failed = None;
                drop(kept);
                shared.moved.notify_all();
            }
            Once::Failed(error) => {
                let why = error.to_string();
                machine.say_unkept(Some(why.clone()));
                let again = shared.kept().failed.as_ref() == Some(&why);
                if !again || said.elapsed() >= SAID_AGAIN {
                    tracing::error!(%error, at = ?hand.at.applied, "the state could not be kept; it is written again every {AFTER_A_FAILED_KEEP:?} with what comes after it, while applying goes on");
                    said = Instant::now();
                }
                let mut kept = shared.kept();
                kept.failed = Some(why);
                kept.failed_up_to = hand.at.applied.as_ref().map(|id| id.index);
                kept.tried += 1;
                drop(kept);
                shared.moved.notify_all();
                if let_go {
                    tracing::error!(at = ?hand.at.applied, "the state's keeper stops with its last keep failed: the node starts again from the keep before and replays the log after it");
                    ending.why = Some(String::from(
                        "its last keep failed as applying let go of it: the node starts again from the keep before and replays the log after it",
                    ));
                    return;
                }
                writing = Some(hand);
                std::thread::sleep(AFTER_A_FAILED_KEEP);
            }
        }
    }
}

/// What one keep came to.
enum Once {
    Kept,
    /// The keep failed, in words: what it held is written with the next.
    Failed(io::Error),
    /// The store panicked: this keeper ends, since a store that panicked
    /// may panic again on every write, and the node opens it anew.
    Panicked(String),
}

/// One keep of `hand`, a panic of the store's caught.
fn kept_once(keeper: &mut Keeper, hand: &Hand, shared: &Shared) -> Once {
    #[cfg(test)]
    {
        let (panicking, failing) = {
            let mut kept = shared.kept();
            (std::mem::take(&mut kept.panicking), kept.failing)
        };
        if panicking {
            let caught = std::panic::catch_unwind(|| panic!("the store panics, for a test"));
            let Err(panic) = caught;
            return Once::Panicked(panicked(panic.as_ref()));
        }
        if failing {
            return Once::Failed(io::Error::other("the keep fails, for a test"));
        }
    }
    #[cfg(not(test))]
    let _ = shared;
    let kept = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        keeper.keep(&hand.at, &hand.touched, &hand.state)
    }));
    match kept {
        Ok(Ok(_)) => Once::Kept,
        Ok(Err(error)) => Once::Failed(error),
        Err(panic) => Once::Panicked(panicked(panic.as_ref())),
    }
}

/// Lays every hand waiting over `hand`; whether applying has let go of the
/// channel.
fn merged(hand: &mut Hand, hands: &Receiver<Hand>) -> bool {
    loop {
        match hands.try_recv() {
            Ok(more) => hand.then(more),
            Err(TryRecvError::Empty) => return false,
            Err(TryRecvError::Disconnected) => return true,
        }
    }
}
