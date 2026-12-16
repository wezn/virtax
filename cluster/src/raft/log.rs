use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};
use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::{LogState, OptionalSend, RaftLogReader};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::watch;

use super::{Types, io};

const VOTE: &str = "vote";
const COMMITTED: &str = "committed";
const PURGED: &str = "purged";
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);
const REOPENING: Duration = Duration::from_millis(100);

#[derive(Clone)]
struct Opened {
    database: Database,
    entries: Keyspace,
    meta: Keyspace,
    /// The journal it was opened to keep, [`JOURNAL`] but in a measurement.
    journal: u64,
}

/// How much of the log's blocks read back from disk the log keeps in memory:
/// the entries a learner that lags is sent are read once, in order.
const CACHE: u64 = 8 << 20;
/// How large the entries written since the last flush may grow in memory
/// before they are flushed to disk. Kept with a keyspace when it is made:
/// a log made before keeps the size it was made with.
const MEMTABLE: u64 = 8 << 20;
/// How much journal the log keeps on disk before fjall flushes the partitions
/// that still hold the oldest journal file, so that it can be let go. It is
/// fjall's least, and the length fjall gives each journal file at once: the
/// log holds the file being written and, until that flush, the one before it.
/// Without it the meta partition, whose few small writes rarely fill a
/// memtable, holds every journal file until fjall's default of 512 MiB, and
/// an open replays all of them. Not kept on disk: an older build opens the
/// same log.
const JOURNAL: u64 = 64 << 20;

/// How long fjall makes a journal file before it starts the next, at the
/// first flush after: the journal is the file being written and those
/// sealed before it.
const JOURNAL_FILE: u64 = 64 << 20;

/// How long a write waits, at most, for the flush that brings the journal
/// back under its bound. A flush writes one memtable of each partition
/// ([`MEMTABLE`]), so it ends long before; past this the write goes on and
/// says so, and the next write waits again.
const JOURNAL_WAIT: Duration = Duration::from_secs(10);

impl Opened {
    fn open(at: &Path) -> io::Result<Self> {
        Self::open_with(at, JOURNAL)
    }

    fn open_with(at: &Path, journal: u64) -> io::Result<Self> {
        super::made::whole(at, |making| Self::found(making, journal).map(drop))?;
        Self::found(at, journal)
    }

    fn found(at: &Path, journal: u64) -> io::Result<Self> {
        let database = Database::builder(at)
            .cache_size(CACHE)
            .max_journaling_size(journal)
            .open()
            .map_err(io)?;
        let made = || KeyspaceCreateOptions::default().max_memtable_size(MEMTABLE);
        let entries = database.keyspace("entries", made).map_err(io)?;
        let meta = database.keyspace("meta", made).map_err(io)?;
        Ok(Self {
            database,
            entries,
            meta,
            journal,
        })
    }
}

#[derive(Clone, Copy)]
enum Space {
    Entries,
    Meta,
}

enum Change {
    Insert(Space, Vec<u8>, Vec<u8>),
    Remove(Space, Vec<u8>),
}

impl Opened {
    fn space(&self, space: Space) -> &Keyspace {
        match space {
            Space::Entries => &self.entries,
            Space::Meta => &self.meta,
        }
    }
}

/// The log's store as it stands, opened anew or not, for its figures: held
/// weakly, so that it never keeps a log open that its node has let go of.
#[derive(Clone)]
pub(crate) struct Figured(std::sync::Weak<RwLock<Option<Opened>>>);

impl Figured {
    /// What the log's store holds now; none while it is not open, or once
    /// its node has let it go.
    pub(crate) fn store(&self) -> Option<crate::figures::Store> {
        let log = self.0.upgrade()?;
        let opened = log.read().ok()?;
        opened
            .as_ref()
            .map(|opened| crate::figures::Store::of(&opened.database))
    }
}

#[derive(Clone)]
pub struct Log {
    at: PathBuf,
    opened: Arc<RwLock<Option<Opened>>>,
    waiting: Arc<AtomicBool>,
    /// One past the index of the last entry written to disk, 0 when none is.
    flushed: Arc<watch::Sender<u64>>,
    /// One past the index of the last entry the kept state has applied, 0
    /// when nothing is kept: the log is never purged past it.
    kept: Arc<AtomicU64>,
    /// The rules of the state this node has applied, as the state machine
    /// tells them: from rules 3 on, entries are written compact.
    rules: Arc<AtomicU32>,
    /// Whether this run of the node has said that it writes entries compact.
    compact_said: Arc<AtomicBool>,
}

fn after(index: u64) -> u64 {
    index.saturating_add(1)
}

impl Log {
    /// A handle on the log's store, for its figures.
    pub(crate) fn figured(&self) -> Figured {
        Figured(Arc::downgrade(&self.opened))
    }

    pub fn open(at: &Path) -> io::Result<Self> {
        Self::open_with(at, JOURNAL)
    }

    fn open_with(at: &Path, journal: u64) -> io::Result<Self> {
        let opened = Opened::open_with(at, journal)?;
        let last = last_in(&opened)?;
        Ok(Self {
            at: at.to_owned(),
            opened: Arc::new(RwLock::new(Some(opened))),
            waiting: Arc::new(AtomicBool::new(false)),
            flushed: Arc::new(watch::Sender::new(last.map_or(0, |id| after(id.index)))),
            kept: Arc::new(AtomicU64::new(0)),
            rules: Arc::new(AtomicU32::new(0)),
            compact_said: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Where the state machine tells the rules of the state it applied.
    pub(crate) fn rules(&self) -> Arc<AtomicU32> {
        Arc::clone(&self.rules)
    }

    /// Follows how far the log is written to disk.
    pub(crate) fn flushed(&self) -> watch::Receiver<u64> {
        self.flushed.subscribe()
    }

    /// Where the state machine tells the last position it kept.
    pub(crate) fn kept(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.kept)
    }

    pub fn waiting_for_room(&self) -> bool {
        self.waiting.load(Ordering::Relaxed)
    }

    async fn current(&self) -> Opened {
        loop {
            let opened = self
                .opened
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if let Some(opened) = opened {
                return opened;
            }
            tokio::time::sleep(REOPENING).await;
        }
    }

    fn reopen(&self) -> Result<(), String> {
        let mut opened = self
            .opened
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *opened = None;
        let reopened = Opened::open(&self.at).map_err(|error| error.to_string())?;
        *opened = Some(reopened);
        Ok(())
    }

    async fn written(&self, what: &'static str, changes: &[Change]) -> io::Result<()> {
        let mut pause = FIRST_PAUSE;
        loop {
            let opened = self.current().await;
            let mut batch = opened
                .database
                .batch()
                .durability(Some(PersistMode::SyncAll));
            for change in changes {
                match change {
                    Change::Insert(space, key, value) => {
                        batch.insert(opened.space(*space), key.as_slice(), value.as_slice());
                    }
                    Change::Remove(space, key) => {
                        batch.remove(opened.space(*space), key.as_slice())
                    }
                }
            }
            let failed = match batch.commit() {
                Ok(_) => {
                    if self.waiting.swap(false, Ordering::Relaxed) {
                        tracing::info!(at = %self.at.display(), what, "the cluster's log is written again");
                    }
                    return self.held_to_its_bound(&opened).await;
                }
                Err(error) => error.to_string(),
            };
            drop(opened);
            if self.waiting.swap(true, Ordering::Relaxed) {
                tracing::warn!(at = %self.at.display(), what, %failed, seconds = pause.as_secs(), "still waiting for room to write the cluster's log");
            } else {
                tracing::error!(at = %self.at.display(), what, %failed, "the cluster's log could not be written: the node waits, and tries again once its disk has room");
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(LONGEST_PAUSE);
            if let Err(error) = self.reopen() {
                tracing::warn!(at = %self.at.display(), %error, "the cluster's log does not open yet");
            }
        }
    }

    /// Holds the journal to its bound whatever the writer's speed. fjall
    /// flushes what holds the oldest journal file once the journal passes
    /// its bound, but on its own threads and without holding a writer back,
    /// so a writer faster than those flushes outruns the bound. So after a
    /// write that leaves the journal past its bound and the file being
    /// written, the writer seals the memtables of both partitions and waits
    /// for their flush, after which fjall lets the journal files they held
    /// go: the journal passes that by one write at most. The wait is bounded
    /// by [`JOURNAL_WAIT`]; below the bound a write only reads the
    /// journal's size.
    async fn held_to_its_bound(&self, opened: &Opened) -> io::Result<()> {
        let most = opened.journal.saturating_add(JOURNAL_FILE);
        if opened.database.journal_disk_space().map_err(io)? <= most {
            return Ok(());
        }
        let (entries, meta) = (opened.entries.clone(), opened.meta.clone());
        let flushed = tokio::task::spawn_blocking(move || {
            entries.rotate_memtable_and_wait()?;
            meta.rotate_memtable_and_wait()
        });
        match tokio::time::timeout(JOURNAL_WAIT, flushed).await {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(error))) => Err(io(error)),
            Ok(Err(error)) => Err(io(error)),
            Err(_) => {
                tracing::warn!(at = %self.at.display(), seconds = JOURNAL_WAIT.as_secs(), "the cluster's log goes on writing before the flush that brings its journal under its bound has ended");
                Ok(())
            }
        }
    }

    async fn read<T: DeserializeOwned>(&self, key: &str) -> io::Result<Option<T>> {
        self.current()
            .await
            .meta
            .get(key)
            .map_err(io)?
            .map(|value| serde_json::from_slice(&value).map_err(io))
            .transpose()
    }

    async fn write<T: Serialize>(&self, key: &str, value: &T) -> io::Result<()> {
        let value = serde_json::to_vec(value).map_err(io)?;
        self.written(
            "a vote or a commit",
            &[Change::Insert(Space::Meta, key.as_bytes().to_vec(), value)],
        )
        .await
    }

    async fn last(&self) -> io::Result<Option<LogIdOf<Types>>> {
        last_in(&self.current().await)
    }

    async fn at(&self, index: u64) -> io::Result<Option<LogIdOf<Types>>> {
        self.current()
            .await
            .entries
            .get(index.to_be_bytes())
            .map_err(io)?
            .map(|value| super::entry::decode(&value).map(|entry| entry.log_id))
            .transpose()
    }

    /// What a purge up to `asked` may go to: never past the last entry the
    /// kept state has applied, since only the log brings a node from its kept
    /// state to what it had applied.
    async fn held_back(&self, asked: LogIdOf<Types>) -> io::Result<Option<LogIdOf<Types>>> {
        let kept = self.kept.load(Ordering::Acquire);
        if after(asked.index) <= kept {
            return Ok(Some(asked));
        }
        tracing::warn!(
            asked = asked.index,
            kept = kept.checked_sub(1),
            "a purge of the log past the kept state is held back to it"
        );
        match kept.checked_sub(1) {
            Some(index) => self.at(index).await,
            None => Ok(None),
        }
    }
}

fn last_in(opened: &Opened) -> io::Result<Option<LogIdOf<Types>>> {
    opened
        .entries
        .last_key_value()
        .map(|guard| {
            let value = guard.value().map_err(io)?;
            super::entry::decode(&value).map(|entry| entry.log_id)
        })
        .transpose()
}

impl RaftLogReader<Types> for Log {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<Types>>, io::Error> {
        let from = match range.start_bound() {
            std::ops::Bound::Included(at) => *at,
            std::ops::Bound::Excluded(at) => at.saturating_add(1),
            std::ops::Bound::Unbounded => 0,
        };
        self.current()
            .await
            .entries
            .range(from.to_be_bytes()..)
            .map(|guard| {
                let value = guard.value().map_err(io)?;
                super::entry::decode(&value)
            })
            .take_while(|entry| {
                entry
                    .as_ref()
                    .map_or(true, |entry| range.contains(&entry.log_id.index))
            })
            .collect()
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<Types>>, io::Error> {
        self.read(VOTE).await
    }
}

impl RaftLogStorage<Types> for Log {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<Types>, io::Error> {
        let last_purged_log_id = self.read(PURGED).await?;
        let last_log_id = self.last().await?.or(last_purged_log_id);
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<Types>) -> Result<(), io::Error> {
        self.write(VOTE, vote).await
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<Types>>) -> Result<(), io::Error> {
        self.write(COMMITTED, &committed).await
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<Types>>, io::Error> {
        let saved = self
            .read::<Option<LogIdOf<Types>>>(COMMITTED)
            .await?
            .flatten();
        let held = self.last().await?.or(self.read(PURGED).await?);
        Ok(match (saved, held) {
            (Some(saved), Some(held)) if saved.index > held.index => Some(held),
            (Some(_), None) => None,
            (saved, _) => saved,
        })
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<Types>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<Types>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut last = None;
        let mut first = None;
        let compact = self.rules.load(Ordering::Acquire) >= super::entry::COMPACT_RULES;
        let changes = entries
            .into_iter()
            .map(|entry| {
                first.get_or_insert(entry.log_id.index);
                last = Some(entry.log_id.index);
                Ok(Change::Insert(
                    Space::Entries,
                    entry.log_id.index.to_be_bytes().to_vec(),
                    super::entry::encode(&entry, compact)?,
                ))
            })
            .collect::<io::Result<Vec<_>>>()?;
        self.written("entries", &changes).await?;
        if compact
            && let Some(first) = first
            && !self.compact_said.swap(true, Ordering::Relaxed)
        {
            tracing::info!(
                from = first,
                "this node keeps the cluster's changes in its log compact from this entry on, as rules 3 have it"
            );
        }
        if let Some(last) = last {
            self.flushed.send_if_modified(|flushed| {
                let moved = after(last) > *flushed;
                if moved {
                    *flushed = after(last);
                }
                moved
            });
        }
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<Types>>,
    ) -> Result<(), io::Error> {
        let from = last_log_id.map_or(0, |id| id.index.saturating_add(1));
        let entries = self.current().await.entries;
        let changes = entries
            .range(from.to_be_bytes()..)
            .map(|guard| {
                Ok(Change::Remove(
                    Space::Entries,
                    guard.key().map_err(io)?.to_vec(),
                ))
            })
            .collect::<io::Result<Vec<_>>>()?;
        drop(entries);
        self.written("a truncation", &changes).await?;
        self.flushed.send_if_modified(|flushed| {
            let lowered = *flushed > from;
            if lowered {
                *flushed = from;
            }
            lowered
        });
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<Types>) -> Result<(), io::Error> {
        let Some(log_id) = self.held_back(log_id).await? else {
            return Ok(());
        };
        let opened = self.current().await;
        let mut changes = vec![Change::Insert(
            Space::Meta,
            PURGED.as_bytes().to_vec(),
            serde_json::to_vec(&log_id).map_err(io)?,
        )];
        for guard in opened.entries.range(..=log_id.index.to_be_bytes()) {
            changes.push(Change::Remove(
                Space::Entries,
                guard.key().map_err(io)?.to_vec(),
            ));
        }
        drop(opened);
        self.written("a purge", &changes).await
    }
}

#[cfg(test)]
mod kept_tests;

#[cfg(test)]
mod journal_tests;

#[cfg(test)]
mod tests {
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::{Change, Log, Space};

    const CHILD: &str = "VIRTAX_LOG_FULL_CHILD";

    fn file_size_limit(bytes: libc::rlim_t) {
        let limit = libc::rlimit {
            rlim_cur: bytes,
            rlim_max: libc::RLIM_INFINITY,
        };
        // SAFETY: setrlimit reads one rlimit that lives across the call.
        let set = unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &raw const limit) };
        assert_eq!(set, 0, "setrlimit: {}", std::io::Error::last_os_error());
    }

    #[test]
    #[ignore = "run by a_write_that_fails_waits_for_room_and_then_goes_on, in a process of its own"]
    fn child_whose_files_cannot_grow_for_a_while() {
        let Some(directory) = std::env::var_os(CHILD) else {
            return;
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            // SAFETY: ignoring SIGXFSZ only makes a write past the limit fail with EFBIG.
            unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
            let log = Log::open(std::path::Path::new(&directory)).expect("the log opens");
            let seen_waiting = Arc::new(AtomicBool::new(false));
            let watched = log.clone();
            let seen = seen_waiting.clone();
            let room = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                seen.store(watched.waiting_for_room(), Ordering::Relaxed);
                file_size_limit(libc::RLIM_INFINITY);
            });
            file_size_limit(64 * 1024);
            let mut state = 0x9e37_79b9_7f4a_7c15_u64;
            let value: Vec<u8> = (0..1024 * 1024)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state.to_le_bytes()[0]
                })
                .collect();
            log.written(
                "a test",
                &[Change::Insert(Space::Meta, b"big".to_vec(), value.clone())],
            )
            .await
            .expect("written once there is room");
            room.await.expect("the room task");
            assert!(
                seen_waiting.load(Ordering::Relaxed),
                "the log said it was waiting for room"
            );
            assert!(!log.waiting_for_room(), "the log no longer waits");
            let read = log
                .current()
                .await
                .meta
                .get("big")
                .expect("read")
                .expect("there");
            assert_eq!(read.as_ref(), value.as_slice());
        });
    }

    #[test]
    fn a_write_that_fails_waits_for_room_and_then_goes_on() {
        let directory = tempfile::tempdir().expect("a directory");
        let ended = Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                "raft::log::tests::child_whose_files_cannot_grow_for_a_while",
                "--ignored",
                "--test-threads=1",
                "--nocapture",
            ])
            .env(CHILD, directory.path())
            .output()
            .expect("the child runs");
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&ended.stdout),
            String::from_utf8_lossy(&ended.stderr)
        );
        assert!(ended.status.success(), "{said}");
        assert!(said.contains("1 passed"), "{said}");
    }
}
