//! A file this worker reads again when it starts, replaced whole: written
//! beside itself as `.new` and renamed over it, so that a reader finds the
//! old file or the new one. Synced, the bytes reach the disk before the
//! rename and the rename before the next write, so that a host that loses
//! its power comes back with one of the two, never an empty or a cut file.
//! Inside a move's held-still window a sync would hold the guest still for
//! longer: a write there is not synced, and the files are synced as the
//! window ends.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keeping {
    Synced,
    InHeldStill,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Edge {
    Starts,
    Ends,
}

pub trait Steps: Send + Sync {
    fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()>;
    fn sync(&self, path: &Path) -> std::io::Result<()>;
    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()>;
    fn remove(&self, path: &Path) -> std::io::Result<()>;
    fn held_still(&self, _edge: Edge) {}
}

pub struct Disk;

impl Steps for Disk {
    fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        std::fs::write(path, bytes)
    }

    fn sync(&self, path: &Path) -> std::io::Result<()> {
        std::fs::File::open(path)?.sync_all()
    }

    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        std::fs::rename(from, to)
    }

    fn remove(&self, path: &Path) -> std::io::Result<()> {
        match std::fs::remove_file(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            done => done,
        }
    }
}

/// Why a file was not kept as asked.
#[derive(Debug)]
pub enum NotKept {
    /// Written aside, synced or renamed in vain: the file stays as it was.
    Unchanged(std::io::Error),
    /// The file is replaced or removed, but its directory is not synced: a
    /// power loss may undo it.
    NotOnDisk(std::io::Error),
}

impl std::fmt::Display for NotKept {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unchanged(error) => write!(formatter, "it stays as it was: {error}"),
            Self::NotOnDisk(error) => write!(
                formatter,
                "it is replaced, but its directory is not synced, so it may not survive a power loss: {error}"
            ),
        }
    }
}

pub fn replace(
    steps: &dyn Steps,
    path: &Path,
    bytes: &[u8],
    keeping: Keeping,
) -> Result<(), NotKept> {
    let temporary = PathBuf::from(format!("{}.new", path.display()));
    steps.write(&temporary, bytes).map_err(NotKept::Unchanged)?;
    match keeping {
        Keeping::Synced => {
            steps.sync(&temporary).map_err(NotKept::Unchanged)?;
            steps.rename(&temporary, path).map_err(NotKept::Unchanged)?;
            steps.sync(directory_of(path)).map_err(NotKept::NotOnDisk)
        }
        Keeping::InHeldStill => steps.rename(&temporary, path).map_err(NotKept::Unchanged),
    }
}

pub fn remove(steps: &dyn Steps, path: &Path, keeping: Keeping) -> Result<(), NotKept> {
    steps.remove(path).map_err(NotKept::Unchanged)?;
    match keeping {
        Keeping::Synced => steps.sync(directory_of(path)).map_err(NotKept::NotOnDisk),
        Keeping::InHeldStill => Ok(()),
    }
}

/// Syncs `file` if it is there, then its directory: what was written of it
/// unsynced is then on disk.
fn settle(steps: &dyn Steps, file: &Path) -> std::io::Result<()> {
    if file.exists() {
        steps.sync(file)?;
    }
    steps.sync(directory_of(file))
}

fn directory_of(path: &Path) -> &Path {
    match path.parent() {
        Some(directory) if !directory.as_os_str().is_empty() => directory,
        _ => Path::new("."),
    }
}

/// What a file is to become: its bytes, or gone.
pub enum Content {
    Bytes(Vec<u8>),
    Gone,
}

struct Pending {
    generation: u64,
    content: Content,
    keeping: Keeping,
}

#[derive(Default)]
struct Turn {
    pending: Option<Pending>,
    /// The newest generation written, or tried.
    written: u64,
    /// The newest generation a writer has taken to write, written or not
    /// yet: what a settle waits for.
    taken: u64,
    /// The newest generation synced, or tried.
    synced: u64,
    /// The newest generation a caller waits to see synced.
    wanted: u64,
    /// Whether a caller writes the file now: one at a time.
    busy: bool,
}

enum Work {
    Write(Pending),
    Settle(u64),
}

/// One file the worker reads again when it starts, written by one caller at
/// a time and never under the guard of the state it is made from: each
/// state is given a generation under that guard, and the newest generation
/// is always the one put in place last. A write in a held-still window
/// neither waits nor syncs; a synced one returns once its state, or a later
/// one, is on disk.
pub struct Kept {
    path: PathBuf,
    what: &'static str,
    generations: AtomicU64,
    turn: Mutex<Turn>,
    turned: Condvar,
}

impl Kept {
    pub fn new(path: PathBuf, what: &'static str) -> Self {
        Self {
            path,
            what,
            generations: AtomicU64::new(0),
            turn: Mutex::new(Turn::default()),
            turned: Condvar::new(),
        }
    }

    /// The next state's generation: taken under the guard of the state its
    /// bytes are made from, so that a later state has a higher one.
    pub fn generation(&self) -> u64 {
        self.generations.fetch_add(1, Ordering::AcqRel) + 1
    }

    fn turn(&self) -> MutexGuard<'_, Turn> {
        self.turn.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn keep(&self, steps: &dyn Steps, generation: u64, content: Content, keeping: Keeping) {
        let mut turn = self.turn();
        if keeping == Keeping::Synced {
            turn.wanted = turn.wanted.max(generation);
        }
        let superseded = turn.written >= generation
            || turn
                .pending
                .as_ref()
                .is_some_and(|later| later.generation > generation);
        if !superseded {
            turn.pending = Some(Pending {
                generation,
                content,
                keeping,
            });
        }
        match keeping {
            Keeping::InHeldStill => {
                if !turn.busy {
                    turn.busy = true;
                    drop(turn);
                    self.write(steps, Keeping::InHeldStill);
                }
            }
            Keeping::Synced => self.until_synced(turn, steps, generation),
        }
    }

    /// Everything kept of the file so far is on disk once this returns, or
    /// a writer failed: a write that went wrong, or a writer that panicked,
    /// leaves the file as it was, and this returns without it.
    pub fn settle(&self, steps: &dyn Steps) {
        let mut turn = self.turn();
        let newest = turn
            .pending
            .as_ref()
            .map_or(turn.written, |pending| pending.generation.max(turn.written))
            .max(turn.taken);
        turn.wanted = turn.wanted.max(newest);
        self.until_synced(turn, steps, newest);
    }

    fn until_synced<'a>(
        &'a self,
        mut turn: MutexGuard<'a, Turn>,
        steps: &dyn Steps,
        generation: u64,
    ) {
        loop {
            if turn.synced >= generation {
                return;
            }
            if turn.busy {
                turn = self
                    .turned
                    .wait(turn)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            }
            turn.busy = true;
            drop(turn);
            self.write(steps, Keeping::Synced);
            turn = self.turn();
        }
    }

    /// Writes what is pending, newest last, until nothing is left that this
    /// writer may do: one that may not sync leaves a synced write to the
    /// caller that waits for it.
    fn write(&self, steps: &dyn Steps, may: Keeping) {
        let _writing = Writing { kept: self };
        loop {
            let work = {
                let mut turn = self.turn();
                let pending_keeping = turn.pending.as_ref().map(|pending| pending.keeping);
                match (pending_keeping, may) {
                    (Some(Keeping::InHeldStill), _) | (Some(Keeping::Synced), Keeping::Synced) => {
                        let work = turn.pending.take();
                        if let Some(taken) = &work {
                            turn.taken = turn.taken.max(taken.generation);
                        }
                        work.map(Work::Write)
                    }
                    (None, Keeping::Synced)
                        if turn.wanted > turn.synced && turn.written > turn.synced =>
                    {
                        Some(Work::Settle(turn.written))
                    }
                    (None, Keeping::Synced) if turn.wanted > turn.synced => {
                        turn.synced = turn.wanted;
                        None
                    }
                    _ => None,
                }
            };
            let Some(work) = work else {
                return;
            };
            let (written, synced) = match work {
                Work::Write(Pending {
                    generation,
                    content,
                    keeping,
                }) => {
                    if let Some(directory) = self.path.parent()
                        && let Err(error) = std::fs::create_dir_all(directory)
                    {
                        tracing::error!(path = %self.path.display(), "{} is not kept: its directory cannot be made: {error}", self.what);
                    }
                    let kept = match &content {
                        Content::Bytes(bytes) => replace(steps, &self.path, bytes, keeping),
                        Content::Gone => remove(steps, &self.path, keeping),
                    };
                    if let Err(error) = kept {
                        tracing::error!(path = %self.path.display(), "{} is not kept as asked: {error}", self.what);
                    }
                    (
                        generation,
                        (keeping == Keeping::Synced).then_some(generation),
                    )
                }
                Work::Settle(written) => {
                    if let Err(error) = settle(steps, &self.path) {
                        tracing::error!(path = %self.path.display(), "{} is not synced: a power loss may undo what was written of it: {error}", self.what);
                    }
                    (written, Some(written))
                }
            };
            let mut turn = self.turn();
            turn.written = turn.written.max(written);
            if let Some(synced) = synced {
                turn.synced = turn.synced.max(synced);
            }
            drop(turn);
            self.turned.notify_all();
        }
    }

    fn written_since(&self, generation: u64) -> bool {
        self.generations.load(Ordering::Acquire) > generation
    }
}

/// The writer's turn, given back however the writer leaves, a panic too.
struct Writing<'a> {
    kept: &'a Kept,
}

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        self.kept.turn().busy = false;
        self.kept.turned.notify_all();
    }
}

/// A move's held-still window: what is written in it is renamed into place
/// unsynced, and as it ends, however the code leaves it (a return, an error,
/// a future dropped, a panic), the files written since it opened are synced
/// with their directory.
pub struct Window {
    steps: Arc<dyn Steps>,
    files: Vec<(Arc<Kept>, u64)>,
    open: bool,
}

impl Window {
    pub fn open(steps: Arc<dyn Steps>, files: &[&Arc<Kept>]) -> Self {
        steps.held_still(Edge::Starts);
        Self {
            files: files
                .iter()
                .map(|kept| (Arc::clone(kept), kept.generations.load(Ordering::Acquire)))
                .collect(),
            steps,
            open: true,
        }
    }

    /// Takes `other`, a window over the same machine opened while this one
    /// was: one end settles what was written since the first opened.
    pub fn join(&mut self, mut other: Window) {
        other.open = false;
        for ((_, at), (_, theirs)) in self.files.iter_mut().zip(&other.files) {
            *at = (*at).min(*theirs);
        }
    }

    pub fn end(mut self) {
        self.close();
    }

    /// Ends `window` if it is still open here.
    pub fn ends(window: &mut Option<Window>) {
        if let Some(window) = window.take() {
            window.end();
        }
    }

    fn close(&mut self) {
        if !std::mem::replace(&mut self.open, false) {
            return;
        }
        self.steps.held_still(Edge::Ends);
        for (kept, at) in &self.files {
            if kept.written_since(*at) {
                kept.settle(&*self.steps);
            }
        }
    }
}

impl Drop for Window {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
pub mod recording {
    use std::sync::Mutex;

    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Step {
        Write(PathBuf),
        Sync(PathBuf),
        Rename(PathBuf, PathBuf),
        Remove(PathBuf),
        HeldStill(Edge),
    }

    type Watch = Box<dyn Fn() -> String + Send + Sync>;

    /// Does each step on disk, as [`Disk`] does, and records it, with what
    /// a test watches as it is taken.
    #[derive(Default)]
    pub struct Recording {
        steps: Mutex<Vec<(Step, String)>>,
        watch: Mutex<Option<Watch>>,
    }

    impl Recording {
        pub fn steps(&self) -> Vec<Step> {
            self.watched().into_iter().map(|(step, _)| step).collect()
        }

        /// Each step with what `watching` said as it was taken.
        pub fn watched(&self) -> Vec<(Step, String)> {
            self.steps.lock().unwrap().clone()
        }

        pub fn watching(&self, watch: impl Fn() -> String + Send + Sync + 'static) {
            *self.watch.lock().unwrap() = Some(Box::new(watch));
        }

        /// What was watched as the first sync after the last window's end
        /// was taken.
        pub fn first_sync_after_the_window(&self) -> Option<String> {
            let watched = self.watched();
            let ends = watched
                .iter()
                .rposition(|(step, _)| *step == Step::HeldStill(Edge::Ends))?;
            watched[ends..]
                .iter()
                .find(|(step, _)| matches!(step, Step::Sync(_)))
                .map(|(_, seen)| seen.clone())
        }

        fn record(&self, step: Step) {
            let seen = self
                .watch
                .lock()
                .unwrap()
                .as_ref()
                .map(|watch| watch())
                .unwrap_or_default();
            self.steps.lock().unwrap().push((step, seen));
        }

        /// Every held-still window recorded, each as the steps taken in it.
        /// In a window nothing is taken but held.json and the record of the
        /// regions left over written unsynced (renamed into place, or
        /// removed), and what the files `allowed` take for their own writes
        /// (arriving.json's are synced in the window, by ruling). After a
        /// window ends, each of the two written in it is synced, and then
        /// its directory.
        pub fn windows_hold(&self, held: &Path, allowed: &[PathBuf]) -> Vec<Vec<Step>> {
            let steps = self.steps();
            let left = super::super::left_over::path(held);
            let kept = [held.to_owned(), left];
            let directory = directory_of(held).to_owned();
            let aside = |file: &Path| PathBuf::from(format!("{}.new", file.display()));
            let is_allowed = |path: &Path| {
                allowed
                    .iter()
                    .any(|file| path == file || path == aside(file))
            };
            let mut windows = Vec::new();
            let mut at = 0;
            while let Some(starts) = steps[at..]
                .iter()
                .position(|step| *step == Step::HeldStill(Edge::Starts))
                .map(|found| at + found)
            {
                let ends = starts
                    + steps[starts..]
                        .iter()
                        .position(|step| *step == Step::HeldStill(Edge::Ends))
                        .unwrap_or_else(|| {
                            panic!("a held-still window never ends: {:?}", &steps[starts..])
                        });
                let within: Vec<Step> = steps[starts + 1..ends]
                    .iter()
                    .filter(|step| **step != Step::HeldStill(Edge::Starts))
                    .cloned()
                    .collect();
                let mut written = Vec::new();
                for (index, step) in within.iter().enumerate() {
                    let fits = match step {
                        Step::Write(path) => {
                            is_allowed(path) || kept.iter().any(|file| *path == aside(file))
                        }
                        Step::Rename(from, to) => {
                            let ours = kept.iter().any(|file| from == &aside(file) && to == file);
                            if ours {
                                written.push(to.clone());
                            }
                            ours || is_allowed(to)
                        }
                        Step::Remove(path) => {
                            let ours = kept.contains(path);
                            if ours {
                                written.push(path.clone());
                            }
                            ours || is_allowed(path)
                        }
                        Step::Sync(path) if *path == directory => index
                            .checked_sub(1)
                            .and_then(|before| within.get(before))
                            .is_some_and(|before| match before {
                                Step::Rename(_, to) => is_allowed(to),
                                Step::Remove(path) => is_allowed(path),
                                _ => false,
                            }),
                        Step::Sync(path) => is_allowed(path),
                        Step::HeldStill(_) => true,
                    };
                    assert!(
                        fits,
                        "{step:?} is taken in a held-still window, and is neither a write there unsynced nor one of {allowed:?}: {within:?}"
                    );
                }
                let next = steps[ends + 1..]
                    .iter()
                    .position(|step| *step == Step::HeldStill(Edge::Starts))
                    .map_or(steps.len(), |found| ends + 1 + found);
                let after = &steps[ends + 1..next];
                for file in written {
                    let synced = after
                        .iter()
                        .position(|step| *step == Step::Sync(file.clone()));
                    let from = match (synced, file.exists()) {
                        (Some(synced), _) => synced,
                        (None, false) => 0,
                        (None, true) => panic!(
                            "{} was written in a held-still window and is not synced as it ends: {after:?}",
                            file.display()
                        ),
                    };
                    assert!(
                        after[from..]
                            .iter()
                            .any(|step| *step == Step::Sync(directory.clone())),
                        "the directory of {} is not synced as the window ends: {after:?}",
                        file.display()
                    );
                }
                windows.push(within);
                at = ends + 1;
            }
            windows
        }
    }

    impl Steps for Recording {
        fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
            self.record(Step::Write(path.to_owned()));
            Disk.write(path, bytes)
        }

        fn sync(&self, path: &Path) -> std::io::Result<()> {
            self.record(Step::Sync(path.to_owned()));
            Disk.sync(path)
        }

        fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            self.record(Step::Rename(from.to_owned(), to.to_owned()));
            Disk.rename(from, to)
        }

        fn remove(&self, path: &Path) -> std::io::Result<()> {
            self.record(Step::Remove(path.to_owned()));
            Disk.remove(path)
        }

        fn held_still(&self, edge: Edge) {
            self.record(Step::HeldStill(edge));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use super::recording::{Recording, Step};
    use super::*;

    #[test]
    fn a_synced_file_reaches_the_disk_before_its_rename_and_the_rename_after() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("held.json");
        let recording = Recording::default();
        replace(&recording, &path, b"{}", Keeping::Synced).unwrap();
        let new = directory.path().join("held.json.new");
        assert_eq!(
            recording.steps(),
            [
                Step::Write(new.clone()),
                Step::Sync(new.clone()),
                Step::Rename(new, path.clone()),
                Step::Sync(directory.path().to_owned()),
            ]
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"{}");
    }

    #[test]
    fn a_file_written_in_a_held_still_window_is_renamed_without_a_sync() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("held.json");
        let recording = Recording::default();
        replace(&recording, &path, b"{}", Keeping::InHeldStill).unwrap();
        let new = directory.path().join("held.json.new");
        assert_eq!(
            recording.steps(),
            [Step::Write(new.clone()), Step::Rename(new, path)]
        );
    }

    #[test]
    fn a_removed_file_is_gone_from_its_directory_on_disk_when_synced() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("left-over.json");
        std::fs::write(&path, b"{}").unwrap();
        let recording = Recording::default();
        remove(&recording, &path, Keeping::Synced).unwrap();
        assert_eq!(
            recording.steps(),
            [
                Step::Remove(path.clone()),
                Step::Sync(directory.path().to_owned())
            ]
        );
        assert!(!path.exists());
    }

    /// Fails only the sync of a directory.
    struct Failing;

    impl Steps for Failing {
        fn write(&self, _: &Path, _: &[u8]) -> std::io::Result<()> {
            Ok(())
        }
        fn sync(&self, path: &Path) -> std::io::Result<()> {
            match path.extension() {
                None => Err(std::io::Error::other("the disk is gone")),
                Some(_) => Ok(()),
            }
        }
        fn rename(&self, _: &Path, _: &Path) -> std::io::Result<()> {
            Ok(())
        }
        fn remove(&self, _: &Path) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_failed_sync_leaves_the_old_file_in_place() {
        struct Never;
        impl Steps for Never {
            fn write(&self, _: &Path, _: &[u8]) -> std::io::Result<()> {
                Ok(())
            }
            fn sync(&self, _: &Path) -> std::io::Result<()> {
                Err(std::io::Error::other("the disk is gone"))
            }
            fn rename(&self, _: &Path, _: &Path) -> std::io::Result<()> {
                panic!("renamed after a failed sync")
            }
            fn remove(&self, _: &Path) -> std::io::Result<()> {
                Ok(())
            }
        }
        let failed = replace(&Never, Path::new("/w/held.json"), b"{}", Keeping::Synced);
        assert!(matches!(failed, Err(NotKept::Unchanged(_))));
        assert!(
            failed
                .unwrap_err()
                .to_string()
                .starts_with("it stays as it was")
        );
    }

    #[test]
    fn a_failed_directory_sync_says_the_file_is_replaced_and_may_not_survive_a_power_loss() {
        let failed = replace(&Failing, Path::new("/w/held.json"), b"{}", Keeping::Synced);
        let Err(NotKept::NotOnDisk(_)) = &failed else {
            panic!("{failed:?}");
        };
        assert!(failed.unwrap_err().to_string().starts_with(
            "it is replaced, but its directory is not synced, so it may not survive a power loss"
        ));
        let removed = remove(&Failing, Path::new("/w/left-over.json"), Keeping::Synced);
        assert!(matches!(removed, Err(NotKept::NotOnDisk(_))));
    }

    fn kept(directory: &Path) -> Arc<Kept> {
        Arc::new(Kept::new(
            directory.join("held.json"),
            "what the worker holds",
        ))
    }

    fn keep(kept: &Kept, steps: &dyn Steps, bytes: &[u8], keeping: Keeping) {
        let generation = kept.generation();
        kept.keep(steps, generation, Content::Bytes(bytes.to_vec()), keeping);
    }

    #[test]
    fn a_window_settles_what_was_written_in_it_however_it_is_left() {
        for leave in ["end", "drop", "panic"] {
            let directory = tempfile::tempdir().unwrap();
            let file = kept(directory.path());
            let recording = Arc::new(Recording::default());
            let steps: Arc<dyn Steps> = recording.clone();
            let left = {
                let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
                std::thread::spawn(move || {
                    let window = Window::open(Arc::clone(&steps), &[&file]);
                    keep(&file, &*steps, b"{}", Keeping::InHeldStill);
                    match leave {
                        "end" => window.end(),
                        "drop" => drop(window),
                        _ => panic!("the code leaves the window by a panic"),
                    }
                })
                .join()
            };
            assert_eq!(left.is_err(), leave == "panic");
            let path = directory.path().join("held.json");
            let new = directory.path().join("held.json.new");
            assert_eq!(
                recording.steps(),
                [
                    Step::HeldStill(Edge::Starts),
                    Step::Write(new.clone()),
                    Step::Rename(new, path.clone()),
                    Step::HeldStill(Edge::Ends),
                    Step::Sync(path),
                    Step::Sync(directory.path().to_owned()),
                ],
                "{leave}"
            );
        }
    }

    /// Steps that hold every write until a test lets them go.
    struct Gated {
        recording: Arc<Recording>,
        open: Mutex<bool>,
        opened: Condvar,
    }

    impl Gated {
        fn new(recording: &Arc<Recording>) -> Arc<Self> {
            Arc::new(Self {
                recording: Arc::clone(recording),
                open: Mutex::new(false),
                opened: Condvar::new(),
            })
        }

        fn let_go(&self) {
            *self.open.lock().unwrap() = true;
            self.opened.notify_all();
        }
    }

    impl Steps for Gated {
        fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
            let open = self.open.lock().unwrap();
            drop(self.opened.wait_while(open, |open| !*open).unwrap());
            self.recording.write(path, bytes)
        }
        fn sync(&self, path: &Path) -> std::io::Result<()> {
            self.recording.sync(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            self.recording.rename(from, to)
        }
        fn remove(&self, path: &Path) -> std::io::Result<()> {
            self.recording.remove(path)
        }
        fn held_still(&self, edge: Edge) {
            self.recording.held_still(edge);
        }
    }

    /// A write in a window that its writer has taken and not finished, on
    /// another thread, is waited for by the window's end, which then syncs
    /// the file and its directory: it does not end as if nothing were
    /// written.
    #[test]
    fn a_window_s_end_waits_for_a_write_taken_on_another_thread_and_syncs_it() {
        let directory = tempfile::tempdir().unwrap();
        let file = kept(directory.path());
        let recording = Arc::new(Recording::default());
        let gated = Gated::new(&recording);
        let steps: Arc<dyn Steps> = gated.clone();
        let window = Window::open(Arc::clone(&steps), &[&file]);
        let writing = {
            let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
            std::thread::spawn(move || keep(&file, &*steps, b"{}", Keeping::InHeldStill))
        };
        while !file.turn().busy {
            std::thread::sleep(Duration::from_millis(1));
        }
        let (ended, end) = mpsc::channel();
        std::thread::spawn(move || {
            window.end();
            ended.send(()).unwrap();
        });
        assert!(
            end.recv_timeout(Duration::from_millis(200)).is_err(),
            "the window does not end while the write taken is not done"
        );
        gated.let_go();
        end.recv_timeout(Duration::from_secs(10)).unwrap();
        writing.join().unwrap();
        let path = directory.path().join("held.json");
        let new = directory.path().join("held.json.new");
        assert_eq!(
            recording.steps(),
            [
                Step::HeldStill(Edge::Starts),
                Step::HeldStill(Edge::Ends),
                Step::Write(new.clone()),
                Step::Rename(new, path.clone()),
                Step::Sync(path),
                Step::Sync(directory.path().to_owned()),
            ]
        );
    }

    /// A writer that panics after taking a write gives its turn back: the
    /// window's end that waited for it returns, and the file holds the state
    /// it held before.
    #[test]
    fn a_window_s_end_returns_after_a_writer_panics_and_the_file_holds_the_older_state() {
        struct Panics {
            recording: Arc<Recording>,
            panics: std::sync::atomic::AtomicBool,
        }
        impl Steps for Panics {
            fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
                if self.panics.load(std::sync::atomic::Ordering::Acquire) {
                    panic!("the writer panics after taking its write");
                }
                self.recording.write(path, bytes)
            }
            fn sync(&self, path: &Path) -> std::io::Result<()> {
                self.recording.sync(path)
            }
            fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
                self.recording.rename(from, to)
            }
            fn remove(&self, path: &Path) -> std::io::Result<()> {
                self.recording.remove(path)
            }
            fn held_still(&self, edge: Edge) {
                self.recording.held_still(edge);
            }
        }
        let directory = tempfile::tempdir().unwrap();
        let file = kept(directory.path());
        let panics = Arc::new(Panics {
            recording: Arc::new(Recording::default()),
            panics: std::sync::atomic::AtomicBool::new(false),
        });
        let steps: Arc<dyn Steps> = panics.clone();
        keep(&file, &*steps, b"older", Keeping::Synced);
        panics
            .panics
            .store(true, std::sync::atomic::Ordering::Release);
        let window = Window::open(Arc::clone(&steps), &[&file]);
        let writing = {
            let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
            std::thread::spawn(move || keep(&file, &*steps, b"newer", Keeping::InHeldStill))
        };
        assert!(writing.join().is_err(), "the writer panicked");
        let (ended, end) = mpsc::channel();
        std::thread::spawn(move || {
            window.end();
            ended.send(()).unwrap();
        });
        end.recv_timeout(Duration::from_secs(10))
            .expect("the window's end returns after the writer panicked");
        let path = directory.path().join("held.json");
        assert_eq!(std::fs::read(&path).unwrap(), b"older");
    }

    /// A synced keep of an older state, asked while a later one is being
    /// written on another thread, returns only once that later state is on
    /// disk: the newest generation, not the one asked, is what it waits for
    /// when a writer has taken it.
    #[test]
    fn a_settle_while_a_later_write_is_taken_returns_with_the_later_state_on_disk() {
        let directory = tempfile::tempdir().unwrap();
        let file = kept(directory.path());
        let recording = Arc::new(Recording::default());
        let gated = Gated::new(&recording);
        let steps: Arc<dyn Steps> = gated.clone();
        let writing = {
            let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
            std::thread::spawn(move || keep(&file, &*steps, b"later", Keeping::InHeldStill))
        };
        while !file.turn().busy {
            std::thread::sleep(Duration::from_millis(1));
        }
        let (settled, settle) = mpsc::channel();
        {
            let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
            std::thread::spawn(move || {
                file.settle(&*steps);
                settled.send(()).unwrap();
            });
        }
        assert!(
            settle.recv_timeout(Duration::from_millis(200)).is_err(),
            "the settle does not return while the write taken is not done"
        );
        gated.let_go();
        settle.recv_timeout(Duration::from_secs(10)).unwrap();
        writing.join().unwrap();
        let path = directory.path().join("held.json");
        assert_eq!(std::fs::read(&path).unwrap(), b"later");
        assert!(
            recording.steps().contains(&Step::Sync(path)),
            "the later state is synced"
        );
    }

    #[test]
    fn a_window_in_which_nothing_was_written_syncs_nothing() {
        let directory = tempfile::tempdir().unwrap();
        let file = kept(directory.path());
        let recording = Arc::new(Recording::default());
        Window::open(recording.clone(), &[&file]).end();
        assert_eq!(
            recording.steps(),
            [Step::HeldStill(Edge::Starts), Step::HeldStill(Edge::Ends)]
        );
    }

    /// Steps that stop at the first rename or sync of a path ending in
    /// `at` until told to go on, saying when they stopped; and record which
    /// thread took each step.
    struct Parking {
        recording: Recording,
        at: &'static str,
        what: &'static str,
        parked: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
        by: Mutex<Vec<(String, Step)>>,
    }

    impl Parking {
        fn new(
            what: &'static str,
            at: &'static str,
        ) -> (Arc<Self>, mpsc::Receiver<()>, mpsc::Sender<()>) {
            let (stopped, on_stop) = mpsc::channel();
            let (go, on_go) = mpsc::channel();
            (
                Arc::new(Self {
                    recording: Recording::default(),
                    at,
                    what,
                    parked: Mutex::new(Some((stopped, on_go))),
                    by: Mutex::new(Vec::new()),
                }),
                on_stop,
                go,
            )
        }

        fn park(&self, what: &str, path: &Path) {
            if what == self.what && path.to_string_lossy().ends_with(self.at) {
                let parked = self.parked.lock().unwrap().take();
                if let Some((stopped, go)) = parked {
                    stopped.send(()).unwrap();
                    go.recv().unwrap();
                }
            }
        }

        fn took(&self, step: Step) {
            let name = std::thread::current().name().unwrap_or("").to_owned();
            self.by.lock().unwrap().push((name, step));
        }
    }

    impl Steps for Parking {
        fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
            self.took(Step::Write(path.to_owned()));
            self.recording.write(path, bytes)
        }
        fn sync(&self, path: &Path) -> std::io::Result<()> {
            self.park("sync", path);
            self.took(Step::Sync(path.to_owned()));
            self.recording.sync(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            self.park("rename", from);
            self.took(Step::Rename(from.to_owned(), to.to_owned()));
            self.recording.rename(from, to)
        }
        fn remove(&self, path: &Path) -> std::io::Result<()> {
            self.took(Step::Remove(path.to_owned()));
            self.recording.remove(path)
        }
    }

    fn named(name: &str, run: impl FnOnce() + Send + 'static) -> std::thread::JoinHandle<()> {
        std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(run)
            .unwrap()
    }

    #[test]
    fn two_writers_whose_renames_would_cross_end_with_the_later_state_on_disk() {
        let directory = tempfile::tempdir().unwrap();
        let file = kept(directory.path());
        let (steps, stopped, go) = Parking::new("rename", "held.json.new");
        let earlier = file.generation();
        let later = file.generation();
        let first = {
            let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
            named("earlier", move || {
                file.keep(
                    &*steps,
                    earlier,
                    Content::Bytes(b"earlier".to_vec()),
                    Keeping::Synced,
                )
            })
        };
        stopped.recv_timeout(Duration::from_secs(5)).unwrap();
        let second = {
            let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
            named("later", move || {
                file.keep(
                    &*steps,
                    later,
                    Content::Bytes(b"later".to_vec()),
                    Keeping::Synced,
                )
            })
        };
        std::thread::sleep(Duration::from_millis(50));
        go.send(()).unwrap();
        first.join().unwrap();
        second.join().unwrap();
        let path = directory.path().join("held.json");
        assert_eq!(std::fs::read(&path).unwrap(), b"later");

        let late = file.generation();
        let newest = file.generation();
        file.keep(
            &*steps,
            newest,
            Content::Bytes(b"newest".to_vec()),
            Keeping::Synced,
        );
        file.keep(
            &*steps,
            late,
            Content::Bytes(b"late".to_vec()),
            Keeping::Synced,
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            b"newest",
            "a state kept after a later one is never put in place over it"
        );
    }

    #[test]
    fn a_synced_caller_returns_only_once_its_state_or_a_later_one_is_synced() {
        let directory = tempfile::tempdir().unwrap();
        let file = kept(directory.path());
        let recording = Recording::default();
        let path = directory.path().join("held.json");
        let earlier = file.generation();
        keep(&file, &recording, b"later", Keeping::InHeldStill);
        file.keep(
            &recording,
            earlier,
            Content::Bytes(b"earlier".to_vec()),
            Keeping::Synced,
        );
        let new = directory.path().join("held.json.new");
        assert_eq!(
            recording.steps(),
            [
                Step::Write(new.clone()),
                Step::Rename(new, path.clone()),
                Step::Sync(path.clone()),
                Step::Sync(directory.path().to_owned()),
            ],
            "the later state, renamed unsynced, is synced before the earlier one's caller returns"
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"later");
    }

    #[test]
    fn a_write_inside_a_held_still_window_never_syncs_nor_waits_for_a_sync() {
        let directory = tempfile::tempdir().unwrap();
        let file = kept(directory.path());
        let (steps, stopped, go) = Parking::new("sync", "held.json.new");
        let synced = {
            let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
            named("synced", move || {
                keep(&file, &*steps, b"synced", Keeping::Synced)
            })
        };
        stopped.recv_timeout(Duration::from_secs(5)).unwrap();
        let (done, held_still) = mpsc::channel();
        let window = {
            let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
            named("window", move || {
                keep(&file, &*steps, b"in the window", Keeping::InHeldStill);
                done.send(()).unwrap();
            })
        };
        held_still
            .recv_timeout(Duration::from_secs(2))
            .expect("a write in a window does not wait for another's sync");
        go.send(()).unwrap();
        synced.join().unwrap();
        window.join().unwrap();

        let (steps, stopped, go) = Parking::new("rename", "held.json.new");
        let in_window = {
            let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
            named("window", move || {
                keep(&file, &*steps, b"window again", Keeping::InHeldStill)
            })
        };
        stopped.recv_timeout(Duration::from_secs(5)).unwrap();
        let synced = {
            let (file, steps) = (Arc::clone(&file), Arc::clone(&steps));
            named("synced", move || {
                keep(&file, &*steps, b"synced again", Keeping::Synced)
            })
        };
        std::thread::sleep(Duration::from_millis(50));
        go.send(()).unwrap();
        in_window.join().unwrap();
        synced.join().unwrap();
        let by = steps.by.lock().unwrap().clone();
        assert!(
            !by.iter()
                .any(|(name, step)| name == "window" && matches!(step, Step::Sync(_))),
            "the window's writer left the synced write to its caller: {by:?}"
        );
        assert_eq!(
            std::fs::read(directory.path().join("held.json")).unwrap(),
            b"synced again"
        );
    }
}
