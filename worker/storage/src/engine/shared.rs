use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::EngineError;
use super::cluster::{AnyLayer, Asking, Cluster, PoolFull, Segment, Told};
use super::pieces::Pieces;
use super::place::Pools;
use super::store::ChunkWriter;

pub struct Shared {
    pub layers_root: PathBuf,
    pub memory_root: PathBuf,
    pub pools: Pools,
    pub cluster: Arc<dyn Cluster>,
    pub segment: u64,
    pub chunk: u64,
    pub writer: Mutex<super::store::Keeping>,
    pub pieces: Pieces,
    stopped: AtomicBool,
    threads: Mutex<Vec<JoinHandle<()>>>,
    whole: Mutex<std::collections::BTreeSet<super::cluster::LayerName>>,
    droppable: Droppable,
    /// Whether no live layer is cleaned, for a test that builds a log over
    /// its bound.
    pub cleaning_held: AtomicBool,
    /// The identity of the local store, once the server has it: an engine
    /// made without one refuses nothing for its store.
    pub identity: std::sync::OnceLock<Arc<crate::identity::Identity>>,
    /// What runs between an order's first look at the store's marks and its
    /// second, for a test that has a KnownStore come between them.
    #[cfg(feature = "testing")]
    pub between_store_reads: Mutex<Option<StoreReadsHook>>,
}

#[cfg(feature = "testing")]
pub type StoreReadsHook = Arc<dyn Fn(&crate::identity::Identity) + Send + Sync>;

/// Counts the moments a local copy may have become droppable (something
/// pushed, made whole, let go, or a fetched chunk kept), for the room keeper
/// to wait on: made by the chunk writer, which starts before `Shared`.
pub type Droppable = Arc<(Mutex<u64>, std::sync::Condvar)>;

/// Says on `droppable` that a local copy may have become droppable.
pub fn said_droppable(droppable: &Droppable) {
    let (count, changed) = &**droppable;
    *count
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
    changed.notify_all();
}

impl Shared {
    pub fn new(
        layers_root: PathBuf,
        memory_root: PathBuf,
        pools: Pools,
        cluster: Arc<dyn Cluster>,
        chunk: u64,
        writer: ChunkWriter,
        pieces: Pieces,
    ) -> Self {
        Self {
            layers_root,
            memory_root,
            segment: pools.segment,
            pools,
            cluster,
            chunk,
            writer: Mutex::new(writer.chunks),
            pieces,
            stopped: AtomicBool::new(false),
            threads: Mutex::new(Vec::new()),
            whole: Mutex::new(std::collections::BTreeSet::new()),
            cleaning_held: AtomicBool::new(false),
            droppable: writer.droppable,
            identity: std::sync::OnceLock::new(),
            #[cfg(feature = "testing")]
            between_store_reads: Mutex::new(None),
        }
    }

    /// Runs the test's hook, if any, between an order's two looks at the
    /// store's marks.
    pub fn between_store_reads(&self, identity: &crate::identity::Identity) {
        #[cfg(feature = "testing")]
        {
            let hook = self
                .between_store_reads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if let Some(hook) = hook {
                hook(identity);
            }
        }
        #[cfg(not(feature = "testing"))]
        let _ = identity;
    }

    pub fn writer(&self) -> Result<super::store::Keeping, EngineError> {
        self.writer
            .lock()
            .map(|writer| writer.clone())
            .map_err(|_| EngineError::Stopped)
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    pub fn spawn(&self, name: String, work: impl FnOnce() + Send + 'static) {
        match thread::Builder::new().name(name).spawn(work) {
            Ok(handle) => {
                if let Ok(mut threads) = self.threads.lock() {
                    threads.retain(|thread| !thread.is_finished());
                    threads.push(handle);
                }
            }
            Err(error) => tracing::error!(%error, "an engine thread did not start"),
        }
    }

    pub fn halt(&self) {
        self.stopped.store(true, Ordering::Release);
        let _held = self
            .droppable
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.droppable.1.notify_all();
    }

    /// Waits for the engine's threads to end, each for what is left of
    /// `within`: a thread still working after that, one held in a pool
    /// write that never answers, is left to end with the program, and named.
    /// What it had not pushed is on this worker's disk.
    pub fn join(&self, within: Duration) {
        let threads = self
            .threads
            .lock()
            .map(|mut threads| std::mem::take(&mut *threads))
            .unwrap_or_default();
        let until = std::time::Instant::now() + within;
        // An engine let go of on one of its own threads (the last to hold it
        // was that thread) does not wait for that thread: it ends as it
        // returns.
        let current = thread::current().id();
        let mut left = Vec::new();
        for thread in threads {
            if thread.thread().id() == current {
                continue;
            }
            while !thread.is_finished() && std::time::Instant::now() < until {
                thread::sleep(Duration::from_millis(10));
            }
            if !thread.is_finished() {
                left.push(thread.thread().name().unwrap_or("unnamed").to_owned());
                continue;
            }
            if thread.join().is_err() {
                tracing::error!("an engine thread panicked");
            }
        }
        if !left.is_empty() {
            tracing::warn!(
                threads = ?left,
                ?within,
                "the engine stops with threads still working, held in the pool's answers: they end with the program; what they had not pushed is on this worker's disk and is pushed when the layer is opened again"
            );
        }
    }

    pub fn tell(&self, told: Told) {
        if let Told::Whole {
            layer: AnyLayer::Disk(layer),
            ..
        } = &told
        {
            if let Ok(mut whole) = self.whole.lock() {
                whole.insert(layer.clone());
            }
            // Told whole, a closed layer's directory may be let go of.
            self.may_drop();
        }
        if let Told::Dropped(volume) = &told
            && let Some(identity) = self.identity.get()
            && let Err(error) = identity.dropped(volume)
        {
            tracing::error!(%volume, %error, "the store's identity cannot be written: the volume stays refused here until it is dropped again");
        }
        if !self.is_stopped() {
            self.cluster.tell(told);
        }
    }

    /// Says that a local copy may have become droppable, once the state that
    /// makes it so is in place: a layer opened here, or one no longer open,
    /// pushed or used, what was written pushed through another segment, or
    /// a layer whole in the pool. (A fetched chunk kept says it through
    /// [`said_droppable`].)
    pub fn may_drop(&self) {
        said_droppable(&self.droppable);
    }

    /// How many times [`Shared::may_drop`] was said so far.
    pub fn droppable_count(&self) -> u64 {
        *self
            .droppable
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Waits at most `at_most` for [`Shared::may_drop`] to be said after
    /// `seen`, its count when the caller last looked, or for the engine to
    /// stop.
    pub fn wait_droppable(&self, seen: u64, at_most: Duration) {
        let (count, changed) = &*self.droppable;
        let count = count
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = changed
            .wait_timeout_while(count, at_most, |count| *count == seen && !self.is_stopped())
            .unwrap_or_else(std::sync::PoisonError::into_inner);
    }

    /// Whether this engine has told the cluster that the layer is whole in
    /// the pool.
    pub fn told_whole(&self, layer: &super::cluster::LayerName) -> bool {
        self.whole.lock().is_ok_and(|whole| whole.contains(layer))
    }

    pub fn segment_waiting(&self, layer: &AnyLayer) -> Result<Segment, EngineError> {
        let mut wait = Duration::from_millis(50);
        loop {
            match self.cluster.segment(layer.clone()) {
                Ok(segment) => return Ok(segment),
                Err(Asking::No(PoolFull)) => {
                    tracing::warn!(%layer, "the pool has no free segment; asking again")
                }
                Err(Asking::Unanswered(why)) => {
                    tracing::warn!(%layer, why, "no answer to a segment asked for; asking again")
                }
            }
            if self.pause(wait) {
                return Err(EngineError::Stopped);
            }
            wait = (wait * 2).min(Duration::from_secs(5));
        }
    }

    pub fn pause(&self, wait: Duration) -> bool {
        let step = Duration::from_millis(20);
        let mut waited = Duration::ZERO;
        while waited < wait {
            if self.is_stopped() {
                return true;
            }
            thread::sleep(step);
            waited += step;
        }
        self.is_stopped()
    }
}
