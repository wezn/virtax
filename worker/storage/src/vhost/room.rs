use std::collections::VecDeque;
use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

/// How much of a live layer's log may wait to be pushed to the pool before its
/// disk's writes wait.
pub const BUDGET: u64 = 2 << 30;
const LOOK: Duration = Duration::from_millis(100);
const LEAST_RESERVE: u64 = 20 << 30;

/// What the file system the local layers are on has free, of how much.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Free {
    pub free: u64,
    pub total: u64,
}

pub trait Room: Send + Sync + 'static {
    fn free(&self) -> std::io::Result<Free>;
}

/// The room on the file system at a path.
pub struct FileSystem(pub PathBuf);

impl Room for FileSystem {
    fn free(&self) -> std::io::Result<Free> {
        let path = CString::new(self.0.as_os_str().as_bytes()).map_err(std::io::Error::other)?;
        // SAFETY: an all-zero statvfs is a valid value for the kernel to fill in.
        let mut seen: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: path is nul-terminated and seen outlives the call.
        if unsafe { libc::statvfs(path.as_ptr(), &raw mut seen) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let unit = seen.f_frsize;
        Ok(Free {
            free: seen.f_bavail.saturating_mul(unit),
            total: seen.f_blocks.saturating_mul(unit),
        })
    }
}

/// What the local file system keeps free for the worker's own state: 20 GiB or
/// 2% of it, whichever is more.
pub fn reserve(total: u64) -> u64 {
    #[cfg(feature = "testing")]
    {
        let set = RESERVE_FOR_TESTS.load(std::sync::atomic::Ordering::Relaxed);
        if set > 0 {
            return set;
        }
    }
    LEAST_RESERVE.max(total / 50)
}

/// The reserve a test sets in place of the usual, for a test whose local
/// store is on a file system smaller than the usual reserve; 0 for none.
#[cfg(feature = "testing")]
static RESERVE_FOR_TESTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Sets the reserve every storage server of this process keeps, for tests.
#[cfg(feature = "testing")]
pub fn reserve_for_tests(bytes: u64) {
    RESERVE_FOR_TESTS.store(bytes, std::sync::atomic::Ordering::Relaxed);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Short {
    Layer { unpushed: u64, budget: u64 },
    Local { free: u64, reserve: u64 },
}

impl std::fmt::Display for Short {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Layer { unpushed, budget } => write!(
                f,
                "its live layer has {} MiB not yet in the pool, past its {} MiB",
                unpushed >> 20,
                budget >> 20
            ),
            Self::Local { free, reserve } => write!(
                f,
                "the worker's disk has {} MiB free, under the {} MiB it keeps",
                free >> 20,
                reserve >> 20
            ),
        }
    }
}

/// A request of a disk that changes it: it may wait for room.
pub trait Waiting: Send {
    fn flush(&self) -> bool;
    /// Carries the request out and answers it, then calls `done`.
    fn go(self: Box<Self>, done: Box<dyn FnOnce() + Send>);
    /// Lets the request go without answering it or touching the machine's memory.
    fn drop_unanswered(self: Box<Self>);
}

#[derive(Default)]
struct Signal {
    woken: Mutex<bool>,
    wake: Condvar,
}

impl Signal {
    fn notify(&self) {
        *locked(&self.woken) = true;
        self.wake.notify_all();
    }

    fn wait(&self, at_most: Duration) {
        let woken = locked(&self.woken);
        let (mut woken, _) = self
            .wake
            .wait_timeout_while(woken, at_most, |woken| !*woken)
            .unwrap_or_else(PoisonError::into_inner);
        *woken = false;
    }
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Default)]
struct Holding {
    short: Option<Short>,
    held: VecDeque<Box<dyn Waiting>>,
    going: usize,
    forced: bool,
}

/// One disk's writes: they go on while there is room, and wait in order, one
/// behind the other, while there is not.
pub struct Gate {
    name: String,
    unpushed: Box<dyn Fn() -> u64 + Send + Sync>,
    holding: Mutex<Holding>,
}

impl Gate {
    /// Takes a request that changes the disk: gives it back to be carried out
    /// at once, or keeps it while the disk's writes wait.
    pub fn admit(&self, request: Box<dyn Waiting>) -> Option<Box<dyn Waiting>> {
        let mut holding = locked(&self.holding);
        if holding.short.is_none() && holding.held.is_empty() {
            return Some(request);
        }
        if holding.held.is_empty() {
            tracing::info!(volume = %self.name, why = %holding.short.map(|short| short.to_string()).unwrap_or_default(), "the disk's writes wait for room");
        }
        holding.held.push_back(request);
        None
    }

    /// Sends what waits on as room allows; a flush goes only once everything
    /// sent before it is done.
    fn release(self: &Arc<Self>) {
        loop {
            let next = {
                let mut holding = locked(&self.holding);
                if holding.short.is_some() && !holding.forced {
                    return;
                }
                let Some(front) = holding.held.front() else {
                    if holding.forced && holding.going == 0 {
                        holding.forced = false;
                    }
                    return;
                };
                if front.flush() && holding.going > 0 {
                    return;
                }
                holding.going += 1;
                let next = holding.held.pop_front();
                if holding.held.is_empty() {
                    tracing::info!(volume = %self.name, "the disk's writes go on");
                }
                next
            };
            if let Some(request) = next {
                let gate = Arc::downgrade(self);
                request.go(Box::new(move || {
                    if let Some(gate) = gate.upgrade() {
                        locked(&gate.holding).going -= 1;
                        gate.release();
                    }
                }));
            }
        }
    }

    /// Sends everything that waits on, room or not: the machine's vmm stops the
    /// disk's queues and expects every request it handed over to be answered.
    pub fn force(self: &Arc<Self>) {
        {
            let mut holding = locked(&self.holding);
            if holding.held.is_empty() {
                return;
            }
            tracing::info!(volume = %self.name, held = holding.held.len(), "the vmm stops the disk's queues; what waits is written now");
            holding.forced = true;
        }
        self.release();
    }

    /// Lets go of everything that waits, unanswered: the vmm is gone.
    pub fn abandon(&self) {
        let held: Vec<Box<dyn Waiting>> = locked(&self.holding).held.drain(..).collect();
        if !held.is_empty() {
            tracing::info!(volume = %self.name, dropped = held.len(), "the vmm is gone; what waited is dropped unanswered");
        }
        for request in held {
            request.drop_unanswered();
        }
    }

    fn look(self: &Arc<Self>, local: Option<Short>, budget: u64) {
        let short = local.or_else(|| {
            let unpushed = (self.unpushed)();
            (unpushed > budget).then_some(Short::Layer { unpushed, budget })
        });
        locked(&self.holding).short = short;
        self.release();
    }
}

/// Looks at the room every 100 ms and lets each disk's writes go on when there
/// is room for them.
pub struct Watcher {
    room: Arc<dyn Room>,
    budget: u64,
    gates: Mutex<Vec<Weak<Gate>>>,
    signal: Arc<Signal>,
    seen: Mutex<Option<Seen>>,
    last_free: Mutex<Option<Free>>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct WatcherStats {
    pub writes_waiting: u64,
    pub volumes_waiting: u64,
    pub local_total: Option<u64>,
    pub local_free: Option<u64>,
}

type Seen = Box<dyn Fn(Free, u64) + Send + Sync>;

impl Watcher {
    pub fn start(room: Arc<dyn Room>, budget: u64) -> std::io::Result<Arc<Self>> {
        let watcher = Arc::new(Self {
            room,
            budget,
            gates: Mutex::new(Vec::new()),
            signal: Arc::new(Signal::default()),
            seen: Mutex::new(None),
            last_free: Mutex::new(None),
        });
        let watching = Arc::downgrade(&watcher);
        let signal = watcher.signal.clone();
        std::thread::Builder::new()
            .name("virtax-blk-room".into())
            .spawn(move || {
                while let Some(watcher) = watching.upgrade() {
                    watcher.look();
                    drop(watcher);
                    signal.wait(LOOK);
                }
            })?;
        Ok(watcher)
    }

    pub fn gate(
        &self,
        name: String,
        unpushed: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Arc<Gate> {
        let gate = Arc::new(Gate {
            name,
            unpushed: Box::new(unpushed),
            holding: Mutex::new(Holding::default()),
        });
        locked(&self.gates).push(Arc::downgrade(&gate));
        self.signal.notify();
        gate
    }

    /// Has `seen` told what the disk has free and the reserve, every time the
    /// watcher looks.
    pub fn tell_room(&self, seen: impl Fn(Free, u64) + Send + Sync + 'static) {
        *locked(&self.seen) = Some(Box::new(seen));
    }

    pub fn stats(&self) -> WatcherStats {
        let last = *locked(&self.last_free);
        let gates: Vec<Arc<Gate>> = locked(&self.gates)
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        let mut writes_waiting = 0u64;
        let mut volumes_waiting = 0u64;
        for gate in gates {
            let holding = locked(&gate.holding);
            let held = holding.held.len() as u64;
            writes_waiting = writes_waiting.saturating_add(held);
            if holding.short.is_some() || held > 0 {
                volumes_waiting += 1;
            }
        }
        WatcherStats {
            writes_waiting,
            volumes_waiting,
            local_total: last.map(|f| f.total),
            local_free: last.map(|f| f.free),
        }
    }

    fn look(&self) {
        let local = match self.room.free() {
            Ok(free) => {
                *locked(&self.last_free) = Some(free);
                let reserve = reserve(free.total);
                if let Some(seen) = locked(&self.seen).as_ref() {
                    seen(free, reserve);
                }
                (free.free < reserve).then_some(Short::Local {
                    free: free.free,
                    reserve,
                })
            }
            Err(error) => {
                tracing::warn!(%error, "cannot see the room on the worker's disk");
                None
            }
        };
        let gates: Vec<Arc<Gate>> = {
            let mut gates = locked(&self.gates);
            gates.retain(|gate| gate.strong_count() > 0);
            gates.iter().filter_map(Weak::upgrade).collect()
        };
        for gate in gates {
            gate.look(local, self.budget);
        }
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.signal.notify();
    }
}
