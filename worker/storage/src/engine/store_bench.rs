//! How fast what is fetched is kept: a pool that serves at a set rate behind
//! the store, a real local store on the disk under `VIRTAX_KEEPER_DIR` (the
//! build tree's `target/keeper-bench` by default, never a tmpfs), and a table of
//! the rate fetched, the rate kept, the most memory waiting to be kept and the
//! longest a reader of a chunk already here waited (on the disk or in memory;
//! a chunk handed out unkept and fetched again is not counted). Run by `try/keeper`.

use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;

use super::super::cluster::{NodeName, PoolName, Segment, Use};
use super::super::place::Pools;
use super::super::pool::{PoolIo, ReadDone, WriteDone};
use super::*;

const SEGMENT: u64 = super::super::SEGMENT;
const CHUNK: u64 = super::super::CHUNK;
const GIB: u64 = 1 << 30;
const MIB: u64 = 1 << 20;

/// The byte at `address` of the rated pool.
fn byte_at(address: u64) -> u8 {
    (address % 251) as u8
}

struct Asked {
    due: Instant,
    at: u64,
    into: Option<Vec<u8>>,
    len: usize,
    done: ReadDone,
}

/// A pool whose bytes come no faster than `rate` in all, as a link to an
/// object store would bring them, from threads of its own.
struct Rated {
    size: u64,
    rate: f64,
    free_at: Mutex<Instant>,
    queue: Arc<(Mutex<VecDeque<Asked>>, Condvar)>,
    pattern: Arc<Vec<u8>>,
}

impl Rated {
    fn new(size: u64, bytes_per_second: u64) -> Arc<Self> {
        let pattern: Arc<Vec<u8>> = Arc::new((0..(PIECE + 251)).map(byte_at).collect());
        let queue: Arc<(Mutex<VecDeque<Asked>>, Condvar)> = Arc::default();
        for _ in 0..8 {
            let (queue, pattern) = (Arc::clone(&queue), Arc::clone(&pattern));
            std::thread::spawn(move || {
                loop {
                    let asked = {
                        let (waiting, more) = &*queue;
                        let mut waiting = waiting.lock().unwrap_or_else(PoisonError::into_inner);
                        loop {
                            if let Some(asked) = waiting.pop_front() {
                                break asked;
                            }
                            waiting = more.wait(waiting).unwrap_or_else(PoisonError::into_inner);
                        }
                    };
                    let now = Instant::now();
                    if asked.due > now {
                        std::thread::sleep(asked.due - now);
                    }
                    let from = (asked.at % 251) as usize;
                    let data = match asked.into {
                        Some(mut into) => {
                            let len = into.len().min(PIECE as usize);
                            into[..len].copy_from_slice(&pattern[from..from + len]);
                            into
                        }
                        None => {
                            let mut data = Vec::with_capacity(asked.len);
                            let mut left = asked.len;
                            while left > 0 {
                                let step = left.min(PIECE as usize);
                                data.extend_from_slice(&pattern[from..from + step]);
                                left -= step;
                            }
                            data
                        }
                    };
                    (asked.done)(Ok(data));
                }
            });
        }
        Arc::new(Self {
            size,
            rate: bytes_per_second as f64,
            free_at: Mutex::new(Instant::now()),
            queue,
            pattern,
        })
    }
}

impl PoolIo for Rated {
    fn size(&self) -> u64 {
        self.size
    }

    fn block(&self) -> u32 {
        512
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        for (n, byte) in into.iter_mut().enumerate() {
            *byte = byte_at(at + n as u64);
        }
        let _ = &self.pattern;
        Ok(())
    }

    fn write(&self, _: u64, _: &[u8]) -> Result<(), PoolFailure> {
        Err(PoolFailure("the rated pool is read only".to_owned()))
    }

    fn write_zeroes(&self, _: u64, _: u64) -> Result<(), PoolFailure> {
        Err(PoolFailure("the rated pool is read only".to_owned()))
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        Ok(())
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.asked(at, None, len, done);
    }

    fn read_into_then(&self, at: u64, into: Vec<u8>, done: ReadDone) {
        let len = into.len();
        self.asked(at, Some(into), len, done);
    }

    fn write_then(&self, _: u64, _: Arc<[u8]>, done: WriteDone) {
        done(Err(PoolFailure("the rated pool is read only".to_owned())));
    }
}

impl Rated {
    fn asked(&self, at: u64, into: Option<Vec<u8>>, len: usize, done: ReadDone) {
        let due = {
            let mut free_at = self.free_at.lock().unwrap_or_else(PoisonError::into_inner);
            let due =
                (*free_at).max(Instant::now()) + Duration::from_secs_f64(len as f64 / self.rate);
            *free_at = due;
            due
        };
        let (waiting, more) = &*self.queue;
        waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(Asked {
                due,
                at,
                into,
                len,
                done,
            });
        more.notify_one();
    }
}

fn root() -> PathBuf {
    std::env::var_os("VIRTAX_KEEPER_DIR").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/keeper-bench"),
        PathBuf::from,
    )
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    /// One reader through the layer, a chunk at a time.
    Sequential,
    /// Every chunk asked for at once, 64 readers.
    Burst,
}

struct Measured {
    fetched: f64,
    kept: f64,
    most_waiting: u64,
    handed: u64,
    longest_here: Duration,
    held_back: u64,
}

fn case(rate: u64, shape: Shape, layer: u64, keepers: usize) -> Measured {
    let root = root();
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).expect("the bench's directory");
    let pool: Arc<dyn PoolIo> = Rated::new(layer, rate);
    let pools = Pools::new(
        NodeName::from("worker-0"),
        SEGMENT,
        HashMap::from([(PoolName::from("rated"), Arc::clone(&pool))]),
    )
    .expect("the pools");
    let writer = chunk_writer_with(Arc::default(), keepers, KEEP_WAITING_MOST);
    let keeping = writer.chunks.clone();
    let store = LayerStore::open(
        &root,
        "v-bench",
        SEGMENT,
        CHUNK,
        Opening::Pooled { end: layer },
        writer.chunks,
    )
    .expect("the store opens")
    .expect("the store is there");
    for ordinal in 0..layer / SEGMENT {
        let place = pools
            .place(&Segment {
                on: PoolName::from("rated"),
                at: ordinal * SEGMENT,
                usage: Use::Free,
            })
            .expect("a place");
        store.set_place(ordinal as u32, place);
    }
    let chunks = layer / CHUNK;
    let arrived: Arc<Mutex<Vec<u64>>> = Arc::default();
    let reading = Arc::new(AtomicBool::new(true));
    let rereader = {
        let (store, arrived, reading) = (
            Arc::clone(&store),
            Arc::clone(&arrived),
            Arc::clone(&reading),
        );
        std::thread::spawn(move || {
            let mut longest = Duration::ZERO;
            let mut held_back = 0;
            let mut longest_local = Duration::ZERO;
            let mut longest_memory = Duration::ZERO;
            let mut longest_control = Duration::ZERO;
            let control_from = vec![7_u8; 4096];
            let mut control_into = vec![0_u8; 4096];
            let mut into = vec![0; 4096];
            let mut n: u64 = 0;
            while reading.load(Ordering::Acquire) {
                let chunk = {
                    let arrived = arrived.lock().unwrap_or_else(PoisonError::into_inner);
                    match arrived.len() {
                        0 => None,
                        count => {
                            Some(arrived[(n.wrapping_mul(0x9e37_79b9) % count as u64) as usize])
                        }
                    }
                };
                n += 1;
                let Some(chunk) = chunk else {
                    std::thread::yield_now();
                    continue;
                };
                let at = chunk * CHUNK + (n * 4096) % CHUNK;
                let started = Instant::now();
                let mut how = None;
                store
                    .read_counted(at, &mut into, &mut |_, came| how = Some(came))
                    .expect("a read of a chunk here");
                let took = started.elapsed();
                assert_eq!(into[0], byte_at(at), "the chunk's bytes");
                match how {
                    Some(Came::Fetched(_)) => continue,
                    Some(Came::Here) => longest_local = longest_local.max(took),
                    Some(Came::Joined) | None => longest_memory = longest_memory.max(took),
                }
                longest = longest.max(took);
                held_back += u64::from(took > Duration::from_millis(1));
                let control = Instant::now();
                control_into.copy_from_slice(std::hint::black_box(&control_from));
                longest_control = longest_control.max(control.elapsed());
            }
            eprintln!(
                "  longest read of a kept chunk {:.1} ms, of one in memory {:.1} ms, of the thread's own 4 KiB {:.1} ms",
                longest_local.as_secs_f64() * 1000.0,
                longest_memory.as_secs_f64() * 1000.0,
                longest_control.as_secs_f64() * 1000.0
            );
            (longest, held_back)
        })
    };
    let next = Arc::new(AtomicU64::new(0));
    let readers = match shape {
        Shape::Sequential => 1,
        Shape::Burst => 64,
    };
    let started = Instant::now();
    let threads: Vec<_> = (0..readers)
        .map(|_| {
            let (store, next, arrived) =
                (Arc::clone(&store), Arc::clone(&next), Arc::clone(&arrived));
            std::thread::spawn(move || {
                let mut into = vec![0; CHUNK as usize];
                loop {
                    let chunk = next.fetch_add(1, Ordering::AcqRel);
                    if chunk >= chunks {
                        return;
                    }
                    store
                        .read(chunk * CHUNK, &mut into)
                        .expect("a read from the pool");
                    assert_eq!(
                        into[4097],
                        byte_at(chunk * CHUNK + 4097),
                        "the pool's bytes"
                    );
                    arrived
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(chunk);
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("a reader");
    }
    let fetched = started.elapsed();
    reading.store(false, Ordering::Release);
    let (longest_here, held_back) = rereader.join().expect("the re-reader");
    while keeping.held().0 > 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    let kept_at = started.elapsed();
    let (_, most_waiting, handed) = keeping.held();
    let kept = (0..chunks).filter(|chunk| store.has(*chunk)).count() as u64 * CHUNK;
    drop(store);
    let _ = fs::remove_dir_all(&root);
    Measured {
        fetched: layer as f64 / GIB as f64 / fetched.as_secs_f64(),
        kept: kept as f64 / GIB as f64 / kept_at.as_secs_f64(),
        most_waiting,
        handed,
        longest_here,
        held_back,
    }
}

#[test]
#[ignore = "a bench: try/keeper runs it"]
fn keeper_bench() {
    let layer = std::env::var("VIRTAX_KEEPER_LAYER_GIB")
        .ok()
        .and_then(|gib| gib.parse::<u64>().ok())
        .unwrap_or(4)
        * GIB;
    let mut table = String::from(
        "| pool GiB/s | read | fetched GiB/s | kept GiB/s | most waiting MiB | handed, not kept, MiB | longest read of a chunk here | reads of a chunk here over 1 ms |\n|---|---|---|---|---|---|---|---|\n",
    );
    let keepers = std::env::var("VIRTAX_KEEPER_THREADS")
        .ok()
        .and_then(|threads| threads.parse().ok())
        .unwrap_or(KEEPERS);
    let rates: Vec<u64> =
        std::env::var("VIRTAX_KEEPER_RATES")
            .ok()
            .map_or(vec![1, 3, 6, 10], |rates| {
                rates
                    .split(',')
                    .filter_map(|rate| rate.parse().ok())
                    .collect()
            });
    for rate in rates {
        for shape in [Shape::Sequential, Shape::Burst] {
            let measured = case(rate * GIB, shape, layer, keepers);
            let row = format!(
                "| {rate} | {shape:?} | {:.2} | {:.2} | {} | {} | {:.1} ms | {} |\n",
                measured.fetched,
                measured.kept,
                measured.most_waiting / MIB,
                measured.handed / MIB,
                measured.longest_here.as_secs_f64() * 1000.0,
                measured.held_back,
            );
            eprint!("{row}");
            table.push_str(&row);
        }
    }
    println!(
        "\n{} GiB layers, {} MiB chunks, {keepers} keepers, at most {} MiB waiting, under {}\n\n{table}",
        layer / GIB,
        CHUNK / MIB,
        KEEP_WAITING_MOST / MIB,
        root().display()
    );
}
