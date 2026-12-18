use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use virtax_host_module::{Memory, PAGE, Pages, RegionName};
use virtax_machine::Bytes;

use crate::common::{mapped, memory, removed};
use crate::mapping::Address;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

/// A region of a memory: its name, where it lies in the memory, its size.
struct Placed {
    region: RegionName,
    at: u64,
    size: u64,
}

struct ReadOnly {
    address: *const u8,
    size: usize,
    _memory: Memory,
}

// SAFETY: the mapping is read only and lives as long as the struct; reading it from several threads at once is what it is for.
unsafe impl Sync for ReadOnly {}

impl ReadOnly {
    fn of(name: &str) -> Self {
        let memory = Memory::take(&memory(name))
            .expect("the test machine can do this")
            .expect("the memory is there");
        let size = usize::try_from(memory.size().0).expect("the test machine can do this");
        // SAFETY: a shared read-only mapping of the memory's descriptor, which the struct keeps open.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ,
                libc::MAP_SHARED,
                memory.file().as_raw_fd(),
                0,
            )
        };
        assert_ne!(
            address,
            libc::MAP_FAILED,
            "{}",
            std::io::Error::last_os_error()
        );
        Self {
            address: address.cast(),
            size,
            _memory: memory,
        }
    }

    fn read(&self, at: u64, into: &mut [u8]) {
        let at = usize::try_from(at).expect("the test machine can do this");
        assert!(at + into.len() <= self.size);
        // SAFETY: the range lies inside the live read-only mapping.
        let from = unsafe { std::slice::from_raw_parts(self.address.add(at), into.len()) };
        into.copy_from_slice(from);
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        // SAFETY: the address and length are those mmap returned.
        unsafe { libc::munmap(self.address.cast_mut().cast(), self.size) };
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reader {
    Module,
    Mapping,
}

/// The pieces of `placed`, each within one region: where in its region,
/// where in the memory, how long.
fn pieces(placed: &[Placed], piece: u64) -> Vec<(usize, u64, u64)> {
    let mut all = Vec::new();
    for (index, region) in placed.iter().enumerate() {
        let mut from = 0;
        while from < region.size {
            let size = piece.min(region.size - from);
            all.push((index, from, size));
            from += size;
        }
    }
    all
}

/// Reads all of `placed` once, the pieces dealt in turn to `threads`
/// threads, each into a buffer of its own touched beforehand, as a worker's
/// move reads; a mapping is made anew for each pass, as a move's is. The
/// runs the module names as zeros are made zeros, as the worker does.
fn pass(memory: &str, placed: &[Placed], reader: Reader, threads: u64, piece: u64) -> f64 {
    let control = crate::common::open().expect("the host module is loaded");
    let pieces = pieces(placed, piece);
    let total: u64 = placed.iter().map(|region| region.size).sum();
    let started = Instant::now();
    let mapping = (reader == Reader::Mapping).then(|| ReadOnly::of(memory));
    std::thread::scope(|scope| {
        for thread in 0..threads {
            let (control, pieces, mapping) = (&control, &pieces, &mapping);
            scope.spawn(move || {
                let mut into =
                    vec![1u8; usize::try_from(piece).expect("the test machine can do this")];
                let mut next = usize::try_from(thread).expect("the test machine can do this");
                while let Some(&(index, from, size)) = pieces.get(next) {
                    let region = &placed[index];
                    let into =
                        &mut into[..usize::try_from(size).expect("the test machine can do this")];
                    match mapping {
                        Some(mapping) => mapping.read(region.at + from, into),
                        None => {
                            let zeros = control
                                .read(
                                    &region.region,
                                    Pages {
                                        from: Bytes(from),
                                        size: Bytes(size),
                                    },
                                    into,
                                )
                                .expect("the module reads the region")
                                .expect("the region is there");
                            for zero in zeros {
                                let first = usize::try_from(zero.from.0 - from)
                                    .expect("the test machine can do this");
                                let end = first
                                    + usize::try_from(zero.size.0)
                                        .expect("the test machine can do this");
                                into[first..end].fill(0);
                            }
                        }
                    }
                    next += usize::try_from(threads).expect("the test machine can do this");
                }
            });
        }
    });
    drop(mapping);
    total as f64 / 1e9 / started.elapsed().as_secs_f64()
}

fn compare(memory: &str, placed: &[Placed], label: &str) {
    let piece = std::env::var("VIRTAX_TRY_PIECE_MIB")
        .ok()
        .and_then(|mib| mib.parse::<u64>().ok())
        .unwrap_or(16)
        * MIB;
    let threads: Vec<u64> = std::env::var("VIRTAX_TRY_READERS")
        .ok()
        .map(|readers| {
            readers
                .split(',')
                .filter_map(|count| count.parse().ok())
                .collect()
        })
        .unwrap_or_else(|| vec![1, 8]);
    let total: u64 = placed.iter().map(|region| region.size).sum();
    for &count in &threads {
        for (reader, name) in [(Reader::Module, "module"), (Reader::Mapping, "mapping")] {
            let rates: Vec<f64> = (0..3)
                .map(|_| pass(memory, placed, reader, count, piece))
                .collect();
            let best = rates.iter().copied().fold(0.0, f64::max);
            println!(
                "virtax-try: {label}: {:.2} GiB read through the {name} in pieces of {} MiB by {count} thread(s): {best:.2} GB/s, {:.2} GB/s a thread (passes: {})",
                total as f64 / GIB as f64,
                piece / MIB,
                best / count as f64,
                rates
                    .iter()
                    .map(|rate| format!("{rate:.2}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            );
        }
    }
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn the_module_reads_a_region_its_machine_writes_as_fast_as_a_mapping_does() {
    const SIZE: u64 = 2 * GIB;
    let run = std::process::id();
    let name = format!("reading-{run}");
    let control = crate::common::open().expect("the host module is loaded");
    let (region, mapping) = mapped(&control, SIZE / PAGE, &[], &name);
    let address = mapping.address();
    for page in 0..SIZE / PAGE {
        address.write(page, 3);
    }
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let address: &Address = &address;
            let mut page = 0;
            while !stop.load(Ordering::Acquire) {
                address.write(page % (SIZE / PAGE), 4);
                page += 4099;
            }
        });
        compare(
            &name,
            &[Placed {
                region: region.name.clone(),
                at: 0,
                size: SIZE,
            }],
            "a region its machine writes",
        );
        stop.store(true, Ordering::Release);
        writer.join().expect("the writer did not fail");
    });
    removed(&control, vec![(region, mapping)]);
}

/// On a worker: reads a running machine's memory without writing it, named
/// by VIRTAX_TRY_BENCH_MEMORY, whose regions VIRTAX_TRY_BENCH_REGIONS lists as
/// REGION:AT:SIZE in bytes, separated by commas.
#[test]
#[ignore = "needs root, the host module loaded and a running machine named"]
fn a_running_machines_memory_is_read_through_the_module_and_through_a_mapping() {
    let (Ok(memory), Ok(regions)) = (
        std::env::var("VIRTAX_TRY_BENCH_MEMORY"),
        std::env::var("VIRTAX_TRY_BENCH_REGIONS"),
    ) else {
        println!(
            "virtax-try: no running machine named: VIRTAX_TRY_BENCH_MEMORY and VIRTAX_TRY_BENCH_REGIONS"
        );
        return;
    };
    let placed: Vec<Placed> = regions
        .split(',')
        .map(|region| {
            let mut parts = region.split(':');
            let mut next = || parts.next().expect("REGION:AT:SIZE");
            let region = RegionName::try_from(next()).expect("a region's name");
            let at = next().parse().expect("AT in bytes");
            let size = next().parse().expect("SIZE in bytes");
            Placed { region, at, size }
        })
        .collect();
    compare(&memory, &placed, &format!("the running machine {memory}"));
}
