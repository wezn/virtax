use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use std::os::fd::AsRawFd;

use virtax_host_module::{Memory, MemoryLayerName, PAGE, Pages, RegionName};
use virtax_machine::Bytes;

use crate::abi::{self, Plain};
use crate::away::{File, put_away};
use crate::common::{Base, forgotten, freeze, frozen_layer, mapped, memory, own, removed, tid};
use crate::mapping::Address;

const MIB: u64 = 1 << 20;
const REGION: u64 = 64 * MIB / PAGE;
const KEEP: u64 = 24 * MIB;
const FAULTERS: usize = 3;
const PROTECTORS: usize = 2;
const STALLED: Duration = Duration::from_secs(20);

#[derive(Clone, Copy)]
enum Asker {
    Read,
    Written,
    Holds,
    Pages,
    WriteFrom,
}

fn seconds() -> u64 {
    std::env::var("VIRTAX_TRY_LOCKING_SECONDS")
        .ok()
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or(60)
}

struct Fresh {
    address: *mut u8,
    size: usize,
}

impl Fresh {
    /// Anonymous memory mapped anew and never touched: the module's first
    /// copy into each page faults, and the first of all finds no anon_vma,
    /// so that fault waits for the process's mmap lock.
    fn new(size: usize) -> Self {
        // SAFETY: a fresh private anonymous mapping of `size` bytes.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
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
        }
    }

    fn bytes(&mut self) -> &mut [u8] {
        // SAFETY: the mapping is live, writable and `size` bytes long, and only this borrow reaches it.
        unsafe { std::slice::from_raw_parts_mut(self.address, self.size) }
    }
}

impl Drop for Fresh {
    fn drop(&mut self) {
        // SAFETY: the address and size are those mmap returned.
        unsafe { libc::munmap(self.address.cast(), self.size) };
    }
}

struct Next(u64);

impl Next {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }
}

fn stamp(page: &[u8]) -> u64 {
    u64::from_le_bytes(page[..8].try_into().expect("a page is longer than 8 bytes"))
}

/// The threads of this process with their state and kernel stack: every one,
/// or only those that sleep uninterruptibly.
fn threads_of_this_process(all: bool) -> Vec<String> {
    let mut found = Vec::new();
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return found;
    };
    for task in tasks.flatten() {
        let path = task.path();
        let Ok(stat) = std::fs::read_to_string(path.join("stat")) else {
            continue;
        };
        let state = stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().next());
        if state != Some("D") && !all {
            continue;
        }
        let stack = std::fs::read_to_string(path.join("stack")).unwrap_or_default();
        let wchan = std::fs::read_to_string(path.join("wchan")).unwrap_or_default();
        found.push(format!(
            "thread {} in {} at {wchan}:\n{stack}",
            task.file_name().to_string_lossy(),
            state.unwrap_or("?")
        ));
    }
    found
}

struct Shared {
    stop: AtomicBool,
    control: crate::common::Opened,
    region: RegionName,
    memory: String,
    own: MemoryLayerName,
    base: MemoryLayerName,
    mapped: (Address, usize),
    faulted: AtomicU64,
    protected: AtomicU64,
    asked: AtomicU64,
    reader: OnceLock<i32>,
}

fn fault(shared: &Shared, address: &Address, seed: u64) {
    let mut next = Next(seed);
    while !shared.stop.load(Ordering::Acquire) {
        let page = next.below(REGION);
        if page.is_multiple_of(2) {
            address.write(page, page as u8);
        } else {
            let offset = usize::try_from(page * PAGE).expect("the test machine can do this");
            // SAFETY: the 8 bytes lie inside the live mapping, which outlives this thread.
            let first = unsafe { address.0.add(offset).cast::<u64>().read_volatile() };
            assert_eq!(first, page, "page {page} read through the mapping");
        }
        shared.faulted.fetch_add(1, Ordering::Relaxed);
    }
}

/// mprotects in a loop, so that writers queue on the mmap lock again and
/// again; each pauses briefly, or two of them starve every reader of it.
fn protect(shared: &Shared, region_too: bool) {
    const SCRATCH: usize = 64 * PAGE as usize;
    let scratch = Fresh::new(SCRATCH);
    let mut writable = false;
    while !shared.stop.load(Ordering::Acquire) {
        if region_too {
            let (address, size) = (&shared.mapped.0, shared.mapped.1);
            let protection =
                libc::PROT_READ | libc::PROT_WRITE | if writable { 0 } else { libc::PROT_EXEC };
            // SAFETY: the whole region mapping, which outlives this thread; it stays readable and writable.
            let answer = unsafe { libc::mprotect(address.0.cast(), size, protection) };
            assert_eq!(answer, 0, "{}", std::io::Error::last_os_error());
        }
        let protection = if writable {
            libc::PROT_READ | libc::PROT_WRITE
        } else {
            libc::PROT_READ
        };
        // SAFETY: the second half of the scratch mapping, which this thread alone uses.
        let answer = unsafe {
            libc::mprotect(
                scratch.address.add(SCRATCH / 2).cast(),
                SCRATCH / 2,
                protection,
            )
        };
        assert_eq!(answer, 0, "{}", std::io::Error::last_os_error());
        writable = !writable;
        shared.protected.fetch_add(1, Ordering::Relaxed);
        std::thread::sleep(Duration::from_micros(20));
    }
}

// The destination of a read is a fresh anonymous mapping. Each page copied
// into it faults on the reader thread. On an emulated CPU one 64 MiB read
// can take longer than STALLED even while it fills hundreds of pages a second.
fn read_faults(reader: i32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/self/task/{reader}/stat")).ok()?;
    // Field 10 (minflt). The name in field 2 may contain spaces and ')'.
    stat.rsplit_once(')')?
        .1
        .split_whitespace()
        .nth(7)?
        .parse()
        .ok()
}

fn read(shared: &Shared) {
    shared.reader.set(tid()).expect("one reader");
    let size = usize::try_from(REGION * PAGE).expect("the test machine can do this");
    while !shared.stop.load(Ordering::Acquire) {
        let mut into = Fresh::new(size);
        let zeros = shared
            .control
            .read(
                &shared.region,
                Pages {
                    from: Bytes(0),
                    size: Bytes(REGION * PAGE),
                },
                into.bytes(),
            )
            .expect("the module reads the region")
            .expect("the region is there");
        assert_eq!(zeros, [], "no page of the region is all zeros");
        for (index, page) in into.bytes().chunks(PAGE as usize).enumerate() {
            assert_eq!(
                stamp(page),
                index as u64,
                "page {index} read through the module"
            );
        }
        shared.asked.fetch_add(1, Ordering::Relaxed);
    }
}

fn written(shared: &Shared) {
    // SAFETY: only fixes the size from which glibc maps an allocation of its own and unmaps it when freed, so that each answer lands in memory never touched.
    let fixed = unsafe { libc::mallopt(libc::M_MMAP_THRESHOLD, 64 * 1024) };
    assert_eq!(fixed, 1);
    while !shared.stop.load(Ordering::Acquire) {
        shared
            .control
            .written_at_most(&shared.region, 0, 1 << 16)
            .expect("the module tells the written pages")
            .expect("the region is there");
        shared.asked.fetch_add(1, Ordering::Relaxed);
    }
}

fn name(of: &str) -> abi::Name {
    let mut encoded = [0; abi::NAME_SIZE];
    encoded[..of.len()].copy_from_slice(of.as_bytes());
    encoded
}

const RUNS: usize = 1 << 16;

fn holds(shared: &Shared) {
    let control = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(virtax_host_module::CONTROL)
        .expect("the control device opens");
    while !shared.stop.load(Ordering::Acquire) {
        let into = Fresh::new(RUNS * 16);
        let mut argument = abi::Holds::zeroed();
        argument.layer = name(shared.own.as_str());
        argument.runs = into.address as u64;
        argument.capacity = RUNS as u64;
        // SAFETY: the argument is the struct this ioctl takes; it points at fresh memory with room for RUNS runs.
        match unsafe { abi::holds(control.as_raw_fd(), &mut *argument) } {
            Ok(_) | Err(nix::errno::Errno::ENOSPC) => {}
            Err(other) => panic!("holds: {other}"),
        }
        assert_eq!(argument.failure, abi::NONE);
        shared.asked.fetch_add(1, Ordering::Relaxed);
    }
}

fn pages(shared: &Shared) {
    let storage = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(virtax_host_module::STORAGE)
        .expect("the storage device opens");
    let mut open = abi::Open::zeroed();
    open.layer = name(shared.base.as_str());
    // SAFETY: the argument is the struct this ioctl takes.
    unsafe { abi::outgoing(storage.as_raw_fd(), &mut *open) }.expect("the base layer goes out");
    assert_eq!(open.failure, abi::NONE);
    while !shared.stop.load(Ordering::Acquire) {
        let into = Fresh::new(RUNS * 16);
        let mut runs = abi::Runs {
            runs: into.address as u64,
            capacity: RUNS as u64,
            count: 0,
        };
        // SAFETY: the argument is the struct this ioctl takes; it points at fresh memory with room for RUNS runs.
        unsafe { abi::pages(storage.as_raw_fd(), &mut runs) }.expect("the base layer's runs");
        assert!(runs.count >= 1);
        shared.asked.fetch_add(1, Ordering::Relaxed);
    }
}

/// Lays bytes into a region no vmm has, read from a mapping of the faulting
/// region whose pages are given back first, so that each copy from the
/// caller faults there, while another thread freezes the region written to.
fn write_from(shared: &Shared) {
    const SPAN: u64 = 256;
    let taken = Memory::take(&memory(&shared.memory))
        .expect("the memory is taken again")
        .expect("the memory is there");
    let target = shared
        .control
        .create(Bytes(SPAN * PAGE), &[], &own())
        .expect("the test machine can do this")
        .expect("the region is made");
    let stop = AtomicBool::new(false);
    let frozen = std::thread::scope(|scope| {
        let freezer = scope.spawn(|| {
            let mut frozen = Vec::new();
            let mut current = target.clone();
            while !stop.load(Ordering::Acquire) && frozen.len() < 50 {
                std::thread::sleep(Duration::from_millis(500));
                current = freeze(&shared.control, &current);
                frozen.push(frozen_layer(&current));
            }
            frozen
        });
        let mut next = Next(0x2545_f491);
        while !shared.stop.load(Ordering::Acquire) {
            let first = next.below(REGION - SPAN);
            taken.release(first, SPAN).expect("pages are given back");
            let offset = usize::try_from(first * PAGE).expect("the test machine can do this");
            // SAFETY: SPAN pages inside the live mapping of the faulting region, read only here.
            let from = unsafe {
                std::slice::from_raw_parts(shared.mapped.0.0.add(offset), (SPAN * PAGE) as usize)
            };
            shared
                .control
                .write(&target.name, Bytes(0), from)
                .expect("the module lays the bytes")
                .expect("the region takes them");
            shared.asked.fetch_add(1, Ordering::Relaxed);
        }
        stop.store(true, Ordering::Release);
        freezer.join().expect("the freezer did not fail")
    });
    assert_eq!(
        shared
            .control
            .remove(&target.name)
            .expect("the test machine can do this"),
        Ok(target.name.clone())
    );
    forgotten(&shared.control, frozen.iter().rev());
}

/// Runs `asker` on one thread for a while, beside threads of the same
/// process that fault on a mapping of the region, with pages put away so
/// that faults take the module's lock too, and threads that mprotect, whose
/// writers queue on the mmap lock; no thread may stop making progress.
fn beside(asker: Asker, label: &str) {
    let run = std::process::id();
    let control = crate::common::open().expect("the host module is loaded");
    let base = Base::imported(&control, &format!("locking-{label}"), REGION);
    let file = File::made(&format!("locking-{label}"), 2 * REGION * PAGE);
    let away = put_away(&control, &file, KEEP);
    let (region, mapping) = mapped(
        &control,
        REGION,
        std::slice::from_ref(&base.layer),
        &format!("locking-{label}-{run}"),
    );
    let shared = Arc::new(Shared {
        stop: AtomicBool::new(false),
        control: crate::common::open().expect("the host module is loaded"),
        region: region.name.clone(),
        memory: format!("locking-{label}-{run}"),
        own: region.chain.own.clone(),
        base: base.layer.clone(),
        mapped: (mapping.address(), mapping.size),
        faulted: AtomicU64::new(0),
        protected: AtomicU64::new(0),
        asked: AtomicU64::new(0),
        reader: OnceLock::new(),
    });
    let mut threads = Vec::new();
    for faulter in 0..FAULTERS {
        let (shared, address) = (Arc::clone(&shared), mapping.address());
        threads.push(std::thread::spawn(move || {
            fault(&shared, &address, 0x9e37_79b9 + faulter as u64);
        }));
    }
    for protector in 0..PROTECTORS {
        let shared = Arc::clone(&shared);
        threads.push(std::thread::spawn(move || protect(&shared, protector == 0)));
    }
    {
        let shared = Arc::clone(&shared);
        threads.push(std::thread::spawn(move || match asker {
            Asker::Read => read(&shared),
            Asker::Written => written(&shared),
            Asker::Holds => holds(&shared),
            Asker::Pages => pages(&shared),
            Asker::WriteFrom => write_from(&shared),
        }));
    }
    let counters = [
        ("faults", &shared.faulted),
        ("mprotects", &shared.protected),
        ("asks", &shared.asked),
    ];
    let mut seen = counters.map(|(_, counter)| (counter.load(Ordering::Relaxed), Instant::now()));
    let until = Instant::now() + Duration::from_secs(seconds());
    let mut copied = 0;
    let mut stuck = None;
    while Instant::now() < until && stuck.is_none() {
        std::thread::sleep(Duration::from_secs(1));
        if threads.iter().any(std::thread::JoinHandle::is_finished) {
            break;
        }
        let faults = shared
            .reader
            .get()
            .and_then(|&id| read_faults(id))
            .unwrap_or(0);
        let copying = faults > copied;
        copied = copied.max(faults);
        for ((what, counter), (last, since)) in counters.iter().zip(seen.iter_mut()) {
            let now = counter.load(Ordering::Relaxed);
            if now != *last || (*what == "asks" && copying) {
                (*last, *since) = (now, Instant::now());
            } else if since.elapsed() >= STALLED {
                stuck = Some(format!(
                    "no {what} for {} s:\n{}",
                    STALLED.as_secs(),
                    threads_of_this_process(true).join("\n")
                ));
            }
        }
    }
    shared.stop.store(true, Ordering::Release);
    if let Some(stuck) = stuck {
        std::mem::forget(mapping);
        std::mem::forget(away);
        panic!("the threads stopped making progress: {stuck}");
    }
    for thread in threads {
        thread.join().expect("no thread failed");
    }
    println!(
        "virtax-try: {label} beside faults and mprotects for {} s: {} asks, {} faults, {} mprotects, no thread stuck",
        seconds(),
        shared.asked.load(Ordering::Relaxed),
        shared.faulted.load(Ordering::Relaxed),
        shared.protected.load(Ordering::Relaxed),
    );
    assert!(
        threads_of_this_process(false).is_empty(),
        "a thread is left in D: {:?}",
        threads_of_this_process(false)
    );
    removed(&control, vec![(region, mapping)]);
    drop(away);
    base.forgotten(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_region_is_read_while_the_same_process_faults_on_it_and_mprotects_and_no_thread_is_stuck() {
    beside(Asker::Read, "read");
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn written_pages_are_told_while_the_same_process_faults_on_the_region_and_mprotects_and_no_thread_is_stuck()
 {
    beside(Asker::Written, "written");
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layers_runs_are_told_while_the_same_process_faults_on_its_region_and_mprotects_and_no_thread_is_stuck()
 {
    beside(Asker::Holds, "holds");
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layers_runs_go_out_through_the_storage_device_while_the_same_process_faults_and_mprotects_and_no_thread_is_stuck()
 {
    beside(Asker::Pages, "pages");
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn bytes_are_laid_from_a_faulting_regions_mapping_while_the_region_written_is_frozen_and_no_thread_is_stuck()
 {
    beside(Asker::WriteFrom, "write-from");
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn the_module_says_it_copies_to_and_from_callers_only_with_no_lock_held() {
    assert!(virtax_host_module::copies_outside_locks().expect("the module's parameters read"));
}
