use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use virtax_host_module::{Control, Memory, MemoryLayerName, PAGE, Region};
use virtax_machine::Bytes;

use crate::away::{File, put_away};
use crate::common::{memory, own};
use crate::mapping::Mapping;

const MIB: u64 = 1 << 20;

/// A region of PAGES pages, mapped as a memory, and the memory taken.
fn taken(control: &Control, pages: u64, over: &[MemoryLayerName], label: &str) -> (Region, Memory) {
    let region = control
        .create(Bytes(pages * PAGE), over, &own())
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let name = memory(&format!("{label}-{}", std::process::id()));
    control
        .map(&region.name, &name, Bytes(0))
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let memory = Memory::take(&name)
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    (region, memory)
}

fn gone(control: &Control, region: &Region) {
    assert_eq!(
        control
            .remove(&region.name)
            .expect("the test machine can do this"),
        Ok(region.name.clone())
    );
}

/// A shared mapping of a memory that is unmapped a piece at a time; what is
/// still mapped is unmapped when it is dropped.
struct Pieces {
    address: usize,
    size: usize,
    unmapped: usize,
    /// Kept open while any of it is mapped.
    _memory: Memory,
}

impl Pieces {
    fn of(memory: Memory) -> Self {
        let size = usize::try_from(memory.size().0).expect("the test machine can do this");
        // SAFETY: a shared mapping of the memory's descriptor, which this keeps open.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ | libc::PROT_WRITE,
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
            address: address as usize,
            size,
            unmapped: 0,
            _memory: memory,
        }
    }

    fn write_all(&self) {
        for offset in (0..self.size).step_by(PAGE as usize) {
            // SAFETY: the byte lies inside the live, writable mapping.
            unsafe { ((self.address + offset + 100) as *mut u8).write_volatile(0x3c) };
        }
    }

    /// Unmaps the next PIECE bytes; how long the munmap took.
    fn unmap_next(&mut self, piece: usize) -> Option<Duration> {
        if self.unmapped >= self.size {
            return None;
        }
        let length = piece.min(self.size - self.unmapped);
        let started = Instant::now();
        // SAFETY: a piece of the live mapping that no other thread touches.
        let answer =
            unsafe { libc::munmap((self.address + self.unmapped) as *mut libc::c_void, length) };
        let took = started.elapsed();
        assert_eq!(answer, 0, "{}", std::io::Error::last_os_error());
        self.unmapped += length;
        Some(took)
    }
}

impl Drop for Pieces {
    fn drop(&mut self) {
        if self.unmapped < self.size {
            // SAFETY: the rest of the mapping mmap returned, still mapped.
            unsafe {
                libc::munmap(
                    (self.address + self.unmapped) as *mut libc::c_void,
                    self.size - self.unmapped,
                )
            };
        }
    }
}

/// Writes every page of MEMORY through a mapping of its own, unmapped after,
/// so that a later mapping of it starts with no page mapped.
fn written_through_another_mapping(memory: &Memory) {
    let size = usize::try_from(memory.size().0).expect("the test machine can do this");
    // SAFETY: a shared mapping of the memory's descriptor, unmapped below.
    let address = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            size,
            libc::PROT_READ | libc::PROT_WRITE,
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
    for offset in (0..size).step_by(PAGE as usize) {
        // SAFETY: the byte lies inside the live, writable mapping.
        unsafe { address.cast::<u8>().add(offset + 100).write_volatile(0x3c) };
    }
    // SAFETY: the mapping made above.
    unsafe { libc::munmap(address, size) };
}

/// Each fault's time, kept as the worst, a count over 10 ms and the total.
#[derive(Default)]
struct Waits {
    worst: Duration,
    over_10_ms: u64,
    count: u64,
    total: Duration,
}

impl Waits {
    fn add(&mut self, took: Duration) {
        self.worst = self.worst.max(took);
        self.over_10_ms += u64::from(took > Duration::from_millis(10));
        self.count += 1;
        self.total += took;
    }

    fn said(&self) -> String {
        format!(
            "{} faults in {:.1} ms, worst {:.3} ms, {} over 10 ms",
            self.count,
            self.total.as_secs_f64() * 1000.0,
            self.worst.as_secs_f64() * 1000.0,
            self.over_10_ms
        )
    }
}

/// The worst first touch of one region while another thread of the same
/// process unmaps a second, populated region 1 MiB at a time.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_first_touch_waits_little_while_the_same_process_unmaps_another_region_in_pieces() {
    const PAGES: u64 = 256 * MIB / PAGE;
    const PIECE: usize = MIB as usize;
    let control = crate::common::open().expect("the host module is loaded");
    let mut touches = Waits::default();
    let mut unmaps = Waits::default();
    for round in 0..4 {
        let (populated, populated_memory) =
            taken(&control, PAGES, &[], &format!("pieces-a-{round}"));
        let (fresh, fresh_memory) = taken(&control, PAGES, &[], &format!("pieces-b-{round}"));
        let mut pieces = Pieces::of(populated_memory);
        pieces.write_all();
        let touched = Mapping::of(fresh_memory);
        let address = touched.address();
        let unmapper = std::thread::scope(|scope| {
            let unmapper = scope.spawn(|| {
                let mut unmaps = Waits::default();
                while let Some(took) = pieces.unmap_next(PIECE) {
                    unmaps.add(took);
                }
                unmaps
            });
            for index in 0..PAGES {
                let started = Instant::now();
                address.write(index, 0x4d);
                touches.add(started.elapsed());
            }
            unmapper.join().expect("the unmapper did not fail")
        });
        unmaps.add(unmapper.worst);
        drop(touched);
        drop(pieces);
        gone(&control, &populated);
        gone(&control, &fresh);
    }
    println!(
        "virtax-try: first touches of a 256 MiB region while another populated 256 MiB region of the process is unmapped 1 MiB at a time, 4 rounds: {}; the worst munmap of a round: {:.3} ms",
        touches.said(),
        unmaps.worst.as_secs_f64() * 1000.0
    );
}

/// The worst first touch of a second region while a fault of the same
/// process waits for room to put pages away (the put-away file is full) and
/// another thread of the process mprotects memory of its own, an mmap
/// writer. Under the process's mmap_lock the writer queues behind the fault
/// that waits, and every fault behind the writer; under the VMA's own lock
/// neither does.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_first_touch_waits_little_while_a_fault_of_the_same_process_waits_for_room_beside_an_mmap_writer()
 {
    const SECOND: u64 = 64 * MIB / PAGE;
    const FIRST: u64 = 128 * MIB / PAGE;
    const HOLD: Duration = Duration::from_secs(3);
    let control = crate::common::open().expect("the host module is loaded");
    // The second region's pages are its own and in memory before the limit
    // is ordered, so that reading them needs no room. Its layer is older
    // than the first region's, which the eviction hand reaches first: the
    // first region's pages fill the file, and the second's stay in memory.
    let (second, second_memory) = taken(&control, SECOND, &[], "waits-second");
    written_through_another_mapping(&second_memory);
    let file = File::made("waits", 4 * MIB);
    let keep = control
        .held()
        .expect("the test machine can do this")
        .in_memory
        .0
        + 16 * MIB;
    let away = put_away(&control, &file, keep);
    let (first, first_memory) = taken(&control, FIRST, &[], "waits-first");
    let waiting = Mapping::of(first_memory);
    // Both mapped before anything waits: an mmap is itself a writer.
    let touched = Mapping::of(second_memory);
    const SCRATCH: usize = 64 * PAGE as usize;
    // SAFETY: a fresh private anonymous mapping of SCRATCH bytes, unmapped below.
    let scratch = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            SCRATCH,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    assert_ne!(
        scratch,
        libc::MAP_FAILED,
        "{}",
        std::io::Error::last_os_error()
    );
    let scratch_at = scratch as usize;
    // Made now: once the fault waits, this process must not need its mmap
    // lock for writing (a thread's stack, an allocation that grows the heap)
    // to set it free again, or it waits for itself under mmap_lock.
    let host = file.host();
    let written = AtomicU64::new(0);
    let go = AtomicBool::new(false);
    let stop = AtomicBool::new(false);
    let second_address = touched.address();
    let (touches, protects, held_while) = std::thread::scope(|scope| {
        let (written, go, stop) = (&written, &go, &stop);
        let writer = scope.spawn(move || {
            let mut protects = Waits::default();
            let mut writable = false;
            while !go.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(5));
            }
            while !stop.load(Ordering::Acquire) {
                let protection = if writable {
                    libc::PROT_READ | libc::PROT_WRITE
                } else {
                    libc::PROT_READ
                };
                let started = Instant::now();
                // SAFETY: the second half of the scratch mapping, which this thread alone uses.
                let answer = unsafe {
                    libc::mprotect(
                        (scratch_at + SCRATCH / 2) as *mut libc::c_void,
                        SCRATCH / 2,
                        protection,
                    )
                };
                protects.add(started.elapsed());
                assert_eq!(answer, 0, "{}", std::io::Error::last_os_error());
                writable = !writable;
                std::thread::sleep(Duration::from_millis(1));
            }
            protects
        });
        let toucher = scope.spawn(move || {
            let address = second_address;
            let mut touches = Waits::default();
            while !go.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(5));
            }
            std::thread::sleep(Duration::from_millis(100));
            for index in 0..SECOND {
                let started = Instant::now();
                let offset = usize::try_from(index * PAGE).expect("the test machine can do this");
                // SAFETY: the byte lies inside the live mapping.
                let byte = unsafe { address.0.add(offset + 100).read_volatile() };
                touches.add(started.elapsed());
                assert_eq!(byte, 0x3c, "page {index} of the second region");
            }
            touches
        });
        let address = waiting.address();
        let filler = scope.spawn(move || {
            for index in 0..FIRST {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                address.write(index, 0x77);
                written.store(index + 1, Ordering::Release);
            }
        });
        let mut seen = 0;
        let mut since = Instant::now();
        while since.elapsed() < Duration::from_millis(500) {
            std::thread::sleep(Duration::from_millis(50));
            let now = written.load(Ordering::Acquire);
            assert!(
                !filler.is_finished(),
                "the region was written whole: nothing waited for room"
            );
            if now != seen {
                (seen, since) = (now, Instant::now());
            }
        }
        let held_while = control.held().expect("the test machine can do this");
        go.store(true, Ordering::Release);
        std::thread::sleep(HOLD);
        stop.store(true, Ordering::Release);
        control
            .put_away(Some(&host), None)
            .expect("the test machine can do this");
        let touches = toucher.join().expect("the toucher did not fail");
        let protects = writer.join().expect("the writer did not fail");
        filler.join().expect("the filler did not fail");
        (touches, protects, held_while)
    });
    println!(
        "virtax-try: a fault waited for room ({} MiB in memory, {} MiB put away, {} MiB room) for {} s while another thread mprotected: first touches of a second 64 MiB region: {}; mprotects: {}",
        held_while.in_memory.0 / MIB,
        held_while.put_away.0 / MIB,
        held_while.room.0 / MIB,
        HOLD.as_secs(),
        touches.said(),
        protects.said()
    );
    drop(waiting);
    drop(touched);
    // SAFETY: the scratch mapping made above, no longer used.
    unsafe { libc::munmap(scratch, SCRATCH) };
    gone(&control, &first);
    gone(&control, &second);
    // Let go once the regions are gone, and with them every page put away: the
    // module turns no put-away off while pages are put away into it.
    drop(away);
    crate::away::stop_putting_away(&control);
    assert!(
        touches.worst < HOLD / 2,
        "a first touch of the second region waited {:.3} s, behind the fault that waited for room",
        touches.worst.as_secs_f64()
    );
}

/// The same with the waiting access made through get_user_pages, as KVM's
/// faults on a machine's memory are: a process_vm_readv of pages put away,
/// with the file full, waits for room with the fault's lock dropped, so the
/// process's mmap writer is not held up.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_read_through_get_user_pages_that_waits_for_room_holds_up_no_mmap_writer_of_its_process() {
    const FIRST: u64 = 128 * MIB / PAGE;
    const READ: usize = MIB as usize;
    const HOLD: Duration = Duration::from_secs(3);
    let control = crate::common::open().expect("the host module is loaded");
    let file = File::made("gup-waits", 4 * MIB);
    let keep = control
        .held()
        .expect("the test machine can do this")
        .in_memory
        .0
        + 16 * MIB;
    let away = put_away(&control, &file, keep);
    let (first, first_memory) = taken(&control, FIRST, &[], "gup-waits-first");
    let waiting = Mapping::of(first_memory);
    const SCRATCH: usize = 64 * PAGE as usize;
    // SAFETY: a fresh private anonymous mapping of SCRATCH bytes, unmapped below.
    let scratch = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            SCRATCH,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    assert_ne!(
        scratch,
        libc::MAP_FAILED,
        "{}",
        std::io::Error::last_os_error()
    );
    let scratch_at = scratch as usize;
    let mut into = vec![0u8; READ];
    let into_at = into.as_mut_ptr() as usize;
    let host = file.host();
    let written = AtomicU64::new(0);
    let go = AtomicBool::new(false);
    let stop = AtomicBool::new(false);
    let from_at = waiting.address().0 as usize;
    let (read_took, protects, held_while) = std::thread::scope(|scope| {
        let (written, go, stop) = (&written, &go, &stop);
        let reader = scope.spawn(move || {
            while !go.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(5));
            }
            let local = libc::iovec {
                iov_base: into_at as *mut libc::c_void,
                iov_len: READ,
            };
            let remote = libc::iovec {
                iov_base: from_at as *mut libc::c_void,
                iov_len: READ,
            };
            let started = Instant::now();
            // SAFETY: both vectors name live memory of this process, READ bytes each.
            let read = unsafe { libc::process_vm_readv(libc::getpid(), &local, 1, &remote, 1, 0) };
            let took = started.elapsed();
            assert_eq!(read, READ as isize, "{}", std::io::Error::last_os_error());
            took
        });
        let writer = scope.spawn(move || {
            let mut protects = Waits::default();
            let mut writable = false;
            while !go.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(5));
            }
            std::thread::sleep(Duration::from_millis(200));
            while !stop.load(Ordering::Acquire) {
                let protection = if writable {
                    libc::PROT_READ | libc::PROT_WRITE
                } else {
                    libc::PROT_READ
                };
                let started = Instant::now();
                // SAFETY: the second half of the scratch mapping, which this thread alone uses.
                let answer = unsafe {
                    libc::mprotect(
                        (scratch_at + SCRATCH / 2) as *mut libc::c_void,
                        SCRATCH / 2,
                        protection,
                    )
                };
                protects.add(started.elapsed());
                assert_eq!(answer, 0, "{}", std::io::Error::last_os_error());
                writable = !writable;
                std::thread::sleep(Duration::from_millis(1));
            }
            protects
        });
        let address = waiting.address();
        let filler = scope.spawn(move || {
            for index in 0..FIRST {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                address.write(index, 0x77);
                written.store(index + 1, Ordering::Release);
            }
        });
        let mut seen = 0;
        let mut since = Instant::now();
        while since.elapsed() < Duration::from_millis(500) {
            std::thread::sleep(Duration::from_millis(50));
            let now = written.load(Ordering::Acquire);
            assert!(
                !filler.is_finished(),
                "the region was written whole: nothing waited for room"
            );
            if now != seen {
                (seen, since) = (now, Instant::now());
            }
        }
        let held_while = control.held().expect("the test machine can do this");
        go.store(true, Ordering::Release);
        std::thread::sleep(HOLD);
        stop.store(true, Ordering::Release);
        control
            .put_away(Some(&host), None)
            .expect("the test machine can do this");
        let read_took = reader.join().expect("the reader did not fail");
        let protects = writer.join().expect("the writer did not fail");
        filler.join().expect("the filler did not fail");
        (read_took, protects, held_while)
    });
    println!(
        "virtax-try: a process_vm_readv of 1 MiB put away waited {:.0} ms for room ({} MiB in memory, {} MiB put away, {} MiB room) while another thread mprotected: {}",
        read_took.as_secs_f64() * 1000.0,
        held_while.in_memory.0 / MIB,
        held_while.put_away.0 / MIB,
        held_while.room.0 / MIB,
        protects.said()
    );
    assert!(
        into.chunks(PAGE as usize).all(|page| page[100] == 0x77),
        "the read gives the pages as written"
    );
    drop(waiting);
    // SAFETY: the scratch mapping made above, no longer used.
    unsafe { libc::munmap(scratch, SCRATCH) };
    gone(&control, &first);
    // Let go once the region is gone, and with it every page put away.
    drop(away);
    crate::away::stop_putting_away(&control);
    assert!(
        read_took > HOLD / 2,
        "the read waited for room ({:.0} ms): the test shows nothing otherwise",
        read_took.as_secs_f64() * 1000.0
    );
    assert!(
        protects.worst < HOLD / 2,
        "an mprotect waited {:.3} s, behind the read that waited for room",
        protects.worst.as_secs_f64()
    );
}
