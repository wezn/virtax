//! A slot of the put-away file is given back once, whoever gets to it first:
//! a layer's last reference dropped outside the module's lock empties its
//! store while a batch holding some of its pages fails its write-back, and
//! no page of any other layer is lost to it.

use std::io::Read as _;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
use std::os::unix::fs::OpenOptionsExt as _;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

use virtax_host_module::{Control, MemoryLayerName, PAGE, Pages, Region, Storage, WriteFailure};
use virtax_machine::Bytes;

use crate::abi;
use crate::away::{
    File, HeldWriteback, fail_writebacks, pattern, put_away, reads_as, stop_putting_away,
};
use crate::common::{Slowing, free_memory, layer, own, tid};

const MIB: u64 = 1 << 20;
const KEEP: u64 = 16 * MIB;
const OTHERS: u64 = 64 * MIB;

/// Who drops the emptied layer's last reference, outside the module's lock.
#[derive(Debug, Clone, Copy)]
enum Last {
    /// A save's close of the storage device, after the layer is forgotten.
    SavesClose,
    /// A holds call that has the layer when it is forgotten.
    Holds,
    /// A forget, which frees the layer once the module's lock is released.
    Forget,
    /// A region's removal, which frees its own layer so.
    Removal,
}

/// One page that a kernel copy into stops on until it is resolved.
struct Stall {
    uffd: OwnedFd,
    page: *mut u8,
}

#[repr(C)]
struct UffdioApi {
    api: u64,
    features: u64,
    ioctls: u64,
}

#[repr(C)]
struct UffdioRegister {
    start: u64,
    len: u64,
    mode: u64,
    ioctls: u64,
}

#[repr(C)]
struct UffdioCopy {
    dst: u64,
    src: u64,
    len: u64,
    mode: u64,
    copy: i64,
}

const UFFDIO_API: libc::c_ulong = 0xc018_aa3f;
const UFFDIO_REGISTER: libc::c_ulong = 0xc020_aa00;
const UFFDIO_COPY: libc::c_ulong = 0xc028_aa03;
const UFFD_EVENT_PAGEFAULT: u8 = 0x12;

impl Stall {
    fn made() -> Self {
        // SAFETY: userfaultfd takes flags only.
        let raw = unsafe { libc::syscall(libc::SYS_userfaultfd, libc::O_CLOEXEC) };
        assert!(raw >= 0, "userfaultfd: {}", std::io::Error::last_os_error());
        // SAFETY: the descriptor was just made and is owned here alone.
        let uffd = unsafe { OwnedFd::from_raw_fd(i32::try_from(raw).expect("a descriptor")) };
        let mut api = UffdioApi {
            api: 0xAA,
            features: 0,
            ioctls: 0,
        };
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        let answer = unsafe { libc::ioctl(uffd.as_raw_fd(), UFFDIO_API, &raw mut api) };
        assert_eq!(answer, 0);
        // SAFETY: an anonymous private mapping of one page, owned here.
        let page = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                PAGE as usize,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        assert_ne!(page, libc::MAP_FAILED);
        let mut register = UffdioRegister {
            start: page as u64,
            len: PAGE,
            mode: 1,
            ioctls: 0,
        };
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        let answer = unsafe { libc::ioctl(uffd.as_raw_fd(), UFFDIO_REGISTER, &raw mut register) };
        assert_eq!(answer, 0);
        Self {
            uffd,
            page: page.cast(),
        }
    }

    /// Waits until something stops on the page.
    fn stopped(&self) {
        let mut message = [0u8; 32];
        // SAFETY: a borrowed descriptor read into a buffer that lives through the call.
        let mut file = std::mem::ManuallyDrop::new(unsafe {
            std::fs::File::from_raw_fd(self.uffd.as_raw_fd())
        });
        file.read_exact(&mut message)
            .expect("the stall says when it is met");
        assert_eq!(message[0], UFFD_EVENT_PAGEFAULT);
    }

    /// Lets what stopped on the page go on.
    fn resolved(&self) {
        let source = vec![0u8; PAGE as usize];
        let mut copy = UffdioCopy {
            dst: self.page as u64,
            src: source.as_ptr() as u64,
            len: PAGE,
            mode: 0,
            copy: 0,
        };
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        let answer = unsafe { libc::ioctl(self.uffd.as_raw_fd(), UFFDIO_COPY, &raw mut copy) };
        assert_eq!(answer, 0);
    }
}

impl Drop for Stall {
    fn drop(&mut self) {
        // SAFETY: the page was mapped by made and is unmapped once.
        unsafe { libc::munmap(self.page.cast(), PAGE as usize) };
    }
}

/// Runs the holds call on `layer` with its runs copied into `into`.
fn holds_into(layer: &MemoryLayerName, into: u64) {
    let control = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(virtax_host_module::CONTROL)
        .expect("the test machine can do this");
    let mut name = [0u8; abi::NAME_SIZE];
    name[..layer.as_str().len()].copy_from_slice(layer.as_str().as_bytes());
    let mut argument = abi::Holds {
        layer: name,
        runs: into,
        capacity: PAGE / 16,
        count: 0,
        failure: 0,
        reserved: 0,
    };
    // SAFETY: the argument is the struct this ioctl takes and points at room for capacity runs (16 bytes each); both live through the call.
    let _ = unsafe { abi::holds(control.as_raw_fd(), &raw mut argument) };
}

/// The module's lines about failed write-backs, as (pages, put back).
pub(crate) fn failures_said() -> Vec<(u64, u64)> {
    let mut log = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open("/dev/kmsg")
        .expect("the kernel log opens");
    let mut said = Vec::new();
    let mut record = [0u8; 8192];
    while let Ok(length) = log.read(&mut record) {
        let line = String::from_utf8_lossy(&record[..length]);
        let Some(rest) = line.split("virtax_host: writing ").nth(1) else {
            continue;
        };
        let pages = rest
            .split(' ')
            .next()
            .and_then(|number| number.parse().ok());
        let back = rest
            .split("): ")
            .nth(1)
            .and_then(|after| after.split(' ').next())
            .and_then(|number| number.parse().ok());
        if let (Some(pages), Some(back)) = (pages, back) {
            said.push((pages, back));
        }
    }
    said
}

/// A received layer of `bytes`, written whole through the storage device.
fn received(control: &Control, storage: &Storage, name: &MemoryLayerName, bytes: u64) {
    control
        .receive(name, Bytes(bytes))
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let incoming = storage
        .incoming(name)
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let chunk: Vec<u8> = (0..MIB / PAGE)
        .flat_map(|index| pattern(9, index))
        .collect();
    let mut at = 0;
    while at < bytes {
        incoming
            .write(at, &chunk)
            .expect("the test machine can do this");
        at += MIB;
    }
    incoming.finish().expect("the test machine can do this");
}

/// A region of `bytes` whose own layer holds every page, written through
/// the module.
fn written_region(control: &Control, bytes: u64) -> Region {
    let region = control
        .create(Bytes(bytes), &[], &own())
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let chunk: Vec<u8> = (0..MIB / PAGE)
        .flat_map(|index| pattern(9, index))
        .collect();
    let mut at = 0;
    while at < bytes {
        assert!(
            control
                .write(&region.name, Bytes(at), &chunk)
                .expect("the test machine can do this")
                .is_ok()
        );
        at += MIB;
    }
    region
}

/// A region of `size` bytes, each page written as `tag`, laid in at the
/// pace that room is made for it.
fn laid(control: &Control, tag: u64, size: u64) -> Region {
    let (region, pages) = laying(control, tag, size, u32::MAX);
    assert_eq!(pages, size / PAGE);
    region
}

/// A region of `size` bytes laid in as [`laid`] does until the put-away
/// file is full (no room three times in a row), and how many pages it took.
fn filled(control: &Control, tag: u64, size: u64) -> (Region, u64) {
    laying(control, tag, size, 3)
}

fn laying(control: &Control, tag: u64, size: u64, most_refused: u32) -> (Region, u64) {
    let region = control
        .create(Bytes(size), &[], &own())
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let mut index = 0;
    let mut refused = 0;
    while index < size / PAGE && refused < most_refused {
        let page = pattern(tag, index);
        match control
            .write(&region.name, Bytes(index * PAGE), &page)
            .expect("the test machine can do this")
        {
            Ok(_) => {
                index += 1;
                refused = 0;
            }
            Err(WriteFailure::NoRoom(_)) => refused += 1,
            Err(other) => panic!("laying {tag}: {other:?}"),
        }
    }
    (region, index)
}

fn away_of(control: &Control, region: &Region) -> u64 {
    control
        .regions()
        .expect("the test machine can do this")
        .expect("the module lists its regions")
        .into_iter()
        .find(|listed| listed.region == region.name)
        .map_or(0, |listed| listed.away.0)
}

fn waited(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(Instant::now() < deadline, "{what} within a minute");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Of the first `pages` of `region`, those that do not read as `tag` wrote
/// them.
fn wrong(control: &Control, region: &Region, tag: u64, pages: u64) -> u64 {
    let mut wrong = 0;
    let mut seen = vec![0u8; MIB as usize];
    for first in (0..pages).step_by((MIB / PAGE) as usize) {
        let count = (pages - first).min(MIB / PAGE);
        let into = &mut seen[..(count * PAGE) as usize];
        control
            .read(
                &region.name,
                Pages {
                    from: Bytes(first * PAGE),
                    size: Bytes(count * PAGE),
                },
                into,
            )
            .expect("the test machine can do this")
            .expect("the test machine can do this");
        wrong += (first..)
            .zip(into.chunks(PAGE as usize))
            .filter(|(index, page)| !reads_as(page, tag, *index))
            .count() as u64;
    }
    wrong
}

/// What `held` says is put away and what the regions' own layers say,
/// once they agree or after five seconds.
fn counted(control: &Control) -> (u64, u64) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let held = control
            .held()
            .expect("the test machine can do this")
            .put_away
            .0;
        let listed: u64 = control
            .regions()
            .expect("the test machine can do this")
            .expect("the module lists its regions")
            .iter()
            .map(|listed| listed.away.0)
            .sum();
        if held == listed || Instant::now() >= deadline {
            return (held, listed);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// One try: whether a batch holding pages of the emptied layer failed while
/// its walk had not passed them, and if so that the regions made afterwards
/// read as written and `held` counts what is put away.
fn tried(control: &Control, storage: &Storage, last: Last, attempt: u32) -> bool {
    let run = std::process::id();
    let bytes = (free_memory() / 3).min(1024 * MIB) / MIB * MIB;
    let file = File::made(&format!("given-back-{attempt}"), bytes + 4 * OTHERS);
    let emptied = layer(&format!("emptied-{run}-{attempt}"));
    let removed = matches!(last, Last::Removal).then(|| written_region(control, bytes));
    if removed.is_none() {
        received(control, storage, &emptied, bytes);
    }
    let outgoing = matches!(last, Last::SavesClose).then(|| {
        storage
            .outgoing(&emptied)
            .expect("the test machine can do this")
            .expect("the test machine can do this")
    });
    let stall = matches!(last, Last::Holds).then(Stall::made);
    let slowing = Slowing::made(1000, 1_000_000);
    let said_before = failures_said().len();
    let away = put_away(control, &file, KEEP);
    // Eviction goes through the layer in order: the batches in flight then
    // hold its last pages, far ahead of where its walk begins.
    waited("most of the layer put away", || {
        control
            .held()
            .expect("the test machine can do this")
            .put_away
            .0
            >= bytes / 10 * 9
    });
    let walker = AtomicI32::new(0);
    let reached = std::thread::scope(|scope| {
        // Hold a specific batch through the cgroup move and the removal of
        // the layer. On slow hosts the move alone can outlast all the
        // remaining write-backs. A slot given back by the walk proves the
        // store is already emptying when we fail the held batch.
        let batch = HeldWriteback::held();
        let before = control
            .held()
            .expect("the test machine can do this")
            .put_away;
        let began = Instant::now();
        let walking = match last {
            Last::SavesClose => {
                let (emptied, outgoing, slowing) = (&emptied, outgoing, &slowing);
                scope.spawn(move || {
                    slowing.slow(tid());
                    assert!(
                        control
                            .forget(emptied)
                            .expect("the test machine can do this")
                            .is_ok()
                    );
                    drop(outgoing);
                })
            }
            Last::Forget => {
                let (emptied, slowing) = (&emptied, &slowing);
                scope.spawn(move || {
                    slowing.slow(tid());
                    assert!(
                        control
                            .forget(emptied)
                            .expect("the test machine can do this")
                            .is_ok()
                    );
                })
            }
            Last::Removal => {
                let (region, slowing) = (removed.as_ref().expect("made for a removal"), &slowing);
                scope.spawn(move || {
                    slowing.slow(tid());
                    assert!(
                        control
                            .remove(&region.name)
                            .expect("the test machine can do this")
                            .is_ok()
                    );
                })
            }
            Last::Holds => {
                let stall = stall.as_ref().expect("made for holds");
                let (emptied, walker, into) = (&emptied, &walker, stall.page as u64);
                let walking = scope.spawn(move || {
                    walker.store(tid(), Ordering::Release);
                    holds_into(emptied, into);
                });
                stall.stopped();
                // Moving a thread into a cgroup waits for a grace period:
                // done first, so that the forget and the walk come at once.
                slowing.slow(walker.load(Ordering::Acquire));
                assert!(
                    control
                        .forget(emptied)
                        .expect("the test machine can do this")
                        .is_ok()
                );
                stall.resolved();
                walking
            }
        };
        waited("the walk to give back its first slots", || {
            control
                .held()
                .expect("the test machine can do this")
                .put_away
                < before
        });
        fail_writebacks(4);
        drop(batch);
        std::thread::sleep(Duration::from_millis(300));
        fail_writebacks(0);
        let said: Vec<(u64, u64)> = failures_said().into_iter().skip(said_before).collect();
        let reached = said.iter().any(|(pages, back)| back < pages);
        println!(
            "virtax-try: {last:?}, try {attempt}: the module said {said:?} of failed write-backs"
        );
        if !reached {
            slowing.release();
            walking.join().expect("the walk ends");
            return false;
        }
        // What the emptied layer held in memory may be counted until its
        // walk ends: keep is ordered just above it, so that the first region
        // is laid at once and put away in part. Eviction rests a second
        // after a failure; then the failed batch's slots are taken for the
        // first region's pages while the walk still has the emptied layer's
        // entries for them ahead of it.
        let now = control.held().expect("the test machine can do this");
        control
            .put_away(Some(&file.host()), Some(Bytes(now.in_memory.0 + KEEP / 2)))
            .expect("the test machine can do this");
        std::thread::sleep(Duration::from_millis(1200));
        let first = laid(control, 1, OTHERS);
        waited("the first region put away in part", || {
            away_of(control, &first) >= OTHERS / 2
        });
        assert!(
            !walking.is_finished(),
            "{last:?}: the emptied layer's walk is still going once the first region is put away: a kernel that does not hold it back cannot try this"
        );
        println!(
            "virtax-try: {last:?}: the first region was put away {:.1} s after the layer was let go, its walk still going",
            began.elapsed().as_secs_f64(),
        );
        slowing.release();
        walking.join().expect("the walk ends");
        control
            .put_away(Some(&file.host()), Some(Bytes(KEEP)))
            .expect("the test machine can do this");
        // The second region takes every slot left, any slot given back twice
        // among them.
        let (second, laid_second) = filled(control, 2, bytes + 4 * OTHERS);
        let (first_wrong, second_wrong) = (
            wrong(control, &first, 1, OTHERS / PAGE),
            wrong(control, &second, 2, laid_second),
        );
        let (held, listed) = counted(control);
        println!(
            "virtax-try: {last:?}: pages read wrong: {first_wrong} of the first region, {second_wrong} of the {laid_second} laid of the second; put away: held says {} pages, the regions {}",
            held / PAGE,
            listed / PAGE
        );
        assert_eq!(
            (first_wrong, second_wrong),
            (0, 0),
            "{last:?}: every page of every other layer reads as written"
        );
        assert_eq!(
            held, listed,
            "{last:?}: held counts every page put away, and only those"
        );
        for region in [first, second] {
            assert!(
                control
                    .remove(&region.name)
                    .expect("the test machine can do this")
                    .is_ok()
            );
        }
        true
    });
    drop(slowing);
    drop(away);
    if reached {
        assert_eq!(
            control
                .held()
                .expect("the test machine can do this")
                .put_away,
            Bytes(0),
            "nothing is left put away"
        );
    }
    stop_putting_away(control);
    reached
}

fn given_back_once(last: Last) {
    crate::away::test_hooks();
    let control = crate::common::open().expect("the test machine can do this");
    let storage = Storage::open().expect("the test machine can do this");
    let reached = (1..=4).any(|attempt| tried(&control, &storage, last, attempt));
    assert!(
        reached,
        "{last:?}: a failed batch met a layer being emptied in one of four tries"
    );
}

/// A save's close drops a forgotten layer's last reference, outside the
/// module's lock, and empties its store while a batch holding some of its
/// pages fails its write-back: each of those slots is given back once, by
/// the emptying, so every page of the regions made afterwards reads as
/// written and `held` counts what is put away.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_slot_is_given_back_once_when_a_batch_fails_while_a_saves_close_empties_its_layer() {
    given_back_once(Last::SavesClose);
}

/// As above, with the last reference dropped by a holds call that had the
/// layer when it was forgotten.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_slot_is_given_back_once_when_a_batch_fails_while_a_holds_call_empties_its_layer() {
    given_back_once(Last::Holds);
}

/// As above, with the layer freed by its forget once the module's lock is
/// released.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_slot_is_given_back_once_when_a_batch_fails_while_a_forget_empties_its_layer() {
    given_back_once(Last::Forget);
}

/// As above, with a region's own layer freed by the region's removal once
/// the module's lock is released.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_slot_is_given_back_once_when_a_batch_fails_while_a_removal_empties_its_layer() {
    given_back_once(Last::Removal);
}
