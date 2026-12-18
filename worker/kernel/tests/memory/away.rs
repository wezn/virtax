use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use virtax_host_module::{Control, Held, Memory, PAGE, Pages, Storage};
use virtax_machine::{Bytes, HostFile};

use crate::common::{
    away_directory, forgotten, freeze, frozen_layer, mapped, memory, own, pages, read_out, removed,
};
use crate::mapping::{Address, Mapping};

const MIB: u64 = 1 << 20;

fn word_of(tag: u64, index: u64, word: u64) -> u64 {
    (tag << 48) ^ (index << 12) ^ word
}

pub(crate) fn pattern(tag: u64, index: u64) -> Vec<u8> {
    let mut page = vec![0u8; PAGE as usize];
    for (word, bytes) in (0..).zip(page.as_chunks_mut::<8>().0) {
        *bytes = word_of(tag, index, word).to_le_bytes();
    }
    page
}

fn fill(mapping: &Mapping, tag: u64, index: u64) {
    fill_at(&mapping.address(), tag, index);
}

fn fill_at(address: &Address, tag: u64, index: u64) {
    let offset = usize::try_from(index * PAGE).expect("the test machine can do this");
    // SAFETY: the page lies inside the live, writable mapping, and a mapping's pages are aligned for u64.
    let words = unsafe { address.0.add(offset).cast::<u64>() };
    for word in 0..PAGE / 8 {
        let at = usize::try_from(word).expect("the test machine can do this");
        // SAFETY: the word lies inside the page above.
        unsafe { words.add(at).write(word_of(tag, index, word).to_le()) };
    }
}

pub(crate) fn reads_as(page: &[u8], tag: u64, index: u64) -> bool {
    (0..)
        .zip(page.as_chunks::<8>().0)
        .all(|(word, bytes)| *bytes == word_of(tag, index, word).to_le_bytes())
}

fn whole(mapping: &Mapping, tag: u64, pages: u64) -> u64 {
    (0..pages)
        .filter(|&index| !reads_as(mapping.page(index), tag, index))
        .count() as u64
}

pub(crate) struct File(PathBuf);

impl File {
    pub(crate) fn made(label: &str, size: u64) -> Self {
        let path = away_directory().join(format!("virtax-away-{label}-{}", std::process::id()));
        std::fs::File::create(&path)
            .and_then(|file| file.set_len(size))
            .expect("the test machine can do this");
        Self(path)
    }

    pub(crate) fn host(&self) -> HostFile {
        HostFile::from(self.0.clone())
    }
}

impl Drop for File {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub(crate) struct PuttingAway<'a> {
    control: &'a Control,
    file: &'a File,
}

/// The put-away is turned off when the test lets it go: unlimited, then off,
/// unless the test turned it off itself (no room and nothing put away): ordered
/// again into the same file, the put-away would be on once more, and its
/// second turn-off may find the module busy. A turn-off that does not happen
/// (the module still busy after the 10 s `ordered` waits) is never silent: it
/// fails the test that ordered it, or, when that test is failing already, is
/// said beside its failure.
impl Drop for PuttingAway<'_> {
    fn drop(&mut self) {
        if self
            .control
            .held()
            .is_ok_and(|now| now.room.0 == 0 && now.put_away.0 == 0)
        {
            return;
        }
        let turned = ordered(self.control, Some(&self.file.host()), None)
            .and_then(|()| ordered(self.control, None, None));
        if let Err(error) = turned {
            let said = format!(
                "the put-away into {} was not turned off: {error}; the tests after this one run with it still on",
                self.file.0.display()
            );
            if std::thread::panicking() {
                eprintln!("virtax-try: {said}");
            } else {
                panic!("{said}");
            }
        }
    }
}

fn ordered(
    control: &Control,
    into: Option<&HostFile>,
    keep: Option<Bytes>,
) -> Result<(), virtax_host_module::Error<virtax_host_module::Unencodable>> {
    let started = Instant::now();
    loop {
        match control.put_away(into, keep) {
            Err(virtax_host_module::Error::Host(error))
                if error.raw_os_error() == Some(libc::EBUSY)
                    && started.elapsed() < Duration::from_secs(10) =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            answer => return answer.map(|_| ()),
        }
    }
}

pub(crate) fn put_away<'a>(control: &'a Control, file: &'a File, keep: u64) -> PuttingAway<'a> {
    ordered(control, Some(&file.host()), Some(Bytes(keep))).expect("the test machine can do this");
    PuttingAway { control, file }
}

pub(crate) fn stop_putting_away(control: &Control) {
    ordered(control, None, None).expect("nothing is put away once the regions are gone");
}

fn held(control: &Control) -> Held {
    control.held().expect("the test machine can do this")
}

/// A state the away thread is asked to reach.
#[derive(Clone, Copy)]
enum Asked {
    /// At least these bytes put away.
    PutAway(u64),
    /// At most these bytes left in memory.
    InMemoryAtMost(u64),
}

/// How long the away thread has to reach a state a test asks for: about ten
/// times what it takes on a quiet rig, so that only a thread that stopped
/// putting pages away misses it, never a slow second.
const SETTLE_WITHIN: Duration = Duration::from_secs(10);

/// What the module holds once the away thread reached `asked`; a test fails
/// here, saying how far it got, when it does not within [`SETTLE_WITHIN`].
fn settled(control: &Control, asked: Asked) -> Held {
    waited(control, asked).unwrap_or_else(|missed| panic!("{missed}"))
}

/// What the module holds once the away thread reached `asked`, or, when it
/// does not within [`SETTLE_WITHIN`], how far it got, in words: for a test
/// that must stop its own threads before it fails.
fn waited(control: &Control, asked: Asked) -> Result<Held, String> {
    let done = |held: &Held| match asked {
        Asked::PutAway(bytes) => held.put_away.0 >= bytes,
        Asked::InMemoryAtMost(bytes) => held.in_memory.0 <= bytes,
    };
    let began = Instant::now();
    let deadline = began + SETTLE_WITHIN;
    let mut now = held(control);
    while !done(&now) {
        if Instant::now() >= deadline {
            return Err(format!(
                "{}: {now:?}",
                match asked {
                    Asked::PutAway(bytes) => format!(
                        "the away thread put away {} MiB of the {} MiB asked in {SETTLE_WITHIN:?}",
                        now.put_away.0 / MIB,
                        bytes / MIB
                    ),
                    Asked::InMemoryAtMost(bytes) => format!(
                        "the away thread left {} MiB in memory, over the {} MiB asked, after {SETTLE_WITHIN:?}",
                        now.in_memory.0 / MIB,
                        bytes / MIB
                    ),
                }
            ));
        }
        std::thread::sleep(Duration::from_millis(5));
        now = held(control);
    }
    // Said on every pass, so that the margin under the bound shows in each
    // gate's log and a slowdown is seen before it fails a test.
    println!(
        "virtax-try: the away thread reached {} in {} ms (bound {SETTLE_WITHIN:?})",
        match asked {
            Asked::PutAway(bytes) => format!("{} MiB put away", bytes / MIB),
            Asked::InMemoryAtMost(bytes) => format!("at most {} MiB in memory", bytes / MIB),
        },
        began.elapsed().as_millis()
    );
    Ok(now)
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn regions_beyond_keep_keep_every_byte_while_what_is_held_stays_under_keep() {
    const REGION: u64 = 96 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("beyond", 512 * MIB);
    let keep = 64 * MIB;
    let _away = put_away(&control, &file, keep);
    let made: Vec<_> = (0..2)
        .map(|which| mapped(&control, REGION, &[], &format!("beyond-{which}-{run}")))
        .collect();
    for (tag, (_, mapping)) in made.iter().enumerate() {
        for index in 0..REGION {
            fill(mapping, tag as u64, index);
        }
    }
    let after_writing = settled(&control, Asked::InMemoryAtMost(keep));
    assert!(
        after_writing.in_memory.0 <= keep,
        "what machines hold is under keep once the last batch is written back: {after_writing:?}"
    );
    assert!(
        after_writing.put_away.0 >= 2 * REGION * PAGE - keep,
        "the rest is put away: {after_writing:?}"
    );
    for (tag, (_, mapping)) in made.iter().enumerate() {
        assert_eq!(
            whole(mapping, tag as u64, REGION),
            0,
            "every byte comes back as written"
        );
    }
    let after_reading = settled(&control, Asked::InMemoryAtMost(keep));
    assert!(after_reading.in_memory.0 <= keep, "{after_reading:?}");
    println!(
        "virtax-try: {} MiB written with {} MiB kept: {} MiB put away, every page read back whole",
        2 * REGION * PAGE / MIB,
        keep / MIB,
        after_writing.put_away.0 / MIB
    );
    removed(&control, made);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "removing the regions frees the file"
    );
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_touched_page_comes_back_as_it_was_and_what_was_untouched_longest_goes_first() {
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("touch", 256 * MIB);
    let keep = 16 * MIB;
    let (region, mapping) = mapped(&control, REGION, &[], &format!("touch-{run}"));
    for index in 0..REGION {
        fill(&mapping, 7, index);
    }
    let _away = put_away(&control, &file, keep);
    let hot = 0..(4 * MIB / PAGE);
    let started = Instant::now();
    let deadline = started + Duration::from_secs(20);
    while (held(&control).in_memory.0 > keep || started.elapsed() < Duration::from_secs(3))
        && Instant::now() < deadline
    {
        let address = mapping.address();
        for index in hot.clone() {
            std::hint::black_box(address.read(index));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let now = held(&control);
    assert!(now.in_memory.0 <= keep, "{now:?}");
    let before = held(&control).put_away;
    for index in hot.clone() {
        assert_eq!(mapping.page(index), pattern(7, index).as_slice());
    }
    let after = held(&control).put_away;
    assert!(
        after >= before,
        "the pages touched all along stayed in memory: {before:?} put away before reading them, {after:?} after"
    );
    let cold = REGION - 1;
    assert_eq!(
        mapping.page(cold),
        pattern(7, cold).as_slice(),
        "a page put away comes back as it was"
    );
    println!("virtax-try: a touched page comes back as it was; the pages kept busy stay in memory");
    removed(&control, vec![(region, mapping)]);
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn with_the_file_full_a_machine_that_needs_a_page_waits_and_goes_on_once_there_is_room() {
    const REGION: u64 = 12 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("full", 8 * MIB);
    let keep = 8 * MIB;
    let _away = put_away(&control, &file, keep);
    let (first, first_mapping) = mapped(&control, REGION, &[], &format!("full-1-{run}"));
    let (second, second_mapping) = mapped(&control, REGION, &[], &format!("full-2-{run}"));
    let filled = REGION;
    for index in 0..filled {
        fill(&first_mapping, 1, index);
    }
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let address = second_mapping.address();
        let done = &done;
        let writer = scope.spawn(move || {
            for index in 0..REGION {
                fill_at(&address, 2, index);
            }
            done.store(true, Ordering::Release);
        });
        std::thread::sleep(Duration::from_secs(3));
        assert!(!done.load(Ordering::Acquire), "the writer waits for a page");
        let full = held(&control);
        assert_eq!(full.room, Bytes(0), "the file is full: {full:?}");
        assert!(full.in_memory.0 <= keep, "{full:?}");
        let released = first_mapping
            .memory
            .release(0, filled)
            .expect("the test machine can do this");
        assert_eq!(released, filled);
        let deadline = Instant::now() + Duration::from_secs(30);
        while !done.load(Ordering::Acquire) {
            if Instant::now() > deadline {
                eprintln!("virtax-try: the writer did not go on once there was room");
                std::process::abort();
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        writer.join().expect("the writer goes on");
    });
    assert!(done.load(Ordering::Acquire));
    assert_eq!(
        whole(&second_mapping, 2, REGION),
        0,
        "nothing the waiting machine wrote is lost"
    );
    println!(
        "virtax-try: with the file full the writer waited, and went on once pages were given back"
    );
    removed(
        &control,
        vec![(first, first_mapping), (second, second_mapping)],
    );
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layer_saved_while_its_pages_are_put_away_is_whole_and_stays_put_away() {
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = File::made("save", 256 * MIB);
    let keep = 8 * MIB;
    let _away = put_away(&control, &file, keep);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("save-{run}"));
    for index in 0..REGION {
        fill(&mapping, 3, index);
    }
    let frozen = freeze(&control, &region);
    let shared = frozen_layer(&frozen);
    let before = settled(&control, Asked::PutAway(REGION * PAGE - keep));
    assert!(before.put_away.0 >= REGION * PAGE - keep, "{before:?}");
    let saved = read_out(&storage, &shared);
    assert_eq!(
        saved.len() as u64,
        REGION,
        "every page of the layer is read out"
    );
    for (index, page) in &saved {
        assert_eq!(
            page.as_slice(),
            pattern(3, *index).as_slice(),
            "page {index}"
        );
    }
    let after = held(&control);
    assert!(
        after.put_away.0 >= before.put_away.0,
        "reading the layer out brings nothing back into memory: {before:?} then {after:?}"
    );
    println!(
        "virtax-try: a layer read out while {} MiB of it is put away is whole, and stays put away",
        before.put_away.0 / MIB
    );
    removed(&control, vec![(frozen, mapping)]);
    forgotten(&control, [&shared]);
    assert_eq!(held(&control).put_away, Bytes(0));
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn freezing_again_and_again_while_threads_fault_with_a_keep_ordered_reads_no_chain_that_is_gone() {
    const REGION: u64 = 16 * MIB / PAGE;
    const DEEPEST: u32 = 60;
    let seconds: u64 = std::env::var("VIRTAX_TRY_FREEZE_SECONDS")
        .ok()
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or(180);
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("freezing", 256 * MIB);
    let _away = put_away(&control, &file, 512 * MIB);
    let threads = 4 * crate::common::threads().max(2);
    let stop = AtomicBool::new(false);
    let started = Instant::now();
    let mut freezes = 0u64;
    let mut round = 0u64;
    while started.elapsed() < Duration::from_secs(seconds) {
        round += 1;
        let (region, mapping) = mapped(&control, REGION, &[], &format!("freezing-{round}-{run}"));
        stop.store(false, Ordering::Release);
        let mut region = region;
        let mut shared = Vec::new();
        std::thread::scope(|scope| {
            for thread in 0..threads {
                let address = mapping.address();
                let stop = &stop;
                scope.spawn(move || {
                    let mut pass = 0u8;
                    while !stop.load(Ordering::Acquire) {
                        pass = pass.wrapping_add(1);
                        let mut index = thread as u64;
                        while index < REGION {
                            address.write(index, pass);
                            index += threads as u64;
                        }
                    }
                });
            }
            for _ in 0..DEEPEST {
                region = freeze(&control, &region);
                shared.push(frozen_layer(&region));
                freezes += 1;
            }
            stop.store(true, Ordering::Release);
        });
        removed(&control, vec![(region, mapping)]);
        forgotten(&control, shared.iter().rev());
    }
    println!(
        "virtax-try: {freezes} freezes in {round} regions over {}s while {threads} threads faulted, with a keep ordered",
        started.elapsed().as_secs()
    );
    stop_putting_away(&control);
}

const CACHE_BOUND: u64 = 8 * MIB;

struct Resident {
    address: *mut libc::c_void,
    pages: usize,
}

// SAFETY: the mapping is read only through mincore, which takes no memory of the process but the vector it fills.
unsafe impl Send for Resident {}
// SAFETY: see Send: mincore only reads the page tables of the mapping.
unsafe impl Sync for Resident {}

impl Resident {
    fn of(file: &File) -> Self {
        let opened = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&file.0)
            .expect("the test machine can do this");
        let size = opened
            .metadata()
            .expect("the test machine can do this")
            .len();
        let length = usize::try_from(size).expect("the test machine can do this");
        // SAFETY: a shared read-only mapping of the file, only ever given to mincore and unmapped on drop.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                length,
                libc::PROT_READ,
                libc::MAP_SHARED,
                std::os::fd::AsRawFd::as_raw_fd(&opened),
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
            address,
            pages: length / PAGE as usize,
        }
    }

    fn present(&self) -> Vec<u8> {
        let mut vector = vec![0u8; self.pages];
        // SAFETY: the vector has one byte for each page of the mapping.
        let answer = unsafe {
            libc::mincore(
                self.address,
                self.pages * PAGE as usize,
                vector.as_mut_ptr(),
            )
        };
        assert_eq!(answer, 0, "{}", std::io::Error::last_os_error());
        vector
    }

    fn bytes(&self) -> Cached {
        let first = self.present();
        let second = self.present();
        Cached {
            both: first
                .iter()
                .zip(&second)
                .filter(|(before, after)| **before & **after & 1 != 0)
                .count() as u64
                * PAGE,
            one: first.iter().filter(|byte| **byte & 1 != 0).count() as u64 * PAGE,
        }
    }
}

impl Drop for Resident {
    fn drop(&mut self) {
        // SAFETY: the address and length are those mmap returned.
        unsafe { libc::munmap(self.address, self.pages * PAGE as usize) };
    }
}

#[derive(Clone, Copy, Default)]
struct Cached {
    both: u64,
    one: u64,
}

impl Cached {
    fn most(self, other: Self) -> Self {
        Self {
            both: self.both.max(other.both),
            one: self.one.max(other.one),
        }
    }
}

fn watched<T>(resident: &Resident, work: impl FnOnce() -> T) -> (T, Cached) {
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let mut most = Cached::default();
            while !done.load(Ordering::Acquire) {
                most = most.most(resident.bytes());
                std::thread::sleep(Duration::from_millis(1));
            }
            most.most(resident.bytes())
        });
        let answer = work();
        done.store(true, Ordering::Release);
        (answer, watcher.join().expect("the watcher does not panic"))
    })
}

fn mib_per_second(bytes: u64, took: Duration) -> f64 {
    bytes as f64 / MIB as f64 / took.as_secs_f64()
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn pages_go_out_and_come_back_fast_with_little_of_the_file_in_the_host_cache_at_any_time() {
    const REGION: u64 = 768 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("speed", 1024 * MIB);
    let keep = 128 * MIB;
    let resident = Resident::of(&file);
    ordered(&control, Some(&file.host()), None).expect("the test machine can do this");
    let _away = PuttingAway {
        control: &control,
        file: &file,
    };
    let (region, mapping) = mapped(&control, REGION, &[], &format!("speed-{run}"));
    let started = Instant::now();
    for index in 0..REGION {
        fill(&mapping, 7, index);
    }
    let filled = started.elapsed();
    let (out, cached_out) = watched(&resident, || {
        ordered(&control, Some(&file.host()), Some(Bytes(keep)))
            .expect("the test machine can do this");
        let started = Instant::now();
        while held(&control).in_memory.0 > keep {
            std::thread::sleep(Duration::from_millis(1));
        }
        (held(&control).put_away.0, started.elapsed())
    });
    let ((wrong, back), cached_back) = watched(&resident, || {
        let started = Instant::now();
        let wrong = whole(&mapping, 7, REGION);
        (wrong, started.elapsed())
    });
    assert_eq!(wrong, 0, "every page comes back as it was written");
    println!(
        "virtax-try: {} MiB put away at {:.0} MiB/s and brought back at {:.0} MiB/s, against {:.0} MiB/s for this test writing its pages with nothing put away; of the file in the host's page cache, at most {} KiB found by two mincore walks in a row (and {} KiB by one) while putting away and {} KiB ({} KiB) while bringing back, against a bound of {} KiB",
        out.0 / MIB,
        mib_per_second(out.0, out.1),
        mib_per_second(out.0, back),
        mib_per_second(REGION * PAGE, filled),
        cached_out.both / 1024,
        cached_out.one / 1024,
        cached_back.both / 1024,
        cached_back.one / 1024,
        CACHE_BOUND / 1024
    );
    removed(&control, vec![(region, mapping)]);
    stop_putting_away(&control);
    assert!(
        cached_out.both <= CACHE_BOUND && cached_back.both <= CACHE_BOUND,
        "the host's page cache holds at most {} KiB of the file: {} and {} bytes",
        CACHE_BOUND / 1024,
        cached_out.both,
        cached_back.both
    );
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_page_put_away_a_moment_ago_reads_right_while_its_batch_may_still_be_written_back() {
    const REGION: u64 = 192 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("moment", 512 * MIB);
    let keep = 64 * MIB;
    let _away = put_away(&control, &file, keep);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("moment-{run}"));
    let (other, pushing) = mapped(&control, REGION, &[], &format!("moment-push-{run}"));
    for index in 0..REGION {
        fill(&mapping, 1, index);
    }
    let pushed = pushing.address();
    let stop = AtomicBool::new(false);
    let checked = std::thread::scope(|scope| {
        let pusher = scope.spawn(|| {
            let mut round = 0;
            while !stop.load(Ordering::Acquire) {
                for index in 0..REGION {
                    fill_at(&pushed, 100 + round, index);
                }
                round += 1;
            }
        });
        let mut checked = 0;
        for round in 0..6u64 {
            for index in (0..REGION).rev() {
                let tag = 1 + round;
                assert_eq!(
                    mapping.page(index),
                    pattern(tag, index).as_slice(),
                    "page {index} reads as written in round {round}"
                );
                fill(&mapping, tag + 1, index);
                checked += 1;
            }
        }
        stop.store(true, Ordering::Release);
        pusher.join().expect("the pusher does not panic");
        checked
    });
    println!(
        "virtax-try: {checked} pages read right while another region kept {} MiB being put away",
        REGION * PAGE / MIB
    );
    removed(&control, vec![(region, mapping), (other, pushing)]);
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layer_removed_frozen_or_forgotten_while_its_pages_are_written_back_gives_every_slot_back() {
    const REGION: u64 = 96 * MIB / PAGE;
    const FILE: u64 = 256 * MIB;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("gone", FILE);
    let keep = 16 * MIB;
    let _away = put_away(&control, &file, keep);
    let stop = AtomicBool::new(false);
    let readings = std::thread::scope(|scope| {
        let poller = scope.spawn(|| {
            let mut readings = 0u64;
            while !stop.load(Ordering::Acquire) {
                let now = held(&control);
                assert!(
                    now.put_away.0 + now.room.0 <= FILE,
                    "what is put away and the room left never add up to more than the file: {now:?}"
                );
                readings += 1;
            }
            readings
        });
        for round in 0..4 {
            let (region, mapping) = mapped(&control, REGION, &[], &format!("gone-{round}-{run}"));
            for index in 0..REGION {
                fill(&mapping, round, index);
            }
            removed(&control, vec![(region, mapping)]);
        }
        let (region, mapping) = mapped(&control, REGION, &[], &format!("gone-frozen-{run}"));
        for index in 0..REGION {
            fill(&mapping, 9, index);
        }
        let frozen = freeze(&control, &region);
        let shared = frozen_layer(&frozen);
        assert_eq!(
            whole(&mapping, 9, REGION),
            0,
            "a region frozen while its pages are put away reads as written"
        );
        removed(&control, vec![(frozen, mapping)]);
        forgotten(&control, [&shared]);
        stop.store(true, Ordering::Release);
        poller.join().expect("the poller does not panic")
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut now = held(&control);
    while (now.put_away.0 != 0 || now.in_memory.0 != 0 || now.room.0 != FILE)
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
        now = held(&control);
    }
    assert_eq!(
        (now.put_away, now.in_memory, now.room),
        (Bytes(0), Bytes(0), Bytes(FILE)),
        "every slot of the removed and forgotten layers is free again: {now:?}"
    );
    println!(
        "virtax-try: five regions removed while their pages were written back, one frozen and forgotten: every slot came back, {readings} readings of the counts on the way"
    );
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn sixteen_threads_faulting_beyond_keep_never_wait_behind_a_whole_batch() {
    const THREADS: u64 = 16;
    const EACH: u64 = 16 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("threads", 1024 * MIB);
    let keep = 64 * MIB;
    let _away = put_away(&control, &file, keep);
    let (region, mapping) = mapped(&control, THREADS * EACH, &[], &format!("threads-{run}"));
    let address = mapping.address();
    let started = Instant::now();
    let mut times: Vec<Duration> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..THREADS)
            .map(|thread| {
                let address = &address;
                scope.spawn(move || {
                    (thread * EACH..(thread + 1) * EACH)
                        .map(|index| {
                            let at = Instant::now();
                            fill_at(address, 5, index);
                            at.elapsed()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().expect("a writer does not panic"))
            .collect()
    });
    let took = started.elapsed();
    times.sort_unstable();
    let at = |share: f64| times[((times.len() - 1) as f64 * share) as usize];
    let slowest = *times.last().expect("pages were written");
    let now = held(&control);
    println!(
        "virtax-try: {THREADS} threads wrote {} MiB beyond a keep of {} MiB in {took:?} ({} MiB put away): a page took {:?} at the median, {:?} at the 99th percentile, {:?} at the 99.9th and {slowest:?} at most",
        THREADS * EACH * PAGE / MIB,
        keep / MIB,
        now.put_away.0 / MIB,
        at(0.5),
        at(0.99),
        at(0.999)
    );
    assert_eq!(
        whole(&mapping, 5, THREADS * EACH),
        0,
        "every page reads as written"
    );
    removed(&control, vec![(region, mapping)]);
    stop_putting_away(&control);
}

const FILLER: &str = "VIRTAX_TRY_AWAY_FILLER";

#[test]
#[ignore = "run by a_worker_killed_while_pages_are_put_away_loses_nothing_its_machine_wrote"]
fn handed_memory_is_filled_until_killed() {
    let Ok(handed) = std::env::var(FILLER) else {
        return;
    };
    let mut words = handed.split(',').map(|word| word.parse::<u64>().unwrap());
    let socket = i32::try_from(words.next().unwrap()).unwrap();
    let size = usize::try_from(words.next().unwrap()).unwrap();
    let descriptor = crate::handing::receive_descriptor(socket);
    // SAFETY: a shared mapping of the descriptor just received; the process is killed while it is mapped.
    let address = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            size,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            descriptor,
            0,
        )
    };
    assert_ne!(
        address,
        libc::MAP_FAILED,
        "{}",
        std::io::Error::last_os_error()
    );
    let memory = Address(address.cast());
    let mut out = std::io::stdout();
    for index in 0..size as u64 / PAGE {
        fill_at(&memory, 9, index);
        if index % 64 == 63 {
            use std::io::Write;
            let _ = writeln!(out, "{}", index + 1);
            let _ = out.flush();
        }
    }
    std::thread::sleep(Duration::from_secs(60));
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_worker_killed_while_pages_are_put_away_loses_nothing_its_machine_wrote() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("killed", 512 * MIB);
    let keep = 64 * MIB;
    let _away = put_away(&control, &file, keep);
    for (round, eighths) in [6u64, 4, 5, 7, 6].into_iter().enumerate() {
        killed_once(&control, keep, &format!("killed-{round}-{run}"), eighths);
    }
    stop_putting_away(&control);
}

fn killed_once(control: &Control, keep: u64, name: &str, eighths: u64) {
    use std::io::BufRead;
    use std::os::fd::AsRawFd;
    const REGION: u64 = 256 * MIB / PAGE;
    let (region, mapping) = mapped(control, REGION, &[], name);
    let (ours, theirs) =
        std::os::unix::net::UnixStream::pair().expect("the test machine can do this");
    // SAFETY: clearing close-on-exec on a descriptor this process owns, so that the child inherits it.
    let inherited = unsafe { libc::fcntl(theirs.as_raw_fd(), libc::F_SETFD, 0) };
    assert_eq!(inherited, 0);
    let mut child =
        std::process::Command::new(std::env::current_exe().expect("the test machine can do this"))
            .args([
                "--ignored",
                "--exact",
                "away::handed_memory_is_filled_until_killed",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env(FILLER, format!("{},{}", theirs.as_raw_fd(), mapping.size))
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("the test machine can do this");
    drop(theirs);
    crate::handing::send_descriptor(&ours, mapping.memory.file().as_raw_fd());
    let lines =
        std::io::BufReader::new(child.stdout.take().expect("the test machine can do this")).lines();
    let (counts, counted) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in lines {
            let Ok(line) = line else { break };
            if let Ok(count) = line.trim().parse::<u64>()
                && counts.send(count).is_err()
            {
                break;
            }
        }
    });
    let started = Instant::now();
    let mut written = 0u64;
    while written < REGION * eighths / 8 {
        match counted.recv_timeout(Duration::from_secs(5)) {
            Ok(count) => written = count,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                println!(
                    "virtax-try: the filler has written {} MiB after {:?}; {:?}",
                    written * PAGE / MIB,
                    started.elapsed(),
                    held(control)
                );
                assert!(
                    started.elapsed() < Duration::from_secs(120),
                    "the filler made no progress"
                );
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    child.kill().expect("the filler is killed");
    let killed = Instant::now();
    while child
        .try_wait()
        .expect("the test machine can do this")
        .is_none()
    {
        assert!(
            killed.elapsed() < Duration::from_secs(30),
            "a filler killed while it put pages away for room ends: it has not after {:?}; {:?}",
            killed.elapsed(),
            held(control)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let at_kill = held(control);
    assert!(
        at_kill.put_away.0 > 0 || at_kill.in_memory.0 > keep,
        "pages were being put away when the filler was killed: {at_kill:?}"
    );
    assert_eq!(
        whole(&mapping, 9, written),
        0,
        "every page the killed process wrote reads as it wrote it"
    );
    println!(
        "virtax-try: a process killed after writing {} MiB while {} MiB was put away ended within {:?}, and every page it wrote reads back",
        written * PAGE / MIB,
        at_kill.put_away.0 / MIB,
        killed.elapsed()
    );
    removed(control, vec![(region, mapping)]);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_merge_over_pages_put_away_keeps_every_byte() {
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("merge", 256 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-merge-{run}"));
    for index in 0..REGION {
        fill(&mapping, 1, index);
    }
    let region = freeze(&control, &region);
    let first = frozen_layer(&region);
    for index in (0..REGION).step_by(2) {
        fill(&mapping, 2, index);
    }
    let region = freeze(&control, &region);
    let second = frozen_layer(&region);
    let _away = put_away(&control, &file, 8 * MIB);
    let deadline = Instant::now() + Duration::from_secs(20);
    while held(&control).put_away.0 < 16 * MIB && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    let away_before = held(&control).put_away;
    assert!(
        away_before.0 >= 16 * MIB,
        "pages are put away: {away_before:?}"
    );
    let merged =
        virtax_host_module::MemoryLayerName::try_from(format!("away-merged-{run}").as_str())
            .unwrap();
    control
        .merge(&region.name, &[first.clone(), second.clone()], &merged)
        .expect("the test machine can do this")
        .expect("the layers lie one on the other");
    forgotten(&control, [&first, &second]);
    let wrong = (0..REGION)
        .filter(|&index| {
            let tag = if index % 2 == 0 { 2 } else { 1 };
            mapping.page(index) != pattern(tag, index).as_slice()
        })
        .count();
    assert_eq!(wrong, 0, "every byte of the merged layers comes back");
    println!(
        "virtax-try: 2 layers of {} MiB merged with {} MiB of them put away: every byte read back",
        REGION * PAGE / MIB,
        away_before.0 / MIB
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&merged]);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// Pages laid as zeros share the module's one zero page: eviction, which puts
/// runs of a layer's pages away in batches, skips them, so every page reads
/// as laid afterwards and the zero page still reads as zeros everywhere.
#[test]
#[ignore = "needs root and the host module loaded"]
fn runs_laid_as_zeros_are_never_put_away_and_the_zero_page_stays_zeros() {
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("zeros", 128 * MIB);
    let zeros = |index: u64| index.is_multiple_of(4) || (index / 64) % 8 == 3;
    let region = control
        .create(Bytes(REGION * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let name = memory(&format!("away-zeros-{run}"));
    control.map(&region.name, &name, Bytes(0)).unwrap().unwrap();
    let away = put_away(&control, &file, 8 * MIB);
    for index in 0..REGION {
        let from = Bytes(index * PAGE);
        let answer = if zeros(index) {
            control
                .write_zeros(
                    &region.name,
                    Pages {
                        from,
                        size: Bytes(PAGE),
                    },
                )
                .unwrap()
        } else {
            control
                .write(&region.name, from, &pattern(5, index))
                .unwrap()
        };
        assert_eq!(answer, Ok(Bytes(PAGE)), "page {index} is laid");
    }
    let now = settled(&control, Asked::InMemoryAtMost(8 * MIB));
    assert!(
        now.put_away.0 >= 8 * MIB,
        "pages laid beyond keep are put away: {now:?}"
    );
    let laid = (0..REGION).filter(|index| !zeros(*index)).count() as u64;
    assert!(
        now.put_away.0 <= laid * PAGE,
        "only pages laid as bytes are put away, never the zero page: {now:?}, {laid} pages laid as bytes"
    );
    let mapping = Mapping::of(Memory::take(&name).unwrap().unwrap());
    let wrong = (0..REGION)
        .filter(|&index| {
            let page = mapping.page(index);
            if zeros(index) {
                page.iter().any(|byte| *byte != 0)
            } else {
                page != pattern(5, index).as_slice()
            }
        })
        .count();
    assert_eq!(wrong, 0, "every page reads as laid, zeros and bytes");
    let (fresh, fresh_mapping) = mapped(&control, 64, &[], &format!("away-zeros-fresh-{run}"));
    assert!(
        (0..64).all(|index| fresh_mapping.page(index).iter().all(|byte| *byte == 0)),
        "a region never written still reads as zeros: the zero page was never freed or reused"
    );
    println!(
        "virtax-try: {} MiB laid as bytes and zeros with keep 8 MiB: {} MiB put away, none of it the zero page; every page read as laid",
        REGION * PAGE / MIB,
        now.put_away.0 / MIB
    );
    removed(&control, vec![(fresh, fresh_mapping)]);
    drop(mapping);
    assert_eq!(
        control.remove(&region.name).unwrap(),
        Ok(region.name.clone())
    );
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

fn minor_faults() -> i64 {
    // SAFETY: getrusage fills the struct it is given.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: RUSAGE_THREAD and a valid struct to fill.
    let answer = unsafe { libc::getrusage(libc::RUSAGE_THREAD, &mut usage) };
    assert_eq!(answer, 0);
    usage.ru_minflt
}

/// A fault that brings a run back from the file maps the run's other pages
/// too, read only. Such a neighbour is like any page read before: written,
/// it is told written and copied into the own layer, and the frozen layer
/// under it keeps its bytes; a second process's reads through the kernel's
/// get_user_pages (as KVM's) see it whole.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_neighbour_mapped_with_a_page_brought_back_is_told_written_once_written_and_its_frozen_layer_keeps_its_bytes()
 {
    const REGION: u64 = 16 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = File::made("neighbours", 128 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-neighbours-{run}"));
    for index in 0..REGION {
        fill(&mapping, 3, index);
    }
    assert_eq!(
        pages(&control.written(&region.name, region.size).unwrap().unwrap()),
        vec![(0, REGION)],
        "every page written is told"
    );
    let region = freeze(&control, &region);
    let frozen = frozen_layer(&region);
    assert_eq!(
        control.written(&region.name, region.size).unwrap().unwrap(),
        vec![],
        "nothing is written since it was told and frozen"
    );
    let away = put_away(&control, &file, 2 * MIB);
    let now = settled(&control, Asked::PutAway(12 * MIB));
    assert!(
        now.put_away.0 >= 12 * MIB,
        "the frozen layer's pages are put away: {now:?}"
    );
    // The run 64..128 is away: reading its first page brings it back and maps the rest.
    let first = 64;
    assert!(
        reads_as(mapping.page(first), 3, first),
        "the page brought back reads as written"
    );
    let before = minor_faults();
    let neighbours_right = (first + 1..first + 64)
        .filter(|&index| reads_as(mapping.page(index), 3, index))
        .count();
    let faulted = minor_faults() - before;
    assert_eq!(neighbours_right, 63, "the neighbours read as written");
    let mut through_gup = vec![0u8; (63 * PAGE) as usize];
    let local = libc::iovec {
        iov_base: through_gup.as_mut_ptr().cast(),
        iov_len: through_gup.len(),
    };
    let remote = libc::iovec {
        iov_base: mapping.page(first + 1).as_ptr() as *mut libc::c_void,
        iov_len: through_gup.len(),
    };
    // SAFETY: both vectors name live memory of this process, of the same length.
    let read = unsafe { libc::process_vm_readv(libc::getpid(), &local, 1, &remote, 1, 0) };
    assert_eq!(
        read,
        through_gup.len() as isize,
        "{}",
        std::io::Error::last_os_error()
    );
    assert!(
        through_gup
            .chunks(PAGE as usize)
            .enumerate()
            .all(|(offset, page)| reads_as(page, 3, first + 1 + offset as u64)),
        "get_user_pages reads the neighbours as written"
    );
    let written = first + 5;
    mapping.write(written, 0x99);
    assert_eq!(
        pages(&control.written(&region.name, region.size).unwrap().unwrap()),
        vec![(written, 1)],
        "the neighbour written is told written, and only it"
    );
    assert_eq!(
        mapping.page(written)[100],
        0x99,
        "the machine sees its write"
    );
    let frozen_bytes = read_out(&storage, &frozen);
    let kept = frozen_bytes
        .iter()
        .find(|(index, _)| *index == written)
        .map(|(_, page)| page.as_slice());
    assert!(
        kept.is_some_and(|page| reads_as(page, 3, written)),
        "the frozen layer keeps the neighbour's bytes from before the write"
    );
    println!(
        "virtax-try: a run brought back maps its 63 neighbours ({faulted} faults reading them); a neighbour written is told written, and the frozen layer keeps its bytes; get_user_pages reads them whole"
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&frozen]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// The module's read of a region and a merge of its layers, each right after
/// its pages begin to be put away, so that a page may be in memory, in a
/// batch not yet written back, or in the file: each reads as written.
#[test]
#[ignore = "needs root and the host module loaded"]
fn the_module_reader_and_a_merge_read_pages_put_away_whatever_state_their_batch_is_in() {
    const REGION: u64 = 32 * MIB / PAGE;
    const ROUNDS: u64 = 5;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("batches", 512 * MIB);
    let (mut region, mapping) = mapped(&control, REGION, &[], &format!("away-batches-{run}"));
    let mut frozen = Vec::new();
    let mut away = None;
    let mut seen = vec![0u8; (REGION * PAGE) as usize];
    for round in 0..ROUNDS {
        let pages = (0..REGION).filter(|index| index % ROUNDS >= round);
        for index in pages {
            fill(&mapping, 10 + round, index);
        }
        region = freeze(&control, &region);
        frozen.push(frozen_layer(&region));
        if away.is_none() {
            away = Some(put_away(&control, &file, 4 * MIB));
        }
        let zeros = control
            .read(
                &region.name,
                Pages {
                    from: Bytes(0),
                    size: Bytes(REGION * PAGE),
                },
                &mut seen,
            )
            .unwrap()
            .unwrap();
        assert_eq!(zeros, vec![], "no page of round {round} reads as zeros");
        let wrong = seen
            .chunks(PAGE as usize)
            .enumerate()
            .filter(|(index, page)| {
                let index = *index as u64;
                !reads_as(page, 10 + (index % ROUNDS).min(round), index)
            })
            .count();
        assert_eq!(
            wrong, 0,
            "the module reads every page of round {round} as written"
        );
    }
    let now = held(&control);
    assert!(now.put_away.0 > 0, "pages were put away: {now:?}");
    let merged = virtax_host_module::MemoryLayerName::try_from(
        format!("away-batches-merged-{run}").as_str(),
    )
    .unwrap();
    control
        .merge(&region.name, &frozen, &merged)
        .expect("the test machine can do this")
        .expect("the layers lie one on the other");
    forgotten(&control, frozen.iter());
    let wrong = (0..REGION)
        .filter(|&index| {
            !reads_as(
                mapping.page(index),
                10 + (index % ROUNDS).min(ROUNDS - 1),
                index,
            )
        })
        .count();
    assert_eq!(wrong, 0, "every page of the merged layers reads as written");
    println!(
        "virtax-try: {ROUNDS} rounds read through the module while their pages were being put away, then merged: every page read as written ({} MiB put away)",
        now.put_away.0 / MIB
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&merged]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// Sets its flag when dropped, as a scope's closure ends or unwinds.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Freezes (each write-protecting the region's writable runs a stretch at a
/// time) while threads write and pages are put away all along, eviction
/// zapping them: each frozen layer reads out the same before and after the
/// writes go on, and every page written is told written.
#[test]
#[ignore = "needs root and the host module loaded"]
fn freezes_beside_eviction_keep_frozen_layers_unchanged_and_tell_every_page_written() {
    /// How long the writers may take to write anything between two freezes
    /// before the test fails: they write without pause, so only a rig or a
    /// module that holds them up takes this long.
    const WRITTEN_WITHIN: Duration = Duration::from_secs(5);
    const BUSY: u64 = 4096;
    const THREADS: u64 = 4;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = File::made("freezes", 256 * MIB);
    let (mut region, mapping) = mapped(&control, BUSY, &[], &format!("away-freezes-{run}"));
    for index in 0..BUSY {
        mapping.write(index, 1);
    }
    let away = put_away(&control, &file, 8 * MIB);
    let stop = AtomicBool::new(false);
    let mut frozen = Vec::new();
    let mut reported = std::collections::BTreeSet::new();
    std::thread::scope(|scope| {
        // The writers stop however this ends: a failed check below unwinds
        // through this guard before the scope waits for them, so the test
        // fails instead of waiting for writers that never stop. A writer stuck
        // inside a fault the module never answers cannot be stopped from
        // here, and the test then waits for it.
        let _stopping = StopOnDrop(&stop);
        for thread in 0..THREADS {
            let (address, stop) = (mapping.address(), &stop);
            scope.spawn(move || {
                let mut pass = 1u8;
                while !stop.load(Ordering::Relaxed) {
                    pass = pass.wrapping_add(1);
                    for index in (thread..BUSY).step_by(THREADS as usize) {
                        address.write(index, pass);
                    }
                }
            });
        }
        let own_holds = |region: &virtax_host_module::Region| -> u64 {
            control
                .holds(&region.chain.own)
                .unwrap()
                .unwrap()
                .iter()
                .map(|run| run.size.0 / PAGE)
                .sum()
        };
        for freezing in 1..=6 {
            std::thread::sleep(Duration::from_millis(50));
            // Each freeze after the first comes only once the writers have
            // written since the last one: a busy host may hold them past the
            // sleep, and a freeze of nothing written tests nothing.
            let deadline = Instant::now() + WRITTEN_WITHIN;
            while own_holds(&region) == 0 {
                assert!(
                    Instant::now() < deadline,
                    "the writers wrote nothing in {WRITTEN_WITHIN:?} before freeze {freezing} (a writer stuck inside a fault would keep this test from ending)"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            for run in control.written(&region.name, region.size).unwrap().unwrap() {
                reported.extend(run.from.0 / PAGE..(run.from.0 + run.size.0) / PAGE);
            }
            // What the region's own layer holds right before it is frozen:
            // it only grows until the freeze, so the frozen layer holds at
            // least this.
            let held = own_holds(&region);
            region = freeze(&control, &region);
            let shared = frozen_layer(&region);
            let first = read_out(&storage, &shared);
            frozen.push((shared, first, held));
        }
    });
    // A freeze keeps what was written since the last one: every layer held
    // pages right before its freeze, and reads out at least those.
    for (shared, first, held) in &frozen {
        assert!(!first.is_empty(), "{shared} reads out no page");
        assert!(
            first.len() as u64 >= *held,
            "{shared} held {held} pages right before its freeze, and reads out {}",
            first.len()
        );
        assert_eq!(
            &read_out(&storage, shared),
            first,
            "{shared} never changes once frozen"
        );
    }
    for run in control.written(&region.name, region.size).unwrap().unwrap() {
        reported.extend(run.from.0 / PAGE..(run.from.0 + run.size.0) / PAGE);
    }
    assert_eq!(
        reported.len() as u64,
        BUSY,
        "every page written was told written"
    );
    let now = held(&control);
    assert!(now.put_away.0 > 0, "pages were put away all along: {now:?}");
    println!(
        "virtax-try: 6 freezes while {THREADS} threads wrote with keep 8 MiB ({} MiB put away): each frozen layer read out the same before and after, every page told written",
        now.put_away.0 / MIB
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, frozen.iter().rev().map(|(shared, _, _)| shared));
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// What the module tells written is what the machine wrote, put away or not:
/// a page written and put away before it was told is told; a page put away,
/// or read back in through the module's read or through a mapping, is not
/// told written for that, so the rounds of a move never send again what
/// they only pulled in.
#[test]
#[ignore = "needs root and the host module loaded"]
fn written_tells_what_was_written_and_nothing_put_away_or_read_back_in() {
    const REGION: u64 = 16 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("written", 128 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-written-{run}"));
    let told = || pages(&control.written(&region.name, region.size).unwrap().unwrap());
    for index in 0..REGION {
        fill(&mapping, 20, index);
    }
    assert_eq!(told(), vec![(0, REGION)], "every page written is told");
    assert_eq!(told(), vec![], "and told once");
    let again: Vec<u64> = (0..REGION).step_by(7).collect();
    for &index in &again {
        fill(&mapping, 21, index);
    }
    let away = put_away(&control, &file, 2 * MIB);
    let now = settled(&control, Asked::PutAway(12 * MIB));
    assert!(
        now.put_away.0 >= 12 * MIB,
        "the region's pages are put away: {now:?}"
    );
    let expected: Vec<(u64, u64)> = again.iter().map(|&index| (index, 1)).collect();
    assert_eq!(
        told(),
        expected,
        "pages written and put away before they were told are told, and no other"
    );
    assert_eq!(told(), vec![], "putting pages away tells nothing written");
    let tag = |index: u64| if index.is_multiple_of(7) { 21 } else { 20 };
    let mut seen = vec![0u8; (REGION * PAGE) as usize];
    control
        .read(
            &region.name,
            Pages {
                from: Bytes(0),
                size: Bytes(REGION * PAGE),
            },
            &mut seen,
        )
        .unwrap()
        .unwrap();
    let wrong = seen
        .chunks(PAGE as usize)
        .enumerate()
        .filter(|(index, page)| !reads_as(page, tag(*index as u64), *index as u64))
        .count();
    assert_eq!(wrong, 0, "the module reads every page put away as written");
    assert_eq!(
        told(),
        vec![],
        "reading pages put away through the module tells nothing written"
    );
    let wrong = (0..REGION)
        .filter(|&index| !reads_as(mapping.page(index), tag(index), index))
        .count();
    assert_eq!(
        wrong, 0,
        "every page read back in through the mapping reads as written"
    );
    assert_eq!(
        told(),
        vec![],
        "reading pages back in through a mapping tells nothing written"
    );
    let now = settled(&control, Asked::PutAway(12 * MIB));
    assert_eq!(
        told(),
        vec![],
        "putting pages read back in away again tells nothing written ({now:?})"
    );
    mapping.write(3, 0x55);
    assert_eq!(
        told(),
        vec![(3, 1)],
        "a page read back in and then written is told"
    );
    println!(
        "virtax-try: written told the {} pages written before they went away, and nothing for pages put away, read back through the module or a mapping, or put away again",
        again.len()
    );
    removed(&control, vec![(region, mapping)]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// The module lists its regions: each one's own layer, the memory it lies
/// in, whether that memory is taken and mapped, and its own layer's pages in
/// memory and put away, which add up to what it wrote.
#[test]
#[ignore = "needs root and the host module loaded"]
fn the_module_lists_its_regions_with_their_pages_in_memory_and_put_away() {
    const REGION: u64 = 16 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("listed", 128 * MIB);
    let (busy, mapping) = mapped(&control, REGION, &[], &format!("listed-busy-{run}"));
    let resting = control
        .create(Bytes(64 * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let resting_memory = memory(&format!("listed-resting-{run}"));
    control
        .map(&resting.name, &resting_memory, Bytes(0))
        .unwrap()
        .unwrap();
    let bare = control
        .create(Bytes(64 * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let away = put_away(&control, &file, 4 * MIB);
    for index in 0..REGION {
        fill(&mapping, 30, index);
    }
    let now = settled(&control, Asked::PutAway(8 * MIB));
    let listed = control
        .regions()
        .unwrap()
        .expect("an ABI 2 module lists its regions");
    let find = |name: &virtax_host_module::RegionName| {
        listed
            .iter()
            .find(|entry| &entry.region == name)
            .unwrap_or_else(|| panic!("{name} is listed"))
            .clone()
    };
    let told = find(&busy.name);
    assert_eq!(told.own, busy.chain.own, "its own layer");
    assert_eq!(told.size, Bytes(REGION * PAGE));
    assert!(
        told.memory.is_some() && told.taken && told.mapped,
        "{told:?}"
    );
    assert_eq!(
        told.held.0 + told.away.0,
        REGION * PAGE,
        "its pages in memory and put away add up to what it wrote: {told:?}"
    );
    assert!(
        told.away.0 > 0,
        "some of its pages are put away: {told:?} {now:?}"
    );
    let told = find(&resting.name);
    assert_eq!(told.memory, Some(resting_memory.clone()));
    assert!(!told.taken && !told.mapped, "{told:?}");
    assert_eq!((told.held, told.away), (Bytes(0), Bytes(0)));
    let told = find(&bare.name);
    assert_eq!(told.memory, None, "{told:?}");
    println!(
        "virtax-try: {} regions listed; the busy one with {} MiB in memory and {} MiB put away, taken and mapped; one in a memory not taken; one in none",
        listed.len(),
        find(&busy.name).held.0 / MIB,
        find(&busy.name).away.0 / MIB
    );
    removed(&control, vec![(busy, mapping)]);
    for region in [&resting, &bare] {
        assert_eq!(
            control.remove(&region.name).unwrap(),
            Ok(region.name.clone())
        );
    }
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// Laying with write() past keep puts pages away; with the file full it
/// waits for room at most two seconds and answers NoRoom with what it laid,
/// and once there is room the rest is laid, every byte as written.
#[test]
#[ignore = "needs root and the host module loaded"]
fn laying_with_the_file_full_answers_no_room_within_its_bound_and_goes_on_once_there_is_room() {
    const REGION: u64 = 12 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("no-room", 8 * MIB);
    let keep = 8 * MIB;
    let away = put_away(&control, &file, keep);
    let (first, first_mapping) = mapped(&control, REGION, &[], &format!("no-room-1-{run}"));
    for index in 0..REGION {
        fill(&first_mapping, 1, index);
    }
    let destination = control
        .create(Bytes(REGION * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let name = memory(&format!("no-room-2-{run}"));
    control
        .map(&destination.name, &name, Bytes(0))
        .unwrap()
        .unwrap();
    let bytes: Vec<u8> = (0..REGION).flat_map(|index| pattern(2, index)).collect();
    let started = Instant::now();
    let answer = control.write(&destination.name, Bytes(0), &bytes).unwrap();
    let took = started.elapsed();
    let laid = match answer {
        Err(virtax_host_module::WriteFailure::NoRoom(no_room)) => no_room.laid.0,
        other => panic!("laying with the file full answers NoRoom, not {other:?}"),
    };
    assert!(
        took < Duration::from_secs(5),
        "NoRoom comes within the bound: {took:?}"
    );
    assert!(laid < REGION * PAGE, "not everything was laid: {laid}");
    let full = held(&control);
    assert_eq!(full.room, Bytes(0), "the file is full: {full:?}");
    let released = first_mapping
        .memory
        .release(0, REGION)
        .expect("the test machine can do this");
    assert_eq!(released, REGION);
    let rest = control
        .write(
            &destination.name,
            Bytes(laid),
            &bytes[usize::try_from(laid).unwrap()..],
        )
        .unwrap();
    assert_eq!(
        rest,
        Ok(Bytes(REGION * PAGE - laid)),
        "the rest is laid once there is room"
    );
    let mapping = Mapping::of(Memory::take(&name).unwrap().unwrap());
    assert_eq!(whole(&mapping, 2, REGION), 0, "every page reads as laid");
    println!(
        "virtax-try: laying 12 MiB with the file full answered NoRoom after {:.0} ms with {} MiB laid; the rest went in once pages were given back",
        took.as_secs_f64() * 1000.0,
        laid / MIB
    );
    removed(&control, vec![(first, first_mapping)]);
    drop(mapping);
    assert_eq!(
        control.remove(&destination.name).unwrap(),
        Ok(destination.name.clone())
    );
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// With the file full and a fault waiting for room, the module's lock is not
/// held for a scan of the whole slot map for each page tried: held(), which
/// takes that lock, keeps answering at once.
#[test]
#[ignore = "needs root and the host module loaded"]
fn with_the_file_full_the_module_answers_held_at_once_while_a_fault_waits_for_room() {
    const REGION: u64 = 640 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("full-held", 512 * MIB);
    let away = put_away(&control, &file, 64 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("full-held-{run}"));
    let written = std::sync::atomic::AtomicU64::new(0);
    let stop = AtomicBool::new(false);
    let host = file.host();
    let (worst, asked, now) = std::thread::scope(|scope| {
        let (written, stop, address) = (&written, &stop, mapping.address());
        let filler = scope.spawn(move || {
            for index in 0..REGION {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                address.write(index, 0x61);
                written.store(index + 1, Ordering::Release);
            }
        });
        let mut seen = 0;
        let mut since = Instant::now();
        let deadline = Instant::now() + Duration::from_secs(120);
        while since.elapsed() < Duration::from_millis(500) && Instant::now() < deadline {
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
        let now = held(&control);
        let mut worst = Duration::ZERO;
        let mut asked = 0u64;
        let until = Instant::now() + Duration::from_secs(2);
        while Instant::now() < until {
            let started = Instant::now();
            let _ = held(&control);
            worst = worst.max(started.elapsed());
            asked += 1;
        }
        stop.store(true, Ordering::Release);
        control.put_away(Some(&host), None).unwrap();
        filler.join().unwrap();
        (worst, asked, now)
    });
    println!(
        "virtax-try: with the file full ({} MiB put away, {} MiB room) and a fault waiting for room, held() answered {asked} times in 2 s, the slowest in {:.3} ms",
        now.put_away.0 / MIB,
        now.room.0 / MIB,
        worst.as_secs_f64() * 1000.0
    );
    assert_eq!(now.room, Bytes(0), "the file was full: {now:?}");
    assert!(
        worst < Duration::from_millis(20),
        "held() waited {:.3} ms behind eviction with the file full",
        worst.as_secs_f64() * 1000.0
    );
    removed(&control, vec![(region, mapping)]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// The parameter `name` of the module's test hooks, which only a module
/// built with VIRTAX_MODULE_TEST_HOOKS=1 has (the rig builds it so).
pub(crate) fn hook(name: &str) -> PathBuf {
    let path = PathBuf::from("/sys/module/virtax_host/parameters").join(name);
    assert!(
        path.exists(),
        "the module was built without test hooks: {name} needs a module built with VIRTAX_MODULE_TEST_HOOKS=1"
    );
    path
}

/// Says that this test needs the module's test hooks (the rig checks that
/// such tests are those of tests/memory/hooked), and fails it at once,
/// saying why, on a module built without them.
pub(crate) fn test_hooks() {
    println!(
        "virtax-try: this test needs the module's test hooks: {}",
        std::thread::current().name().unwrap_or("unnamed")
    );
    hook("fail_writebacks");
    hook("hold_writebacks");
    hook("probe_stack");
    hook("refuse_runs_buffer");
}

pub(crate) fn fail_writebacks(count: u32) {
    std::fs::write(hook("fail_writebacks"), format!("{count}\n"))
        .expect("the module takes the test's write-back failures");
}

/// Holds the next batch's finish until dropped: made once the away thread
/// waits in it, the batch's entries still put away.
pub(crate) struct HeldWriteback(PathBuf);

impl HeldWriteback {
    pub(crate) fn held() -> Self {
        let held = Self(hook("hold_writebacks"));
        std::fs::write(&held.0, "1\n").expect("the module holds a write-back for the test");
        let deadline = Instant::now() + Duration::from_secs(30);
        while std::fs::read_to_string(&held.0)
            .expect("the module says whether it holds a write-back")
            .trim()
            != "2"
        {
            assert!(Instant::now() < deadline, "a batch's finish is held");
            std::thread::sleep(Duration::from_millis(1));
        }
        held
    }
}

impl Drop for HeldWriteback {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, "0\n");
    }
}

fn writebacks_left_to_fail() -> u32 {
    std::fs::read_to_string(hook("fail_writebacks"))
        .expect("the module says its write-back failures left")
        .trim()
        .parse()
        .expect("the module says a number")
}

/// The stack probe of the module's test hooks: faults mark their task's
/// stack while it is on, and the most found in use is read and started again.
struct StackProbe;

impl StackProbe {
    fn on() -> Self {
        std::fs::write(hook("probe_stack"), "1\n").expect("the module probes its faults' stacks");
        let probe = Self;
        probe.started_again();
        probe
    }

    fn read(name: &str) -> u64 {
        std::fs::read_to_string(hook(name))
            .expect("the module says what its stack probe found")
            .trim()
            .parse()
            .expect("the module says a number")
    }

    fn started_again(&self) {
        for name in ["stack_at_fault", "stack_deepest"] {
            std::fs::write(hook(name), "0\n").expect("the module starts its stack probe again");
        }
    }

    /// The most bytes in use as a fault came in, and at the deepest point
    /// under one, since the probe was started; then starts it again.
    fn taken(&self) -> (u64, u64) {
        let found = (Self::read("stack_at_fault"), Self::read("stack_deepest"));
        self.started_again();
        found
    }
}

impl Drop for StackProbe {
    fn drop(&mut self) {
        let _ = std::fs::write(hook("probe_stack"), "0\n");
    }
}

/// How deep the module's deepest fault path goes on a task's stack, measured:
/// faults beyond keep, which put pages away through the file system before
/// they are answered, taken from user space and from inside system calls that
/// copy to and from the mapping (write(2) from it, read(2) into it).
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_fault_that_puts_pages_away_inside_a_system_call_leaves_a_quarter_of_the_stack() {
    test_hooks();
    const REGION: u64 = 64 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("stack", 256 * MIB);
    let _away = put_away(&control, &file, 8 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-stack-{run}"));
    let size = StackProbe::read("stack_size");
    let probe = StackProbe::on();
    for index in 0..REGION {
        fill(&mapping, 41, index);
    }
    let from_user = probe.taken();
    let copy = File::made("stack-copy", 0);
    let bytes = usize::try_from(REGION * PAGE).expect("the test machine can do this");
    let out = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&copy.0)
        .expect("the test machine can do this");
    // SAFETY: the whole live mapping, which the kernel reads to write the file.
    let written = unsafe { libc::pwrite(out.as_raw_fd(), mapping.address().0.cast(), bytes, 0) };
    assert_eq!(
        written,
        isize::try_from(bytes).unwrap(),
        "{}",
        std::io::Error::last_os_error()
    );
    let writing = probe.taken();
    for index in 0..REGION {
        fill(&mapping, 42, index);
    }
    probe.taken();
    // SAFETY: the whole live, writable mapping, which the kernel writes from the file.
    let read = unsafe { libc::pread(out.as_raw_fd(), mapping.address().0.cast(), bytes, 0) };
    assert_eq!(
        read,
        isize::try_from(bytes).unwrap(),
        "{}",
        std::io::Error::last_os_error()
    );
    let reading = probe.taken();
    drop(probe);
    println!(
        "virtax-try: a task's stack is {size} bytes; most in use as a fault came in / at the deepest point under it: from user space {} / {}, inside write(2) from the mapping {} / {}, inside read(2) into the mapping {} / {}",
        from_user.0, from_user.1, writing.0, writing.1, reading.0, reading.1
    );
    assert_eq!(
        whole(&mapping, 41, REGION),
        0,
        "every page reads as it was written to the file"
    );
    for (said, (at, deepest)) in [
        ("from user space", from_user),
        ("inside write(2)", writing),
        ("inside read(2)", reading),
    ] {
        assert!(
            at > 0 && deepest >= at,
            "faults {said} were probed: {at} / {deepest}"
        );
        assert!(
            deepest <= size * 3 / 4,
            "a fault {said} left a quarter of the stack: {deepest} of {size} bytes used"
        );
    }
    removed(&control, vec![(region, mapping)]);
    stop_putting_away(&control);
}

/// What the kernel log has said since the test began, from /dev/kmsg.
fn kernel_said(since: &str) -> bool {
    use std::io::Read as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let mut log = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open("/dev/kmsg")
        .expect("the kernel log opens");
    let mut said = String::new();
    let mut record = [0u8; 8192];
    while let Ok(length) = log.read(&mut record) {
        said.push_str(&String::from_utf8_lossy(&record[..length]));
    }
    said.contains(since)
}

/// A batch whose write-back fails loses nothing: its pages go back into
/// memory where they were, a page read meanwhile reads as written, nothing
/// is told written for it, the module says so, and later batches go out.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_batch_whose_write_back_fails_loses_nothing_and_its_pages_go_back_into_memory() {
    test_hooks();
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("writeback-fails", 128 * MIB);
    let (region, mapping) = mapped(
        &control,
        REGION,
        &[],
        &format!("away-writeback-fails-{run}"),
    );
    for index in 0..REGION {
        fill(&mapping, 40, index);
    }
    let told = || pages(&control.written(&region.name, region.size).unwrap().unwrap());
    assert_eq!(told(), vec![(0, REGION)]);
    fail_writebacks(3);
    let away = put_away(&control, &file, 4 * MIB);
    let stop = AtomicBool::new(false);
    let wrong = std::thread::scope(|scope| {
        let (stop, at) = (&stop, mapping.address().0 as usize);
        let reader = scope.spawn(move || {
            let mut wrong = 0u64;
            let mut index = 0u64;
            while !stop.load(Ordering::Acquire) {
                index = (index + 7919) % REGION;
                let offset = usize::try_from(index * PAGE).unwrap();
                // SAFETY: the page lies inside the live mapping.
                let page = unsafe {
                    std::slice::from_raw_parts((at + offset) as *const u8, PAGE as usize)
                };
                if !reads_as(page, 40, index) {
                    wrong += 1;
                }
                // Slow enough that most pages stay cold and are put away,
                // so that some reads meet pages in a batch.
                std::thread::sleep(Duration::from_micros(500));
            }
            wrong
        });
        let deadline = Instant::now() + Duration::from_secs(30);
        while writebacks_left_to_fail() != 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        // Waited for without failing here: the reader stops first.
        let now = waited(&control, Asked::PutAway(16 * MIB));
        stop.store(true, Ordering::Release);
        let wrong = reader.join().unwrap();
        assert_eq!(
            writebacks_left_to_fail(),
            0,
            "three write-backs were tried and failed"
        );
        let now = now.unwrap_or_else(|missed| panic!("later batches went out: {missed}"));
        assert!(
            now.put_away.0 >= 16 * MIB,
            "later batches went out: {now:?}"
        );
        wrong
    });
    assert_eq!(wrong, 0, "no page read wrong while write-backs failed");
    assert!(
        kernel_said("virtax_host: writing"),
        "the module said that a write-back failed and its pages went back into memory"
    );
    let mut seen = vec![0u8; (REGION * PAGE) as usize];
    control
        .read(
            &region.name,
            Pages {
                from: Bytes(0),
                size: Bytes(REGION * PAGE),
            },
            &mut seen,
        )
        .unwrap()
        .unwrap();
    let wrong = seen
        .chunks(PAGE as usize)
        .enumerate()
        .filter(|(index, page)| !reads_as(page, 40, *index as u64))
        .count();
    assert_eq!(wrong, 0, "every page reads as written through the module");
    let wrong = (0..REGION)
        .filter(|&index| !reads_as(mapping.page(index), 40, index))
        .count();
    assert_eq!(wrong, 0, "and through the mapping");
    assert_eq!(told(), vec![], "a failed write-back tells nothing written");
    println!(
        "virtax-try: 3 batches' write-backs failed: every page went back into memory and read as written, nothing was told written, and later batches went out"
    );
    removed(&control, vec![(region, mapping)]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// Laying with write() into a worker at its keep: the away thread makes the
/// room, its write-backs one batch ahead, and the laying's rate is printed.
#[test]
#[ignore = "needs root and the host module loaded"]
fn laying_at_keep_goes_at_the_away_threads_rate() {
    const REGION: u64 = 256 * MIB / PAGE;
    const CHUNK: u64 = 256;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("laying-rate", 512 * MIB);
    let away = put_away(&control, &file, 32 * MIB);
    let (busy, busy_mapping) = mapped(
        &control,
        32 * MIB / PAGE,
        &[],
        &format!("laying-rate-busy-{run}"),
    );
    for index in 0..32 * MIB / PAGE {
        fill(&busy_mapping, 50, index);
    }
    let destination = control
        .create(Bytes(REGION * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let name = memory(&format!("laying-rate-{run}"));
    control
        .map(&destination.name, &name, Bytes(0))
        .unwrap()
        .unwrap();
    // Made beforehand: in a debug build, making the pattern takes longer
    // than laying it.
    let data: Vec<u8> = (0..REGION).flat_map(|index| pattern(51, index)).collect();
    let started = Instant::now();
    for chunk in (0..REGION).step_by(CHUNK as usize) {
        let from = usize::try_from(chunk * PAGE).unwrap();
        let bytes = &data[from..from + usize::try_from(CHUNK * PAGE).unwrap()];
        assert_eq!(
            control
                .write(&destination.name, Bytes(chunk * PAGE), bytes)
                .unwrap(),
            Ok(Bytes(CHUNK * PAGE)),
            "chunk {chunk} is laid"
        );
    }
    let took = started.elapsed();
    let now = held(&control);
    println!(
        "virtax-try: 256 MiB laid with write() at a keep of 32 MiB in {:.0} ms: {:.0} MiB/s ({} MiB put away)",
        took.as_secs_f64() * 1000.0,
        256.0 / took.as_secs_f64(),
        now.put_away.0 / MIB
    );
    let mapping = Mapping::of(Memory::take(&name).unwrap().unwrap());
    assert_eq!(whole(&mapping, 51, REGION), 0, "every page reads as laid");
    drop(mapping);
    assert_eq!(
        control.remove(&destination.name).unwrap(),
        Ok(destination.name.clone())
    );
    removed(&control, vec![(busy, busy_mapping)]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// Reads of a region most of whose pages are put away: through the module's
/// read() (as a move reads), out through the storage device (as a save and a
/// hibernation do), and the put-away file itself read in order with
/// O_DIRECT, for what the disk gives; each rate is printed.
#[test]
#[ignore = "needs root and the host module loaded"]
fn reads_of_pages_put_away_go_at_the_files_rate() {
    use std::io::Read as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    const REGION: u64 = 256 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = File::made("read-rate", 512 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("read-rate-{run}"));
    for index in 0..REGION {
        fill(&mapping, 60, index);
    }
    let region = freeze(&control, &region);
    let frozen = frozen_layer(&region);
    let away = put_away(&control, &file, 16 * MIB);
    let now = settled(&control, Asked::PutAway(224 * MIB));
    assert!(
        now.put_away.0 >= 224 * MIB,
        "most pages are put away: {now:?}"
    );
    let mut seen = vec![0u8; (REGION * PAGE) as usize];
    let started = Instant::now();
    control
        .read(
            &region.name,
            Pages {
                from: Bytes(0),
                size: Bytes(REGION * PAGE),
            },
            &mut seen,
        )
        .unwrap()
        .unwrap();
    let through_read = started.elapsed();
    let wrong = seen
        .chunks(PAGE as usize)
        .enumerate()
        .filter(|(index, page)| !reads_as(page, 60, *index as u64))
        .count();
    assert_eq!(wrong, 0, "every page reads as written through read()");
    let started = Instant::now();
    let out = read_out(&storage, &frozen);
    let through_storage = started.elapsed();
    assert_eq!(out.len() as u64, REGION, "every page goes out");
    let mut direct = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(&file.0)
        .unwrap();
    const CHUNK: usize = 1 << 20;
    // SAFETY: a fresh private anonymous mapping, page-aligned as O_DIRECT needs, unmapped below.
    let buffer = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            CHUNK,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    assert_ne!(buffer, libc::MAP_FAILED);
    // SAFETY: the mapping made above, CHUNK bytes, alive until unmapped below.
    let chunk = unsafe { std::slice::from_raw_parts_mut(buffer.cast::<u8>(), CHUNK) };
    let started = Instant::now();
    let mut read = 0u64;
    while read < REGION * PAGE {
        let got = direct.read(chunk).unwrap();
        if got == 0 {
            break;
        }
        read += got as u64;
    }
    let sequential = started.elapsed();
    // SAFETY: the mapping made above.
    unsafe { libc::munmap(buffer, CHUNK) };
    let rate = |took: Duration| 256.0 / took.as_secs_f64();
    println!(
        "virtax-try: 256 MiB with {} MiB put away read: through read() {:.0} ms ({:.0} MiB/s); out through the storage device {:.0} ms ({:.0} MiB/s); the file in order with O_DIRECT {:.0} ms ({:.0} MiB/s)",
        now.put_away.0 / MIB,
        through_read.as_secs_f64() * 1000.0,
        rate(through_read),
        through_storage.as_secs_f64() * 1000.0,
        rate(through_storage),
        sequential.as_secs_f64() * 1000.0,
        rate(sequential)
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&frozen]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}
