use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use virtax_host_module::{Control, Memory, PAGE};
use virtax_machine::Bytes;

use crate::common::{mapped, memory, removed};
use crate::mapping::Address;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

fn written_once(
    control: &Control,
    region: &virtax_host_module::RegionName,
    size: u64,
) -> (Duration, u64) {
    let started = Instant::now();
    let runs = control
        .written(region, Bytes(size))
        .expect("the test machine can do this")
        .expect("the region is there");
    let took = started.elapsed();
    (took, runs.iter().map(|run| run.size.0 / PAGE).sum())
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn the_pages_written_since_last_asked_are_told_fast_for_large_regions() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    for gib in [1u64, 4, 16] {
        for per_mille in [1u64, 10, 100] {
            let pages = gib * GIB / PAGE;
            let dirty = pages * per_mille / 1000;
            let stride = pages / dirty;
            let (region, mapping) = mapped(
                &control,
                pages,
                &[],
                &format!("written-{gib}-{per_mille}-{run}"),
            );
            let address = mapping.address();
            for page in 0..dirty {
                address.write(page * stride, 1);
            }
            let (_, first) = written_once(&control, &region.name, gib * GIB);
            assert_eq!(first, dirty, "every page written is told");
            let started = Instant::now();
            for page in 0..dirty {
                address.write(page * stride, 2);
            }
            let rewritten = started.elapsed();
            let (took, told) = written_once(&control, &region.name, gib * GIB);
            assert_eq!(
                told, dirty,
                "every page written again is told, and nothing else"
            );
            let (after, none) = written_once(&control, &region.name, gib * GIB);
            assert_eq!(none, 0, "asking again tells nothing new");
            println!(
                "virtax-try: {gib} GiB region, {}% of it written: told in {took:?} ({dirty} pages, {:.0} ns a page); asking again with nothing new {after:?}; writing those pages again after being told took {rewritten:?} ({:.0} ns a page)",
                per_mille as f64 / 10.0,
                took.as_nanos() as f64 / dirty as f64,
                rewritten.as_nanos() as f64 / dirty as f64
            );
            removed(&control, vec![(region, mapping)]);
        }
    }
}

struct ReadOnly {
    address: *const u8,
    size: usize,
    _memory: Memory,
}

impl ReadOnly {
    fn of(memory: Memory) -> Self {
        let size = usize::try_from(memory.size().0).expect("the test machine can do this");
        // SAFETY: a shared read-only mapping of the memory's descriptor, which the mapping keeps open.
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

    fn bytes(&self) -> &[u8] {
        // SAFETY: the whole mapping is live while self is.
        unsafe { std::slice::from_raw_parts(self.address, self.size) }
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        // SAFETY: the address and length are those mmap returned.
        unsafe { libc::munmap(self.address.cast_mut().cast(), self.size) };
    }
}

fn gb_per_second(bytes: u64, took: Duration) -> f64 {
    bytes as f64 / 1e9 / took.as_secs_f64()
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_region_is_read_by_name_to_a_socket_fast_while_its_machine_writes() {
    const SIZE: u64 = 2 * GIB;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let name = format!("read-{run}");
    let (region, mapping) = mapped(&control, SIZE / PAGE, &[], &name);
    let address = mapping.address();
    for page in 0..SIZE / PAGE {
        address.write(page, 3);
    }
    let reader = ReadOnly::of(
        Memory::take(&memory(&name))
            .expect("the test machine can do this")
            .expect("the memory is there"),
    );
    let stop = AtomicBool::new(false);
    let (copied, sent) = std::thread::scope(|scope| {
        struct Stops<'a>(&'a AtomicBool);
        impl Drop for Stops<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let _stops = Stops(&stop);
        scope.spawn(|| {
            let address: &Address = &address;
            let mut page = 0;
            while !stop.load(Ordering::Acquire) {
                address.write(page % (SIZE / PAGE), 4);
                page += 4099;
            }
        });
        let mut buffer = vec![0u8; MIB as usize];
        let started = Instant::now();
        for chunk in reader.bytes().chunks(MIB as usize) {
            buffer[..chunk.len()].copy_from_slice(chunk);
        }
        let copied = started.elapsed();
        let (mut socket, mut far) =
            std::os::unix::net::UnixStream::pair().expect("the test machine can do this");
        let drain = scope.spawn(move || {
            let mut buffer = vec![0u8; 4 * MIB as usize];
            let mut total = 0u64;
            loop {
                let read = far.read(&mut buffer).expect("the test machine can do this");
                if read == 0 {
                    break total;
                }
                total += read as u64;
            }
        });
        let started = Instant::now();
        for chunk in reader.bytes().chunks(4 * MIB as usize) {
            socket
                .write_all(chunk)
                .expect("the test machine can do this");
        }
        drop(socket);
        let received = drain.join().expect("the drain does not panic");
        let sent = started.elapsed();
        assert_eq!(
            received, SIZE,
            "every byte of the region went through the socket"
        );
        (copied, sent)
    });
    println!(
        "virtax-try: a {} GiB region read through a mapping by name while its machine writes: copied at {:.2} GB/s, sent through a local stream socket at {:.2} GB/s",
        SIZE / GIB,
        gb_per_second(SIZE, copied),
        gb_per_second(SIZE, sent)
    );
    drop(reader);
    removed(&control, vec![(region, mapping)]);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn written_pages_are_told_in_pieces_no_larger_than_asked() {
    const PAGES: u64 = 64 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("pieces-{run}"));
    let wanted: Vec<u64> = (0..PAGES).step_by(13).collect();
    for page in &wanted {
        mapping.write(*page, 1);
    }
    let mut told = Vec::new();
    let mut calls = 0;
    let mut from = 0;
    loop {
        let piece = control
            .written_at_most(&region.name, from, 7)
            .expect("the test machine can do this")
            .expect("the region is there");
        assert!(
            piece.runs.len() <= 7,
            "a piece has at most the runs asked for"
        );
        told.extend(
            piece
                .runs
                .iter()
                .flat_map(|run| run.from.0 / PAGE..(run.from.0 + run.size.0) / PAGE),
        );
        calls += 1;
        match piece.next {
            Some(next) => {
                assert!(
                    next >= from,
                    "each piece goes on from where the last one stopped"
                );
                from = next;
            }
            None => break,
        }
    }
    told.sort_unstable();
    assert_eq!(
        told, wanted,
        "every page written is told once, piece by piece"
    );
    println!(
        "virtax-try: {} written pages told in {calls} pieces of at most 7 runs",
        wanted.len()
    );
    removed(&control, vec![(region, mapping)]);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn rounds_of_written_pages_miss_nothing_a_running_machine_writes() {
    const PAGES: u64 = 64 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("rounds-{run}"));
    let address = mapping.address();
    for page in 0..PAGES {
        address.write(page, 1);
    }
    let mut image = vec![0u8; (PAGES * PAGE) as usize];
    let copy = |image: &mut Vec<u8>, runs: &[virtax_host_module::Pages]| {
        for run in runs {
            let (from, size) = (run.from.0 as usize, run.size.0 as usize);
            for page in (from..from + size).step_by(PAGE as usize) {
                image[page..page + PAGE as usize].copy_from_slice(mapping.page(page as u64 / PAGE));
            }
        }
    };
    let all = control
        .written(&region.name, region.size)
        .expect("the test machine can do this")
        .expect("the region is there");
    copy(&mut image, &all);
    let stop = AtomicBool::new(false);
    let rounds = std::thread::scope(|scope| {
        let guest = scope.spawn(|| {
            let address: &Address = &address;
            let mut tick: u64 = 0;
            while !stop.load(Ordering::Acquire) {
                tick += 1;
                let page = tick.wrapping_mul(2_654_435_761) % PAGES;
                address.write(page, (tick % 251) as u8);
            }
        });
        let mut rounds = 0;
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(3) {
            let runs = control
                .written(&region.name, region.size)
                .expect("the test machine can do this")
                .expect("the region is there");
            copy(&mut image, &runs);
            rounds += 1;
        }
        stop.store(true, Ordering::Release);
        guest.join().expect("the guest does not panic");
        rounds
    });
    let last = control
        .written(&region.name, region.size)
        .expect("the test machine can do this")
        .expect("the region is there");
    copy(&mut image, &last);
    let differ = (0..PAGES)
        .filter(|&page| {
            image[(page * PAGE) as usize..((page + 1) * PAGE) as usize] != *mapping.page(page)
        })
        .count();
    assert_eq!(
        differ, 0,
        "after {rounds} rounds and a last one, every page reads as the machine left it"
    );
    println!(
        "virtax-try: {rounds} rounds of written pages while the machine wrote, and a last one: every page matches"
    );
    removed(&control, vec![(region, mapping)]);
}

fn read_all(
    control: &Control,
    region: &virtax_host_module::RegionName,
    from: u64,
    size: u64,
) -> (Vec<u8>, Vec<u64>) {
    let mut into = vec![0u8; size as usize];
    let zeros = control
        .read(
            region,
            virtax_host_module::Pages {
                from: Bytes(from),
                size: Bytes(size),
            },
            &mut into,
        )
        .expect("the test machine can do this")
        .expect("the region is there");
    let zero_pages = zeros
        .iter()
        .flat_map(|run| run.from.0 / PAGE..(run.from.0 + run.size.0) / PAGE)
        .collect();
    (into, zero_pages)
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_region_is_read_as_its_machine_sees_it_with_zero_runs_only_named() {
    const PAGES: u64 = 16 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("seen-{run}"));
    let address = mapping.address();
    for page in (0..PAGES).filter(|page| page % 5 != 0) {
        address.write(page, (page % 250 + 1) as u8);
    }
    for page in (0..PAGES).filter(|page| page % 10 == 5) {
        mapping.page(page);
        address.write(page, 0);
    }
    let (bytes, zeros) = read_all(&control, &region.name, 0, PAGES * PAGE);
    let expected: Vec<u64> = (0..PAGES).filter(|page| page % 5 == 0).collect();
    assert_eq!(
        zeros, expected,
        "the pages never written and the ones written as zeros are named as zeros, and only they"
    );
    for page in (0..PAGES).filter(|page| page % 5 != 0) {
        assert_eq!(
            &bytes[(page * PAGE) as usize..((page + 1) * PAGE) as usize],
            mapping.page(page),
            "page {page} reads as the machine sees it"
        );
    }
    println!(
        "virtax-try: {PAGES} pages read as the machine sees them, {} named as zeros",
        zeros.len()
    );
    removed(&control, vec![(region, mapping)]);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_region_is_read_through_its_layers_the_newest_page_first() {
    const PAGES: u64 = 4 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("layered-{run}"));
    for page in 0..PAGES {
        mapping.write(page, 1);
    }
    let region = crate::common::freeze(&control, &region);
    for page in (0..PAGES).step_by(3) {
        mapping.write(page, 2);
    }
    let (bytes, zeros) = read_all(&control, &region.name, 0, PAGES * PAGE);
    assert!(zeros.is_empty(), "every page is held by some layer");
    for page in 0..PAGES {
        assert_eq!(
            &bytes[(page * PAGE) as usize..((page + 1) * PAGE) as usize],
            mapping.page(page),
            "page {page} reads from the layer that has it last"
        );
    }
    let shared = crate::common::frozen_layer(&region);
    println!(
        "virtax-try: a region over a frozen layer reads the newer page where it wrote again and the frozen one elsewhere"
    );
    removed(&control, vec![(region, mapping)]);
    crate::common::forgotten(&control, [&shared]);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_region_is_read_without_its_vmm_at_gigabytes_a_second_while_its_machine_writes() {
    const SIZE: u64 = 2 * GIB;
    const PIECE: u64 = 64 * MIB;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (region, mapping) = mapped(&control, SIZE / PAGE, &[], &format!("fast-{run}"));
    let address = mapping.address();
    for page in 0..SIZE / PAGE {
        address.write(page, 3);
    }
    let stop = AtomicBool::new(false);
    let rates = std::thread::scope(|scope| {
        struct Stops<'a>(&'a AtomicBool);
        impl Drop for Stops<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let _stops = Stops(&stop);
        scope.spawn(|| {
            let address: &Address = &address;
            let mut page = 0;
            while !stop.load(Ordering::Acquire) {
                address.write(page % (SIZE / PAGE), 4);
                page += 4099;
            }
        });
        [1u64, 4]
            .into_iter()
            .map(|threads| {
                let started = Instant::now();
                std::thread::scope(|inner| {
                    for thread in 0..threads {
                        let (control, region) = (&control, &region);
                        inner.spawn(move || {
                            let mut into = vec![0u8; PIECE as usize];
                            let mut from = thread * PIECE;
                            while from < SIZE {
                                control
                                    .read(
                                        &region.name,
                                        virtax_host_module::Pages {
                                            from: Bytes(from),
                                            size: Bytes(PIECE),
                                        },
                                        &mut into,
                                    )
                                    .expect("the test machine can do this")
                                    .expect("the region is there");
                                from += threads * PIECE;
                            }
                        });
                    }
                });
                (threads, gb_per_second(SIZE, started.elapsed()))
            })
            .collect::<Vec<_>>()
    });
    for (threads, rate) in &rates {
        println!(
            "virtax-try: a {} GiB region read without its vmm, in pieces of {} MiB, by {threads} thread(s) while its machine writes: {rate:.2} GB/s",
            SIZE / GIB,
            PIECE / MIB
        );
    }
    removed(&control, vec![(region, mapping)]);
}

/// Reads `runs` of `region` through the module on `threads` threads, each
/// taking its own runs in turn, into `image` at their places; what the module
/// names as zeros is made zeros there.
fn read_runs(
    control: &Control,
    region: &virtax_host_module::RegionName,
    runs: &[virtax_host_module::Pages],
    image: &mut [u8],
    threads: usize,
) {
    let mut pieces: Vec<(u64, &mut [u8])> = Vec::new();
    let mut rest = image;
    let mut at = 0u64;
    let mut sorted = runs.to_vec();
    sorted.sort_by_key(|run| run.from.0);
    for run in &sorted {
        let (_, after) = std::mem::take(&mut rest).split_at_mut((run.from.0 - at) as usize);
        let (here, after) = after.split_at_mut(run.size.0 as usize);
        pieces.push((run.from.0, here));
        rest = after;
        at = run.from.0 + run.size.0;
    }
    let shares: Vec<Vec<(u64, &mut [u8])>> = {
        let mut shares: Vec<Vec<(u64, &mut [u8])>> = (0..threads).map(|_| Vec::new()).collect();
        for (index, piece) in pieces.into_iter().enumerate() {
            shares[index % threads].push(piece);
        }
        shares
    };
    std::thread::scope(|scope| {
        for share in shares {
            scope.spawn(move || {
                for (from, into) in share {
                    let size = into.len() as u64;
                    let zeros = control
                        .read(
                            region,
                            virtax_host_module::Pages {
                                from: Bytes(from),
                                size: Bytes(size),
                            },
                            into,
                        )
                        .expect("the test machine can do this")
                        .expect("the region is there");
                    for zero in zeros {
                        let start = (zero.from.0 - from) as usize;
                        into[start..start + zero.size.0 as usize].fill(0);
                    }
                }
            });
        }
    });
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn rounds_read_through_the_module_miss_no_page_a_running_machine_writes_during_a_read() {
    const PAGES: u64 = 64 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("read-rounds-{run}"));
    let address = mapping.address();
    for page in (0..PAGES).filter(|page| page % 7 != 0) {
        address.write(page, 1);
    }
    let whole = [virtax_host_module::Pages {
        from: Bytes(0),
        size: region.size,
    }];
    let mut image = vec![0xa5u8; (PAGES * PAGE) as usize];
    let threads = crate::common::threads().clamp(2, 8);
    let stop = AtomicBool::new(false);
    let (rounds, pages_told) = std::thread::scope(|scope| {
        let guest = scope.spawn(|| {
            let address: &Address = &address;
            let mut tick: u64 = 0;
            while !stop.load(Ordering::Acquire) {
                tick += 1;
                let page = tick.wrapping_mul(2_654_435_761) % PAGES;
                address.write(page, (tick % 251) as u8);
            }
        });
        control
            .written(&region.name, region.size)
            .expect("the test machine can do this")
            .expect("the region is there");
        read_runs(&control, &region.name, &whole, &mut image, threads);
        let mut rounds = 1;
        let mut told = 0u64;
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(3) {
            let runs = control
                .written(&region.name, region.size)
                .expect("the test machine can do this")
                .expect("the region is there");
            told += runs.iter().map(|run| run.size.0 / PAGE).sum::<u64>();
            read_runs(&control, &region.name, &runs, &mut image, threads);
            rounds += 1;
        }
        stop.store(true, Ordering::Release);
        guest.join().expect("the guest does not panic");
        (rounds, told)
    });
    let last = control
        .written(&region.name, region.size)
        .expect("the test machine can do this")
        .expect("the region is there");
    read_runs(&control, &region.name, &last, &mut image, threads);
    let differ = (0..PAGES)
        .filter(|&page| {
            image[(page * PAGE) as usize..((page + 1) * PAGE) as usize] != *mapping.page(page)
        })
        .count();
    assert_eq!(
        differ, 0,
        "after a whole read, {rounds} rounds of written pages read through the module on {threads} threads while the machine wrote, and a last one, every page reads as the machine left it"
    );
    println!(
        "virtax-try: a whole read, {rounds} rounds ({pages_told} pages told) read through the module on {threads} threads while the machine wrote, and a last one: every page matches"
    );
    removed(&control, vec![(region, mapping)]);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_zero_run_the_module_names_lands_as_zeros_over_a_layer_below_that_is_not() {
    const PAGES: u64 = 8 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let below = {
        let (region, mapping) = mapped(&control, PAGES, &[], &format!("zeros-below-{run}"));
        for page in 0..PAGES {
            mapping.write(page, 0x77);
        }
        let frozen = crate::common::freeze(&control, &region);
        let layer = crate::common::frozen_layer(&frozen);
        removed(&control, vec![(frozen, mapping)]);
        layer
    };
    let (source, machine) = mapped(
        &control,
        PAGES,
        std::slice::from_ref(&below),
        &format!("zeros-source-{run}"),
    );
    let zeroed = |page: u64| page % 4 == 1;
    let rewritten = |page: u64| page % 4 == 2;
    for page in 0..PAGES {
        if zeroed(page) {
            // SAFETY: the page lies inside the live mapping.
            unsafe {
                std::ptr::write_bytes(
                    machine.address().0.add((page * PAGE) as usize),
                    0,
                    PAGE as usize,
                )
            };
        } else if rewritten(page) {
            machine.write(page, 0x31);
        }
    }
    let (bytes, zeros) = read_all(&control, &source.name, 0, PAGES * PAGE);
    let expected: Vec<u64> = (0..PAGES).filter(|&page| zeroed(page)).collect();
    assert_eq!(
        zeros, expected,
        "the module names as zeros the pages the machine zeroed over a layer that is not, and only them"
    );

    let name = format!("zeros-destination-{run}");
    let (destination, worker) = mapped(&control, PAGES, std::slice::from_ref(&below), &name);
    for page in 0..PAGES {
        let at = (page * PAGE) as usize;
        // SAFETY: the page lies inside the live mapping of the coming machine's memory.
        let place = unsafe { worker.address().0.add(at) };
        if zeros.contains(&page) {
            // SAFETY: as above, a whole page.
            unsafe { std::ptr::write_bytes(place, 0, PAGE as usize) };
        } else {
            // SAFETY: as above, a whole page, from the bytes read.
            unsafe { std::ptr::copy_nonoverlapping(bytes[at..].as_ptr(), place, PAGE as usize) };
        }
    }
    drop(worker);
    let vmm = crate::mapping::Mapping::of(
        Memory::take(&memory(&name))
            .expect("the test machine can do this")
            .expect("the memory is there"),
    );
    for page in 0..PAGES {
        let seen = vmm.page(page);
        if zeroed(page) {
            assert!(
                seen.iter().all(|byte| *byte == 0),
                "page {page} lands as zeros over the layer below"
            );
        } else {
            assert_eq!(
                seen,
                machine.page(page),
                "page {page} lands as the machine had it"
            );
        }
    }
    println!(
        "virtax-try: {} pages named as zeros over a layer of 0x77 land as zeros on the destination; the rest as the source had them",
        zeros.len()
    );
    removed(&control, vec![(destination, vmm), (source, machine)]);
    crate::common::forgotten(&control, [&below]);
}
