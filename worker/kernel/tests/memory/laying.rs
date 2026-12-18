use virtax_host_module::{Control, Memory, MemoryLayerName, PAGE, Pages, WriteFailure};
use virtax_machine::Bytes;

use crate::common::{forgotten, freeze, frozen_layer, mapped, memory, own, removed};
use crate::mapping::Mapping;

const MIB: u64 = 1 << 20;
const PAGES: u64 = 8 * MIB / PAGE;
const WRITERS: u64 = 4;

/// A layer of PAGES pages, each holding its index's low byte plus one at
/// byte 100, as the pool would have brought it for a coming machine.
fn below(control: &Control, run: u32) -> MemoryLayerName {
    let (region, mapping) = mapped(control, PAGES, &[], &format!("below-{run}"));
    for page in 0..PAGES {
        mapping.write(page, below_byte(page));
    }
    let frozen = freeze(control, &region);
    let layer = frozen_layer(&frozen);
    removed(control, vec![(frozen, mapping)]);
    layer
}

fn below_byte(page: u64) -> u8 {
    (page % 250) as u8 + 1
}

fn laid_byte(page: u64) -> u8 {
    (page % 7) as u8 + 0x80
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Laid {
    Bytes,
    Zeros,
    Below,
}

fn laid(page: u64) -> Laid {
    match page % 3 {
        0 => Laid::Bytes,
        1 => Laid::Zeros,
        _ => Laid::Below,
    }
}

fn reads_as_laid(mapping: &Mapping, page: u64) -> bool {
    let bytes = mapping.page(page);
    match laid(page) {
        Laid::Bytes => bytes
            .iter()
            .enumerate()
            .all(|(at, byte)| *byte == if at == 100 { laid_byte(page) } else { 0 }),
        Laid::Zeros => bytes.iter().all(|byte| *byte == 0),
        Laid::Below => bytes
            .iter()
            .enumerate()
            .all(|(at, byte)| *byte == if at == 100 { below_byte(page) } else { 0 }),
    }
}

fn page_of(page: u64) -> Vec<u8> {
    let mut bytes = vec![0u8; PAGE as usize];
    bytes[100] = laid_byte(page);
    bytes
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn the_mapping_way_lays_bytes_and_zeros_in_the_own_layer_and_the_vmm_then_sees_them() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let base = below(&control, run);
    let name = format!("mapped-way-{run}");
    let (region, worker) = mapped(&control, PAGES, std::slice::from_ref(&base), &name);
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let address = worker.address();
            scope.spawn(move || {
                let address = address;
                for page in (0..PAGES).filter(|page| page % WRITERS == writer) {
                    let offset = usize::try_from(page * PAGE).unwrap();
                    // SAFETY: the page lies inside the live mapping, which outlives the scope.
                    let start = unsafe { address.0.add(offset) };
                    match laid(page) {
                        // SAFETY: as above, a whole page of the mapping.
                        Laid::Bytes => unsafe {
                            std::ptr::copy_nonoverlapping(
                                page_of(page).as_ptr(),
                                start,
                                PAGE as usize,
                            )
                        },
                        // SAFETY: as above.
                        Laid::Zeros => unsafe { std::ptr::write_bytes(start, 0, PAGE as usize) },
                        Laid::Below => {}
                    }
                }
            });
        }
    });
    drop(worker);
    let vmm = Mapping::of(Memory::take(&memory(&name)).unwrap().unwrap());
    let wrong = (0..PAGES)
        .filter(|&page| !reads_as_laid(&vmm, page))
        .count();
    assert_eq!(
        wrong, 0,
        "the vmm sees what the worker laid through the mapping, zeros where it wrote zeros, and the layer below elsewhere"
    );
    println!(
        "virtax-try: {PAGES} pages laid through a mapping by name by {WRITERS} writers: the vmm that takes the memory next sees every one, zeros over the layer below included"
    );
    removed(&control, vec![(region, vmm)]);
    forgotten(&control, [&base]);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn write_lays_bytes_and_zeros_in_the_own_layer_before_any_vmm_runs_it() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let base = below(&control, run);
    let before = control.held().unwrap();
    let name = format!("write-{run}");
    let region = control
        .create(Bytes(PAGES * PAGE), std::slice::from_ref(&base), &own())
        .unwrap()
        .unwrap();
    control
        .map(&region.name, &memory(&name), Bytes(0))
        .unwrap()
        .unwrap();
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let (control, region) = (&control, &region);
            scope.spawn(move || {
                for page in (0..PAGES).filter(|page| page % WRITERS == writer) {
                    let from = Bytes(page * PAGE);
                    let answer = match laid(page) {
                        Laid::Bytes => {
                            control
                                .write(&region.name, from, &vec![0xee; PAGE as usize])
                                .unwrap()
                                .unwrap();
                            control.write(&region.name, from, &page_of(page)).unwrap()
                        }
                        Laid::Zeros => control
                            .write_zeros(
                                &region.name,
                                Pages {
                                    from,
                                    size: Bytes(PAGE),
                                },
                            )
                            .unwrap(),
                        Laid::Below => continue,
                    };
                    assert_eq!(answer, Ok(Bytes(PAGE)), "page {page} is laid");
                }
            });
        }
    });
    let laid_bytes = (0..PAGES).filter(|page| laid(*page) == Laid::Bytes).count() as u64;
    let after = control.held().unwrap();
    assert_eq!(
        after.in_memory.0 - before.in_memory.0,
        laid_bytes * PAGE,
        "each page laid as bytes holds one page, a page laid twice holds only its last copy, and a run laid as zeros holds nothing"
    );
    let vmm = Mapping::of(Memory::take(&memory(&name)).unwrap().unwrap());
    assert!(
        matches!(
            control.write(&region.name, Bytes(0), &page_of(0)).unwrap(),
            Err(WriteFailure::RegionInUse(_))
        ),
        "nothing is laid while a vmm has the memory"
    );
    let wrong = (0..PAGES)
        .filter(|&page| !reads_as_laid(&vmm, page))
        .count();
    assert_eq!(
        wrong, 0,
        "the vmm sees the bytes laid, zeros where zeros were laid over the layer below, and the layer below elsewhere"
    );
    let mut seen = vec![0u8; (PAGES * PAGE) as usize];
    let zeros = control
        .read(
            &region.name,
            Pages {
                from: Bytes(0),
                size: Bytes(PAGES * PAGE),
            },
            &mut seen,
        )
        .unwrap()
        .unwrap();
    let zero_pages: Vec<u64> = zeros
        .iter()
        .flat_map(|run| run.from.0 / PAGE..(run.from.0 + run.size.0) / PAGE)
        .collect();
    let expected: Vec<u64> = (0..PAGES)
        .filter(|page| laid(*page) == Laid::Zeros)
        .collect();
    assert_eq!(
        zero_pages, expected,
        "reading the region names the runs laid as zeros, and only them"
    );
    vmm.write(1, 0x42);
    assert_eq!(
        vmm.page(1)[100],
        0x42,
        "the machine writes a page that was laid as zeros"
    );
    assert!(
        vmm.page(4).iter().all(|byte| *byte == 0),
        "the other pages laid as zeros still read as zeros"
    );
    removed(&control, vec![(region, vmm)]);
    forgotten(&control, [&base]);
    let gone = control.held().unwrap();
    assert_eq!(
        gone.in_memory,
        Bytes(before.in_memory.0 - PAGES * PAGE),
        "removing the region and its layer below gives every page back"
    );
    println!(
        "virtax-try: {PAGES} pages laid by {WRITERS} writers, each laid page holding one page and zeros none; refused while a vmm had the memory; what the vmm saw, what read named as zeros, and what was held all as laid"
    );
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_move_called_off_leaves_nothing_in_the_module_on_either_worker() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let start = control.held().unwrap();

    let (source, machine) = mapped(&control, PAGES, &[], &format!("leaving-{run}"));
    for page in 0..PAGES {
        machine.write(page, laid_byte(page));
    }
    let running = control.held().unwrap();
    let mut buffer = vec![0u8; (PAGES * PAGE) as usize];
    for round in 0..4 {
        for page in (0..PAGES).step_by(round + 2) {
            machine.write(page, round as u8 + 1);
        }
        for told in control.written(&source.name, source.size).unwrap().unwrap() {
            let at = told.from.0 as usize;
            control
                .read(
                    &source.name,
                    told,
                    &mut buffer[at..at + told.size.0 as usize],
                )
                .unwrap()
                .unwrap();
        }
    }
    let after_rounds = control.held().unwrap();
    assert_eq!(
        (
            after_rounds.in_memory,
            after_rounds.layers,
            after_rounds.regions
        ),
        (running.in_memory, running.layers, running.regions),
        "rounds of written pages and reads leave nothing held on the source"
    );

    let base = below(&control, run);
    let name = format!("coming-{run}");
    let coming = control
        .create(Bytes(PAGES * PAGE), std::slice::from_ref(&base), &own())
        .unwrap()
        .unwrap();
    control
        .map(&coming.name, &memory(&name), Bytes(0))
        .unwrap()
        .unwrap();
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let (control, coming) = (&control, &coming);
            scope.spawn(move || {
                for page in (0..PAGES).filter(|page| page % WRITERS == writer) {
                    let from = Bytes(page * PAGE);
                    match laid(page) {
                        Laid::Bytes => drop(
                            control
                                .write(&coming.name, from, &page_of(page))
                                .unwrap()
                                .unwrap(),
                        ),
                        Laid::Zeros => drop(
                            control
                                .write_zeros(
                                    &coming.name,
                                    Pages {
                                        from,
                                        size: Bytes(PAGE),
                                    },
                                )
                                .unwrap()
                                .unwrap(),
                        ),
                        Laid::Below => {}
                    }
                }
            });
        }
    });
    let prepared = Mapping::of(Memory::take(&memory(&name)).unwrap().unwrap());
    assert!(
        reads_as_laid(&prepared, 0) && reads_as_laid(&prepared, 1),
        "the prepared vmm has the memory as it was laid"
    );

    removed(&control, vec![(coming, prepared)]);
    forgotten(&control, [&base]);
    assert!(
        Memory::take(&memory(&name)).unwrap().is_err(),
        "the coming machine's memory is gone by name"
    );
    removed(&control, vec![(source, machine)]);
    let end = control.held().unwrap();
    assert_eq!(
        (end.in_memory, end.layers, end.regions),
        (start.in_memory, start.layers, start.regions),
        "a move called off leaves nothing held, no layer and no region on either worker"
    );
    println!(
        "virtax-try: a move called off after 4 rounds on the source and {PAGES} pages laid on the destination leaves the module as it was on both"
    );
}

/// The page faults the calling thread has taken so far, minor and major.
fn faults_of_this_thread() -> u64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: getrusage fills the rusage it is given.
    let done = unsafe { libc::getrusage(libc::RUSAGE_THREAD, usage.as_mut_ptr()) };
    assert_eq!(done, 0, "getrusage answers");
    // SAFETY: getrusage succeeded and filled it.
    let usage = unsafe { usage.assume_init() };
    u64::try_from(usage.ru_minflt + usage.ru_majflt).expect("faults are counted up from zero")
}

/// Lays `page` through the mapping at `address` as a move does: `bytes`, or
/// zeros written over it.
fn lay_page(address: &crate::mapping::Address, page: u64, bytes: Option<&[u8]>) {
    let offset = usize::try_from(page * PAGE).expect("a page of the mapping");
    // SAFETY: the page lies inside the live mapping, which outlives the call.
    let start = unsafe { address.0.add(offset) };
    match bytes {
        // SAFETY: as above, a whole page of the mapping.
        None => unsafe { std::ptr::write_bytes(start, 0, PAGE as usize) },
        // SAFETY: as above, and `bytes` is a whole page.
        Some(bytes) => unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), start, PAGE as usize)
        },
    }
}

/// What the worker a machine moves to lays in round 0, as bytes or as zeros
/// through its mapping, is laid again by the last with no page fault: the
/// pages are its own and mapped writable already, so the last touches none
/// for the first time while the machine is held still. A page round 0 did not
/// lay, which the layer brought below holds, faults once when the last lays
/// it: the one copy of it into the machine's own layer.
#[test]
#[ignore = "needs root and the host module loaded"]
fn the_last_lays_again_what_round_0_laid_without_a_page_fault() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let base = below(&control, run);
    let name = format!("last-faults-{run}");
    let (region, worker) = mapped(&control, PAGES, std::slice::from_ref(&base), &name);
    let address = worker.address();
    for page in 0..PAGES {
        match laid(page) {
            Laid::Bytes => lay_page(&address, page, Some(&page_of(page))),
            Laid::Zeros => lay_page(&address, page, None),
            Laid::Below => {}
        }
    }
    let laid_before: Vec<u64> = (0..PAGES)
        .filter(|page| laid(*page) != Laid::Below)
        .collect();
    let below_only: Vec<u64> = (0..PAGES)
        .filter(|page| laid(*page) == Laid::Below)
        .collect();
    let (again, first) = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let last = page_of(0);
                faults_of_this_thread();
                let before = faults_of_this_thread();
                for &page in &laid_before {
                    lay_page(&address, page, Some(&last));
                }
                let again = faults_of_this_thread() - before;
                let before = faults_of_this_thread();
                for &page in &below_only {
                    lay_page(&address, page, Some(&last));
                }
                (again, faults_of_this_thread() - before)
            })
            .join()
            .unwrap()
    });
    println!(
        "virtax-try: the last laid {} pages round 0 had laid with {again} faults, and {} pages only the layer below held with {first} faults",
        laid_before.len(),
        below_only.len()
    );
    assert_eq!(
        again, 0,
        "a page round 0 laid, as bytes or as zeros, takes no fault when the last lays it again"
    );
    assert!(
        first <= below_only.len() as u64,
        "a page only the layer below held faults at most once when the last lays it"
    );
    drop(worker);
    let vmm = Mapping::of(Memory::take(&memory(&name)).unwrap().unwrap());
    for page in 0..PAGES {
        assert_eq!(vmm.page(page), page_of(0).as_slice(), "page {page}");
    }
    removed(&control, vec![(region, vmm)]);
    forgotten(&control, [&base]);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn the_module_says_the_abi_number_this_build_knows() {
    assert_eq!(
        virtax_host_module::module_abi().expect("the module's parameters read"),
        Some(crate::abi::VERSION),
        "the loaded module says the number abi.h, abi.zig and src/abi.rs say"
    );
    assert_eq!(
        virtax_host_module::known_abi().expect("this build knows the module's ABI"),
        Some(crate::abi::VERSION)
    );
    println!(
        "virtax-try: the module says ABI {}, which this build knows",
        crate::abi::VERSION
    );
}

/// A memory taken open, as a vmm built ahead of a move's last takes it, is
/// laid into with write() while taken; the taker's mapping sees each page
/// laid; once the taker seals it, write() is refused, and the seal returns
/// only once no write() it let through still lays: what the taker's mapping
/// reads as soon as the seal returns is every byte of the last write let
/// through, and of no other. (When a write() returns to its caller is not
/// that: it hands its answer back after its laying has ended, and the seal
/// may return in between.)
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_memory_taken_open_is_laid_into_until_its_taker_seals_it_and_the_seal_waits_for_writes_in_flight()
 {
    const SIZE: u64 = 64 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let region = control
        .create(Bytes(SIZE * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let name = memory(&format!("open-{run}"));
    control.map(&region.name, &name, Bytes(0)).unwrap().unwrap();
    let taken = Memory::take_open(&name).unwrap().unwrap();
    let vmm = Mapping::of(Memory::take_open(&name).unwrap().unwrap());
    let first = vec![0x31u8; PAGE as usize];
    assert_eq!(
        control.write(&region.name, Bytes(0), &first).unwrap(),
        Ok(Bytes(PAGE)),
        "a memory taken open is laid into"
    );
    assert_eq!(
        vmm.page(0)[100],
        0x31,
        "the taker's mapping sees the page laid"
    );
    let second = vec![0x32u8; PAGE as usize];
    control
        .write(&region.name, Bytes(0), &second)
        .unwrap()
        .unwrap();
    assert_eq!(
        vmm.page(0)[100],
        0x32,
        "and the page laid again in its place, mapped before"
    );
    // Whole writes of the region, each with the other of two stamps, so that
    // a write still laying when the seal returned would leave pages of both.
    let stamps = [0x41u8, 0x42].map(|stamp| vec![stamp; (SIZE * PAGE) as usize]);
    let writes = std::sync::Mutex::new(Vec::new());
    let seen = std::thread::scope(|scope| {
        let (control, region, stamps, writes) = (&control, &region, &stamps, &writes);
        let writer = scope.spawn(move || {
            for turn in 0.. {
                let stamp = &stamps[turn % 2];
                let answer = control.write(&region.name, Bytes(0), stamp).unwrap();
                let refused = matches!(answer, Err(WriteFailure::RegionInUse(_)));
                writes.lock().unwrap().push((stamp[0], refused));
                if refused {
                    break;
                }
            }
        });
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(vmm.memory.seal().unwrap(), virtax_host_module::Sealed::Now);
        // Read at once, while the writer may still be on its way out of its
        // last write: each page's one byte, or None for a page of mixed bytes.
        let seen: Vec<Option<u8>> = (0..SIZE)
            .map(|index| {
                let page = vmm.page(index);
                page.iter().all(|byte| *byte == page[0]).then_some(page[0])
            })
            .collect();
        writer.join().unwrap();
        seen
    });
    let writes = writes.into_inner().unwrap();
    let laid: Vec<u8> = writes
        .iter()
        .filter(|(_, refused)| !refused)
        .map(|(stamp, _)| *stamp)
        .collect();
    let last = *laid
        .last()
        .unwrap_or_else(|| panic!("writes were laid before the seal: {writes:?}"));
    let other = seen.iter().filter(|page| **page != Some(last)).count();
    assert_eq!(
        other,
        0,
        "what the vmm read as the seal returned holds every byte of the last write let through ({last:#x}, the {}th), and {other} of {SIZE} pages hold other bytes",
        laid.len()
    );
    assert!(
        writes.last().is_some_and(|(_, refused)| *refused),
        "after the seal write() is refused"
    );
    assert!(
        matches!(
            control.write(&region.name, Bytes(0), &first).unwrap(),
            Err(WriteFailure::RegionInUse(_))
        ),
        "a sealed memory is refused"
    );
    assert_eq!(
        vmm.page(SIZE - 1)[100],
        last,
        "the taker sees what was laid before the seal"
    );
    assert_eq!(
        vmm.memory.seal().unwrap(),
        virtax_host_module::Sealed::Already,
        "sealing again changes nothing and says so"
    );
    println!(
        "virtax-try: {} writes of 64 MiB laid into a memory taken open; as the seal returned the vmm read every byte of the last of them, and write() was refused after it",
        laid.len()
    );
    drop(vmm);
    drop(taken);
    assert_eq!(
        control.remove(&region.name).unwrap(),
        Ok(region.name.clone())
    );
    let region = control
        .create(Bytes(64 * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let name = memory(&format!("open-gone-{run}"));
    control.map(&region.name, &name, Bytes(0)).unwrap().unwrap();
    let plain = Memory::take(&name).unwrap().unwrap();
    assert_eq!(
        plain.seal().unwrap(),
        virtax_host_module::Sealed::Already,
        "a plain take is sealed"
    );
    drop(plain);
    let gone = Memory::take_open(&name).unwrap().unwrap();
    control
        .write(&region.name, Bytes(0), &first)
        .unwrap()
        .unwrap();
    drop(gone);
    assert_eq!(
        control.write(&region.name, Bytes(PAGE), &first).unwrap(),
        Ok(Bytes(PAGE)),
        "a memory taken open and let go unsealed is no one's"
    );
    assert_eq!(
        control.remove(&region.name).unwrap(),
        Ok(region.name.clone()),
        "and its region is removed like any other"
    );
}
