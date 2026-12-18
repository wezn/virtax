use virtax_host_module::{Memory, MemoryLayerName, Region};

use crate::common::{Base, free_memory, mapped, memory, removed, stamped, striped, threads, timed};
use crate::mapping::Mapping;

#[test]
#[ignore = "needs root and the host module loaded"]
fn faults_scale_across_threads_and_memories() {
    let stress: u64 = std::env::var("VIRTAX_TRY_PAGES")
        .ok()
        .and_then(|pages| pages.parse().ok())
        .unwrap_or(16384);
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let before = free_memory();
    let base = Base::imported(&control, "stress", stress);
    let threads = threads();
    println!("virtax-try: {threads} threads");
    let made = |count: usize, label: &str, over: &[MemoryLayerName]| -> Vec<(Region, Mapping)> {
        (0..count)
            .map(|index| mapped(&control, stress, over, &format!("{label}-{index}-{run}")))
            .collect()
    };
    let under = std::slice::from_ref(&base.layer);
    for count in [1, 4] {
        let made = made(count, &format!("stress{count}"), under);
        let mappings: Vec<&Mapping> = made.iter().map(|(_, mapping)| mapping).collect();
        let pages = stress * count as u64;
        timed(
            &format!("{count} memories, read faults from the base"),
            pages,
            || {
                striped(threads, &mappings, stress, |memory, index| {
                    assert_eq!(memory.read(index), index as u8);
                });
            },
        );
        timed(
            &format!("{count} memories, copy-on-write over a read page"),
            pages,
            || {
                striped(threads, &mappings, stress, |memory, index| {
                    memory.write(index, 0xa5)
                });
            },
        );
        for mapping in &mappings {
            for index in 0..stress {
                assert_eq!(mapping.page(index), stamped(index, 0xa5), "page {index}");
            }
        }
        removed(&control, made);
    }
    for count in [1, 4] {
        let made = made(count, &format!("fresh{count}"), under);
        let mappings: Vec<&Mapping> = made.iter().map(|(_, mapping)| mapping).collect();
        timed(
            &format!("{count} memories, first touch is a write over the base"),
            stress * count as u64,
            || {
                striped(threads, &mappings, stress, |memory, index| {
                    memory.write(index, 0x3c)
                });
            },
        );
        removed(&control, made);
    }
    for count in [1, 4] {
        let made = made(count, &format!("empty{count}"), &[]);
        let mappings: Vec<&Mapping> = made.iter().map(|(_, mapping)| mapping).collect();
        timed(
            &format!("{count} memories, writes over nothing"),
            stress * count as u64,
            || {
                striped(threads, &mappings, stress, |memory, index| {
                    memory.write(index, 0x3c)
                });
            },
        );
        removed(&control, made);
    }
    base.forgotten(&control);
    let after = free_memory();
    println!(
        "virtax-try: free memory before {} MiB, after everything is removed {} MiB",
        before >> 20,
        after >> 20
    );
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_write_through_one_mapping_is_seen_through_every_other() {
    const RACED: u64 = 4096;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let base = Base::imported(&control, "raced", RACED);
    let threads = threads().max(2);
    for round in 0..4u8 {
        let name = format!("raced-{round}-{run}");
        let (region, writer) = mapped(&control, RACED, std::slice::from_ref(&base.layer), &name);
        let reader = Mapping::of(Memory::take(&memory(&name)).unwrap().unwrap());
        let stop = std::sync::atomic::AtomicBool::new(false);
        let byte = 0x80 | round;
        std::thread::scope(|scope| {
            let readers: Vec<_> = (0..threads / 2)
                .map(|thread| {
                    let reader = reader.address();
                    let stop = &stop;
                    scope.spawn(move || {
                        let mut index = thread as u64;
                        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                            let _ = reader.read(index % RACED);
                            index += 7;
                        }
                    })
                })
                .collect();
            striped(threads - threads / 2, &[&writer], RACED, |memory, index| {
                memory.write(index, byte)
            });
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            for reader in readers {
                reader.join().unwrap();
            }
        });
        for index in 0..RACED {
            assert_eq!(
                reader.page(index),
                stamped(index, byte),
                "round {round}, page {index}"
            );
        }
        drop(reader);
        removed(&control, vec![(region, writer)]);
    }
    println!(
        "virtax-try: 4 rounds of {RACED} pages written through one mapping while {} threads read through another: every write is seen",
        threads / 2
    );
    base.forgotten(&control);
}

/// What a fault costs as a region's chain grows: a region over `over`
/// shared layers whose pages are all in the lowest of them, as a machine
/// woken from a point that was captured many times in a row finds it, read
/// and then written page by page.
#[test]
#[ignore = "needs root and the host module loaded"]
fn faults_by_depth() {
    let pages: u64 = std::env::var("VIRTAX_TRY_PAGES")
        .ok()
        .and_then(|pages| pages.parse().ok())
        .unwrap_or(65536);
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (mut region, written) = mapped(&control, pages, &[], &format!("deep-{run}"));
    for index in 0..pages {
        written.write(index, 0x5a);
    }
    for _ in 0..63 {
        region = crate::common::freeze(&control, &region);
    }
    let shared: Vec<MemoryLayerName> = region
        .chain
        .under
        .iter()
        .map(|under| match under {
            virtax_host_module::Under::Shared(layer)
            | virtax_host_module::Under::Provided(layer) => layer.clone(),
        })
        .collect();
    for over in [1usize, 8, 32, 63] {
        for threads in [1, threads()] {
            let (woken, mapping) = mapped(
                &control,
                pages,
                &shared[..over],
                &format!("woken-{over}-{threads}-{run}"),
            );
            timed(
                &format!("{} layers, {threads} threads, read faults", over + 1),
                pages,
                || {
                    striped(threads, &[&mapping], pages, |memory, index| {
                        let _ = memory.read(index);
                    })
                },
            );
            timed(
                &format!(
                    "{} layers, {threads} threads, copy-on-write faults",
                    over + 1
                ),
                pages,
                || {
                    striped(threads, &[&mapping], pages, |memory, index| {
                        memory.write(index, 0xa5)
                    })
                },
            );
            for index in [0, pages / 2, pages - 1] {
                assert_eq!(mapping.page(index)[100], 0xa5);
            }
            removed(&control, vec![(woken, mapping)]);
        }
    }
    removed(&control, vec![(region, written)]);
    crate::common::forgotten(&control, &shared);
}

/// A process with a region mapped forks (as the worker does to start a vmm,
/// with a pre_exec step) without the fork copying the region's mapping: the
/// child does not have it, and the fork takes about as long as with nothing
/// mapped.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_process_with_a_region_mapped_forks_without_copying_the_mapping() {
    const PAGES: u64 = 1 << 18;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let forked = || {
        let started = std::time::Instant::now();
        // SAFETY: the child only calls madvise and _exit, which are async-signal-safe.
        let child = unsafe { libc::fork() };
        assert!(child >= 0, "{}", std::io::Error::last_os_error());
        (child, started)
    };
    let (child, started) = forked();
    if child == 0 {
        // SAFETY: ends the child at once.
        unsafe { libc::_exit(0) };
    }
    let bare = started.elapsed();
    let mut status = 0;
    // SAFETY: waits for the child just made.
    unsafe { libc::waitpid(child, &mut status, 0) };
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("forked-{run}"));
    let address = mapping.address();
    for index in 0..PAGES {
        address.write(index, 1);
    }
    let at = address.0 as usize;
    let size = mapping.size;
    let (child, started) = forked();
    if child == 0 {
        // SAFETY: asks about the parent's mapping's range, in the child; madvise fails with ENOMEM where nothing is mapped.
        let mapped_here =
            unsafe { libc::madvise(at as *mut libc::c_void, size, libc::MADV_NORMAL) } == 0;
        // SAFETY: ends the child at once.
        unsafe { libc::_exit(i32::from(mapped_here)) };
    }
    let with_region = started.elapsed();
    // SAFETY: waits for the child just made.
    unsafe { libc::waitpid(child, &mut status, 0) };
    println!(
        "virtax-try: fork with nothing mapped took {:.3} ms, with a 1 GiB region mapped and written {:.3} ms; the child {} the mapping",
        bare.as_secs_f64() * 1000.0,
        with_region.as_secs_f64() * 1000.0,
        if libc::WEXITSTATUS(status) == 0 {
            "did not have"
        } else {
            "had"
        }
    );
    assert!(
        libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0,
        "the child does not have the region's mapping"
    );
    removed(&control, vec![(region, mapping)]);
}
