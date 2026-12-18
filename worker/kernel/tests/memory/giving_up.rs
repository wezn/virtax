//! Giving up a large layer holds up no other machine's work in the module:
//! what it frees is freed with the module's lock released.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use virtax_host_module::{Control, PAGE, Pages, Storage};
use virtax_machine::Bytes;

use crate::away::{File, put_away, stop_putting_away};
use crate::common::{Base, PAGES, Slowing, base_page, free_memory, layer, own, tid};

const MIB: u64 = 1 << 20;

/// Pages to hand in, made once: making them is slow in a test built without
/// optimisation, and would be counted as the hand-in's own time.
fn chunk() -> &'static [u8] {
    static CHUNK: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();
    CHUNK.get_or_init(|| (0..4 * MIB / PAGE).flat_map(base_page).collect())
}

/// A received layer of `bytes`, every page written through the storage
/// device by four writers at once, and finished.
fn received(
    control: &Control,
    storage: &Storage,
    name: &str,
    bytes: u64,
) -> virtax_host_module::MemoryLayerName {
    let made = layer(name);
    control
        .receive(&made, Bytes(bytes))
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let incoming = storage
        .incoming(&made)
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let data = chunk();
    let chunk = data.len() as u64;
    let writers = 4u64;
    std::thread::scope(|scope| {
        for writer in 0..writers {
            let incoming = &incoming;
            scope.spawn(move || {
                let mut at = writer * chunk;
                while at < bytes {
                    let length = chunk.min(bytes - at) as usize;
                    incoming
                        .write(at, &data[..length])
                        .expect("the test machine can do this");
                    at += writers * chunk;
                }
            });
        }
    });
    incoming.finish().expect("the test machine can do this");
    made
}

/// What is given up beside other work.
#[derive(Debug, Clone, Copy)]
enum Large {
    /// A received layer, forgotten.
    Layer,
    /// A region whose own layer holds every page, removed.
    Region,
    /// A received layer forgotten while a save holds it: the save's close
    /// frees it.
    Held,
    /// A region over a chain as deep as the module takes, the first layer
    /// holding every page, removed, and every layer of the chain forgotten.
    Chain,
}

/// A region of `bytes` whose own layer holds every page.
fn written(control: &Control, bytes: u64) -> virtax_host_module::Region {
    let region = control
        .create(Bytes(bytes), &[], &own())
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let data = chunk();
    let mut at = 0;
    while at < bytes {
        let length = (data.len() as u64).min(bytes - at) as usize;
        assert!(
            control
                .write(&region.name, Bytes(at), &data[..length])
                .expect("the test machine can do this")
                .is_ok()
        );
        at += length as u64;
    }
    region
}

/// Makes `large` of `bytes` and says how to give it up.
fn made(
    control: &Control,
    storage: &Storage,
    large: Large,
    bytes: u64,
) -> Box<dyn FnOnce(&Control) + Send> {
    let run = std::process::id();
    match large {
        Large::Layer => {
            let layer = received(control, storage, &format!("given-up-{run}"), bytes);
            Box::new(move |control: &Control| {
                assert_eq!(
                    control
                        .forget(&layer)
                        .expect("the test machine can do this"),
                    Ok(layer.clone())
                );
            })
        }
        Large::Region => {
            let region = written(control, bytes);
            Box::new(move |control: &Control| {
                assert!(
                    control
                        .remove(&region.name)
                        .expect("the test machine can do this")
                        .is_ok()
                );
            })
        }
        Large::Held => {
            let layer = received(control, storage, &format!("given-up-{run}"), bytes);
            let outgoing = storage
                .outgoing(&layer)
                .expect("the test machine can do this")
                .expect("the test machine can do this");
            Box::new(move |control: &Control| {
                assert_eq!(
                    control
                        .forget(&layer)
                        .expect("the test machine can do this"),
                    Ok(layer.clone())
                );
                drop(outgoing);
            })
        }
        Large::Chain => {
            let mut region = written(control, bytes);
            while region.chain.under.len() + 1 < MOST_LAYERS {
                region = control
                    .freeze(&region.name, &own())
                    .expect("the test machine can do this")
                    .expect("the test machine can do this");
                assert!(
                    control
                        .write(&region.name, Bytes(0), &chunk()[..PAGE as usize])
                        .expect("the test machine can do this")
                        .is_ok()
                );
            }
            Box::new(move |control: &Control| {
                assert!(
                    control
                        .remove(&region.name)
                        .expect("the test machine can do this")
                        .is_ok()
                );
                for under in region.chain.under.iter().rev() {
                    let virtax_host_module::Under::Shared(layer) = under else {
                        panic!("a frozen layer is shared")
                    };
                    assert_eq!(
                        control.forget(layer).expect("the test machine can do this"),
                        Ok(layer.clone())
                    );
                }
            })
        }
    }
}

/// The deepest chain the module takes, its own layer included.
const MOST_LAYERS: usize = 64;

/// How long the slowest of each of `beside`'s operations took while `large`
/// of `bytes` was given up, and how long the give-up took. The thread that
/// gives it up runs a tenth of the time, so that freeing takes long enough
/// to tell on any machine: its frees are placed among the other work.
fn beside_a_give_up(
    bytes: u64,
    large: Large,
    away: Option<&File>,
    beside: &mut [(&str, &mut dyn FnMut())],
) -> (Duration, Vec<(String, Duration, u32)>) {
    let control = crate::common::open().expect("the test machine can do this");
    let storage = Storage::open().expect("the test machine can do this");
    let given_up = made(&control, &storage, large, bytes);
    if let Some(file) = away {
        // A layer being handed in is never put away: keep stays above it
        // while it is made, and comes down once it is whole.
        let limit = bytes / 4 + 64 * MIB;
        keep(&control, file, limit);
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            // Half the layer can be on disk while more than the keep is
            // still in memory. Wait for room for the other worker's page
            // so warm-up does not depend on the initial write-back rate.
            let held = control.held().expect("the test machine can do this");
            if held.put_away.0 >= bytes / 2 && held.in_memory.0 + PAGE <= limit {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{large:?} put away with room for a write within a minute"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let slowing = Slowing::made(1000, 10_000);
    let forgot = AtomicBool::new(false);
    let mut took = Duration::ZERO;
    let mut slowest: Vec<(String, Duration, u32)> = beside
        .iter()
        .map(|(what, _)| ((*what).to_owned(), Duration::ZERO, 0))
        .collect();
    std::thread::scope(|scope| {
        // A failure during warm-up must drop the sender before the scope joins.
        let (go, gone) = mpsc::channel::<()>();
        let (control, forgot, took, slowing) = (&control, &forgot, &mut took, &slowing);
        let worker = scope.spawn(move || {
            slowing.slow(tid());
            if gone.recv().is_err() {
                return;
            }
            let started = Instant::now();
            given_up(control);
            *took = started.elapsed();
            forgot.store(true, Ordering::Release);
        });
        for (_, operation) in beside.iter_mut() {
            operation();
        }
        // Moving a thread into a cgroup waits for a grace period: done
        // before the give-up begins.
        std::thread::sleep(Duration::from_millis(100));
        go.send(()).expect("the give-up waits");
        std::thread::sleep(Duration::from_millis(2));
        while !forgot.load(Ordering::Acquire) && !worker.is_finished() {
            for ((_, operation), (_, most, count)) in beside.iter_mut().zip(slowest.iter_mut()) {
                let started = Instant::now();
                operation();
                *most = (*most).max(started.elapsed());
                *count += 1;
            }
        }
    });
    if let Some(file) = away {
        keep(&control, file, 2 * bytes);
    }
    (took, slowest)
}

fn keep(control: &Control, file: &File, bytes: u64) {
    control
        .put_away(Some(&file.host()), Some(Bytes(bytes)))
        .expect("the test machine can do this");
}

/// While each kind of large layer is given up, another region is made and
/// removed, a layer is handed in, a region is frozen, and a region's pages
/// are read and written: none of them waits for the give-up, which frees
/// the large layer's pages with the module's lock released. With `away`,
/// most of the large layer's pages are put away when it is given up.
fn holds_up_no_other_machines_work(away: bool) {
    let control = crate::common::open().expect("the test machine can do this");
    let storage = Storage::open().expect("the test machine can do this");
    let bytes = (free_memory() / 3).min(512 * MIB) / MIB * MIB;
    let _ = chunk();
    let file = away.then(|| File::made("giving-up", bytes + 512 * MIB));
    let putting_away = file
        .as_ref()
        .map(|file| put_away(&control, file, 2 * bytes));
    let base = Base::imported(&control, "beside-forget", PAGES);
    let run = std::process::id();
    let writable = control
        .create(
            Bytes(PAGES * PAGE),
            std::slice::from_ref(&base.layer),
            &own(),
        )
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let mut made_count = 0u64;
    let mut make_and_remove = || {
        let region = control
            .create(
                Bytes(PAGES * PAGE),
                std::slice::from_ref(&base.layer),
                &own(),
            )
            .expect("the test machine can do this")
            .expect("the test machine can do this");
        assert!(
            control
                .remove(&region.name)
                .expect("the test machine can do this")
                .is_ok()
        );
    };
    let mut hand_in = || {
        made_count += 1;
        let small = received(
            &control,
            &storage,
            &format!("handed-{run}-{made_count}"),
            MIB,
        );
        assert!(
            control
                .forget(&small)
                .expect("the test machine can do this")
                .is_ok()
        );
    };
    let mut freeze = || {
        let region = control
            .create(
                Bytes(PAGES * PAGE),
                std::slice::from_ref(&base.layer),
                &own(),
            )
            .expect("the test machine can do this")
            .expect("the test machine can do this");
        let frozen = control
            .freeze(&region.name, &own())
            .expect("the test machine can do this")
            .expect("the test machine can do this");
        assert!(
            control
                .remove(&frozen.name)
                .expect("the test machine can do this")
                .is_ok()
        );
        if let Some(virtax_host_module::Under::Shared(layer)) = frozen.chain.under.last() {
            assert!(
                control
                    .forget(layer)
                    .expect("the test machine can do this")
                    .is_ok()
            );
        }
    };
    let mut into = vec![0u8; (PAGES * PAGE) as usize];
    let page = base_page(7);
    let mut read_and_write = || {
        control
            .write(&writable.name, Bytes(3 * PAGE), &page)
            .expect("the test machine can do this")
            .expect("the other region is writable");
        assert!(
            control
                .read(
                    &writable.name,
                    Pages {
                        from: Bytes(0),
                        size: Bytes(PAGES * PAGE)
                    },
                    &mut into
                )
                .expect("the test machine can do this")
                .is_ok()
        );
    };
    let mut each: [(&str, &mut dyn FnMut()); 4] = [
        ("a region made and removed", &mut make_and_remove),
        ("a layer handed in", &mut hand_in),
        ("a region frozen", &mut freeze),
        ("a region's pages written and read", &mut read_and_write),
    ];
    for (what, operation) in &mut each {
        for large in [Large::Layer, Large::Region, Large::Held, Large::Chain] {
            let (took, slowest) =
                beside_a_give_up(bytes, large, file.as_ref(), &mut [(what, &mut **operation)]);
            let (_, most, count) = &slowest[0];
            let held = control.held().expect("the test machine can do this");
            println!(
                "virtax-try: {large:?} of {} MiB{} was given up in {:.1} ms; beside it, {what}: the slowest of {count} took {:.2} ms",
                bytes / MIB,
                if away { ", mostly put away," } else { "" },
                took.as_secs_f64() * 1000.0,
                most.as_secs_f64() * 1000.0
            );
            assert!(
                took >= Duration::from_millis(20),
                "the give-up of {} MiB, held back, takes long enough to tell: {took:?}",
                bytes / MIB
            );
            assert!(*count > 0, "{what} ran beside the give-up");
            assert!(
                *most < took / 3,
                "{what} waited {most:?} while the give-up took {took:?}: it waited for it"
            );
            assert_eq!(
                (held.layers, held.regions),
                (2, 1),
                "{large:?}: every layer and region given up is gone, the base and the writable region left"
            );
        }
    }
    assert!(
        control
            .remove(&writable.name)
            .expect("the test machine can do this")
            .is_ok()
    );
    base.forgotten(&control);
    if let Some(putting_away) = putting_away {
        drop(putting_away);
        assert_eq!(
            control
                .held()
                .expect("the test machine can do this")
                .put_away,
            Bytes(0),
            "nothing is left put away"
        );
        stop_putting_away(&control);
    }
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn giving_up_a_large_layer_holds_up_no_other_machines_work_in_the_module() {
    holds_up_no_other_machines_work(false);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn giving_up_a_large_layer_mostly_put_away_holds_up_no_other_machines_work_in_the_module() {
    holds_up_no_other_machines_work(true);
}

/// What a forget frees is counted as it goes: while a large layer's pages
/// are freed, `held` says fewer pages in memory before the forget ends, so
/// that the keep's arithmetic and other callers see them go.
#[test]
#[ignore = "needs root and the host module loaded"]
fn held_counts_a_given_up_layers_pages_as_they_go() {
    let control = crate::common::open().expect("the test machine can do this");
    let storage = Storage::open().expect("the test machine can do this");
    let bytes = (free_memory() / 3).min(512 * MIB) / MIB * MIB;
    let run = std::process::id();
    let layer = received(&control, &storage, &format!("counted-{run}"), bytes);
    let before = control
        .held()
        .expect("the test machine can do this")
        .in_memory
        .0;
    let slowing = Slowing::made(1000, 10_000);
    let forgot = AtomicBool::new(false);
    let seen = std::thread::scope(|scope| {
        let (control, forgot, slowing, layer) = (&control, &forgot, &slowing, &layer);
        let (go, gone) = mpsc::channel::<()>();
        scope.spawn(move || {
            slowing.slow(tid());
            gone.recv().expect("the test goes on");
            assert!(
                control
                    .forget(layer)
                    .expect("the test machine can do this")
                    .is_ok()
            );
            forgot.store(true, Ordering::Release);
        });
        std::thread::sleep(Duration::from_millis(100));
        go.send(()).expect("the forget waits");
        let mut seen = Vec::new();
        while !forgot.load(Ordering::Acquire) {
            seen.push(
                control
                    .held()
                    .expect("the test machine can do this")
                    .in_memory
                    .0,
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        seen
    });
    let after = control
        .held()
        .expect("the test machine can do this")
        .in_memory
        .0;
    let between = seen
        .iter()
        .filter(|held| **held < before && **held > after)
        .count();
    println!(
        "virtax-try: while {} MiB were forgotten, held said {} times a count between {} MiB and {} MiB",
        bytes / MIB,
        between,
        before / MIB,
        after / MIB
    );
    assert!(
        before - after >= bytes / 10 * 9,
        "the layer's pages were counted in memory, and are gone"
    );
    assert!(
        between >= 3,
        "held saw the pages go while the forget ran, not only at its end"
    );
}

/// While a layer mostly put away is given up, its walk giving slots back
/// with the module's lock released, `held` never says more put away and
/// room left than the file has: each answer is one moment of the counts.
#[test]
#[ignore = "needs root and the host module loaded"]
fn held_never_says_more_put_away_and_room_than_the_file_while_a_layer_is_given_up() {
    let control = crate::common::open().expect("the test machine can do this");
    let storage = Storage::open().expect("the test machine can do this");
    let bytes = (free_memory() / 3).min(512 * MIB) / MIB * MIB;
    let run = std::process::id();
    let file = File::made("held-moment", bytes + 128 * MIB);
    let file_bytes = bytes + 128 * MIB;
    let putting_away = put_away(&control, &file, 2 * bytes);
    let layer = received(&control, &storage, &format!("held-moment-{run}"), bytes);
    control
        .put_away(Some(&file.host()), Some(Bytes(16 * MIB)))
        .expect("the test machine can do this");
    let deadline = Instant::now() + Duration::from_secs(60);
    while control
        .held()
        .expect("the test machine can do this")
        .put_away
        .0
        < bytes / 10 * 9
    {
        assert!(
            Instant::now() < deadline,
            "the layer put away within a minute"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let away_before = control
        .held()
        .expect("the test machine can do this")
        .put_away
        .0;
    let slowing = Slowing::made(1000, 10_000);
    let forgot = AtomicBool::new(false);
    let (asked, between, over) = std::thread::scope(|scope| {
        let (control, forgot, slowing, layer) = (&control, &forgot, &slowing, &layer);
        let (go, gone) = mpsc::channel::<()>();
        scope.spawn(move || {
            slowing.slow(tid());
            gone.recv().expect("the test goes on");
            assert!(
                control
                    .forget(layer)
                    .expect("the test machine can do this")
                    .is_ok()
            );
            forgot.store(true, Ordering::Release);
        });
        std::thread::sleep(Duration::from_millis(100));
        go.send(()).expect("the forget waits");
        let (mut asked, mut between) = (0u64, 0u64);
        let mut over = None;
        while !forgot.load(Ordering::Acquire) {
            let now = control.held().expect("the test machine can do this");
            asked += 1;
            if now.put_away.0 + now.room.0 > file_bytes && over.is_none() {
                over = Some(now);
            }
            if now.put_away.0 > 0 && now.put_away.0 < away_before {
                between += 1;
            }
        }
        (asked, between, over)
    });
    println!(
        "virtax-try: {asked} answers of held while {} MiB mostly put away were given up, {between} of them mid-way: {over:?} over the file",
        bytes / MIB
    );
    assert_eq!(
        over, None,
        "what is put away and the room left never add up to more than the file"
    );
    assert!(between > 0, "held was asked while the walk gave slots back");
    drop(putting_away);
    stop_putting_away(&control);
}
