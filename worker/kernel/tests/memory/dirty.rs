use virtax_host_module::{Control, PAGE, Storage};
use virtax_machine::Bytes;

use crate::common::{forgotten, freeze, frozen_layer, mapped, pages, read_out, removed};

const SIZE: u64 = 64;

fn written(control: &Control, region: &virtax_host_module::Region) -> Vec<(u64, u64)> {
    pages(
        &control
            .written(&region.name, Bytes(SIZE * PAGE))
            .expect("the module tells the written pages")
            .expect("the region is there"),
    )
}

/// After `written` told a page and write-protected it, a write to it is told
/// next time, however the page became writable again: here through an
/// mprotect of the mapping to read only and back, which in 6.17 makes a
/// read-only but dirty PTE of a VMA with page_mkwrite writable again without
/// page_mkwrite, as a NUMA hinting fault does.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_page_written_after_written_told_it_is_told_again_even_when_mprotect_makes_it_writable() {
    let run = std::process::id();
    let control = crate::common::open().expect("the host module is loaded");
    let (region, mapping) = mapped(&control, SIZE, &[], &format!("dirty-{run}"));
    for page in 0..8 {
        mapping.write(page, 0x11);
    }
    assert_eq!(written(&control, &region), vec![(0, 8)]);
    mapping.protect(libc::PROT_READ);
    mapping.protect(libc::PROT_READ | libc::PROT_WRITE);
    mapping.write(3, 0x77);
    assert_eq!(mapping.page(3)[100], 0x77);
    assert_eq!(
        written(&control, &region),
        vec![(3, 1)],
        "the page written after the mprotect is told"
    );
    println!(
        "virtax-try: a page written after written told it is told again, through an mprotect to read only and back"
    );
    removed(&control, vec![(region, mapping)]);
}

/// A page told by `written` keeps its PTE, read only; a freeze after that
/// must still keep the frozen layer as it was when a write comes through
/// that PTE made writable again by an mprotect to read only and back.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_frozen_layer_keeps_its_bytes_when_a_pte_written_told_is_made_writable_again_by_mprotect() {
    let run = std::process::id();
    let control = crate::common::open().expect("the host module is loaded");
    let (region, mapping) = mapped(&control, SIZE, &[], &format!("dirty-frozen-{run}"));
    mapping.write(5, 0x11);
    assert_eq!(written(&control, &region), vec![(5, 1)]);
    let frozen = freeze(&control, &region);
    let shared = frozen_layer(&frozen);
    mapping.protect(libc::PROT_READ);
    mapping.protect(libc::PROT_READ | libc::PROT_WRITE);
    mapping.write(5, 0x99);
    assert_eq!(mapping.page(5)[100], 0x99);
    let storage = Storage::open().expect("the storage device opens");
    let kept = read_out(&storage, &shared);
    assert_eq!(
        kept.len(),
        1,
        "the frozen layer has the one page written before the freeze"
    );
    assert_eq!(
        kept[0].1[100], 0x11,
        "the frozen layer keeps the byte it had at the freeze"
    );
    assert_eq!(
        written(&control, &frozen),
        vec![(5, 1)],
        "the write after the freeze is told"
    );
    println!(
        "virtax-try: a frozen layer keeps its bytes when a PTE written told is made writable again by mprotect"
    );
    drop(storage);
    removed(&control, vec![(frozen, mapping)]);
    forgotten(&control, [&shared]);
}

/// `written` asked again and again beside freezes, while threads write every
/// other page of the region, so that each call tells thousands of runs and
/// copies them out in many pieces: each write stamps its page with a number from one sequence, taken
/// just before the store. A frozen layer must hold no stamp taken after its
/// freeze returned: a write that starts once the freeze is done goes to the
/// layer on top, whatever `written` had taken from the bits meanwhile.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_frozen_layer_takes_no_write_begun_after_its_freeze_while_written_is_asked_beside() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    const PAGES: u64 = 16384;
    const FREEZES: usize = 40;
    let run = std::process::id();
    let control = Arc::new(crate::common::open().expect("the host module is loaded"));
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("dirty-beside-{run}"));
    let stop = Arc::new(AtomicBool::new(false));
    let sequence = Arc::new(AtomicU64::new(1));
    let mut threads = Vec::new();
    for thread in 0..2u64 {
        let (stop, sequence, address) = (stop.clone(), sequence.clone(), mapping.address());
        threads.push(std::thread::spawn(move || {
            let address = address;
            let mut page = thread * 2 * 977;
            while !stop.load(Ordering::Acquire) {
                page = (page + 4098) % PAGES;
                let stamp = sequence.fetch_add(1, Ordering::SeqCst);
                let offset =
                    usize::try_from(page * PAGE).expect("the test machine can do this") + 128;
                // SAFETY: 8 aligned bytes inside the live, writable mapping, which outlives this thread.
                unsafe { address.0.add(offset).cast::<u64>().write_volatile(stamp) };
            }
        }));
    }
    {
        let (stop, control, name) = (stop.clone(), control.clone(), region.name.clone());
        threads.push(std::thread::spawn(move || {
            // SAFETY: only fixes the size from which glibc maps an allocation of its own and unmaps it when freed, so that each answer lands in memory never touched and each copy of runs to it faults, which keeps a call of written long.
            let fixed = unsafe { libc::mallopt(libc::M_MMAP_THRESHOLD, 64 * 1024) };
            assert_eq!(fixed, 1);
            while !stop.load(Ordering::Acquire) {
                control
                    .written(&name, Bytes(PAGES * PAGE))
                    .expect("the module tells the written pages")
                    .expect("the region is there");
            }
        }));
    }
    let mut current = region.clone();
    let mut frozen = Vec::new();
    for _ in 0..FREEZES {
        std::thread::sleep(std::time::Duration::from_millis(5));
        current = freeze(&control, &current);
        let after = sequence.load(Ordering::SeqCst);
        frozen.push((frozen_layer(&current), after));
    }
    std::thread::sleep(std::time::Duration::from_millis(200));
    stop.store(true, Ordering::Release);
    for thread in threads {
        thread.join().expect("no thread failed");
    }
    let storage = Storage::open().expect("the storage device opens");
    let mut late = Vec::new();
    for (layer, after) in &frozen {
        for (page, bytes) in read_out(&storage, layer) {
            let stamp = u64::from_le_bytes(bytes[128..136].try_into().expect("8 bytes"));
            if stamp >= *after {
                late.push((layer.clone(), page, stamp, *after));
            }
        }
    }
    drop(storage);
    assert!(
        late.is_empty(),
        "{} pages of frozen layers hold a write begun after their freeze, the first: {:?}",
        late.len(),
        late.first()
    );
    println!(
        "virtax-try: {FREEZES} freezes beside written asked again and again while 2 threads wrote: no frozen layer took a write begun after its freeze"
    );
    removed(&control, vec![(current, mapping)]);
    forgotten(&control, frozen.iter().rev().map(|(layer, _)| layer));
}
