use virtio_queue::{Queue, QueueT};
use vm_memory::{GuestAddress, GuestMemoryMmap};

use super::usable;
use crate::vm::arch;

const GIB: u64 = 1 << 30;
const SIZE: u16 = 256;

/// A machine of 5 GiB that may grow by 1 GiB, laid out as the machine's
/// memory is: low RAM below the hole, high RAM from 4 GiB to 6 GiB, and the
/// growth region from 6 GiB on, each a mapping of its own.
fn machine() -> (GuestMemoryMmap, u64) {
    let size = 5 * GIB;
    let growth = arch::growth(size);
    let ranges: Vec<(GuestAddress, usize)> = arch::ram(size)
        .into_iter()
        .map(|stretch| (stretch.at, stretch.size))
        .chain([(growth, GIB)])
        .map(|(at, size)| (GuestAddress(at), usize::try_from(size).expect("a size")))
        .collect();
    let high_end = arch::ram(size)
        .last()
        .map(|stretch| stretch.at + stretch.size)
        .expect("high RAM");
    assert_eq!(
        high_end, growth,
        "high RAM runs straight into the growth region"
    );
    (
        GuestMemoryMmap::from_ranges(&ranges).expect("the machine's memory"),
        growth,
    )
}

fn queue(desc: u64, avail: u64, used: u64) -> Queue {
    let mut queue = Queue::new(SIZE).expect("a queue");
    queue.set_size(SIZE);
    queue.set_desc_table_address(Some(desc as u32), Some((desc >> 32) as u32));
    queue.set_avail_ring_address(Some(avail as u32), Some((avail >> 32) as u32));
    queue.set_used_ring_address(Some(used as u32), Some((used >> 32) as u32));
    queue.set_ready(true);
    queue
}

#[test]
fn a_ring_part_that_runs_from_high_ram_into_the_growth_region_is_refused() {
    let (memory, boundary) = machine();
    let inside = boundary - 64 * 1024;
    let across = boundary - 1024;
    for (part, ring) in [
        ("descriptor table", queue(across, inside, inside + 8192)),
        ("available ring", queue(inside, across + 512, inside + 8192)),
        ("used ring", queue(inside, inside + 8192, across)),
    ] {
        assert!(
            ring.is_valid(&memory),
            "the {part} across the boundary is inside the machine's memory, so the queue's own check takes it"
        );
        let refused = usable(&ring, &memory).expect_err(part);
        assert_eq!(
            refused.to_string(),
            "a queue's ring runs from one region of the machine's memory into the next",
            "{part}"
        );
    }
}

#[test]
fn a_ring_wholly_inside_one_region_is_taken_in_each_region() {
    let (memory, boundary) = machine();
    let low = arch::ram(5 * GIB)[0].at + 0x10_0000;
    for start in [
        low,
        4 * GIB,
        boundary - 64 * 1024,
        boundary,
        boundary + GIB - 64 * 1024,
    ] {
        usable(&queue(start, start + 8192, start + 16384), &memory)
            .unwrap_or_else(|error| panic!("a ring at {start:#x}: {error:#}"));
    }
    usable(&queue(low, 4 * GIB, boundary + 4096), &memory)
        .expect("parts in distinct regions, each wholly inside one");
}
