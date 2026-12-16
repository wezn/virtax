//! What the process's allocator holds, as glibc's malloc counts it: what is
//! in use in its arenas, what they keep free, and what it maps apart from
//! them for large allocations, three figures that do not overlap. Nothing
//! on a build that is not glibc's.

/// The allocator's figures, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Allocated {
    /// Bytes handed out from the arenas and not yet freed.
    pub in_arenas: u64,
    /// Bytes the arenas hold free, not given back.
    pub free: u64,
    /// Bytes handed out in mappings of their own, for large allocations,
    /// and not yet freed: in use too, apart from the arenas.
    pub mapped: u64,
}

/// The allocator's figures now; none on a build that is not glibc's. Locks
/// each arena in turn, briefly: for a line a minute, not a hot path.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[must_use]
pub fn allocated() -> Option<Allocated> {
    // SAFETY: mallinfo2 takes nothing and returns a plain struct by value.
    let info = unsafe { libc::mallinfo2() };
    let bytes = |count: usize| u64::try_from(count).unwrap_or(u64::MAX);
    Some(Allocated {
        in_arenas: bytes(info.uordblks),
        free: bytes(info.fordblks),
        mapped: bytes(info.hblkhd),
    })
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
#[must_use]
pub fn allocated() -> Option<Allocated> {
    None
}

#[cfg(test)]
mod tests {
    /// Larger than glibc's largest threshold for a mapping of its own, so
    /// that it is always mapped apart from the arenas.
    const LARGE: usize = 64 << 20;

    /// Whether a large allocation shows in the mapped bytes while it lives
    /// and leaves them when it is freed. The figures are the whole
    /// process's, which other tests move at the same time: a margin of a
    /// quarter of it, and a few tries, keep that from deciding the test.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn seen_once() -> bool {
        let margin = u64::try_from(LARGE / 4).expect("small");
        let large = u64::try_from(LARGE).expect("small");
        let before = super::allocated().expect("glibc counts");
        let held = std::hint::black_box(vec![1u8; LARGE]);
        let during = super::allocated().expect("glibc counts");
        drop(held);
        let after = super::allocated().expect("glibc counts");
        during.mapped + margin >= before.mapped + large
            && after.mapped + large <= during.mapped + margin
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn a_large_allocation_is_counted_mapped_while_it_lives_and_not_once_it_is_freed() {
        assert!(
            (0..5).any(|_| seen_once()),
            "a {LARGE}-byte allocation never showed in the mapped bytes and left them"
        );
    }
}
