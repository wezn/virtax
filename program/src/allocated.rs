//! What the process's allocator holds, as glibc's malloc counts it: what is
//! in use, what it keeps free, and what it maps for large allocations apart
//! from its arenas. Nothing on a build that is not glibc's.

/// The allocator's figures, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Allocated {
    /// Bytes handed out and not yet freed, in every arena and mapping.
    pub in_use: u64,
    /// Bytes the arenas hold free, not given back.
    pub free: u64,
    /// Bytes in mappings of their own, for large allocations.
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
        in_use: bytes(info.uordblks).saturating_add(bytes(info.hblkhd)),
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
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn what_is_allocated_and_kept_is_in_use_until_it_is_freed() {
        let before = super::allocated().expect("glibc counts");
        let held: Vec<Vec<u8>> = (0..64).map(|_| vec![1u8; 64 << 10]).collect();
        let during = super::allocated().expect("glibc counts");
        assert!(
            during.in_use >= before.in_use + (60 * (64 << 10)),
            "{before:?} then {during:?}"
        );
        drop(held);
        let after = super::allocated().expect("glibc counts");
        assert!(after.in_use < during.in_use, "{during:?} then {after:?}");
    }
}
