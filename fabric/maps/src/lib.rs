#![no_std]

pub const LEARNED: &str = "fabric_learned";
// What the map holds at most, and BPF_F_NO_PREALLOC, which an LPM trie requires:
// the speaker makes the map in this shape when the loader has not.
const LEARNED_ENTRIES: u32 = 1 << 18;
const LEARNED_FLAGS: u32 = 1;
/// A route reached by more endpoints keeps eight: a map's value has a fixed size.
/// They are the first eight by endpoint address and then router address, so that
/// every host keeps the same eight.
pub const MOST_WAYS: usize = 8;

/// The key of the learned map: a routed network's VNI and a block, longest prefix
/// first. It holds what any of the cluster's networks of that VNI imports, less
/// each network's own range for that network alone, and only routes the fabric
/// gave under that same VNI. So it does not keep one network of a VNI from finding
/// another's range or machines: a packet program must never look an address of
/// the net's own range up here, where a miss would drop it.
///
/// A block is found only as an LPM key whose prefix length is 32 plus the block's
/// own length, over `vni` and then `address`: this holds no length of its own.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Reached {
    pub vni: u32,
    pub address: [u8; 4],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct Way {
    pub endpoint: [u8; 4],
    pub router: [u8; 6],
    pub _pad: [u8; 2],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct Ways {
    pub count: u32,
    pub ways: [Way; MOST_WAYS],
}

const _: () = assert!(core::mem::size_of::<Reached>() == 8);
const _: () = assert!(core::mem::size_of::<Way>() == 12);
const _: () = assert!(core::mem::size_of::<Ways>() == 100);

/// The shape of a map of the fabric's that the worker's loader and the
/// speaker both pin: whichever makes it first makes it so, and each takes a
/// pinned one only when it is so in all of this, judged by
/// [`Shape::judge`] on both sides.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shape {
    pub name: &'static str,
    /// The kernel's number for the kind of map.
    pub kind: u32,
    pub key: u32,
    pub value: u32,
    pub entries: u32,
    pub flags: u32,
}

const LPM_TRIE: u32 = 11;
const HASH: u32 = 1;

/// [`LEARNED`]: its key is an LPM key, a prefix length before the
/// [`Reached`].
pub const LEARNED_SHAPE: Shape = Shape {
    name: LEARNED,
    kind: LPM_TRIE,
    key: 4 + core::mem::size_of::<Reached>() as u32,
    value: core::mem::size_of::<Ways>() as u32,
    entries: LEARNED_ENTRIES,
    flags: LEARNED_FLAGS,
};

/// [`ENDPOINTS`].
pub const ENDPOINTS_SHAPE: Shape = Shape {
    name: ENDPOINTS,
    kind: HASH,
    key: 4,
    value: 1,
    entries: ENDPOINTS_ENTRIES,
    flags: ENDPOINTS_FLAGS,
};

/// How a pinned map differs from its [`Shape`]: the first property that
/// does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unlike {
    pub property: &'static str,
    pub expected: u32,
    pub actual: u32,
}

impl Shape {
    /// Whether a map of `kind`, `key`, `value`, `entries` and `flags` is of
    /// this shape, or the first way it is not.
    ///
    /// # Errors
    ///
    /// The first property that differs.
    pub fn judge(
        &self,
        kind: u32,
        key: u32,
        value: u32,
        entries: u32,
        flags: u32,
    ) -> Result<(), Unlike> {
        let properties = [
            ("type", self.kind, kind),
            ("key size", self.key, key),
            ("value size", self.value, value),
            ("max entries", self.entries, entries),
            ("flags", self.flags, flags),
        ];
        match properties
            .into_iter()
            .find(|(_, expected, actual)| expected != actual)
        {
            Some((property, expected, actual)) => Err(Unlike {
                property,
                expected,
                actual,
            }),
            None => Ok(()),
        }
    }
}

#[cfg(feature = "user")]
mod user {
    // SAFETY: each is repr(C), made only of byte arrays and u32s with explicit
    // padding fields, so every bit pattern is a valid value and none has gaps.
    unsafe impl aya::Pod for super::Reached {}
    // SAFETY: as above.
    unsafe impl aya::Pod for super::Way {}
    // SAFETY: as above.
    unsafe impl aya::Pod for super::Ways {}

    impl super::Shape {
        /// [`Shape::judge`] of a map the kernel has.
        ///
        /// # Errors
        ///
        /// The first property that differs.
        pub fn judge_map(&self, info: &aya::maps::MapInfo) -> Result<(), super::Unlike> {
            let kind = info.map_type().map_or(u32::MAX, |kind| kind as u32);
            self.judge(
                kind,
                info.key_size(),
                info.value_size(),
                info.max_entries(),
                info.map_flags(),
            )
        }
    }
}

/// The far endpoints of the fabric: each IPv4 address the fabric told this
/// host the way to, as a key, with 1 as its value. What arrives wrapped the
/// fabric's way is taken only from one of them. The speaker keeps it equal
/// to the far endpoints whose way it keeps in the host's routes; the worker
/// makes and pins it, empty, as it does [`LEARNED`].
pub const ENDPOINTS: &str = "fabric_endpoints";
/// What the map holds at most: one entry for every other host of the largest
/// fabric, each of a few bytes. A full map refuses the next endpoint, which is
/// then not taken from, and the speaker that is refused says so.
// With BPF_F_NO_PREALLOC: whoever makes the map first makes it in this shape,
// and the other keeps it.
const ENDPOINTS_ENTRIES: u32 = 1 << 16;
const ENDPOINTS_FLAGS: u32 = 1;

#[must_use]
pub const fn router_address(endpoint: [u8; 4]) -> [u8; 6] {
    let [a, b, c, d] = endpoint;
    [0x02, 0x00, a, b, c, d]
}

#[cfg(test)]
mod tests {
    use super::{ENDPOINTS_SHAPE, LEARNED_SHAPE, Unlike};

    #[test]
    fn a_map_differing_in_any_property_is_not_of_the_shape() {
        let s = LEARNED_SHAPE;
        assert_eq!(s.judge(s.kind, s.key, s.value, s.entries, s.flags), Ok(()));
        assert_eq!(
            s.judge(s.kind, s.key, s.value, s.entries * 2, s.flags),
            Err(Unlike {
                property: "max entries",
                expected: s.entries,
                actual: s.entries * 2,
            })
        );
        let e = ENDPOINTS_SHAPE;
        assert_eq!(
            e.judge(e.kind, e.key, e.value, e.entries, 0)
                .map_err(|unlike| unlike.property),
            Err("flags")
        );
    }
}
