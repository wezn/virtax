pub mod files;

use anyhow::Context;
use virtax_host_module as module;
use virtax_machine::Bytes;

use crate::names::{MemoryLayerName, RegionName};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Made {
    pub name: RegionName,
    pub under: Vec<MemoryLayerName>,
    pub own: MemoryLayerName,
}

/// How a layer to be received is found: made now, or held already from an
/// earlier try, in which case it is filled again whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Received {
    Made,
    HeldAlready,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Done,
    Missing,
    InUse,
}

pub trait Memory: Send + Sync + 'static {
    fn create(
        &self,
        size: u64,
        over: &[MemoryLayerName],
        own: &MemoryLayerName,
    ) -> anyhow::Result<Made>;

    fn map(&self, region: &RegionName, into: &str, at: u64) -> anyhow::Result<()>;

    fn freeze(&self, region: &RegionName, own: &MemoryLayerName) -> anyhow::Result<Made>;

    /// The shared layers `layers`, bottom to top, which lie one on the other
    /// under `region`, made into one named `as_` that takes their place.
    fn merge(
        &self,
        region: &RegionName,
        layers: &[MemoryLayerName],
        as_: &MemoryLayerName,
    ) -> anyhow::Result<Made>;

    fn receive(&self, layer: &MemoryLayerName, size: u64) -> anyhow::Result<Received>;

    fn remove(&self, region: &RegionName) -> anyhow::Result<Outcome>;

    fn forget(&self, layer: &MemoryLayerName) -> anyhow::Result<Outcome>;

    fn held(&self, layer: &MemoryLayerName) -> anyhow::Result<u64>;

    /// The pages of `region`, `size` bytes, written since this was last asked:
    /// runs of (start in the region, bytes).
    fn written(&self, region: &RegionName, size: u64) -> anyhow::Result<Vec<(u64, u64)>> {
        let _ = (region, size);
        Ok(Vec::new())
    }

    /// The pages `layer` has of its own: runs of (start in the region, bytes).
    fn holds(&self, layer: &MemoryLayerName) -> anyhow::Result<Vec<(u64, u64)>> {
        let _ = layer;
        Ok(Vec::new())
    }

    /// Every region the host module has, each with its own layer: None from
    /// a module that cannot list them.
    fn regions(&self) -> anyhow::Result<Option<Vec<(RegionName, MemoryLayerName)>>> {
        Ok(None)
    }

    /// The whole memory of a machine, to read pages out of while it runs.
    fn reader(&self, memory: &str) -> anyhow::Result<std::sync::Arc<dyn PagesOut>> {
        let _ = memory;
        Ok(std::sync::Arc::new(Zeros))
    }

    /// The whole memory of a machine, whose regions are `regions` (each its
    /// name, where it starts in the machine's memory, and its size), to read
    /// pages out of while it runs: region by region through the host module
    /// when the module can read a region, else as [`Memory::reader`] does.
    fn reading(
        &self,
        memory: &str,
        regions: &[(RegionName, u64, u64)],
    ) -> anyhow::Result<std::sync::Arc<dyn PagesOut>> {
        let _ = regions;
        self.reader(memory)
    }

    /// Whether a moving machine's last is read through the same kind of
    /// reader as its rounds ([`Memory::reading_last`] as [`Memory::reading`]),
    /// so that the rounds' reader may read the last.
    fn last_reads_as_rounds(&self) -> bool {
        true
    }

    /// The memory of a machine held still, to read what it wrote since the
    /// last round out of: as [`Memory::reader`] does, unless the worker puts
    /// memory away, where it is read as [`Memory::reading`] does, so that
    /// nothing put away since is brought back while the machine waits.
    fn reading_last(
        &self,
        memory: &str,
        regions: &[(RegionName, u64, u64)],
    ) -> anyhow::Result<std::sync::Arc<dyn PagesOut>> {
        let _ = regions;
        self.reader(memory)
    }

    /// Writes `data` into the memory named `memory` at `at`, through this
    /// worker's own mapping of it: what is written becomes the own layer of
    /// the region that lies there.
    fn write(&self, memory: &str, at: u64, data: &[u8]) -> anyhow::Result<()>;

    /// Writes `len` bytes of zeros into the memory named `memory` at `at`.
    fn zero(&self, memory: &str, at: u64, len: u64) -> anyhow::Result<()>;

    /// Lets go of this worker's own mapping of the memory named `memory`.
    fn unmap(&self, memory: &str);
}

/// A machine's memory, read while the machine runs: a page read may be
/// written meanwhile, which the next round's written pages then carry.
pub trait PagesOut: Send + Sync {
    fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()>;

    /// How long reading took since this was last asked, all readers
    /// together.
    fn took(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
}

/// Time spent reading, added up by several readers at once and taken by
/// whoever asks.
#[derive(Default)]
struct Took(std::sync::atomic::AtomicU64);

impl Took {
    fn timed<T>(&self, read: impl FnOnce() -> T) -> T {
        let started = std::time::Instant::now();
        let read = read();
        self.0.fetch_add(
            u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
        read
    }

    fn taken(&self) -> std::time::Duration {
        std::time::Duration::from_nanos(self.0.swap(0, std::sync::atomic::Ordering::Relaxed))
    }
}

/// What reads the pages of one region, whichever layer holds each, while
/// its machine runs: the host module.
pub trait Regions: Send + Sync {
    /// Reads `into.len()` bytes of `region` from `from` into `into` and
    /// answers the runs that are zeros (start in the region, bytes), which it
    /// leaves in `into` as they were; `None` when the module cannot read a
    /// region at all.
    fn read(
        &self,
        region: &RegionName,
        from: u64,
        into: &mut [u8],
    ) -> anyhow::Result<Option<Vec<(u64, u64)>>>;
}

impl Regions for module::Control {
    fn read(
        &self,
        region: &RegionName,
        from: u64,
        into: &mut [u8],
    ) -> anyhow::Result<Option<Vec<(u64, u64)>>> {
        let pages = module::Pages {
            from: Bytes(from),
            size: Bytes(into.len() as u64),
        };
        match module::Control::read(self, &region_name(region)?, pages, into) {
            Ok(Ok(zeros)) => Ok(Some(
                zeros.iter().map(|run| (run.from.0, run.size.0)).collect(),
            )),
            Ok(Err(_)) => Err(anyhow::anyhow!("no such region {region}")),
            Err(error) if error.raw_os_error() == Some(libc::ENOTTY) => Ok(None),
            Err(error) => Err(error).with_context(|| format!("the region {region} is not read")),
        }
    }
}

/// A machine's memory read region by region through the host module, without
/// its vmm, while it runs: what the module names as zeros is made zeros.
pub struct ByRegion<R> {
    regions: R,
    /// Each region: its name, where it starts in the machine's memory, its
    /// size; in order of where they start.
    placed: Vec<(RegionName, u64, u64)>,
    took: Took,
    /// The memory's name, for what is logged.
    memory: String,
    bytes: std::sync::atomic::AtomicU64,
    check: Option<Check>,
}

/// The module's reads checked against a mapping of the same memory: a sample
/// of pages of each read compared, counted, and the first that differ
/// logged; it never fails a read.
struct Check {
    mapped: Box<dyn PagesOut>,
    compared: std::sync::atomic::AtomicU64,
    meanwhile: std::sync::atomic::AtomicU64,
    differed: std::sync::atomic::AtomicU64,
    logged: std::sync::atomic::AtomicU64,
}

/// What the check found since last asked.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Checked {
    /// Pages compared.
    compared: u64,
    /// Pages that read differently once, but alike when read both ways again:
    /// the machine wrote them meanwhile.
    meanwhile: u64,
    /// Pages the module and the mapping read differently, twice.
    differed: u64,
}

impl Check {
    fn new(mapped: Box<dyn PagesOut>) -> Self {
        Self {
            mapped,
            compared: std::sync::atomic::AtomicU64::new(0),
            meanwhile: std::sync::atomic::AtomicU64::new(0),
            differed: std::sync::atomic::AtomicU64::new(0),
            logged: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn taken(&self) -> Checked {
        use std::sync::atomic::Ordering::Relaxed;
        Checked {
            compared: self.compared.swap(0, Relaxed),
            meanwhile: self.meanwhile.swap(0, Relaxed),
            differed: self.differed.swap(0, Relaxed),
        }
    }
}

impl<R: Regions> ByRegion<R> {
    /// Reads the machine's memory through `regions` when they can read its
    /// first region; `None` when they cannot read a region at all.
    pub fn try_new(regions: R, placed: &[(RegionName, u64, u64)]) -> anyhow::Result<Option<Self>> {
        let mut placed = placed.to_vec();
        placed.sort_by_key(|(_, at, _)| *at);
        let Some((first, _, size)) = placed.first() else {
            return Ok(None);
        };
        let mut page = vec![0u8; usize::try_from(PAGE.min(*size))?];
        if regions.read(first, 0, &mut page)?.is_none() {
            return Ok(None);
        }
        Ok(Some(Self {
            regions,
            placed,
            took: Took::default(),
            memory: String::new(),
            bytes: std::sync::atomic::AtomicU64::new(0),
            check: None,
        }))
    }

    /// Reads as [`PagesOut::read`] does, and answers the runs the module
    /// named as zeros, as places in the machine's memory.
    fn read_named(&self, at: u64, into: &mut [u8]) -> anyhow::Result<Vec<(u64, u64)>> {
        let mut named = Vec::new();
        let mut done = 0usize;
        while done < into.len() {
            let here = at + done as u64;
            let (name, start, size) = self
                .placed
                .iter()
                .find(|(_, start, size)| here >= *start && here - start < *size)
                .ok_or_else(|| {
                    anyhow::anyhow!("no region of the machine holds its memory at {here}")
                })?;
            let len = usize::try_from(start + size - here)?.min(into.len() - done);
            let part = &mut into[done..done + len];
            let from = here - start;
            let zeros = self
                .regions
                .read(name, from, part)?
                .ok_or_else(|| anyhow::anyhow!("the host module no longer reads a region"))?;
            for (zero, length) in zeros {
                let first = usize::try_from(zero.saturating_sub(from))?.min(part.len());
                let end = first
                    .saturating_add(usize::try_from(length)?)
                    .min(part.len());
                part[first..end].fill(0);
                if end > first {
                    named.push((here + first as u64, (end - first) as u64));
                }
            }
            done += len;
        }
        Ok(named)
    }

    /// Compares two pages of what was just read at `at` into `read` with a
    /// mapping of the memory: one picked from where the read lies, and the
    /// first of a zero run the module named there. A page that differs is
    /// read both ways again and counts as differing only when it does twice.
    fn checked(&self, check: &Check, at: u64, read: &[u8], named: &[(u64, u64)]) {
        use std::sync::atomic::Ordering::Relaxed;
        let pages = read.len() as u64 / PAGE;
        if pages == 0 {
            return;
        }
        let mut samples = vec![at + (at / PAGE).wrapping_mul(2_654_435_761) % pages * PAGE];
        if let Some((zero, _)) = named.first()
            && !samples.contains(zero)
        {
            samples.push(*zero);
        }
        let mut mapped = vec![0u8; PAGE as usize];
        let mut again = vec![0u8; PAGE as usize];
        for page in samples {
            let Ok(offset) = usize::try_from(page - at) else {
                continue;
            };
            let Some(ours) = read.get(offset..offset + PAGE as usize) else {
                continue;
            };
            check.compared.fetch_add(1, Relaxed);
            if check.mapped.read(page, &mut mapped).is_err() || ours == mapped.as_slice() {
                continue;
            }
            if self.read_named(page, &mut again).is_err()
                || check.mapped.read(page, &mut mapped).is_err()
            {
                continue;
            }
            if again == mapped {
                check.meanwhile.fetch_add(1, Relaxed);
                continue;
            }
            check.differed.fetch_add(1, Relaxed);
            if check.logged.fetch_add(1, Relaxed) < 8 {
                let region = self
                    .placed
                    .iter()
                    .find(|(_, start, size)| page >= *start && page - start < *size)
                    .map(|(name, start, _)| format!("{name} at {}", page - start))
                    .unwrap_or_default();
                let zero_named = named
                    .iter()
                    .any(|(zero, len)| page >= *zero && page - zero < *len);
                tracing::warn!(
                    memory = %self.memory,
                    page,
                    %region,
                    zero_named,
                    "a page of a moving machine read through the host module differs from the source's mapping, twice"
                );
            }
        }
    }
}

const PAGE: u64 = 4096;

impl<R: Regions> PagesOut for ByRegion<R> {
    fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()> {
        let named = self.took.timed(|| self.read_named(at, into))?;
        self.bytes
            .fetch_add(into.len() as u64, std::sync::atomic::Ordering::Relaxed);
        if let Some(check) = &self.check {
            self.checked(check, at, into, &named);
        }
        Ok(())
    }

    fn took(&self) -> std::time::Duration {
        let took = self.took.taken();
        let bytes = self.bytes.swap(0, std::sync::atomic::Ordering::Relaxed);
        match self.check.as_ref().map(Check::taken) {
            Some(checked) if checked.differed > 0 => tracing::warn!(
                memory = %self.memory,
                reader = "module",
                bytes,
                read_us = took.as_micros(),
                compared = checked.compared,
                meanwhile = checked.meanwhile,
                differed = checked.differed,
                "pages of a moving machine read through the host module differ from the source's mapping"
            ),
            Some(checked) => tracing::info!(
                memory = %self.memory,
                reader = "module",
                bytes,
                read_us = took.as_micros(),
                compared = checked.compared,
                meanwhile = checked.meanwhile,
                differed = 0,
                "pages of a moving machine were read through the host module"
            ),
            None => tracing::info!(
                memory = %self.memory,
                reader = "module",
                bytes,
                read_us = took.as_micros(),
                "pages of a moving machine were read through the host module"
            ),
        }
        took
    }
}

/// Memory that is all zeros, for the module's stand-ins.
pub struct Zeros;

impl PagesOut for Zeros {
    fn read(&self, _at: u64, into: &mut [u8]) -> anyhow::Result<()> {
        into.fill(0);
        Ok(())
    }
}

/// The most of a mapping unmapped at once: this process's lock on its
/// mappings is let go between pieces, so that letting go of a big machine's
/// memory does not hold up the worker's other mappings (its allocations
/// among them) for the whole of it.
const UNMAP_PIECE: usize = 64 << 20;

/// The pieces a mapping of `size` bytes is unmapped in, in order: where each
/// starts and how long it is.
fn pieces(size: usize) -> impl Iterator<Item = (usize, usize)> {
    (0..size)
        .step_by(UNMAP_PIECE)
        .map(move |at| (at, (size - at).min(UNMAP_PIECE)))
}

/// Lets go of the mapping of `size` bytes at `address`, [`UNMAP_PIECE`] at
/// a time, and says so: the memory's name, what it was mapped for, its size,
/// the bytes laid or read through it (an upper bound of the pages it had
/// mapped) and how long unmapping took.
///
/// # Safety
///
/// `address` and `size` are a mapping's, unmapped once, and nothing reads or
/// writes through it after.
unsafe fn unmap(memory: &str, mapped_for: &str, address: *mut u8, size: usize, through: u64) {
    let started = std::time::Instant::now();
    for (at, len) in pieces(size) {
        // SAFETY: a piece of the mapping the caller hands over, each unmapped once.
        unsafe { libc::munmap(address.add(at).cast(), len) };
    }
    tracing::info!(
        memory,
        mapped_for,
        bytes = size,
        through_bytes = through,
        took_us = started.elapsed().as_micros(),
        "a machine's memory is no longer mapped here"
    );
}

/// A machine's memory taken from the module and mapped to be read only: a
/// read fault is served without anything being written.
pub struct Mapped {
    _taken: module::Memory,
    base: std::ptr::NonNull<u8>,
    size: usize,
    took: Took,
    memory: String,
    bytes: std::sync::atomic::AtomicU64,
    /// Every byte read through it.
    through: std::sync::atomic::AtomicU64,
}

// SAFETY: the mapping is read only and lives as long as the struct; reading
// it from several threads at once is what it is for.
unsafe impl Send for Mapped {}
// SAFETY: as above.
unsafe impl Sync for Mapped {}

impl Mapped {
    fn take(memory: &str) -> anyhow::Result<Self> {
        use std::os::fd::AsRawFd;
        let started = std::time::Instant::now();
        let name = module::MemoryName::try_from(memory)?;
        let taken = module::Memory::take(&name)?
            .map_err(|_| anyhow::anyhow!("the host module has no memory named {memory}"))?;
        let size = usize::try_from(taken.size().0)?;
        // SAFETY: a fresh read-only shared mapping of the memory file the module handed out, of its size.
        let base = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ,
                libc::MAP_SHARED,
                taken.file().as_raw_fd(),
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("the memory {memory} is not mapped to be read"));
        }
        let base = std::ptr::NonNull::new(base.cast::<u8>())
            .ok_or_else(|| anyhow::anyhow!("the memory {memory} is mapped at nothing"))?;
        tracing::info!(
            memory,
            mapped_for = "reading",
            bytes = size,
            took_us = started.elapsed().as_micros(),
            "a machine's memory is mapped here"
        );
        Ok(Self {
            _taken: taken,
            base,
            size,
            took: Took::default(),
            memory: memory.to_owned(),
            bytes: std::sync::atomic::AtomicU64::new(0),
            through: std::sync::atomic::AtomicU64::new(0),
        })
    }
}

impl Drop for Mapped {
    fn drop(&mut self) {
        let through = self.through.load(std::sync::atomic::Ordering::Relaxed);
        // SAFETY: the mapping made in take, of this size, unmapped once, with nothing reading it after.
        unsafe {
            unmap(
                &self.memory,
                "reading",
                self.base.as_ptr(),
                self.size,
                through,
            )
        };
    }
}

impl PagesOut for Mapped {
    fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()> {
        let at = usize::try_from(at)?;
        anyhow::ensure!(
            at.checked_add(into.len())
                .is_some_and(|end| end <= self.size),
            "pages at {at} for {} bytes lie past the memory's {} bytes",
            into.len(),
            self.size
        );
        // SAFETY: the range is inside the read-only mapping, which lives as long as self.
        let from = unsafe { std::slice::from_raw_parts(self.base.as_ptr().add(at), into.len()) };
        self.took.timed(|| into.copy_from_slice(from));
        self.bytes
            .fetch_add(into.len() as u64, std::sync::atomic::Ordering::Relaxed);
        self.through
            .fetch_add(into.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    fn took(&self) -> std::time::Duration {
        let took = self.took.taken();
        tracing::info!(
            memory = %self.memory,
            reader = "mapping",
            bytes = self.bytes.swap(0, std::sync::atomic::Ordering::Relaxed),
            read_us = took.as_micros(),
            "pages of a moving machine were read through a mapping of it"
        );
        took
    }
}

/// The host module, and this worker's own mappings of memories it writes
/// into.
#[derive(Default)]
pub struct Module {
    mapped: std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<Writable>>>,
    reader: MoveReader,
    check: bool,
    put_away: bool,
    /// Where each region is mapped, by the memory it is mapped into: what
    /// laying through the module goes by.
    placed: std::sync::Mutex<std::collections::HashMap<String, Vec<(u64, RegionName)>>>,
}

/// The put-away file of this worker had no room for the pages a machine's
/// memory was laid with: they are not laid here.
#[derive(Debug, thiserror::Error)]
#[error("the put-away file of this worker is full: the machine's memory is not laid here")]
pub struct PutAwayFull;

pub use virtax_cluster::configuration::MoveReader;

/// A memory of the host module mapped into this worker, shared and writable.
struct Writable {
    _memory: module::Memory,
    address: usize,
    size: usize,
    name: String,
    /// Every byte laid through it.
    through: std::sync::atomic::AtomicU64,
}

impl Writable {
    fn of(name: &str, memory: module::Memory) -> anyhow::Result<Self> {
        use std::os::fd::AsRawFd;
        let started = std::time::Instant::now();
        let size = usize::try_from(memory.size().0)?;
        // SAFETY: a shared mapping of the memory's descriptor, which the mapping keeps open as long as it lives.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                memory.file().as_raw_fd(),
                0,
            )
        };
        if address == libc::MAP_FAILED {
            anyhow::bail!(
                "the memory is not mapped here: {}",
                std::io::Error::last_os_error()
            );
        }
        tracing::info!(
            memory = name,
            mapped_for = "laying",
            bytes = size,
            took_us = started.elapsed().as_micros(),
            "a machine's memory is mapped here"
        );
        Ok(Self {
            _memory: memory,
            address: address as usize,
            size,
            name: name.to_owned(),
            through: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Where `len` bytes at `at` lie in the mapping, to be laid there.
    fn laying(&self, at: u64, len: usize) -> anyhow::Result<*mut u8> {
        let to = self.range(at, len)?;
        self.through
            .fetch_add(len as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(to)
    }

    fn range(&self, at: u64, len: usize) -> anyhow::Result<*mut u8> {
        let at = usize::try_from(at)?;
        if at.checked_add(len).is_none_or(|end| end > self.size) {
            anyhow::bail!(
                "{len} bytes at {at} lie past the end of the memory ({})",
                self.size
            );
        }
        Ok((self.address + at) as *mut u8)
    }
}

impl Drop for Writable {
    fn drop(&mut self) {
        let through = self.through.load(std::sync::atomic::Ordering::Relaxed);
        // SAFETY: the address and size are those mmap gave, unmapped once, with nothing laid through it after.
        unsafe {
            unmap(
                &self.name,
                "laying",
                self.address as *mut u8,
                self.size,
                through,
            )
        };
    }
}

/// The reader a move uses: the host module only where the worker is told to
/// read through it and the loaded module copies to its callers with none of
/// its locks held. A module from before held a region's lock through the
/// copy, and its read beside this worker's own faults on the same memory, a
/// self-check's among them, could deadlock the worker.
fn effective(reader: MoveReader, copies_outside_locks: bool) -> MoveReader {
    match reader {
        MoveReader::Module if !copies_outside_locks => MoveReader::Mapping,
        reader => reader,
    }
}

impl Module {
    /// The host module, a moving machine's memory read as `reader` says and,
    /// with `check`, the module's reads checked against a mapping. With
    /// `put_away`, a move reads through the module or not at all: a mapping
    /// would bring every page put away back into memory.
    pub fn new(reader: MoveReader, check: bool, put_away: bool) -> Self {
        Self {
            reader,
            check,
            put_away,
            ..Self::default()
        }
    }

    /// Lays `len` bytes at `at` of the memory named `memory`, `data` or
    /// zeros, through the host module's write, region by region, with no
    /// mapping of the memory: a mapping takes the memory, which a vmm built
    /// ahead has taken open, and a plain take seals it. A worker that puts
    /// memory away lays this way, so that a lack of room in its file is
    /// answered ([`PutAwayFull`]) instead of a fault that waits for it.
    fn lay(&self, memory: &str, at: u64, len: u64, data: Option<&[u8]>) -> anyhow::Result<()> {
        let regions = lock_placed(&self.placed)
            .get(memory)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("no region is mapped into the memory {memory} here"))?;
        let control = control()?;
        for (region, from, piece, done) in laid_pieces(&regions, memory, at, len)? {
            let name = region_name(&region)?;
            let laid = match data {
                Some(data) => {
                    let start = usize::try_from(done)?;
                    let bytes = &data[start..start + usize::try_from(piece)?];
                    control.write(&name, Bytes(from), bytes)?
                }
                None => control.write_zeros(
                    &name,
                    module::Pages {
                        from: Bytes(from),
                        size: Bytes(piece),
                    },
                )?,
            };
            match laid {
                Ok(_) => {}
                Err(module::WriteFailure::NoRoom(_)) => return Err(PutAwayFull.into()),
                Err(failure) => {
                    anyhow::bail!("the host module did not lay the memory {memory}: {failure}")
                }
            }
        }
        Ok(())
    }

    fn with_mapped<T>(
        &self,
        memory: &str,
        each: impl FnOnce(&Writable) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let writable = {
            let mut mapped = self.mapped.lock().expect("the mappings are not poisoned");
            if !mapped.contains_key(memory) {
                let name = module::MemoryName::try_from(memory)?;
                let taken = module::Memory::take(&name)?
                    .map_err(|_| anyhow::anyhow!("no memory named {memory}"))?;
                mapped.insert(
                    memory.to_owned(),
                    std::sync::Arc::new(Writable::of(memory, taken)?),
                );
            }
            std::sync::Arc::clone(&mapped[memory])
        };
        each(&writable)
    }
}

fn control() -> anyhow::Result<module::Control> {
    module::Control::open().context("the host module's control device does not open")
}

fn layer(name: &MemoryLayerName) -> anyhow::Result<module::MemoryLayerName> {
    Ok(module::MemoryLayerName::try_from(name.0.as_str())?)
}

fn region_name(name: &RegionName) -> anyhow::Result<module::RegionName> {
    Ok(module::RegionName::try_from(name.0.as_str())?)
}

/// The pieces `len` bytes at `at` of the memory named `memory` are laid in,
/// its regions starting where `regions` says, in order: each piece's region,
/// where in the region it starts, its length, and how far into the bytes it
/// begins. Every piece is whole pages, as the host module lays.
fn laid_pieces(
    regions: &[(u64, RegionName)],
    memory: &str,
    at: u64,
    len: u64,
) -> anyhow::Result<Vec<(RegionName, u64, u64, u64)>> {
    let mut pieces = Vec::new();
    let mut done = 0;
    while done < len {
        let here = at + done;
        let found = regions
            .iter()
            .rposition(|(start, _)| *start <= here)
            .ok_or_else(|| anyhow::anyhow!("no region of the memory {memory} lies at {here}"))?;
        let (start, region) = &regions[found];
        let end = regions.get(found + 1).map_or(u64::MAX, |(next, _)| *next);
        let piece = (len - done).min(end - here);
        let from = here - start;
        anyhow::ensure!(
            from.is_multiple_of(PAGE) && piece.is_multiple_of(PAGE),
            "{piece} bytes at {here} of the memory {memory} are not whole pages, and the host module lays whole pages only"
        );
        pieces.push((region.clone(), from, piece, done));
        done += piece;
    }
    Ok(pieces)
}

fn lock_placed<T>(placed: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    placed
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl From<module::Region> for Made {
    fn from(region: module::Region) -> Self {
        Self {
            name: region.name.as_str().into(),
            under: region
                .chain
                .under
                .iter()
                .map(|under| match under {
                    module::Under::Provided(name) | module::Under::Shared(name) => {
                        name.as_str().into()
                    }
                })
                .collect(),
            own: region.chain.own.as_str().into(),
        }
    }
}

impl Memory for Module {
    fn create(
        &self,
        size: u64,
        over: &[MemoryLayerName],
        own: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        let over = over.iter().map(layer).collect::<anyhow::Result<Vec<_>>>()?;
        Ok(control()?.create(Bytes(size), &over, &layer(own)?)??.into())
    }

    fn map(&self, region: &RegionName, into: &str, at: u64) -> anyhow::Result<()> {
        let memory = module::MemoryName::try_from(into)?;
        control()?.map(&region_name(region)?, &memory, Bytes(at))??;
        let mut placed = lock_placed(&self.placed);
        let regions = placed.entry(into.to_owned()).or_default();
        regions.retain(|(_, known)| known != region);
        regions.push((at, region.clone()));
        regions.sort_by_key(|(at, _)| *at);
        Ok(())
    }

    fn freeze(&self, region: &RegionName, own: &MemoryLayerName) -> anyhow::Result<Made> {
        Ok(control()?
            .freeze(&region_name(region)?, &layer(own)?)??
            .into())
    }

    fn merge(
        &self,
        region: &RegionName,
        layers: &[MemoryLayerName],
        as_: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        let layers = layers
            .iter()
            .map(layer)
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(control()?
            .merge(&region_name(region)?, &layers, &layer(as_)?)??
            .into())
    }

    fn receive(&self, name: &MemoryLayerName, size: u64) -> anyhow::Result<Received> {
        Ok(match control()?.receive(&layer(name)?, Bytes(size))? {
            Ok(_) => Received::Made,
            Err(module::LayerExists { .. }) => Received::HeldAlready,
        })
    }

    fn remove(&self, region: &RegionName) -> anyhow::Result<Outcome> {
        for regions in lock_placed(&self.placed).values_mut() {
            regions.retain(|(_, known)| known != region);
        }
        Ok(match control()?.remove(&region_name(region)?)? {
            Ok(_) => Outcome::Done,
            Err(module::RemoveFailure::NoSuchRegion(_)) => Outcome::Missing,
            Err(module::RemoveFailure::RegionInUse(_)) => Outcome::InUse,
        })
    }

    fn forget(&self, name: &MemoryLayerName) -> anyhow::Result<Outcome> {
        Ok(match control()?.forget(&layer(name)?)? {
            Ok(_) => Outcome::Done,
            Err(module::ForgetFailure::NoSuchLayer(_)) => Outcome::Missing,
            Err(module::ForgetFailure::LayerInUse(_)) => Outcome::InUse,
        })
    }

    fn write(&self, memory: &str, at: u64, data: &[u8]) -> anyhow::Result<()> {
        if self.put_away {
            return self.lay(memory, at, data.len() as u64, Some(data));
        }
        self.with_mapped(memory, |mapped| {
            let to = mapped.laying(at, data.len())?;
            // SAFETY: the range lies inside the live, writable mapping, and the source is a whole slice.
            unsafe { std::ptr::copy_nonoverlapping(data.as_ptr(), to, data.len()) };
            Ok(())
        })
    }

    fn zero(&self, memory: &str, at: u64, len: u64) -> anyhow::Result<()> {
        if self.put_away {
            return self.lay(memory, at, len, None);
        }
        let len = usize::try_from(len)?;
        self.with_mapped(memory, |mapped| {
            let to = mapped.laying(at, len)?;
            // SAFETY: the range lies inside the live, writable mapping.
            unsafe { std::ptr::write_bytes(to, 0, len) };
            Ok(())
        })
    }

    fn unmap(&self, memory: &str) {
        self.mapped
            .lock()
            .expect("the mappings are not poisoned")
            .remove(memory);
    }

    fn held(&self, name: &MemoryLayerName) -> anyhow::Result<u64> {
        let runs = control()?
            .holds(&layer(name)?)?
            .map_err(|_| anyhow::anyhow!("no such layer of memory {name}"))?;
        Ok(runs.iter().map(|run| run.size.0).sum())
    }

    /// The pages written since last asked. An error here is fatal to a move
    /// that reads in rounds: the module may have taken marks it could not
    /// tell (EFAULT), and those pages are never told again.
    fn written(&self, region: &RegionName, size: u64) -> anyhow::Result<Vec<(u64, u64)>> {
        let asked = std::time::Instant::now();
        let runs = control()?
            .written(&region_name(region)?, Bytes(size))?
            .map_err(|_| anyhow::anyhow!("no such region {region}"))?;
        tracing::info!(
            %region,
            runs = runs.len(),
            bytes = runs.iter().map(|run| run.size.0).sum::<u64>(),
            written_us = asked.elapsed().as_micros(),
            "the host module told the pages written since last asked"
        );
        Ok(runs.iter().map(|run| (run.from.0, run.size.0)).collect())
    }

    fn regions(&self) -> anyhow::Result<Option<Vec<(RegionName, MemoryLayerName)>>> {
        Ok(control()?.regions()?.map(|listed| {
            listed
                .into_iter()
                .map(|region| {
                    (
                        RegionName::from(region.region.as_str()),
                        MemoryLayerName::from(region.own.as_str()),
                    )
                })
                .collect()
        }))
    }

    fn holds(&self, name: &MemoryLayerName) -> anyhow::Result<Vec<(u64, u64)>> {
        let runs = control()?
            .holds(&layer(name)?)?
            .map_err(|_| anyhow::anyhow!("no such layer of memory {name}"))?;
        Ok(runs.iter().map(|run| (run.from.0, run.size.0)).collect())
    }

    fn reader(&self, memory: &str) -> anyhow::Result<std::sync::Arc<dyn PagesOut>> {
        Ok(std::sync::Arc::new(Mapped::take(memory)?))
    }

    fn last_reads_as_rounds(&self) -> bool {
        self.put_away || self.reader == MoveReader::Mapping
    }

    fn reading_last(
        &self,
        memory: &str,
        regions: &[(RegionName, u64, u64)],
    ) -> anyhow::Result<std::sync::Arc<dyn PagesOut>> {
        if self.put_away {
            self.reading(memory, regions)
        } else {
            self.reader(memory)
        }
    }

    fn reading(
        &self,
        memory: &str,
        regions: &[(RegionName, u64, u64)],
    ) -> anyhow::Result<std::sync::Arc<dyn PagesOut>> {
        if self.reader == MoveReader::Mapping {
            tracing::info!(
                memory,
                reader = "mapping",
                "a moving machine's memory is read through a mapping of it, as this worker's configuration says"
            );
            return self.reader(memory);
        }
        let copies_outside_locks = module::copies_outside_locks().unwrap_or_else(|error| {
            tracing::warn!("the host module's parameters do not read: {error}");
            false
        });
        if effective(self.reader, copies_outside_locks) == MoveReader::Mapping {
            anyhow::ensure!(
                !self.put_away,
                "the loaded host module holds its locks while it copies to the worker, and this worker puts memory away: a moving machine's memory is read through the module or not at all"
            );
            tracing::warn!(
                memory,
                reader = "mapping",
                "the loaded host module holds its locks while it copies to the worker: a moving machine's memory is read through a mapping of it, not through the module"
            );
            return self.reader(memory);
        }
        match ByRegion::try_new(control()?, regions)? {
            Some(mut by_region) => {
                by_region.memory = memory.to_owned();
                if self.check {
                    match Mapped::take(memory) {
                        Ok(mapped) => by_region.check = Some(Check::new(Box::new(mapped))),
                        Err(error) => tracing::warn!(
                            memory,
                            "the module's reads of a moving machine's memory are not checked: {error:#}"
                        ),
                    }
                }
                tracing::info!(
                    memory,
                    reader = "module",
                    regions = regions.len(),
                    checked = by_region.check.is_some(),
                    "a moving machine's memory is read region by region through the host module"
                );
                Ok(std::sync::Arc::new(by_region))
            }
            None => {
                anyhow::ensure!(
                    !self.put_away,
                    "the host module does not read a region, and this worker puts memory away: a moving machine's memory is read through the module or not at all"
                );
                tracing::info!(
                    memory,
                    reader = "mapping",
                    "the host module does not read a region: a moving machine's memory is read through a mapping of it"
                );
                self.reader(memory)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// A stand-in for the host module: regions of bytes, where the pages of
    /// zeros are named and left as they were in what is read into.
    struct Fake {
        regions: Vec<(RegionName, Vec<u8>)>,
        reads: Mutex<Vec<(RegionName, u64, usize)>>,
        reads_at_all: bool,
    }

    impl Fake {
        fn new(regions: Vec<(RegionName, Vec<u8>)>) -> Self {
            Self {
                regions,
                reads: Mutex::default(),
                reads_at_all: true,
            }
        }
    }

    impl Regions for Fake {
        fn read(
            &self,
            region: &RegionName,
            from: u64,
            into: &mut [u8],
        ) -> anyhow::Result<Option<Vec<(u64, u64)>>> {
            if !self.reads_at_all {
                return Ok(None);
            }
            self.reads
                .lock()
                .unwrap()
                .push((region.clone(), from, into.len()));
            let bytes = &self
                .regions
                .iter()
                .find(|(name, _)| name == region)
                .ok_or_else(|| anyhow::anyhow!("no such region {region}"))?
                .1;
            let from = usize::try_from(from)?;
            let mut zeros: Vec<(u64, u64)> = Vec::new();
            for (index, page) in bytes[from..from + into.len()]
                .chunks(PAGE as usize)
                .enumerate()
            {
                let at = index * PAGE as usize;
                if page.iter().all(|byte| *byte == 0) {
                    let start = (from + at) as u64;
                    match zeros.last_mut() {
                        Some((first, len)) if *first + *len == start => *len += PAGE,
                        _ => zeros.push((start, PAGE)),
                    }
                } else {
                    into[at..at + page.len()].copy_from_slice(page);
                }
            }
            Ok(Some(zeros))
        }
    }

    fn pages(count: usize, byte: impl Fn(usize) -> u8) -> Vec<u8> {
        (0..count)
            .flat_map(|page| vec![byte(page); PAGE as usize])
            .collect()
    }

    #[test]
    fn a_move_reads_through_the_module_only_where_the_module_copies_outside_its_locks() {
        assert_eq!(effective(MoveReader::Module, true), MoveReader::Module);
        assert_eq!(effective(MoveReader::Module, false), MoveReader::Mapping);
        assert_eq!(effective(MoveReader::Mapping, true), MoveReader::Mapping);
        assert_eq!(effective(MoveReader::Mapping, false), MoveReader::Mapping);
        assert_eq!(effective(MoveReader::default(), true), MoveReader::Mapping);
    }

    #[test]
    fn a_worker_that_puts_memory_away_never_reads_a_moving_machine_through_a_mapping() {
        if module::copies_outside_locks().unwrap_or(false) {
            return;
        }
        let regions = [(RegionName::from("region-1"), 0, 8 * PAGE)];
        let module = Module::new(MoveReader::Module, false, true);
        let refused = module
            .reading("no-such-memory", &regions)
            .err()
            .expect("no mapping is taken instead of the module");
        assert!(
            format!("{refused:#}").contains("through the module or not at all"),
            "{refused:#}"
        );
        assert!(module.reading_last("no-such-memory", &regions).is_err());
    }

    #[test]
    fn a_machines_memory_is_laid_region_by_region_in_whole_pages() {
        let regions = [
            (0, RegionName::from("low")),
            (8 * PAGE, RegionName::from("high")),
        ];
        assert_eq!(
            laid_pieces(&regions, "m", 6 * PAGE, 4 * PAGE).unwrap(),
            vec![
                (RegionName::from("low"), 6 * PAGE, 2 * PAGE, 0),
                (RegionName::from("high"), 0, 2 * PAGE, 2 * PAGE),
            ],
            "a run across two regions is laid in two pieces"
        );
        assert_eq!(
            laid_pieces(&regions, "m", 9 * PAGE, PAGE).unwrap(),
            vec![(RegionName::from("high"), PAGE, PAGE, 0)]
        );
        assert!(
            laid_pieces(&regions, "m", 100, PAGE).is_err(),
            "the host module lays whole pages only"
        );
        assert!(
            laid_pieces(&[], "m", 0, PAGE).is_err(),
            "no region, nothing laid"
        );
    }

    #[test]
    fn a_machines_memory_is_read_region_by_region_where_each_lies() {
        let low = pages(8, |page| page as u8 + 1);
        let high = pages(8, |page| page as u8 + 101);
        let fake = Fake::new(vec![
            ("region-1".into(), low.clone()),
            ("region-2".into(), high.clone()),
        ]);
        let placed = [
            (RegionName::from("region-2"), 8 * PAGE, 8 * PAGE),
            (RegionName::from("region-1"), 0, 8 * PAGE),
        ];
        let reader = ByRegion::try_new(fake, &placed).unwrap().unwrap();
        let mut into = vec![0u8; (6 * PAGE) as usize];
        reader.read(5 * PAGE, &mut into).unwrap();
        assert_eq!(&into[..(3 * PAGE) as usize], &low[(5 * PAGE) as usize..]);
        assert_eq!(&into[(3 * PAGE) as usize..], &high[..(3 * PAGE) as usize]);
        assert_eq!(
            reader.regions.reads.lock().unwrap()[1..],
            [
                ("region-1".into(), 5 * PAGE, (3 * PAGE) as usize),
                ("region-2".into(), 0, (3 * PAGE) as usize),
            ],
            "a read across two regions asks each for its own part, from its own start"
        );
        assert!(
            reader.read(16 * PAGE, &mut [0u8; 4096]).is_err(),
            "memory no region holds is not read"
        );
    }

    #[test]
    fn the_runs_the_module_names_as_zeros_are_zeros_whatever_was_in_the_buffer() {
        let bytes = pages(16, |page| if page % 3 == 1 { 0 } else { 0x5a });
        let fake = Fake::new(vec![("region-1".into(), bytes.clone())]);
        let reader = ByRegion::try_new(fake, &[("region-1".into(), 0, 16 * PAGE)])
            .unwrap()
            .unwrap();
        let mut into = vec![0xeeu8; (16 * PAGE) as usize];
        reader.read(0, &mut into).unwrap();
        assert_eq!(into, bytes);
    }

    #[test]
    fn a_module_that_does_not_read_regions_leaves_the_reading_to_the_mapping() {
        let mut fake = Fake::new(vec![("region-1".into(), pages(1, |_| 1))]);
        fake.reads_at_all = false;
        assert!(
            ByRegion::try_new(fake, &[("region-1".into(), 0, PAGE)])
                .unwrap()
                .is_none()
        );
        let fake = Fake::new(Vec::new());
        assert!(
            ByRegion::try_new(fake, &[]).unwrap().is_none(),
            "a machine with no regions is not read by region"
        );
    }

    /// What a mapping of the memory reads: `bytes` as they are, and a page
    /// that `changing` names reads differently each time.
    struct Seen {
        bytes: Vec<u8>,
        changing: Option<u64>,
        reads: std::sync::atomic::AtomicU64,
    }

    impl PagesOut for Seen {
        fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()> {
            let at = usize::try_from(at)?;
            into.copy_from_slice(&self.bytes[at..at + into.len()]);
            if self.changing == Some(at as u64) {
                let count = self
                    .reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                into[0] = into[0].wrapping_add(u8::try_from(count % 200)?);
            }
            Ok(())
        }
    }

    fn checked(module: Vec<(RegionName, Vec<u8>)>, seen: Seen) -> ByRegion<Fake> {
        let size = seen.bytes.len() as u64;
        let mut reader = ByRegion::try_new(Fake::new(module), &[("region-1".into(), 0, size)])
            .unwrap()
            .unwrap();
        reader.check = Some(Check::new(Box::new(seen)));
        reader
    }

    #[test]
    fn the_self_check_counts_pages_the_module_reads_wrong_and_never_fails_a_read() {
        let truth = pages(64, |page| page as u8 + 1);
        let mut wrong = truth.clone();
        wrong[(5 * PAGE) as usize..(6 * PAGE) as usize].fill(0);
        wrong[(9 * PAGE) as usize..(10 * PAGE) as usize].fill(0x99);
        let reader = checked(
            vec![("region-1".into(), wrong.clone())],
            Seen {
                bytes: truth.clone(),
                changing: None,
                reads: Default::default(),
            },
        );
        let mut into = vec![0u8; PAGE as usize];
        for page in 0..64 {
            reader.read(page * PAGE, &mut into).unwrap();
            assert_eq!(
                into,
                wrong[(page * PAGE) as usize..((page + 1) * PAGE) as usize],
                "the read gives what the module read, checked or not"
            );
        }
        let found = reader.check.as_ref().unwrap().taken();
        assert_eq!(
            (found.differed, found.meanwhile),
            (2, 0),
            "a page named as zeros that is not, and a page read from elsewhere, both differ"
        );
        assert!(found.compared >= 64);
        assert_eq!(reader.check.as_ref().unwrap().taken(), Checked::default());
    }

    /// A module whose one region reads as `before` the first time and as
    /// `after` from then on: the machine wrote between.
    struct Written {
        before: Vec<u8>,
        after: Vec<u8>,
        reads: std::sync::atomic::AtomicU64,
    }

    impl Regions for Written {
        fn read(
            &self,
            _region: &RegionName,
            from: u64,
            into: &mut [u8],
        ) -> anyhow::Result<Option<Vec<(u64, u64)>>> {
            let first = self
                .reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                < 2;
            let bytes = if first { &self.before } else { &self.after };
            let from = usize::try_from(from)?;
            into.copy_from_slice(&bytes[from..from + into.len()]);
            Ok(Some(Vec::new()))
        }
    }

    #[test]
    fn the_self_check_does_not_count_a_page_the_machine_writes_meanwhile() {
        let before = pages(4, |_| 1);
        let after = pages(4, |_| 2);
        let module = Written {
            before,
            after: after.clone(),
            reads: std::sync::atomic::AtomicU64::new(0),
        };
        let mut reader = ByRegion::try_new(module, &[("region-1".into(), 0, 4 * PAGE)])
            .unwrap()
            .unwrap();
        reader.check = Some(Check::new(Box::new(Seen {
            bytes: after,
            changing: None,
            reads: Default::default(),
        })));
        let mut into = vec![0u8; (4 * PAGE) as usize];
        reader.read(0, &mut into).unwrap();
        let found = reader.check.as_ref().unwrap().taken();
        assert_eq!(
            (found.compared, found.meanwhile, found.differed),
            (1, 1, 0),
            "a page read before the machine wrote it, and alike both ways after, was written meanwhile"
        );
    }

    #[test]
    fn a_page_that_reads_differently_both_times_differs() {
        let truth = pages(8, |page| page as u8 + 1);
        let reader = checked(
            vec![("region-1".into(), truth.clone())],
            Seen {
                bytes: truth,
                changing: Some(3 * PAGE),
                reads: std::sync::atomic::AtomicU64::new(1),
            },
        );
        let mut into = vec![0u8; PAGE as usize];
        reader.read(3 * PAGE, &mut into).unwrap();
        let found = reader.check.as_ref().unwrap().taken();
        assert_eq!((found.compared, found.meanwhile, found.differed), (1, 0, 1));
    }

    #[test]
    fn readers_on_several_threads_read_disjoint_runs_as_one_would_and_say_how_long_they_took() {
        let bytes = pages(256, |page| (page % 251) as u8);
        let fake = Fake::new(vec![("region-1".into(), bytes.clone())]);
        let reader = ByRegion::try_new(fake, &[("region-1".into(), 0, 256 * PAGE)])
            .unwrap()
            .unwrap();
        let _ = reader.took();
        let mut image = vec![0u8; bytes.len()];
        std::thread::scope(|scope| {
            for (index, part) in image.chunks_mut((32 * PAGE) as usize).enumerate() {
                let reader = &reader;
                scope.spawn(move || {
                    reader
                        .read(index as u64 * 32 * PAGE, part)
                        .expect("the stand-in reads");
                });
            }
        });
        assert_eq!(image, bytes);
        assert!(reader.took() > std::time::Duration::ZERO);
        assert_eq!(
            reader.took(),
            std::time::Duration::ZERO,
            "asking how long reading took starts the count again"
        );
    }

    /// On a host with the module loaded: the worker reads a region through
    /// the module with its self-check on, on several threads, while its own
    /// threads write the same memory through its writable mapping and others
    /// mprotect, and pages are put away so that faults take the module's lock
    /// too. Every read comes back, every page stamped as written, the check
    /// finds no page read wrong, and no thread is left stuck.
    #[test]
    #[ignore = "needs root and the host module loaded"]
    fn the_modules_read_and_its_self_check_beside_the_machine_writing_leave_no_thread_stuck() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::time::{Duration, Instant};

        const SIZE: u64 = 64 << 20;
        const PIECE: usize = 4 << 20;
        const STALLED: Duration = Duration::from_secs(20);
        let seconds = std::env::var("VIRTAX_TRY_LOCKING_SECONDS")
            .ok()
            .and_then(|seconds| seconds.parse().ok())
            .unwrap_or(60);
        assert!(
            module::copies_outside_locks().expect("the module's parameters read"),
            "the loaded module holds its locks while it copies"
        );
        let run = std::process::id();
        let memory = format!("selfcheck-{run}");
        let own: MemoryLayerName = format!("selfcheck-own-{run}").into();
        let module = std::sync::Arc::new(Module::new(MoveReader::Module, true, false));
        let made = module.create(SIZE, &[], &own).expect("the region is made");
        module
            .map(&made.name, &memory, 0)
            .expect("the region is mapped");
        for page in 0..SIZE / PAGE {
            module
                .write(&memory, page * PAGE, &page.to_le_bytes())
                .expect("the worker writes through its mapping");
        }
        let away = std::env::temp_dir().join(format!("virtax-selfcheck-away-{run}"));
        std::fs::File::create(&away)
            .and_then(|file| file.set_len(2 * SIZE))
            .expect("the put-away file is made");
        let putting_away = control().expect("the module is loaded");
        putting_away
            .put_away(
                Some(&virtax_machine::HostFile::from(away.clone())),
                Some(Bytes(SIZE / 3)),
            )
            .expect("pages are put away");
        let mut by_region = ByRegion::try_new(putting_away, &[(made.name.clone(), 0, SIZE)])
            .expect("the module reads")
            .expect("the module reads a region");
        by_region.memory.clone_from(&memory);
        by_region.check = Some(Check::new(Box::new(
            Mapped::take(&memory).expect("the memory is mapped to be read"),
        )));
        let reader = std::sync::Arc::new(by_region);
        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let reads = std::sync::Arc::new(AtomicU64::new(0));
        let writes = std::sync::Arc::new(AtomicU64::new(0));
        let protects = std::sync::Arc::new(AtomicU64::new(0));
        let mut threads = Vec::new();
        for thread in 0..4u64 {
            let (reader, stop, reads) = (reader.clone(), stop.clone(), reads.clone());
            threads.push(std::thread::spawn(move || {
                let mut into = vec![0u8; PIECE];
                let mut at = thread * PIECE as u64;
                while !stop.load(Ordering::Acquire) {
                    at = (at + 7 * PIECE as u64) % SIZE;
                    reader.read(at, &mut into).expect("the module reads");
                    for (index, page) in into.chunks(PAGE as usize).enumerate() {
                        let stamp = u64::from_le_bytes(page[..8].try_into().expect("8 bytes"));
                        assert_eq!(
                            stamp,
                            at / PAGE + index as u64,
                            "a page read through the module"
                        );
                    }
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }
        for thread in 0..2u64 {
            let (module, memory, stop, writes) =
                (module.clone(), memory.clone(), stop.clone(), writes.clone());
            threads.push(std::thread::spawn(move || {
                let mut page = thread;
                while !stop.load(Ordering::Acquire) {
                    page = (page + 4099) % (SIZE / PAGE);
                    module
                        .write(&memory, page * PAGE + 100, &[page as u8])
                        .expect("the worker writes through its mapping");
                    writes.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_micros(100));
                }
            }));
        }
        {
            let (stop, protects) = (stop.clone(), protects.clone());
            threads.push(std::thread::spawn(move || {
                const SCRATCH: usize = 64 * 4096;
                // SAFETY: a fresh private anonymous mapping that only this thread uses.
                let scratch = unsafe {
                    libc::mmap(
                        std::ptr::null_mut(),
                        SCRATCH,
                        libc::PROT_READ | libc::PROT_WRITE,
                        libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                        -1,
                        0,
                    )
                };
                assert_ne!(scratch, libc::MAP_FAILED);
                let mut writable = false;
                while !stop.load(Ordering::Acquire) {
                    let protection = if writable {
                        libc::PROT_READ | libc::PROT_WRITE
                    } else {
                        libc::PROT_READ
                    };
                    // SAFETY: the second half of the scratch mapping made above.
                    let answer = unsafe {
                        libc::mprotect(
                            scratch.cast::<u8>().add(SCRATCH / 2).cast(),
                            SCRATCH / 2,
                            protection,
                        )
                    };
                    assert_eq!(answer, 0);
                    writable = !writable;
                    protects.fetch_add(1, Ordering::Relaxed);
                }
                // SAFETY: the mapping made above, unmapped once.
                unsafe { libc::munmap(scratch, SCRATCH) };
            }));
        }
        let counters = [
            ("reads", &reads),
            ("writes", &writes),
            ("mprotects", &protects),
        ];
        let mut seen =
            counters.map(|(_, counter)| (counter.load(Ordering::Relaxed), Instant::now()));
        let until = Instant::now() + Duration::from_secs(seconds);
        while Instant::now() < until {
            std::thread::sleep(Duration::from_secs(1));
            if threads.iter().any(std::thread::JoinHandle::is_finished) {
                break;
            }
            for ((what, counter), (last, since)) in counters.iter().zip(seen.iter_mut()) {
                let now = counter.load(Ordering::Relaxed);
                if now != *last {
                    (*last, *since) = (now, Instant::now());
                } else if since.elapsed() >= STALLED {
                    let stuck: Vec<String> = std::fs::read_dir("/proc/self/task")
                        .into_iter()
                        .flatten()
                        .flatten()
                        .filter(|task| {
                            std::fs::read_to_string(task.path().join("stat")).is_ok_and(|stat| {
                                stat.rsplit_once(')')
                                    .and_then(|(_, rest)| rest.split_whitespace().next())
                                    == Some("D")
                            })
                        })
                        .map(|task| {
                            std::fs::read_to_string(task.path().join("stack")).unwrap_or_default()
                        })
                        .collect();
                    stop.store(true, Ordering::Release);
                    panic!(
                        "no {what} for {} s; threads in D:\n{}",
                        STALLED.as_secs(),
                        stuck.join("\n")
                    );
                }
            }
        }
        stop.store(true, Ordering::Release);
        for thread in threads {
            thread.join().expect("no thread failed");
        }
        let checked = reader
            .check
            .as_ref()
            .expect("the reads are checked")
            .taken();
        println!(
            "virtax-try: the worker's module reads with the self-check for {seconds} s beside its own writes and mprotects: {} reads, {} writes, {} mprotects; {checked:?}; no thread stuck",
            reads.load(Ordering::Relaxed),
            writes.load(Ordering::Relaxed),
            protects.load(Ordering::Relaxed),
        );
        assert!(checked.compared > 0, "the check compared pages");
        assert_eq!(checked.differed, 0, "the check found no page read wrong");
        drop(reader);
        module.unmap(&memory);
        assert_eq!(
            module.remove(&made.name).expect("the region is removed"),
            Outcome::Done
        );
        let stopping = control().expect("the module is loaded");
        let _ = stopping.put_away(Some(&virtax_machine::HostFile::from(away.clone())), None);
        let _ = stopping.put_away(None, None);
        let _ = std::fs::remove_file(&away);
    }
}

#[cfg(test)]
mod unmapping {
    use super::*;

    #[test]
    fn a_mapping_is_let_go_whole_in_pieces_no_larger_than_one_at_a_time() {
        for size in [4096, UNMAP_PIECE, 3 * UNMAP_PIECE + 3 * 4096, 16 << 30] {
            let mut end = 0;
            for (at, len) in pieces(size) {
                assert_eq!(at, end, "each piece follows the one before");
                assert!(len > 0 && len <= UNMAP_PIECE, "{len} bytes at {at}");
                end = at + len;
            }
            assert_eq!(end, size, "the whole mapping of {size} bytes");
        }
    }
}
