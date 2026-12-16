//! Standard worker memory on an explicitly selected private filesystem.
//! A VMM maps one sparse file. Immutable layers are reflinked at the same
//! pause barrier as module snapshots. On filesystems without reflinks the
//! worker copies the region while paused.
use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use virtax_host_module::PAGE;
use virtax_storage::memory::files::Files;

use super::{Made, Memory, MemoryLayerName, Outcome, PagesOut, Received, RegionName};

#[derive(Clone, Serialize, Deserialize)]
struct Region {
    size: u64,
    under: Vec<MemoryLayerName>,
    own: MemoryLayerName,
    mapped: Option<(String, u64)>,
}

impl Region {
    fn made(&self, name: &RegionName) -> Made {
        Made {
            name: name.clone(),
            under: self.under.clone(),
            own: self.own.clone(),
        }
    }

    fn placed(&self) -> anyhow::Result<(&str, u64)> {
        let (name, at) = self
            .mapped
            .as_ref()
            .context("memory region is not mapped")?;
        Ok((name, *at))
    }
}

type Regions = BTreeMap<RegionName, Region>;

pub struct FileMemory {
    files: Files,
    regions: Mutex<Regions>,
    // A comparison file is needed only while moving a machine. It records
    // the bytes actually sent, so writes racing a pre-copy read are included
    // in the next round, even if a page changes back to its earlier value.
    sent: Mutex<BTreeMap<String, Arc<File>>>,
    _owner: File,
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

impl FileMemory {
    pub fn open(files: Files) -> anyhow::Result<Self> {
        let root = files.directory();
        let owner = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(root.join("worker.lock"))?;
        owner
            .try_lock()
            .context("another worker owns this memory directory")?;
        let regions = match File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(root.join("regions.json"))
        {
            Ok(file) => serde_json::from_reader(file)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Regions::new(),
            Err(error) => return Err(error.into()),
        };
        Ok(Self {
            files,
            regions: Mutex::new(regions),
            sent: Mutex::default(),
            _owner: owner,
        })
    }

    fn change<T>(
        &self,
        update: impl FnOnce(&mut Regions) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let mut current = lock(&self.regions);
        let mut next = current.clone();
        let result = update(&mut next)?;
        self.persist(&mut current, next)?;
        Ok(result)
    }

    fn persist(&self, current: &mut Regions, next: Regions) -> anyhow::Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(self.files.directory())?;
        serde_json::to_writer(&mut file, &next)?;
        file.as_file().sync_data()?;
        file.persist(self.files.directory().join("regions.json"))?;
        *current = next;
        File::open(self.files.directory())?.sync_all()?;
        Ok(())
    }

    fn vacant(&self, regions: &Regions, layer: &MemoryLayerName) -> anyhow::Result<()> {
        ensure!(
            !regions.values().any(|r| r.own == *layer) && !self.files.reserved(&layer.0)?,
            "layer {layer} is live or being received"
        );
        match self.files.layer(&layer.0) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
            Ok(_) => anyhow::bail!("layer {layer} exists"),
        }
    }

    fn region(&self, name: &RegionName) -> anyhow::Result<Region> {
        lock(&self.regions)
            .get(name)
            .cloned()
            .with_context(|| format!("missing memory region {name}"))
    }

    fn comparison(&self, name: &str, size: u64) -> anyhow::Result<Arc<File>> {
        let mut sent = lock(&self.sent);
        if let Some(file) = sent.get(name) {
            return Ok(file.clone());
        }
        let file = Arc::new(tempfile::tempfile_in(self.files.directory())?);
        file.set_len(size)?;
        sent.insert(name.to_owned(), file.clone());
        Ok(file)
    }

    fn writable(&self, memory: &str, at: u64, len: u64) -> anyhow::Result<File> {
        let file = self.files.for_transfer(memory)?;
        let end = at.checked_add(len).context("memory offset overflow")?;
        ensure!(
            len > 0
                && at.is_multiple_of(PAGE)
                && len.is_multiple_of(PAGE)
                && end <= file.metadata()?.len(),
            "invalid memory write"
        );
        Ok(file)
    }
}

fn zero(file: &File, at: u64, len: u64) -> anyhow::Result<()> {
    let start = i64::try_from(at)?;
    let count = i64::try_from(len)?;
    // SAFETY: a live regular file, using checked offsets and keeping its size.
    if unsafe {
        libc::fallocate(
            file.as_raw_fd(),
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            start,
            count,
        )
    } != 0
    {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EOPNOTSUPP) {
            return Err(error.into());
        }
        let zeros = vec![0; 1 << 20];
        let mut offset = 0;
        while offset < len {
            let n = (len - offset).min(zeros.len() as u64);
            file.write_all_at(&zeros[..n as usize], at + offset)?;
            offset += n;
        }
    }
    Ok(())
}

struct Reader {
    ram: File,
    sent: Arc<File>,
}

impl PagesOut for Reader {
    fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()> {
        self.ram.read_exact_at(into, at)?;
        self.sent.write_all_at(into, at)?;
        Ok(())
    }
}

impl Memory for FileMemory {
    fn create(
        &self,
        size: u64,
        over: &[MemoryLayerName],
        own: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        ensure!(
            size > 0 && size <= (1_u64 << 40) && size.is_multiple_of(PAGE),
            "invalid memory region size"
        );
        self.change(|regions| {
            let name = RegionName::from(own.0.clone());
            ensure!(!regions.contains_key(&name), "region {name} exists");
            self.vacant(regions, own)?;
            for layer in over {
                let base = self
                    .files
                    .layer(&layer.0)
                    .with_context(|| format!("missing layer {layer}"))?;
                ensure!(base.size() == size, "layer {layer} does not fit the region");
            }
            let region = Region {
                size,
                under: over.to_owned(),
                own: own.clone(),
                mapped: None,
            };
            let made = region.made(&name);
            regions.insert(name, region);
            Ok(made)
        })
    }

    fn map(&self, region: &RegionName, into: &str, at: u64) -> anyhow::Result<()> {
        self.change(|regions| {
            let r = regions.get(region).context("missing memory region")?;
            let end = at.checked_add(r.size).context("memory size overflow")?;
            ensure!(
                r.mapped.is_none() && at.is_multiple_of(PAGE),
                "bad or duplicate mapping"
            );
            for other in regions.values() {
                if let Some((memory, start)) = &other.mapped
                    && memory == into
                {
                    ensure!(
                        end <= *start || at >= start + other.size,
                        "overlapping memory regions"
                    );
                }
            }
            let file = self
                .files
                .take(into, true)
                .context("cannot take memory to map it")?;
            let before = file.metadata()?.len();
            if end > before {
                file.set_len(end)?;
            }
            if at < before {
                zero(&file, at, r.size)?;
            }
            for (index, name) in r.under.iter().enumerate() {
                self.files
                    .layer(&name.0)?
                    .apply(&file, at, r.size, index == 0)?;
            }
            file.sync_data()?;
            regions.get_mut(region).expect("checked region").mapped = Some((into.to_owned(), at));
            Ok(())
        })
    }

    fn freeze(&self, region: &RegionName, own: &MemoryLayerName) -> anyhow::Result<Made> {
        self.change(|regions| {
            self.vacant(regions, own)?;
            let r = regions.get_mut(region).context("missing memory region")?;
            let (memory, at) = r.placed()?;
            let file = self.files.memory(memory, false)?;
            self.files.freeze(&r.own.0, &file, at, r.size)?;
            r.under.push(std::mem::replace(&mut r.own, own.clone()));
            Ok(r.made(region))
        })
    }

    fn merge(
        &self,
        region: &RegionName,
        layers: &[MemoryLayerName],
        as_: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        ensure!(!layers.is_empty(), "empty layer group");
        self.change(|regions| {
            self.vacant(regions, as_)?;
            let r = regions.get_mut(region).context("missing memory region")?;
            let first = r
                .under
                .windows(layers.len())
                .position(|v| v == layers)
                .context("layers are not adjacent")?;
            self.files.merge(
                &as_.0,
                r.size,
                &layers.iter().map(|n| n.0.as_str()).collect::<Vec<_>>(),
            )?;
            r.under.splice(first..first + layers.len(), [as_.clone()]);
            Ok(r.made(region))
        })
    }

    fn receive(&self, layer: &MemoryLayerName, size: u64) -> anyhow::Result<Received> {
        let regions = lock(&self.regions);
        ensure!(
            !regions.values().any(|r| r.own == *layer),
            "cannot receive a live layer"
        );
        Ok(if self.files.receive(&layer.0, size)? {
            Received::Made
        } else {
            Received::HeldAlready
        })
    }

    fn remove(&self, region: &RegionName) -> anyhow::Result<Outcome> {
        let mut regions = lock(&self.regions);
        let mut next = regions.clone();
        let Some(r) = next.remove(region) else {
            return Ok(Outcome::Missing);
        };
        if let Some((memory, _)) = &r.mapped {
            let _file = match self.files.take(memory, false) {
                Ok(file) => file,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(Outcome::InUse),
                Err(e) => return Err(e.into()),
            };
            let last = !next
                .values()
                .any(|other| other.mapped.as_ref().is_some_and(|(n, _)| n == memory));
            // Keep both locks until unlink. A crash can leave an unused
            // file, never a durable region that points to a missing one.
            self.persist(&mut regions, next)?;
            if last {
                lock(&self.sent).remove(memory);
                self.files.remove_memory(memory)?;
            }
        } else {
            self.persist(&mut regions, next)?;
        }
        Ok(Outcome::Done)
    }

    fn forget(&self, layer: &MemoryLayerName) -> anyhow::Result<Outcome> {
        let regions = lock(&self.regions);
        if regions
            .values()
            .any(|r| r.own == *layer || r.under.contains(layer))
        {
            return Ok(Outcome::InUse);
        }
        match self.files.forget(&layer.0) {
            Ok(true) => Ok(Outcome::Done),
            Ok(false) => Ok(Outcome::Missing),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(Outcome::InUse),
            Err(e) => Err(e.into()),
        }
    }

    fn held(&self, layer: &MemoryLayerName) -> anyhow::Result<u64> {
        Ok(self.holds(layer)?.iter().map(|(_, len)| len).sum())
    }

    fn holds(&self, layer: &MemoryLayerName) -> anyhow::Result<Vec<(u64, u64)>> {
        if let Some(r) = lock(&self.regions).values().find(|r| r.own == *layer) {
            return Ok(vec![(0, r.size)]);
        }
        Ok(self.files.layer(&layer.0)?.runs())
    }

    fn regions(&self) -> anyhow::Result<Option<Vec<(RegionName, MemoryLayerName)>>> {
        Ok(Some(
            lock(&self.regions)
                .iter()
                .map(|(name, r)| (name.clone(), r.own.clone()))
                .collect(),
        ))
    }

    fn reader(&self, memory: &str) -> anyhow::Result<Arc<dyn PagesOut>> {
        let ram = self.files.memory(memory, false)?;
        let sent = self.comparison(memory, ram.metadata()?.len())?;
        Ok(Arc::new(Reader { ram, sent }))
    }

    fn written(&self, region: &RegionName, size: u64) -> anyhow::Result<Vec<(u64, u64)>> {
        let r = self.region(region)?;
        ensure!(r.size == size, "memory region size changed");
        let (memory, start) = r.placed()?;
        let ram = self.files.memory(memory, false)?;
        let previous = self.comparison(memory, ram.metadata()?.len())?;
        let mut current = vec![0; 1 << 20];
        let mut before = vec![0; current.len()];
        let mut runs: Vec<(u64, u64)> = Vec::new();
        let mut offset = 0;
        while offset < size {
            let count = (size - offset).min(current.len() as u64) as usize;
            ram.read_exact_at(&mut current[..count], start + offset)?;
            previous.read_exact_at(&mut before[..count], start + offset)?;
            if current[..count] != before[..count] {
                for i in (0..count).step_by(PAGE as usize) {
                    let range = i..i + PAGE as usize;
                    if current[range.clone()] != before[range] {
                        let at = offset + i as u64;
                        match runs.last_mut() {
                            Some((first, len)) if *first + *len == at => *len += PAGE,
                            _ => runs.push((at, PAGE)),
                        }
                    }
                }
                previous.write_all_at(&current[..count], start + offset)?;
            }
            offset += count as u64;
        }
        Ok(runs)
    }

    fn write(&self, memory: &str, at: u64, data: &[u8]) -> anyhow::Result<()> {
        self.writable(memory, at, data.len() as u64)?
            .write_all_at(data, at)?;
        Ok(())
    }

    fn zero(&self, memory: &str, at: u64, len: u64) -> anyhow::Result<()> {
        zero(&self.writable(memory, at, len)?, at, len)
    }

    fn unmap(&self, memory: &str) {
        lock(&self.sent).remove(memory);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use virtax_storage::memory::Module;
    use virtax_storage::memory::files::seal;

    const P: usize = PAGE as usize;

    fn setup() -> (tempfile::TempDir, FileMemory) {
        let root = tempfile::tempdir().unwrap();
        let files = Files::at(&root.path().join("memory")).unwrap();
        (root, FileMemory::open(files).unwrap())
    }

    #[test]
    fn worker_restart_preserves_a_running_vm_and_independent_clones() -> anyhow::Result<()> {
        let (_root, m) = setup();
        let files = m.files.clone();
        assert!(FileMemory::open(files.clone()).is_err());
        let one = m.create(2 * PAGE, &[], &"original".into())?;
        m.map(&one.name, "parent", 0)?;
        m.write("parent", PAGE, &[1; P])?;
        let vmm = files.take("parent", false)?;
        seal(&vmm)?;
        let next = m.freeze(&one.name, &"next".into())?;
        assert_eq!(next.under, std::slice::from_ref(&one.own));
        vmm.write_all_at(&[2; P], PAGE)?;
        drop(m);
        let m = FileMemory::open(files.clone())?;
        assert_eq!(
            m.regions()?.unwrap(),
            [(one.name.clone(), next.own.clone())]
        );
        assert_eq!(m.remove(&one.name)?, Outcome::InUse);
        assert!(m.write("parent", PAGE, &[3; P]).is_err());
        let clone = m.create(2 * PAGE, &next.under, &"clone".into())?;
        m.map(&clone.name, "other", 0)?;
        let mut buf = [0; P];
        let disk = files.memory("other", false)?;
        disk.read_exact_at(&mut buf, PAGE)?;
        assert_eq!(buf, [1; P]);
        m.zero("other", PAGE, PAGE)?;
        vmm.read_exact_at(&mut buf, PAGE)?;
        assert_eq!(buf, [2; P]);
        let two = m.freeze(&one.name, &"third".into())?;
        assert!(
            m.merge(&one.name, &[next.own, one.own.clone()], &"bad".into())
                .is_err()
        );
        let joined = m.merge(&one.name, &two.under, &"joined".into())?;
        assert_eq!(joined.under, vec![MemoryLayerName::from("joined")]);
        assert_eq!(m.forget(&one.own)?, Outcome::InUse);
        assert_eq!(m.remove(&clone.name)?, Outcome::Done);
        assert_eq!(m.forget(&one.own)?, Outcome::Done);
        assert_eq!(m.forget(&one.own)?, Outcome::Missing);
        drop(vmm);
        assert_eq!(m.remove(&one.name)?, Outcome::Done);
        assert!(files.memory("parent", false).is_err());
        drop(m);
        assert!(FileMemory::open(files)?.regions()?.unwrap().is_empty());
        Ok(())
    }

    #[test]
    fn regions_cannot_overlap_and_returned_runs_are_region_relative() -> anyhow::Result<()> {
        let (_root, m) = setup();
        let a = m.create(PAGE, &[], &"first".into())?;
        let b = m.create(PAGE * 3, &[], &"second".into())?;
        m.map(&a.name, "vm", 0)?;
        assert!(m.map(&b.name, "vm", 0).is_err());
        assert!(m.map(&b.name, "vm", 1).is_err());
        assert!(m.map(&b.name, "vm", u64::MAX).is_err());
        m.map(&b.name, "vm", PAGE)?;
        assert!(m.map(&a.name, "vm", PAGE * 4).is_err());
        assert!(m.write("vm", PAGE * 4, &[0; P]).is_err());
        assert!(m.zero("vm", 1, PAGE).is_err());
        assert!(m.zero("vm", 0, 0).is_err());
        assert!(m.write("vm", 0, &[1]).is_err());
        m.write("vm", PAGE, &[2; P * 2])?;
        m.write("vm", 0, &[1; P])?;
        assert_eq!(m.written(&b.name, PAGE * 3)?, [(0, PAGE * 2)]);
        assert!(m.written(&b.name, PAGE * 3)?.is_empty());
        assert_eq!(m.written(&a.name, PAGE)?, [(0, PAGE)]);
        // A page can change after the scan, be sent with its new contents
        // and change back again before the next scan. It must be resent.
        let reader = m.reader("vm")?;
        let mut sent = [0; P];
        m.write("vm", PAGE, &[9; P])?;
        reader.read(PAGE, &mut sent)?;
        assert_eq!(sent, [9; P]);
        m.write("vm", PAGE, &[2; P])?;
        m.write("vm", PAGE * 3, &[3; P])?;
        assert_eq!(m.written(&b.name, PAGE * 3)?, [(0, PAGE), (2 * PAGE, PAGE)]);
        m.zero("vm", PAGE, PAGE * 3)?;
        assert_eq!(m.written(&b.name, PAGE * 3)?, [(0, 3 * PAGE)]);
        m.unmap("vm");
        assert_eq!(m.remove(&a.name)?, Outcome::Done);
        assert!(m.files.memory("vm", false).is_ok());
        assert_eq!(m.remove(&b.name)?, Outcome::Done);
        assert!(m.files.memory("vm", false).is_err());
        Ok(())
    }

    #[test]
    fn a_partial_import_can_be_retried_and_cannot_be_mapped_as_a_live_layer() -> anyhow::Result<()>
    {
        let (_root, m) = setup();
        let name = "arriving".into();
        let storage = virtax_host_module::MemoryLayerName::try_from("arriving")?;
        assert_eq!(m.receive(&name, PAGE)?, Received::Made);
        let sink = m.files.incoming(&storage)?;
        sink.write(0, &[5; P])?;
        assert_eq!(m.forget(&name)?, Outcome::InUse);
        assert!(m.create(PAGE, &[], &name).is_err());
        assert!(
            m.create(PAGE, std::slice::from_ref(&name), &"later".into())
                .is_err()
        );
        let files = m.files.clone();
        drop(sink);
        drop(m);
        let m = FileMemory::open(files)?;
        assert_eq!(m.receive(&name, PAGE)?, Received::HeldAlready);
        let sink = m.files.incoming(&storage)?;
        sink.write(0, &[7; P])?;
        sink.finish()?;
        assert_eq!(m.held(&name)?, PAGE);
        assert!(
            m.create(2 * PAGE, std::slice::from_ref(&name), &"later".into())
                .is_err()
        );
        let made = m.create(PAGE, &[name], &"later".into())?;
        assert!(m.receive(&made.own, PAGE).is_err());
        m.map(&made.name, "machine", 0)?;
        let mut buf = [0; P];
        m.files
            .memory("machine", false)?
            .read_exact_at(&mut buf, 0)?;
        assert_eq!(buf, [7; P]);
        Ok(())
    }
}
