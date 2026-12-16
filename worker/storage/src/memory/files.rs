//! Optional disk-backed memory for hosts without the kernel module. A private
//! directory is shared by one worker, its storage service and its VMMs. The
//! storage protocol is unchanged: a layer has a size and exact runs of pages,
//! including any explicitly written zero pages that mask an older layer.
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, ErrorKind};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError, RwLock};

use virtax_host_module::{MemoryLayerName, PAGE, Pages};
use virtax_machine::Bytes;

use super::{Module, PageSink, PageSource};

const MAGIC: &[u8; 8] = b"vx-layer";
pub const VARIABLE: &str = "VIRTAX_MEMORY_DIRECTORY";

#[derive(Clone, Debug)]
pub struct Files(PathBuf);

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, reason)
}

fn checked_size(size: u64) -> io::Result<usize> {
    // The page presence table is one byte per 4 KiB page.
    if size == 0 || !size.is_multiple_of(PAGE) || size > (1_u64 << 40) {
        return Err(invalid("invalid memory layer size"));
    }
    usize::try_from(size / PAGE).map_err(io::Error::other)
}

fn check(size: u64, at: u64, count: u64) -> io::Result<()> {
    if !at.is_multiple_of(PAGE)
        || !count.is_multiple_of(PAGE)
        || count == 0
        || at.checked_add(count).is_none_or(|end| end > size)
    {
        return Err(invalid(
            "memory access outside the layer or not page aligned",
        ));
    }
    Ok(())
}

fn writable() -> OpenOptions {
    let mut options = OpenOptions::new();
    options
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW);
    options
}

// flock reserves a RAM file for one VMM. A separate open-file-description
// lock lets migration writers fill it in parallel until that VMM runs.
// The seal follows the VMM's descriptor, including across worker restarts.
fn transfer_lock(file: &File, seal: bool) -> io::Result<()> {
    let mut lock = libc::flock {
        l_type: if seal { libc::F_WRLCK } else { libc::F_RDLCK } as _,
        l_whence: libc::SEEK_SET as _,
        l_start: 0,
        l_len: 0,
        l_pid: 0,
    };
    let cmd = if seal {
        libc::F_OFD_SETLKW
    } else {
        libc::F_OFD_SETLK
    };
    loop {
        // SAFETY: fcntl reads the initialized flock through the live descriptor.
        if unsafe { libc::fcntl(file.as_raw_fd(), cmd, &mut lock) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

/// Wait for writes in flight and reject all later migration writes.
pub fn seal(file: &File) -> io::Result<()> {
    transfer_lock(file, true)
}

fn current(file: &File, path: &Path) -> io::Result<()> {
    let meta = file.metadata()?;
    let named = path.symlink_metadata()?;
    if !meta.is_file() || (meta.dev(), meta.ino()) != (named.dev(), named.ino()) {
        return Err(invalid("memory file was replaced"));
    }
    Ok(())
}

impl Files {
    pub fn selected() -> io::Result<Option<Self>> {
        std::env::var_os(VARIABLE)
            .map(|root| Self::at(Path::new(&root)))
            .transpose()
    }

    pub fn at(root: &Path) -> io::Result<Self> {
        if !root.is_absolute() {
            return Err(invalid("the memory directory must be absolute"));
        }
        DirBuilder::new().recursive(true).mode(0o700).create(root)?;
        let meta = root.symlink_metadata()?;
        // SAFETY: geteuid has no arguments or preconditions.
        let uid = unsafe { libc::geteuid() };
        if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
            return Err(invalid(
                "the memory directory must be private and owned by the worker",
            ));
        }
        Ok(Self(fs::canonicalize(root)?))
    }

    pub fn directory(&self) -> &Path {
        &self.0
    }

    fn path(&self, kind: &str, name: &str) -> io::Result<PathBuf> {
        if name.is_empty() || name.len() >= 64 || name.as_bytes().contains(&0) {
            return Err(invalid("invalid memory name"));
        }
        // Names in the protocol are opaque, including slashes and dots.
        let mut encoded = String::from(kind);
        for byte in name.bytes() {
            use std::fmt::Write;
            write!(&mut encoded, "{byte:02x}").expect("writing to a string");
        }
        Ok(self.0.join(encoded))
    }

    pub fn memory(&self, name: &str, create: bool) -> io::Result<File> {
        let path = self.path("ram-", name)?;
        let file = writable().create(create).open(&path)?;
        current(&file, &path)?;
        Ok(file)
    }

    /// An exclusive owner for mapping, removing or running a machine.
    pub fn take(&self, name: &str, create: bool) -> io::Result<File> {
        let file = self.memory(name, create)?;
        file.try_lock().map_err(io::Error::from)?;
        current(&file, &self.path("ram-", name)?)?;
        Ok(file)
    }

    pub fn for_transfer(&self, name: &str) -> io::Result<File> {
        let file = self.memory(name, false)?;
        transfer_lock(&file, false)?;
        current(&file, &self.path("ram-", name)?)?;
        Ok(file)
    }

    pub fn remove_memory(&self, name: &str) -> io::Result<()> {
        fs::remove_file(self.path("ram-", name)?)
    }

    pub fn layer(&self, name: &str) -> io::Result<Layer> {
        let file = File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(self.path("layer-", name)?)?;
        let len = file.metadata()?.len();
        let mut trailer = [0; 16];
        file.read_exact_at(
            &mut trailer,
            len.checked_sub(16).ok_or_else(|| invalid("short layer"))?,
        )?;
        if &trailer[8..] != MAGIC {
            return Err(invalid("unknown layer format"));
        }
        let size = u64::from_le_bytes(trailer[..8].try_into().expect("eight bytes"));
        let count = checked_size(size)?;
        if len != size + count as u64 + 16 {
            return Err(invalid("invalid layer length"));
        }
        let mut present = vec![0; count];
        file.read_exact_at(&mut present, size)?;
        if present.iter().any(|&value| value > 1) {
            return Err(invalid("bad page presence table"));
        }
        Ok(Layer {
            file,
            size,
            present,
        })
    }

    pub fn forget(&self, name: &str) -> io::Result<bool> {
        // A transfer may have been interrupted, or may still be active in
        // the storage process after the worker was restarted.
        let reservation = self.path("receiving-", name)?;
        let _held = match writable().open(&reservation) {
            Ok(file) => {
                file.try_lock().map_err(io::Error::from)?;
                current(&file, &reservation)?;
                Some(file)
            }
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        let mut removed = false;
        for kind in ["layer-", "receiving-", "pending-"] {
            match fs::remove_file(self.path(kind, name)?) {
                Ok(()) => removed = true,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        if removed {
            File::open(self.directory())?.sync_all()?;
        }
        Ok(removed)
    }

    pub fn reserved(&self, name: &str) -> io::Result<bool> {
        self.path("receiving-", name)?.try_exists()
    }

    /// Reserve a layer, returning whether this is a new reservation.
    pub fn receive(&self, name: &str, size: u64) -> io::Result<bool> {
        checked_size(size)?;
        // A previous transfer can have committed locally before the
        // worker reported it to the cluster. In that case storage resends
        // the complete layer. Keep the old version visible until commit.
        let held = match self.layer(name) {
            Ok(layer) if layer.size == size => true,
            Ok(_) => return Err(invalid("different size for an existing layer")),
            Err(e) if e.kind() == ErrorKind::NotFound => false,
            Err(e) => return Err(e),
        };
        let path = self.path("receiving-", name)?;
        let file = writable().create(true).open(&path)?;
        file.try_lock().map_err(io::Error::from)?;
        current(&file, &path)?;
        match file.metadata()?.len() {
            // A crash between create and set_len leaves a zero-length file.
            0 => {}
            n if n == size => return Ok(false),
            _ => return Err(invalid("different size for an existing reservation")),
        }
        if let Err(error) = file.set_len(size) {
            let _ = fs::remove_file(path);
            return Err(error);
        }
        file.sync_data()?;
        File::open(self.directory())?.sync_all()?;
        Ok(!held)
    }

    fn writer(&self, name: &str, size: u64) -> io::Result<Writer> {
        let count = checked_size(size)?;
        let pending = self.path("pending-", name)?;
        let done = self.path("layer-", name)?;
        let file = writable().create(true).open(&pending)?;
        file.try_lock().map_err(io::Error::from)?;
        // Another writer might have renamed the file between open and
        // try_lock. Never truncate a layer that has already been published.
        current(&file, &pending)?;
        file.set_len(0)?;
        file.set_len(size)?;
        Ok(Writer {
            pending: Some(pending),
            done,
            file,
            size,
            present: Mutex::new(vec![0; count]),
        })
    }

    /// Take a complete point-in-time image while the VMM is paused. The
    /// filesystem shares the extents when it supports FICLONERANGE.
    pub fn freeze(&self, name: &str, file: &File, at: u64, size: u64) -> io::Result<()> {
        let mut out = self.writer(name, size)?;
        copy(file, at, &out.file, 0, size, true)?;
        out.present
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .fill(1);
        out.commit()
    }

    /// Combine an ordered group of layers without materialising absent pages.
    pub fn merge(&self, name: &str, size: u64, layers: &[&str]) -> io::Result<()> {
        let mut out = self.writer(name, size)?;
        for (index, source) in layers.iter().enumerate() {
            let layer = self.layer(source)?;
            layer.apply(&out.file, 0, size, index == 0)?;
            let table = out
                .present
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner);
            for (page, from) in table.iter_mut().zip(layer.present) {
                *page |= from;
            }
        }
        out.commit()
    }
}

#[repr(C)]
struct CloneRange {
    source: i64,
    from: u64,
    len: u64,
    to: u64,
}

nix::ioctl_write_ptr!(clone_range, 0x94, 13, CloneRange);

fn copy(input: &File, from: u64, output: &File, to: u64, len: u64, empty: bool) -> io::Result<()> {
    check(input.metadata()?.len(), from, len)?;
    check(output.metadata()?.len(), to, len)?;
    let range = CloneRange {
        source: i64::from(input.as_raw_fd()),
        from,
        len,
        to,
    };
    // SAFETY: both descriptors live through the call and the kernel reads
    // exactly one file_clone_range with the Linux UAPI layout.
    match unsafe { clone_range(output.as_raw_fd(), &range) } {
        Ok(_) => return Ok(()),
        Err(
            nix::errno::Errno::EOPNOTSUPP
            | nix::errno::Errno::ENOTTY
            | nix::errno::Errno::EXDEV
            | nix::errno::Errno::EINVAL,
        ) => {}
        Err(e) => return Err(e.into()),
    }
    let mut buf = vec![0; len.min(1 << 20) as usize];
    let mut offset = 0;
    while offset < len {
        let n = (len - offset).min(buf.len() as u64) as usize;
        input.read_exact_at(&mut buf[..n], from + offset)?;
        if !empty || buf[..n].iter().any(|byte| *byte != 0) {
            output.write_all_at(&buf[..n], to + offset)?;
        }
        offset += n as u64;
    }
    Ok(())
}

pub struct Layer {
    file: File,
    size: u64,
    present: Vec<u8>,
}

impl Layer {
    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn apply(&self, file: &File, at: u64, size: u64, empty: bool) -> io::Result<()> {
        if size != self.size {
            return Err(invalid("layer does not fit the region"));
        }
        for run in self.pages() {
            copy(
                &self.file,
                run.from.0,
                file,
                at.checked_add(run.from.0)
                    .ok_or_else(|| invalid("invalid offset"))?,
                run.size.0,
                empty,
            )?;
        }
        Ok(())
    }

    pub fn runs(&self) -> Vec<(u64, u64)> {
        let mut runs = Vec::new();
        let mut index = 0;
        while index < self.present.len() {
            if self.present[index] == 0 {
                index += 1;
                continue;
            }
            let first = index;
            while index < self.present.len() && self.present[index] == 1 {
                index += 1;
            }
            runs.push((first as u64 * PAGE, (index - first) as u64 * PAGE));
        }
        runs
    }
}

impl PageSource for Layer {
    fn pages(&self) -> Vec<Pages> {
        self.runs()
            .into_iter()
            .map(|(from, size)| Pages {
                from: Bytes(from),
                size: Bytes(size),
            })
            .collect()
    }

    fn read(&self, from: u64, into: &mut [u8]) -> io::Result<()> {
        check(self.size, from, into.len() as u64)?;
        self.file.read_exact_at(into, from)
    }
}

struct Writer {
    pending: Option<PathBuf>,
    done: PathBuf,
    file: File,
    size: u64,
    present: Mutex<Vec<u8>>,
}

impl Writer {
    fn commit(mut self) -> io::Result<()> {
        let table = self
            .present
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        self.file.write_all_at(table, self.size)?;
        let end = self.size + table.len() as u64;
        self.file.write_all_at(&self.size.to_le_bytes(), end)?;
        self.file.write_all_at(MAGIC, end + 8)?;
        self.file.sync_data()?;
        fs::rename(self.pending.as_ref().expect("a pending layer"), &self.done)?;
        // A subsequent receiver can already have opened a fresh pending
        // file under the same name. Drop must leave that one alone.
        self.pending = None;
        File::open(self.done.parent().expect("layer directory"))?.sync_all()
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if let Some(path) = &self.pending {
            let _ = fs::remove_file(path);
        }
    }
}

struct Receiving {
    writer: RwLock<Option<Writer>>,
    reservation: PathBuf,
    _held: File,
}

impl PageSink for Receiving {
    fn write(&self, from: u64, data: &[u8]) -> io::Result<()> {
        let guard = self.writer.read().unwrap_or_else(PoisonError::into_inner);
        let writer = guard
            .as_ref()
            .ok_or_else(|| invalid("finished memory layer"))?;
        check(writer.size, from, data.len() as u64)?;
        writer.file.write_all_at(data, from)?;
        let start = (from / PAGE) as usize;
        writer
            .present
            .lock()
            .unwrap_or_else(PoisonError::into_inner)[start..start + data.len() / PAGE as usize]
            .fill(1);
        Ok(())
    }

    fn finish(&self) -> io::Result<()> {
        let mut guard = self.writer.write().unwrap_or_else(PoisonError::into_inner);
        guard
            .take()
            .ok_or_else(|| invalid("finished memory layer"))?
            .commit()?;
        fs::remove_file(&self.reservation)
    }
}

impl Module for Files {
    fn outgoing(&self, layer: &MemoryLayerName) -> io::Result<Box<dyn PageSource>> {
        Ok(Box::new(self.layer(layer.as_str())?))
    }

    fn incoming(&self, layer: &MemoryLayerName) -> io::Result<Box<dyn PageSink>> {
        let reservation = self.path("receiving-", layer.as_str())?;
        let held = writable().open(&reservation)?;
        held.try_lock().map_err(io::Error::from)?;
        current(&held, &reservation)?;
        let size = held.metadata()?.len();
        Ok(Box::new(Receiving {
            writer: RwLock::new(Some(self.writer(layer.as_str(), size)?)),
            reservation,
            _held: held,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    const P: usize = PAGE as usize;

    fn setup() -> (tempfile::TempDir, Files) {
        let tmp = tempfile::tempdir().unwrap();
        let files = Files::at(&tmp.path().join("store")).unwrap();
        (tmp, files)
    }

    #[test]
    fn names_stay_under_a_private_directory_and_links_are_refused() {
        let (tmp, files) = setup();
        assert!(Files::at(Path::new("relative")).is_err());
        let other = tmp.path().join("other");
        fs::create_dir(&other).unwrap();
        fs::set_permissions(&other, fs::Permissions::from_mode(0o750)).unwrap();
        assert!(Files::at(&other).is_err());
        symlink(files.directory(), tmp.path().join("alias")).unwrap();
        assert!(Files::at(&tmp.path().join("alias")).is_err());
        for name in ["", "a\0b", &"z".repeat(64)] {
            assert!(files.memory(name, true).is_err());
        }
        let path = files.path("ram-", "../../outside").unwrap();
        assert_eq!(path.parent(), Some(files.directory()));
        let old = tmp.path().join("valuable");
        fs::write(&old, b"unchanged").unwrap();
        symlink(&old, path).unwrap();
        assert!(files.memory("../../outside", true).is_err());
        symlink(&old, files.path("pending-", "one").unwrap()).unwrap();
        assert!(files.writer("one", PAGE).is_err());
        assert_eq!(fs::read(old).unwrap(), b"unchanged");
    }

    #[test]
    fn interrupted_and_repeated_transfers_publish_only_complete_layers() {
        let (_tmp, files) = setup();
        let name = MemoryLayerName::try_from("test").unwrap();
        let size = 4 * PAGE;
        assert!(files.receive("test", size).unwrap());
        let sink = files.incoming(&name).unwrap();
        assert!(files.incoming(&name).is_err());
        assert!(files.forget("test").is_err());
        sink.write(PAGE, &[1; P]).unwrap();
        drop(sink);
        assert!(files.outgoing(&name).is_err());
        let files = Files::at(files.directory()).unwrap();
        assert!(!files.receive("test", size).unwrap());
        assert!(files.receive("test", PAGE).is_err());
        let sink = files.incoming(&name).unwrap();
        for (at, length) in [(1, P), (0, 1), (size, P), (u64::MAX - PAGE + 1, P), (0, 0)] {
            assert!(sink.write(at, &vec![1; length]).is_err());
        }
        let shared = &*sink;
        std::thread::scope(|scope| {
            for i in [0, 2, 3] {
                scope.spawn(move || shared.write(i * PAGE, &[2; P]).unwrap());
            }
        });
        sink.finish().unwrap();
        assert!(sink.finish().is_err());
        assert!(sink.write(0, &[3; P]).is_err());
        assert!(!files.reserved("test").unwrap());
        assert_eq!(
            files.layer("test").unwrap().runs(),
            [(0, PAGE), (2 * PAGE, 2 * PAGE)]
        );
        let first = files.outgoing(&name).unwrap();
        let mut read = [0; P];
        first.read(PAGE, &mut read).unwrap();
        assert_eq!(read, [0; P]);
        // A completion report may be lost. Readers continue seeing the old
        // version until the replacement has been committed.
        for commit in [false, true] {
            assert!(!files.receive("test", size).unwrap());
            let retry = files.incoming(&name).unwrap();
            retry.write(0, &[3; P]).unwrap();
            files.outgoing(&name).unwrap().read(0, &mut read).unwrap();
            assert_eq!(read, [2; P]);
            if commit {
                retry.finish().unwrap();
            }
        }
        first.read(0, &mut read).unwrap();
        assert_eq!(read, [2; P]);
        files.outgoing(&name).unwrap().read(0, &mut read).unwrap();
        assert_eq!(read, [3; P]);
        assert!(files.forget("test").unwrap());
        assert!(!files.forget("test").unwrap());
    }

    #[test]
    fn stale_files_from_an_aborted_process_can_be_reused() {
        let (_tmp, files) = setup();
        let name = MemoryLayerName::try_from("retry").unwrap();
        File::create(files.path("receiving-", "retry").unwrap()).unwrap();
        let pending = files.path("pending-", "retry").unwrap();
        fs::write(&pending, [4; 2 * P]).unwrap();
        assert!(files.receive("retry", 2 * PAGE).unwrap());
        let sink = files.incoming(&name).unwrap();
        sink.write(PAGE, &[5; P]).unwrap();
        sink.finish().unwrap();
        assert!(!pending.exists());
        let source = files.layer("retry").unwrap();
        assert_eq!(source.runs(), [(PAGE, PAGE)]);
        let mut data = [0; P * 2];
        source.read(0, &mut data).unwrap();
        assert_eq!(data[..P], [0; P]);
        assert_eq!(data[P..], [5; P]);
    }

    #[test]
    fn merging_keeps_holes_distinct_from_pages_overwritten_with_zeros() {
        let (_tmp, files) = setup();
        for (name, at, page) in [("base", 0, 42), ("erase", PAGE, 0)] {
            files.receive(name, 4 * PAGE).unwrap();
            let sink = files
                .incoming(&MemoryLayerName::try_from(name).unwrap())
                .unwrap();
            sink.write(at, &[page; 2 * P]).unwrap();
            sink.finish().unwrap();
        }
        files.merge("joined", 4 * PAGE, &["base", "erase"]).unwrap();
        let layer = files.layer("joined").unwrap();
        assert_eq!(layer.runs(), [(0, 3 * PAGE)]);
        let ram = files.memory("ram", true).unwrap();
        ram.write_all_at(&[7; 6 * P], 0).unwrap();
        layer.apply(&ram, PAGE, 4 * PAGE, false).unwrap();
        let mut bytes = [0; 6 * P];
        ram.read_exact_at(&mut bytes, 0).unwrap();
        assert_eq!(bytes[..P], [7; P]);
        assert_eq!(bytes[P..2 * P], [42; P]);
        assert_eq!(bytes[2 * P..4 * P], [0; 2 * P]);
        assert_eq!(bytes[4 * P..], [7; 2 * P]);
        assert!(layer.apply(&ram, 0, 3 * PAGE, true).is_err());
        assert!(layer.apply(&ram, 5 * PAGE, 4 * PAGE, true).is_err());
    }

    #[test]
    fn wrong_sizes_and_damaged_metadata_are_rejected() {
        let (_tmp, files) = setup();
        for size in [0, 1, PAGE + 1, (1 << 40) + PAGE] {
            assert!(files.receive("bad", size).is_err());
        }
        let ram = files.memory("ram", true).unwrap();
        ram.set_len(PAGE).unwrap();
        assert!(files.freeze("bad", &ram, PAGE, PAGE).is_err());
        files.freeze("base", &ram, 0, PAGE).unwrap();
        let path = files.path("layer-", "base").unwrap();
        let f = writable().open(path).unwrap();
        f.write_all_at(&[2], PAGE).unwrap();
        assert!(files.layer("base").is_err());
        f.set_len(8).unwrap();
        assert!(files.layer("base").is_err());
    }

    #[test]
    fn sealing_a_prepared_destination_waits_for_writers_then_rejects_late_data() {
        let (_tmp, files) = setup();
        let vmm = files.take("vm", true).unwrap();
        assert!(files.take("vm", false).is_err());
        let writer = files.for_transfer("vm").unwrap();
        let other = files.for_transfer("vm").unwrap();
        std::thread::scope(|scope| {
            let finishing = scope.spawn(|| seal(&vmm).unwrap());
            writer.write_all_at(&[1; P], 0).unwrap();
            drop(writer);
            other.write_all_at(&[2; P], PAGE).unwrap();
            assert!(!finishing.is_finished());
            drop(other);
            finishing.join().unwrap();
        });
        seal(&vmm).unwrap();
        assert!(files.for_transfer("vm").is_err());
        let mut read = [0; P];
        vmm.read_exact_at(&mut read, PAGE).unwrap();
        assert_eq!(read, [2; P]);
        drop(vmm);
        assert!(files.for_transfer("vm").is_ok());
    }
}
