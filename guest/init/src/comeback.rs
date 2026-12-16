use std::ffi::{CString, c_int};
use std::io;
use std::os::fd::AsRawFd;
use std::path::Path;

use tokio::signal::unix::{SignalKind, signal};

const MODULE: [&str; 2] = ["/virtax/kernel/virtax_guest.ko", "/kernel/virtax_guest.ko"];
const TOLD: c_int = 40;
const RESTORED: &str = "/sys/kernel/virtax/restored";

#[derive(Debug, PartialEq, Eq)]
pub enum Loaded {
    Now,
    Already,
    Absent,
}

fn insert(path: &Path) -> io::Result<Loaded> {
    let file = std::fs::File::open(path)?;
    let none = CString::default();
    // SAFETY: finit_module takes an open descriptor, a NUL-terminated parameter string and flags.
    let done = unsafe { libc::syscall(libc::SYS_finit_module, file.as_raw_fd(), none.as_ptr(), 0) };
    if done == 0 {
        return Ok(Loaded::Now);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::EEXIST) => Ok(Loaded::Already),
        _ => Err(error),
    }
}

pub fn load() -> io::Result<Loaded> {
    match MODULE.iter().map(Path::new).find(|path| path.exists()) {
        Some(path) => insert(path),
        None => Ok(Loaded::Absent),
    }
}

pub fn told() -> String {
    std::fs::read_to_string(RESTORED)
        .map(|restored| restored.trim().to_owned())
        .unwrap_or_else(|error| format!("unreadable: {error}"))
}

pub async fn listen() {
    let mut signals = match signal(SignalKind::from_raw(TOLD)) {
        Ok(signals) => signals,
        Err(error) => {
            tracing::warn!(%error, "cannot listen for the guest module");
            return;
        }
    };
    while signals.recv().await.is_some() {
        tracing::info!(restored = %told(), "told by the guest module that the machine came back; the clock is set");
    }
}

pub fn start() {
    match load() {
        Ok(Loaded::Now) => tracing::info!("the guest module is loaded"),
        Ok(Loaded::Already) => tracing::debug!("the guest module was loaded already"),
        Ok(Loaded::Absent) => tracing::info!("the assets have no guest module"),
        Err(error) => tracing::warn!(%error, "cannot load the guest module"),
    }
}

/// On a local worker the host sends time and entropy over the authenticated
/// host end of virtio-vsock. Never act on a sample outside the guest's PID 1.
pub fn wake(wake: virtax_init_proto::init::Wake) -> io::Result<()> {
    use std::io::Write;
    if std::process::id() != 1 || wake.seed.len() != 64 || wake.unix_ns == 0 {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let mut random = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/urandom")?;
    random.write_all(&wake.seed)?;
    const RNDRESEEDCRNG: libc::c_ulong = 0x5207;
    // SAFETY: Linux RNDRESEEDCRNG takes no argument. The random device is open.
    if unsafe { libc::ioctl(random.as_raw_fd(), RNDRESEEDCRNG) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let time = libc::timespec {
        tv_sec: (wake.unix_ns / 1_000_000_000) as _,
        tv_nsec: (wake.unix_ns % 1_000_000_000) as _,
    };
    // SAFETY: time is an initialized, readable timespec.
    if unsafe { libc::clock_settime(libc::CLOCK_REALTIME, &time) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_that_is_not_a_module_is_not_loaded() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"not a module").unwrap();
        let refused = insert(file.path());
        assert!(refused.is_err(), "{refused:?}");
    }
}
