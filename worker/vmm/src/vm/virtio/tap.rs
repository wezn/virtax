use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;

const TUNSETIFF: libc::c_ulong = 0x4004_54ca;
const TUNGETIFF: libc::c_ulong = 0x8004_54d2;
const TUNSETOFFLOAD: libc::c_ulong = 0x4004_54d0;
const TUNSETVNETHDRSZ: libc::c_ulong = 0x4004_54d8;
const IFF_TAP: i16 = 0x0002;
const IFF_NO_PI: i16 = 0x1000;
const IFF_VNET_HDR: i16 = 0x4000;
const IFF_MULTI_QUEUE: i16 = 0x0100;
const IFF_PERSIST: i16 = 0x0800;
pub const HEADER: i32 = 12;

pub const OFFLOAD_CSUM: u32 = 0x01;
pub const OFFLOAD_TSO4: u32 = 0x02;
pub const OFFLOAD_TSO6: u32 = 0x04;
pub const OFFLOAD_TSO_ECN: u32 = 0x08;

#[repr(C)]
struct Request {
    name: [u8; 16],
    flags: i16,
    padding: [u8; 22],
}

pub struct Queues(pub Vec<File>);

static HELD: std::sync::Mutex<std::collections::BTreeMap<String, File>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

fn held() -> std::sync::MutexGuard<'static, std::collections::BTreeMap<String, File>> {
    HELD.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn first(name: &str) -> io::Result<File> {
    match attach(name, true) {
        Err(error) if error.raw_os_error() == Some(libc::EINVAL) => attach(name, false),
        opened => opened,
    }
}

pub fn hold(name: &str) -> io::Result<()> {
    let mut held = held();
    if !held.contains_key(name) {
        let queue = first(name)?;
        held.insert(name.to_owned(), queue);
    }
    Ok(())
}

pub fn keep_only(names: &[&str]) {
    held().retain(|name, _| names.contains(&name.as_str()));
}

fn attach(name: &str, multi: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open("/dev/net/tun")?;
    let mut request = Request {
        name: [0; 16],
        flags: IFF_TAP | IFF_NO_PI | IFF_VNET_HDR | if multi { IFF_MULTI_QUEUE } else { 0 },
        padding: [0; 22],
    };
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() >= request.name.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("not a tap name: {name}"),
        ));
    }
    request.name[..bytes.len()].copy_from_slice(bytes);
    // SAFETY: the request is a valid ifreq for TUNSETIFF and outlives the call.
    if unsafe { libc::ioctl(file.as_raw_fd(), TUNSETIFF, &raw mut request) } < 0 {
        return Err(io::Error::last_os_error());
    }
    set_up(&file, name)?;
    let size: libc::c_int = HEADER;
    // SAFETY: TUNSETVNETHDRSZ reads one int through the pointer, which outlives the call.
    if unsafe { libc::ioctl(file.as_raw_fd(), TUNSETVNETHDRSZ, &raw const size) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(file)
}

/// Refuses a tap the worker did not make and set up. TUNSETIFF makes a tap
/// by the name it is given when there is none: a bare one, not persistent,
/// down and with no program of the worker's, which would run a machine no
/// one can reach. Such a tap goes again as its descriptor closes.
fn set_up(file: &File, name: &str) -> io::Result<()> {
    let mut request = Request {
        name: [0; 16],
        flags: 0,
        padding: [0; 22],
    };
    // SAFETY: the request is a valid ifreq for TUNGETIFF, which writes into it, and outlives the call.
    if unsafe { libc::ioctl(file.as_raw_fd(), TUNGETIFF, &raw mut request) } < 0 {
        return Err(io::Error::last_os_error());
    }
    if request.flags & IFF_PERSIST == 0 {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "tap {name} is not there: the worker makes and sets up each tap, and a vmm makes none"
            ),
        ));
    }
    if !up(name)? {
        return Err(io::Error::other(format!(
            "tap {name} is down: the worker sets up each tap before a vmm takes it"
        )));
    }
    Ok(())
}

/// Whether the device named `name` is up.
fn up(name: &str) -> io::Result<bool> {
    // SAFETY: socket takes no pointer; the descriptor it answers is owned below.
    let socket = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
    if socket < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the descriptor was just opened and is owned by nothing else.
    let socket = unsafe { <std::os::fd::OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(socket) };
    // SAFETY: ifreq is plain data for which all zeroes is a valid value.
    let mut request: libc::ifreq = unsafe { std::mem::zeroed() };
    for (slot, byte) in request.ifr_name.iter_mut().zip(name.bytes()) {
        *slot = libc::c_char::from_ne_bytes([byte]);
    }
    // SAFETY: SIOCGIFFLAGS writes the flags into the ifreq, which outlives the call.
    if unsafe { libc::ioctl(socket.as_raw_fd(), libc::SIOCGIFFLAGS, &raw mut request) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: SIOCGIFFLAGS filled the flags member of the union.
    let flags = unsafe { request.ifr_ifru.ifru_flags };
    Ok(i32::from(flags) & libc::IFF_UP != 0)
}

impl Queues {
    /// Reads and drops every frame that waits unread in the queues, and says
    /// how many there were: what the machine was sent and never received.
    pub fn unread(&self) -> u64 {
        let mut buffer = vec![0u8; 65_536 + 64];
        let mut count = 0;
        for queue in &self.0 {
            let fd = queue.as_raw_fd();
            // SAFETY: F_GETFL takes an open descriptor and returns its flags.
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
            if flags < 0 {
                continue;
            }
            // SAFETY: F_SETFL takes an open descriptor and plain flags.
            if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
                continue;
            }
            while count < 1_000_000 {
                // SAFETY: the buffer is valid for its length and outlives the call.
                let read = unsafe { libc::read(fd, buffer.as_mut_ptr().cast(), buffer.len()) };
                if read <= 0 {
                    break;
                }
                count += 1;
            }
        }
        count
    }

    pub fn open(name: &str, wanted: usize) -> io::Result<Self> {
        let kept = held().remove(name);
        if let Some(queue) = kept {
            let mut queues = vec![queue];
            while queues.len() < wanted {
                match attach(name, true) {
                    Ok(more) => queues.push(more),
                    Err(error) if error.raw_os_error() == Some(libc::EINVAL) => break,
                    Err(error) => return Err(error),
                }
            }
            return Ok(Self(queues));
        }
        match attach(name, true) {
            Ok(first) => {
                let mut queues = vec![first];
                while queues.len() < wanted {
                    queues.push(attach(name, true)?);
                }
                Ok(Self(queues))
            }
            Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
                Ok(Self(vec![attach(name, false)?]))
            }
            Err(error) => Err(error),
        }
    }

    pub fn offload(&self, flags: u32) -> io::Result<()> {
        for file in &self.0 {
            // SAFETY: TUNSETOFFLOAD takes its argument by value; the descriptor is a tap.
            if unsafe { libc::ioctl(file.as_raw_fd(), TUNSETOFFLOAD, libc::c_ulong::from(flags)) }
                < 0
            {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(arguments: &[&str]) {
        let status = std::process::Command::new("ip")
            .args(arguments)
            .status()
            .expect("ip runs");
        assert!(status.success(), "ip {arguments:?}");
    }

    fn there(name: &str) -> bool {
        std::process::Command::new("ip")
            .args(["link", "show", "dev", name])
            .output()
            .is_ok_and(|output| output.status.success())
    }

    /// A vmm takes only a tap the worker made and set up: one that is not
    /// there is refused and not left made, one that is down is refused, and
    /// one that is persistent and up is taken.
    #[test]
    #[ignore = "makes taps: needs root"]
    fn a_tap_that_is_not_there_or_is_down_is_refused() {
        let name = format!("vxt{}", std::process::id() % 100_000);
        assert!(!there(&name));
        let refused = Queues::open(&name, 1)
            .err()
            .expect("no tap there is refused");
        assert_eq!(refused.kind(), io::ErrorKind::NotFound, "{refused}");
        assert!(!there(&name), "the bare tap made by the open is gone again");

        ip(&[
            "tuntap",
            "add",
            "dev",
            &name,
            "mode",
            "tap",
            "multi_queue",
            "vnet_hdr",
        ]);
        let refused = Queues::open(&name, 1)
            .err()
            .expect("a tap that is down is refused");
        assert!(refused.to_string().contains("down"), "{refused}");

        ip(&["link", "set", &name, "up"]);
        let taken = Queues::open(&name, 2);
        ip(&["link", "del", &name]);
        assert_eq!(taken.expect("a tap set up is taken").0.len(), 2);
    }
}
