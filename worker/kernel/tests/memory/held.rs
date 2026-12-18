use std::sync::mpsc;

use virtax_host_module::{PAGE, Storage};

use crate::abi::{self, Plain};
use crate::common::{forgotten, freeze, frozen_layer, mapped, read_out, removed};

const UFFDIO_REGISTER_MODE_MISSING: u64 = 1;
const UFFD_API: u64 = 0xAA;

#[repr(C)]
struct UffdioApi {
    api: u64,
    features: u64,
    ioctls: u64,
}

#[repr(C)]
struct UffdioRegister {
    start: u64,
    len: u64,
    mode: u64,
    ioctls: u64,
}

#[repr(C)]
struct UffdioCopy {
    dst: u64,
    src: u64,
    len: u64,
    mode: u64,
    copy: i64,
}

nix::ioctl_readwrite!(uffdio_api, 0xAA, 0x3F, UffdioApi);
nix::ioctl_readwrite!(uffdio_register, 0xAA, 0x00, UffdioRegister);
nix::ioctl_readwrite!(uffdio_copy, 0xAA, 0x03, UffdioCopy);

/// Anonymous memory whose pages are given only when this test says: the
/// first fault on it waits until the test hands a page over.
struct Held {
    fd: i32,
    address: *mut u8,
    size: usize,
}

impl Held {
    fn new(size: usize) -> Self {
        // SAFETY: the userfaultfd syscall takes flags only and gives a descriptor or -1.
        let fd = unsafe { libc::syscall(libc::SYS_userfaultfd, libc::O_CLOEXEC) } as i32;
        assert!(fd >= 0, "userfaultfd: {}", std::io::Error::last_os_error());
        let mut api = UffdioApi {
            api: UFFD_API,
            features: 0,
            ioctls: 0,
        };
        // SAFETY: the descriptor is a fresh userfaultfd and the argument is the struct UFFDIO_API takes.
        unsafe { uffdio_api(fd, &mut api) }.expect("UFFDIO_API");
        // SAFETY: a fresh private anonymous mapping of `size` bytes.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        assert_ne!(address, libc::MAP_FAILED);
        let mut register = UffdioRegister {
            start: address as u64,
            len: size as u64,
            mode: UFFDIO_REGISTER_MODE_MISSING,
            ioctls: 0,
        };
        // SAFETY: the range is the mapping made above and the argument is the struct UFFDIO_REGISTER takes.
        unsafe { uffdio_register(fd, &mut register) }.expect("UFFDIO_REGISTER");
        Self {
            fd,
            address: address.cast(),
            size,
        }
    }

    /// Waits for a fault on the memory and answers where it was.
    fn fault(&self) -> u64 {
        let mut message = [0u8; 32];
        // SAFETY: reads one uffd_msg of 32 bytes into a buffer of that size.
        let read = unsafe { libc::read(self.fd, message.as_mut_ptr().cast(), message.len()) };
        assert_eq!(read, 32, "{}", std::io::Error::last_os_error());
        u64::from_le_bytes(message[16..24].try_into().expect("8 bytes"))
    }

    /// Gives every page of the memory, as zeros, so nothing waits on it again.
    fn give_all(&self) {
        let zeros = vec![0u8; PAGE as usize];
        for page in 0..self.size / PAGE as usize {
            let mut copy = UffdioCopy {
                dst: self.address as u64 + (page * PAGE as usize) as u64,
                src: zeros.as_ptr() as u64,
                len: PAGE,
                mode: 0,
                copy: 0,
            };
            // SAFETY: the destination is a page of the registered range, the source a page of zeros; EEXIST for a page given already is fine.
            let _ = unsafe { uffdio_copy(self.fd, &mut copy) };
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        // SAFETY: the mapping and descriptor made in new, each given back once.
        unsafe {
            libc::munmap(self.address.cast(), self.size);
            libc::close(self.fd);
        }
    }
}

/// `written` held at its first copy of runs to the caller, a freeze meanwhile,
/// then a write to a page `written` had already taken: the frozen layer must
/// keep the byte it had at the freeze. Before the fix, `written` had taken the
/// page's bits without protecting it yet, the freeze trusted the bits and left
/// the PTE writable, and the write went into the frozen layer.
#[test]
#[ignore = "needs root, userfaultfd and the host module loaded"]
fn a_freeze_while_written_is_held_mid_call_leaves_no_page_it_took_writable_into_the_frozen_layer() {
    const SIZE: u64 = 4096;
    const RUNS: usize = 4096;
    let run = std::process::id();
    let control = crate::common::open().expect("the host module is loaded");
    let (region, mapping) = mapped(&control, SIZE, &[], &format!("held-{run}"));
    for page in (0..SIZE).step_by(2) {
        mapping.write(page, 0x11);
    }
    let held = Held::new(RUNS * 16);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(virtax_host_module::CONTROL)
        .expect("the control device opens");
    let (told, wait) = mpsc::channel();
    let name = region.name.as_str().to_owned();
    let address = held.address as u64;
    let asker = std::thread::spawn(move || {
        use std::os::fd::AsRawFd;
        let mut argument = abi::Written::zeroed();
        argument.region[..name.len()].copy_from_slice(name.as_bytes());
        argument.runs = address;
        argument.capacity = RUNS as u64;
        // SAFETY: the argument is the struct this ioctl takes; it points at memory of RUNS runs that lives until the test ends.
        let answer = unsafe { abi::written(file.as_raw_fd(), &mut *argument) };
        told.send((answer.is_ok(), argument.count))
            .expect("the test waits");
    });
    let at = held.fault();
    assert_eq!(
        at & !(PAGE - 1),
        address,
        "written stops at its first copy to the caller"
    );
    let frozen = freeze(&control, &region);
    let shared = frozen_layer(&frozen);
    mapping.write(2, 0xee);
    held.give_all();
    let (answered, count) = wait.recv().expect("written answers");
    asker.join().expect("the asker did not fail");
    assert!(answered);
    assert_eq!(count, SIZE / 2, "every page written is told");
    let storage = Storage::open().expect("the storage device opens");
    let kept = read_out(&storage, &shared);
    let page = kept
        .iter()
        .find(|(index, _)| *index == 2)
        .expect("the frozen layer has page 2");
    assert_eq!(
        page.1[100], 0x11,
        "the frozen layer keeps page 2 as it was at the freeze"
    );
    assert_eq!(mapping.page(2)[100], 0xee, "the machine sees its write");
    println!(
        "virtax-try: a freeze while written was held at its first copy left no page it took writable into the frozen layer"
    );
    drop(storage);
    removed(&control, vec![(frozen, mapping)]);
    forgotten(&control, [&shared]);
}
