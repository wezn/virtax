use std::os::fd::AsRawFd;

use crate::common::{Base, PAGES, base_page, mapped, pages, removed, stamped};
use crate::mapping::Address;

const HANDED: &str = "VIRTAX_TRY_HANDED";

pub(crate) fn send_descriptor(socket: &std::os::unix::net::UnixStream, descriptor: i32) {
    let mut byte = [0u8; 1];
    let mut vector = libc::iovec {
        iov_base: byte.as_mut_ptr().cast(),
        iov_len: 1,
    };
    // SAFETY: CMSG_SPACE only computes a size.
    let space = unsafe { libc::CMSG_SPACE(size_of::<i32>() as u32) } as usize;
    let mut control = vec![0u8; space];
    // SAFETY: an all-zero msghdr is valid; its pointers are set below.
    let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
    message.msg_iov = &raw mut vector;
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    message.msg_controllen = space;
    // SAFETY: the message has room for one header carrying one descriptor, and every pointer lives through the call.
    let sent = unsafe {
        let header = libc::CMSG_FIRSTHDR(&raw const message);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(size_of::<i32>() as u32) as usize;
        libc::CMSG_DATA(header)
            .cast::<i32>()
            .write_unaligned(descriptor);
        libc::sendmsg(socket.as_raw_fd(), &raw const message, 0)
    };
    assert_eq!(sent, 1, "{}", std::io::Error::last_os_error());
}

pub(crate) fn receive_descriptor(socket: i32) -> i32 {
    let mut byte = [0u8; 1];
    let mut vector = libc::iovec {
        iov_base: byte.as_mut_ptr().cast(),
        iov_len: 1,
    };
    // SAFETY: CMSG_SPACE only computes a size.
    let space = unsafe { libc::CMSG_SPACE(size_of::<i32>() as u32) } as usize;
    let mut control = vec![0u8; space];
    // SAFETY: an all-zero msghdr is valid; its pointers are set below.
    let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
    message.msg_iov = &raw mut vector;
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    message.msg_controllen = space;
    // SAFETY: the message's buffers live through the call, and the header read is the one the kernel filled in.
    unsafe {
        assert_eq!(
            libc::recvmsg(socket, &raw mut message, 0),
            1,
            "{}",
            std::io::Error::last_os_error()
        );
        let header = libc::CMSG_FIRSTHDR(&raw const message);
        assert!(!header.is_null() && (*header).cmsg_type == libc::SCM_RIGHTS);
        libc::CMSG_DATA(header).cast::<i32>().read_unaligned()
    }
}

#[test]
#[ignore = "run by another_process_writes_to_memory_it_was_handed"]
fn handed_memory_is_written() {
    let Ok(handed) = std::env::var(HANDED) else {
        return;
    };
    let mut words = handed.split(',').map(|word| word.parse::<u64>().unwrap());
    let socket = i32::try_from(words.next().unwrap()).unwrap();
    let size = usize::try_from(words.next().unwrap()).unwrap();
    let descriptor = receive_descriptor(socket);
    // SAFETY: a shared mapping of the descriptor just received; it is unmapped below.
    let address = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            size,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            descriptor,
            0,
        )
    };
    assert_ne!(
        address,
        libc::MAP_FAILED,
        "{}",
        std::io::Error::last_os_error()
    );
    let memory = Address(address.cast());
    for index in words {
        assert_eq!(
            memory.read(index),
            index as u8,
            "the other process reads the machine's page {index}"
        );
        memory.write(index, 0x42);
    }
    // SAFETY: the address and size are those mmap returned.
    unsafe { libc::munmap(address, size) };
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn another_process_writes_to_memory_it_was_handed() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let base = Base::imported(&control, "handed", PAGES);
    let (region, mapping) = mapped(
        &control,
        PAGES,
        std::slice::from_ref(&base.layer),
        &format!("handed-{run}"),
    );
    mapping.write(9, 0x10);
    assert_eq!(
        pages(&control.written(&region.name, region.size).unwrap().unwrap()),
        vec![(9, 1)]
    );
    for index in 0..PAGES {
        let _ = mapping.page(index)[0];
    }
    let (ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
    // SAFETY: clearing close-on-exec on a descriptor this process owns, so that the child inherits it.
    let inherited = unsafe { libc::fcntl(theirs.as_raw_fd(), libc::F_SETFD, 0) };
    assert_eq!(inherited, 0);
    let written = [3u64, 4, 30];
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "handing::handed_memory_is_written",
            "--nocapture",
            "--test-threads",
            "1",
        ])
        .env(
            HANDED,
            format!(
                "{},{},{}",
                theirs.as_raw_fd(),
                mapping.size,
                written.map(|index| index.to_string()).join(",")
            ),
        )
        .spawn()
        .unwrap();
    drop(theirs);
    send_descriptor(&ours, mapping.memory.file().as_raw_fd());
    let status = child.wait_with_output().unwrap().status;
    assert!(status.success(), "the other process: {status}");
    for index in 0..PAGES {
        let wanted = match index {
            3 | 4 | 30 => stamped(index, 0x42),
            9 => stamped(index, 0x10),
            _ => base_page(index),
        };
        assert_eq!(
            mapping.page(index),
            wanted,
            "page {index} as the vmm sees it"
        );
    }
    assert_eq!(
        pages(&control.written(&region.name, region.size).unwrap().unwrap()),
        vec![(3, 2), (30, 1)]
    );
    assert_eq!(
        pages(&control.holds(&region.chain.own).unwrap().unwrap()),
        vec![(3, 2), (9, 1), (30, 1)]
    );
    println!(
        "virtax-try: another process mapped the memory it was handed over a socket; its writes are in {} and counted as written",
        region.chain.own
    );
    removed(&control, vec![(region, mapping)]);
    base.forgotten(&control);
}
