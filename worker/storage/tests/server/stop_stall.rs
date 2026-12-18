//! A storage server stopped under a machine that keeps writing: its disk is
//! served while the stop pushes, and unserved only for the moment between the
//! end of the push and the end of the server.

use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use vhost::vhost_user::message::VhostUserProtocolFeatures;
use vhost::vhost_user::{Frontend, VhostUserFrontend};
use vhost::{VhostBackend, VhostUserMemoryRegionInfo, VringConfigData};
use vm_memory::mmap::MmapRegion;
use vm_memory::{Bytes as _, FileOffset, GuestAddress, GuestMemoryMmap, GuestRegionMmap};
use vmm_sys_util::eventfd::EventFd;

use super::*;

const MEMORY: usize = 1 << 20;
const SIZE: u16 = 16;
const TABLE: u64 = 0x0;
const AVAILABLE: u64 = 0x1000;
const USED: u64 = 0x2000;
const HEADER: u64 = 0x10000;
const DATA: u64 = 0x11000;
const STATUS: u64 = 0x12000;
const NEXT: u16 = 1;
const WRITE: u16 = 2;
const VERSION_1: u64 = 1 << 32;
const OUT: u32 = 1;

fn memfd() -> File {
    // SAFETY: memfd_create takes a nul-terminated name and flags and returns a new descriptor.
    let fd = unsafe { libc::memfd_create(c"virtax-stall".as_ptr(), 0) };
    assert!(fd >= 0);
    // SAFETY: the descriptor was just created and nothing else owns it.
    let file = unsafe { File::from_raw_fd(fd) };
    file.set_len(MEMORY as u64).expect("the memory is sized");
    file
}

fn descriptor(memory: &GuestMemoryMmap, index: u16, at: u64, len: u32, flags: u16, next: u16) {
    let base = TABLE + u64::from(index) * 16;
    memory.write_obj(at, GuestAddress(base)).expect("written");
    memory
        .write_obj(len, GuestAddress(base + 8))
        .expect("written");
    memory
        .write_obj(flags, GuestAddress(base + 12))
        .expect("written");
    memory
        .write_obj(next, GuestAddress(base + 14))
        .expect("written");
}

/// A machine that writes 4 KiB at a time through the disk's vhost-user
/// socket, one request after another, until a request is not answered
/// within 5 s: the times each was answered.
fn write_on(socket: &Path, writing: &AtomicBool) -> Vec<Instant> {
    let file = memfd();
    let region = MmapRegion::from_file(
        FileOffset::new(file.try_clone().expect("a copy"), 0),
        MEMORY,
    )
    .expect("mapped");
    let user = region.as_ptr() as u64;
    let memory = GuestMemoryMmap::from_regions(vec![
        GuestRegionMmap::new(region, GuestAddress(0)).expect("a region"),
    ])
    .expect("the memory");
    let mut frontend = Frontend::from_stream(UnixStream::connect(socket).expect("connected"), 1);
    frontend.set_owner().expect("owned");
    let protocol = vhost::vhost_user::VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits();
    let offered = frontend.get_features().expect("features offered");
    assert_eq!(offered & (VERSION_1 | protocol), VERSION_1 | protocol);
    frontend
        .set_features(VERSION_1 | protocol)
        .expect("features");
    frontend
        .get_protocol_features()
        .expect("protocol features offered");
    frontend
        .set_protocol_features(VhostUserProtocolFeatures::CONFIG | VhostUserProtocolFeatures::MQ)
        .expect("protocol features");
    frontend
        .set_mem_table(&[VhostUserMemoryRegionInfo {
            guest_phys_addr: 0,
            memory_size: MEMORY as u64,
            userspace_addr: user,
            mmap_offset: 0,
            mmap_handle: file.as_raw_fd(),
        }])
        .expect("the memory table");
    frontend.set_vring_num(0, SIZE).expect("the ring's size");
    frontend
        .set_vring_addr(
            0,
            &VringConfigData {
                queue_max_size: SIZE,
                queue_size: SIZE,
                flags: 0,
                desc_table_addr: user + TABLE,
                used_ring_addr: user + USED,
                avail_ring_addr: user + AVAILABLE,
                log_addr: None,
            },
        )
        .expect("the ring");
    frontend.set_vring_base(0, 0).expect("the base");
    let call = EventFd::new(libc::EFD_NONBLOCK).expect("an eventfd");
    let kick = EventFd::new(0).expect("an eventfd");
    frontend.set_vring_call(0, &call).expect("call");
    frontend.set_vring_kick(0, &kick).expect("kick");
    frontend.set_vring_enable(0, true).expect("enabled");

    let mut answered = Vec::new();
    let mut sent: u16 = 0;
    while writing.load(Ordering::SeqCst) {
        let sector = u64::from(sent % 256) * 8;
        memory
            .write_obj(OUT, GuestAddress(HEADER))
            .expect("written");
        memory
            .write_obj(0u32, GuestAddress(HEADER + 4))
            .expect("written");
        memory
            .write_obj(sector, GuestAddress(HEADER + 8))
            .expect("written");
        memory
            .write_slice(&[sent as u8; 4096], GuestAddress(DATA))
            .expect("written");
        memory
            .write_obj(0xffu8, GuestAddress(STATUS))
            .expect("written");
        descriptor(&memory, 0, HEADER, 16, NEXT, 1);
        descriptor(&memory, 1, DATA, 4096, NEXT, 2);
        descriptor(&memory, 2, STATUS, 1, WRITE, 0);
        memory
            .write_obj(
                0u16,
                GuestAddress(AVAILABLE + 4 + u64::from(sent % SIZE) * 2),
            )
            .expect("written");
        sent = sent.wrapping_add(1);
        memory
            .write_obj(sent, GuestAddress(AVAILABLE + 2))
            .expect("written");
        if kick.write(1).is_err() {
            break;
        }
        let asked = Instant::now();
        let done = loop {
            let used: u16 = memory.read_obj(GuestAddress(USED + 2)).expect("read");
            if used == sent {
                break true;
            }
            if asked.elapsed() > Duration::from_secs(5) {
                break false;
            }
            std::thread::sleep(Duration::from_micros(200));
        };
        if !done {
            break;
        }
        let status: u8 = memory.read_obj(GuestAddress(STATUS)).expect("read");
        assert_eq!(status, 0, "a write is answered done");
        answered.push(Instant::now());
    }
    drop(frontend);
    answered
}

/// The reserve below which a storage server's writes wait for room, set
/// under the size of the file system its test's local store is on, so that
/// the test measures the stop and not the room.
fn reserve_under_the_temp_directory() {
    let path = std::ffi::CString::new(std::env::temp_dir().as_os_str().as_encoded_bytes())
        .expect("a path");
    // SAFETY: statvfs fills the struct it is given from a nul-terminated path.
    let mut seen: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: as above.
    assert_eq!(unsafe { libc::statvfs(path.as_ptr(), &mut seen) }, 0);
    let total = seen.f_blocks.saturating_mul(seen.f_frsize);
    virtax_storage::reserve_for_tests(total / 4);
}

/// Stops a server whose disk a machine writes, or no machine, and answers
/// how long the stop took, how long the disk was served after the signal,
/// the longest wait between two writes, and how long it was unserved before
/// the server ended.
async fn stop_under(writing: bool) -> (Duration, Duration, Duration, Duration) {
    reserve_under_the_temp_directory();
    let module = FakeModule::default();
    let server = Server::start_pushing(module.clone(), Arc::new(module), None, None, 30).await;
    let worker = server.talk().await;
    let answering = tokio::spawn(answer_everything(worker, 256 << 20));
    server
        .storage()
        .attach(AttachRequest {
            volume: "disk-stall".to_owned(),
            r#as: "data".to_owned(),
        })
        .await
        .expect("the disk is served");
    let socket = virtax_storage::vhost_socket(&server.blocks(), &"disk-stall".into());
    let on = Arc::new(AtomicBool::new(true));
    let machine = std::thread::spawn({
        let (socket, on) = (socket.clone(), Arc::clone(&on));
        move || write_on(&socket, &on)
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    if !writing {
        on.store(false, Ordering::SeqCst);
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let signalled = Instant::now();
    server.stop().await;
    let ended = Instant::now();
    on.store(false, Ordering::SeqCst);
    let answered = machine.join().expect("the machine ran");
    answering.abort();
    let last = answered.last().copied().unwrap_or(signalled);
    let longest = answered
        .windows(2)
        .filter(|pair| pair[1] >= signalled)
        .map(|pair| pair[1] - pair[0])
        .max()
        .unwrap_or_default();
    (
        ended - signalled,
        last.saturating_duration_since(signalled),
        longest,
        ended.saturating_duration_since(last.max(signalled)),
    )
}

/// A machine writing without pause through its storage server's stop, with
/// push_before_stop at 30 s on a pool that takes writes fast: the stop
/// pushes what the pool lacked when it was told, serving the disk
/// meanwhile, and does not wait for what the machine writes after. It takes
/// about as long as a stop with no machine writing, not the 30 s.
#[tokio::test]
async fn a_machine_writing_through_the_stop_neither_stalls_nor_holds_the_stop() {
    let (quiet, ..) = stop_under(false).await;
    let (busy, served, longest, unserved) = stop_under(true).await;
    eprintln!(
        "stop with no machine writing {quiet:?}; with one writing {busy:?}: served {served:?} after the signal, longest wait between two writes {longest:?}, unserved {unserved:?} before the server ended"
    );
    assert!(
        busy < quiet + Duration::from_secs(2),
        "a busy machine does not hold the stop: {busy:?}, quiet {quiet:?}"
    );
    assert!(
        busy < Duration::from_secs(5),
        "nowhere near the 30 s: {busy:?}"
    );
    assert!(
        longest < Duration::from_millis(500),
        "no write waits long while served: {longest:?}"
    );
    assert!(
        unserved < Duration::from_secs(1),
        "unserved only at the very end: {unserved:?}"
    );
}
