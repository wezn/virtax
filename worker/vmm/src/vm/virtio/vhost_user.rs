use std::net::Shutdown;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::Context;
use vhost::vhost_user::message::VhostUserConfigFlags;
use vhost::vhost_user::{
    Error as Broken, Frontend, FrontendReqHandler, HandlerResult, VhostUserFrontend,
    VhostUserFrontendReqHandler, VhostUserProtocolFeatures, VhostUserVirtioFeatures,
};
use vhost::{VhostBackend, VringConfigData};
use virtax_machine::VolumeName;
use virtio_queue::{Queue, QueueT};
use vm_memory::{GuestAddress, GuestMemoryBackend, GuestMemoryMmap};

use super::{
    Activation, Backend, Changes, Position, Positions, RING_EVENT_IDX, RING_INDIRECT_DESC,
    VERSION_1,
};
use crate::storage::Lease;
use crate::vm::memory;

const QUEUE_SIZE: u16 = 256;
const CONFIG_SIZE: usize = 60;
const NUM_QUEUES: usize = 34;
const PATIENCE: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_millis(50);
const PROTOCOL_FEATURES: u64 = VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits();

const SECTOR: u64 = 512;

const BLOCK_FEATURES: u64 = (1 << 1)
    | (1 << 2)
    | (1 << 4)
    | (1 << 5)
    | (1 << 6)
    | (1 << 9)
    | (1 << 10)
    | (1 << 11)
    | (1 << 12)
    | (1 << 13)
    | (1 << 14);

fn connect(socket: &Path) -> anyhow::Result<UnixStream> {
    let started = Instant::now();
    loop {
        match UnixStream::connect(socket) {
            Ok(stream) => return Ok(stream),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                ) && started.elapsed() < PATIENCE =>
            {
                std::thread::sleep(RETRY);
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("cannot connect to {}", socket.display()));
            }
        }
    }
}

fn host_address(memory: &GuestMemoryMmap, address: u64) -> anyhow::Result<u64> {
    let pointer = memory
        .get_host_address(GuestAddress(address))
        .with_context(|| format!("a queue at {address:#x} lies outside the machine's memory"))?;
    Ok(pointer.addr() as u64)
}

fn ring(memory: &GuestMemoryMmap, queue: &Queue) -> anyhow::Result<VringConfigData> {
    anyhow::ensure!(
        super::parts_each_in_one_region(queue, memory),
        "a queue's ring runs from one region of the machine's memory into the next"
    );
    Ok(VringConfigData {
        queue_max_size: queue.max_size(),
        queue_size: queue.size(),
        flags: 0,
        desc_table_addr: host_address(memory, queue.desc_table())?,
        used_ring_addr: host_address(memory, queue.used_ring())?,
        avail_ring_addr: host_address(memory, queue.avail_ring())?,
        log_addr: None,
    })
}

struct Shown {
    bytes: Mutex<[u8; CONFIG_SIZE]>,
    queues: u16,
}

impl Shown {
    fn new(payload: &[u8], queues: u16) -> Self {
        let shown = Self {
            bytes: Mutex::new([0; CONFIG_SIZE]),
            queues,
        };
        shown.take(payload);
        shown
    }

    fn bytes(&self) -> std::sync::MutexGuard<'_, [u8; CONFIG_SIZE]> {
        self.bytes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take(&self, payload: &[u8]) -> u64 {
        let mut config = [0; CONFIG_SIZE];
        let length = payload.len().min(CONFIG_SIZE);
        config[..length].copy_from_slice(&payload[..length]);
        config[NUM_QUEUES..NUM_QUEUES + 2].copy_from_slice(&self.queues.to_le_bytes());
        let mut bytes = self.bytes();
        let before = capacity(&bytes);
        *bytes = config;
        before
    }

    fn capacity(&self) -> u64 {
        capacity(&self.bytes())
    }

    fn read(&self, offset: u64, data: &mut [u8]) {
        let bytes = self.bytes();
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = usize::try_from(offset)
                .ok()
                .and_then(|offset| bytes.get(offset + index))
                .copied()
                .unwrap_or(0);
        }
    }
}

fn capacity(config: &[u8; CONFIG_SIZE]) -> u64 {
    config
        .first_chunk::<8>()
        .map_or(0, |sectors| u64::from_le_bytes(*sectors))
}

fn config(frontend: &mut Frontend) -> anyhow::Result<Vec<u8>> {
    let (_, payload) = frontend.get_config(
        0,
        CONFIG_SIZE as u32,
        VhostUserConfigFlags::empty(),
        &[0; CONFIG_SIZE],
    )?;
    Ok(payload)
}

#[derive(Default)]
struct Told(AtomicBool);

impl VhostUserFrontendReqHandler for Told {
    fn handle_config_change(&self) -> HandlerResult<u64> {
        self.0.store(true, Ordering::Release);
        Ok(0)
    }
}

type Requests = FrontendReqHandler<Told>;

enum Channel {
    Refused,
    Given(Requests),
    Heard(UnixStream),
}

struct Listening {
    volume: VolumeName,
    frontend: Frontend,
    shown: Arc<Shown>,
    told: Arc<Told>,
    requests: Requests,
    changes: Changes,
    closing: Arc<AtomicBool>,
}

impl Listening {
    fn run(mut self) {
        loop {
            match self.requests.handle_request() {
                Ok(_) => {}
                Err(Broken::InvalidMessage | Broken::ReqHandlerError(_)) => {
                    tracing::debug!(volume = %self.volume, "the storage server sent a request the vmm does not take");
                }
                Err(error) => {
                    if self.closing.load(Ordering::Acquire) {
                        tracing::debug!(volume = %self.volume, %error, "the storage server's channel is closed");
                    } else {
                        tracing::warn!(volume = %self.volume, %error, "the storage server closed the block's link while the machine ran");
                        self.changes.broken();
                    }
                    return;
                }
            }
            if self.told.0.swap(false, Ordering::AcqRel) {
                self.changed();
            }
        }
    }

    fn changed(&mut self) {
        match config(&mut self.frontend) {
            Ok(payload) => {
                let before = self.shown.take(&payload);
                let after = self.shown.capacity();
                tracing::info!(volume = %self.volume, from = before * SECTOR, to = after * SECTOR, "the block's configuration changed");
                self.changes.raise();
            }
            Err(error) => {
                tracing::warn!(volume = %self.volume, error = format!("{error:#}"), "cannot read the block's new configuration");
            }
        }
    }
}

struct Link {
    volume: VolumeName,
    frontend: Frontend,
    features: u64,
    queues: u16,
    shown: Arc<Shown>,
    told: Arc<Told>,
    channel: Channel,
    closing: Arc<AtomicBool>,
    /// The link's own socket, watched for the storage server hanging up.
    watched: UnixStream,
    watching: bool,
}

impl Link {
    fn open(stream: UnixStream, volume: VolumeName, cpus: u16) -> anyhow::Result<Self> {
        let watched = stream.try_clone()?;
        let mut frontend = Frontend::from_stream(stream, 1);
        frontend.set_owner()?;
        let offered = frontend.get_features()?;
        anyhow::ensure!(
            offered & PROTOCOL_FEATURES != 0,
            "the storage server's backend for {volume} offers no protocol features"
        );
        let protocol = frontend.get_protocol_features()?;
        anyhow::ensure!(
            protocol.contains(VhostUserProtocolFeatures::CONFIG),
            "the storage server's backend for {volume} does not give its configuration"
        );
        let wanted = protocol
            & (VhostUserProtocolFeatures::MQ
                | VhostUserProtocolFeatures::CONFIG
                | VhostUserProtocolFeatures::REPLY_ACK
                | VhostUserProtocolFeatures::BACKEND_REQ);
        frontend.set_protocol_features(wanted)?;
        let most = if wanted.contains(VhostUserProtocolFeatures::MQ) {
            frontend.get_queue_num()?
        } else {
            1
        };
        let queues = u16::try_from(most.min(u64::from(cpus)).max(1))?;
        let told = Arc::new(Told::default());
        let channel = if wanted.contains(VhostUserProtocolFeatures::BACKEND_REQ) {
            let mut requests = FrontendReqHandler::new(told.clone())?;
            requests.set_reply_ack_flag(true);
            frontend.set_backend_request_fd(&requests.get_tx_raw_fd())?;
            Channel::Given(requests)
        } else {
            tracing::debug!(%volume, "the storage server cannot tell when the block changes");
            Channel::Refused
        };
        let shown = Arc::new(Shown::new(&config(&mut frontend)?, queues));
        let features = offered & (VERSION_1 | RING_EVENT_IDX | RING_INDIRECT_DESC | BLOCK_FEATURES);
        tracing::debug!(%volume, queues, features = format_args!("{features:#x}"), "the storage server serves a block");
        Ok(Self {
            volume,
            frontend,
            features,
            queues,
            shown,
            told,
            channel,
            closing: Arc::new(AtomicBool::new(false)),
            watched,
            watching: false,
        })
    }

    fn watch(&mut self, changes: Changes) -> anyhow::Result<()> {
        if !self.watching {
            self.watching = true;
            let (watched, closing, volume, broken) = (
                self.watched.try_clone()?,
                self.closing.clone(),
                self.volume.clone(),
                changes.clone(),
            );
            std::thread::Builder::new()
                .name(format!("link-{volume}"))
                .spawn(move || hung_up(&watched, &closing, &volume, &broken))?;
        }
        let requests = match std::mem::replace(&mut self.channel, Channel::Refused) {
            Channel::Given(requests) => requests,
            kept @ (Channel::Refused | Channel::Heard(_)) => {
                self.channel = kept;
                return Ok(());
            }
        };
        // SAFETY: the descriptor is the requests' own socket, open while `requests` lives here.
        let stop = unsafe { BorrowedFd::borrow_raw(requests.as_raw_fd()) }.try_clone_to_owned()?;
        let listening = Listening {
            volume: self.volume.clone(),
            frontend: self.frontend.clone(),
            shown: self.shown.clone(),
            told: self.told.clone(),
            requests,
            changes,
            closing: self.closing.clone(),
        };
        std::thread::Builder::new()
            .name(format!("changes-{}", self.volume))
            .spawn(move || listening.run())?;
        self.channel = Channel::Heard(UnixStream::from(stop));
        Ok(())
    }
}

/// Waits until the storage server hangs up `watched`, and tells the machine
/// unless the link is being closed on purpose.
fn hung_up(watched: &UnixStream, closing: &AtomicBool, volume: &VolumeName, changes: &Changes) {
    let mut polled = [libc::pollfd {
        fd: watched.as_raw_fd(),
        events: libc::POLLRDHUP,
        revents: 0,
    }];
    loop {
        // SAFETY: `polled` is a valid array of one pollfd whose descriptor stays open while `watched` lives.
        let ready = unsafe { libc::poll(polled.as_mut_ptr(), 1, -1) };
        if ready < 0 {
            if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return;
        }
        if polled[0].revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR) != 0 {
            break;
        }
    }
    if !closing.load(Ordering::Acquire) {
        tracing::warn!(volume = %volume, "the storage server hung up the block's link");
        changes.broken();
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.closing.store(true, Ordering::Release);
        let _ = self.watched.shutdown(Shutdown::Both);
        if let Channel::Heard(stop) = &self.channel {
            let _ = stop.shutdown(Shutdown::Both);
        }
    }
}

/// What a block is joined to the storage server as, and as how many queues
/// it was made: kept for as long as the block lives, so that it can be
/// joined again whenever its link goes down.
#[derive(Clone)]
pub struct Join {
    storage: crate::storage::Storage,
    volume: VolumeName,
    block: virtax_machine::BlockName,
    cpus: u16,
    queues: u16,
}

/// A block served with a different count of queues than the machine was
/// built with: its state cannot be set into this machine.
#[derive(Debug, thiserror::Error)]
#[error(
    "the storage server serves {volume} with {served} queues, and the machine was built with {built}"
)]
pub struct OtherQueues {
    pub volume: VolumeName,
    pub served: u16,
    pub built: u16,
}

impl Join {
    /// Asks the storage server for the volume and opens a new link to it,
    /// served with the queues the block was made with.
    fn open(&self) -> anyhow::Result<(Link, Lease)> {
        let lease = self.storage.attach(&self.volume, &self.block)?;
        let stream = connect(lease.socket())?;
        let link = Link::open(stream, self.volume.clone(), self.cpus)?;
        if link.queues != self.queues {
            return Err(OtherQueues {
                volume: self.volume.clone(),
                served: link.queues,
                built: self.queues,
            }
            .into());
        }
        Ok((link, lease))
    }
}

/// A link opened off the PCI root's lock for a block whose link broke,
/// waiting for the block to start on it.
type Ready = Arc<Mutex<Option<(Link, Lease)>>>;

pub struct VhostUserBlock {
    link: Option<Link>,
    started: Vec<usize>,
    lease: Option<Lease>,
    join: Join,
    volume: VolumeName,
    changes: Option<Changes>,
    ready: Ready,
}

impl VhostUserBlock {
    pub fn new(lease: Lease, block: virtax_machine::BlockName, cpus: u16) -> anyhow::Result<Self> {
        let stream = connect(lease.socket())?;
        let link = Link::open(stream, lease.volume().clone(), cpus)?;
        Ok(Self {
            join: Join {
                storage: lease.storage().clone(),
                volume: lease.volume().clone(),
                block,
                cpus,
                queues: link.queues,
            },
            link: Some(link),
            started: Vec::new(),
            volume: lease.volume().clone(),
            lease: Some(lease),
            changes: None,
            ready: Ready::default(),
        })
    }

    /// A block made as the machine will see it, with `queues` queues, and
    /// joined to the storage server only by [`Backend::join`].
    pub fn pending(
        storage: crate::storage::Storage,
        volume: VolumeName,
        block: virtax_machine::BlockName,
        cpus: u16,
        queues: u16,
    ) -> Self {
        Self {
            link: None,
            started: Vec::new(),
            lease: None,
            volume: volume.clone(),
            join: Join {
                storage,
                volume,
                block,
                cpus,
                queues,
            },
            changes: None,
            ready: Ready::default(),
        }
    }

    /// Joins the block to the storage server, again if it was joined before:
    /// the storage server is asked for the volume, a new link is opened, and
    /// the block keeps the count of queues it was made with.
    /// A link opened off the lock since the last broke is taken as it is.
    /// A lease of a storage server of the build before is numbered 0, and a
    /// detach of the earlier one would let it go: it is not taken.
    fn connect(&mut self) -> anyhow::Result<()> {
        self.started.clear();
        let ready = self
            .ready
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .filter(|(_, lease)| lease.attachment() != 0);
        self.link = None;
        drop(self.lease.take());
        let started = Instant::now();
        let (mut link, lease) = match ready {
            Some(ready) => ready,
            None => self.join.open()?,
        };
        if let Some(changes) = &self.changes
            && let Err(error) = link.watch(changes.clone())
        {
            tracing::warn!(volume = %self.volume, error = format!("{error:#}"), "cannot listen for the block's changes");
        }
        tracing::info!(volume = %self.join.volume, took_us = started.elapsed().as_micros(), "a block is joined to the storage server");
        self.link = Some(link);
        self.lease = Some(lease);
        Ok(())
    }

    /// Starts the queues of `activation` on the block's link.
    fn start(&mut self, activation: &Activation) -> anyhow::Result<()> {
        self.stop()?;
        let volume = self.volume.clone();
        let link = self
            .link
            .as_mut()
            .with_context(|| format!("the block {volume} is not joined to the storage server"))?;
        let memory = &activation.memory;
        link.frontend
            .set_features(activation.features | PROTOCOL_FEATURES)?;
        link.frontend.set_mem_table(&memory::shared(memory))?;
        for (index, active) in activation.queues.iter().enumerate() {
            let Some(active) = active else {
                continue;
            };
            let queue = &active.queue;
            link.frontend.set_vring_num(index, queue.size())?;
            link.frontend.set_vring_addr(index, &ring(memory, queue)?)?;
            link.frontend.set_vring_base(index, queue.next_avail())?;
            if let Some(event) = active.interrupt.event() {
                link.frontend.set_vring_call(index, event)?;
            }
            link.frontend.set_vring_kick(index, &active.kick)?;
            link.frontend.set_vring_enable(index, true)?;
            self.started.push(index);
            active.kick.write(1)?;
        }
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<Positions> {
        let Some(link) = self.link.as_mut() else {
            return Ok(Vec::new());
        };
        let mut positions = vec![None; usize::from(link.queues)];
        for index in std::mem::take(&mut self.started) {
            let next = link.frontend.get_vring_base(index)?;
            if let Some(position) = positions.get_mut(index) {
                *position = Some(Position::settled(u16::try_from(next)?));
            }
        }
        Ok(positions)
    }
}

impl Backend for VhostUserBlock {
    fn id(&self) -> u16 {
        2
    }

    fn adopt(&mut self, saved: &[u8]) -> bool {
        let (Some(sectors), Some(link)) = (saved.first_chunk::<8>(), self.link.as_ref()) else {
            return false;
        };
        let was = u64::from_le_bytes(*sectors);
        let now = link.shown.capacity();
        if was != now {
            tracing::info!(volume = %link.volume, was, now, "the block's size changed while its machine was saved");
        }
        was != now
    }

    fn class(&self) -> u32 {
        0x01_80_00
    }

    fn features(&self) -> u64 {
        self.link.as_ref().map_or(0, |link| link.features)
    }

    fn queues(&self) -> u16 {
        self.link
            .as_ref()
            .map_or(self.join.queues, |link| link.queues)
    }

    fn queue_size(&self) -> u16 {
        QUEUE_SIZE
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        match &self.link {
            Some(link) => link.shown.read(offset, data),
            None => data.fill(0),
        }
    }

    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        let Err(first) = self.start(&activation) else {
            return Ok(());
        };
        tracing::warn!(volume = %self.volume, error = format!("{first:#}"), "the block's link is down; the block is joined to the storage server again");
        self.connect()
            .and_then(|()| self.start(&activation))
            .with_context(|| {
                format!(
                    "the block {} on {} cannot be joined again ({first:#})",
                    self.join.block, self.volume
                )
            })
    }

    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        self.stop()
    }

    fn watch(&mut self, changes: Changes) {
        self.changes = Some(changes.clone());
        let Some(link) = self.link.as_mut() else {
            return;
        };
        if let Err(error) = link.watch(changes) {
            tracing::warn!(volume = %self.volume, error = format!("{error:#}"), "cannot listen for the block's changes");
        }
    }

    fn reset(&mut self) {
        if let Err(error) = self.stop() {
            tracing::warn!(volume = %self.volume, error = format!("{error:#}"), "cannot stop a block's queues");
        }
    }

    fn join(&mut self) -> anyhow::Result<()> {
        match self.link {
            Some(_) => Ok(()),
            None => self.connect(),
        }
    }

    /// Opens a new link to the storage server, waiting for it as long as it
    /// takes to come back, unless one is ready already.
    fn rejoiner(&self) -> Option<super::Rejoin> {
        let (join, ready) = (self.join.clone(), Arc::downgrade(&self.ready));
        Some(Arc::new(move |keep: &super::Keep<'_>| {
            let ready = ready.upgrade().ok_or(super::Unjoined::Gone)?;
            if ready
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some()
            {
                return Ok(());
            }
            let mut opened = Some(join.open().map_err(super::Unjoined::Failed)?);
            if keep(&mut || {
                *ready.lock().unwrap_or_else(PoisonError::into_inner) = opened.take();
            }) {
                return Ok(());
            }
            tracing::info!(volume = %join.volume, "the block was joined again as its machine came to be held: what was opened is let go, and the block is joined at the resume");
            drop(opened);
            Err(super::Unjoined::Held)
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::sync::atomic::AtomicU64;
    use std::sync::mpsc;

    use vmm_sys_util::sock_ctrl_msg::ScmSocket;

    use super::*;

    const GET_FEATURES: u32 = 1;
    const GET_PROTOCOL_FEATURES: u32 = 15;
    const SET_BACKEND_REQ_FD: u32 = 21;
    const GET_CONFIG: u32 = 24;
    const CONFIG_CHANGE: u32 = 2;
    const VERSION: u32 = 0x1;
    const REPLY: u32 = 0x4;
    const NEED_REPLY: u32 = 0x8;
    const PATIENT: Duration = Duration::from_secs(10);

    fn header(request: u32, flags: u32, size: usize) -> Vec<u8> {
        [request, flags, u32::try_from(size).unwrap()]
            .iter()
            .flat_map(|word| word.to_le_bytes())
            .collect()
    }

    fn word(bytes: &[u8], at: usize) -> u32 {
        u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
    }

    fn reply(stream: &mut UnixStream, request: u32, body: &[u8]) {
        let mut message = header(request, VERSION | REPLY, body.len());
        message.extend_from_slice(body);
        stream.write_all(&message).unwrap();
    }

    fn serve(mut stream: UnixStream, sectors: Arc<AtomicU64>, channel: mpsc::Sender<UnixStream>) {
        let offered = PROTOCOL_FEATURES | VERSION_1;
        let protocol = (VhostUserProtocolFeatures::CONFIG
            | VhostUserProtocolFeatures::REPLY_ACK
            | VhostUserProtocolFeatures::BACKEND_REQ)
            .bits();
        loop {
            let mut head = [0u8; 12];
            let Ok((12, file)) = stream.recv_with_fd(&mut head) else {
                return;
            };
            let (request, flags) = (word(&head, 0), word(&head, 4));
            let mut body = vec![0u8; usize::try_from(word(&head, 8)).unwrap()];
            stream.read_exact(&mut body).unwrap();
            match request {
                GET_FEATURES => reply(&mut stream, request, &offered.to_le_bytes()),
                GET_PROTOCOL_FEATURES => reply(&mut stream, request, &protocol.to_le_bytes()),
                GET_CONFIG => {
                    let mut config = body[..12].to_vec();
                    let mut space = [0u8; CONFIG_SIZE];
                    space[..8].copy_from_slice(&sectors.load(Ordering::Acquire).to_le_bytes());
                    config.extend_from_slice(&space[..usize::try_from(word(&body, 4)).unwrap()]);
                    reply(&mut stream, request, &config);
                }
                SET_BACKEND_REQ_FD => {
                    let file = file.expect("the frontend gives its end of the channel");
                    channel
                        .send(UnixStream::from(std::os::fd::OwnedFd::from(file)))
                        .unwrap();
                }
                _ => {}
            }
            if flags & NEED_REPLY != 0 && request != GET_CONFIG {
                reply(&mut stream, request, &0u64.to_le_bytes());
            }
        }
    }

    #[test]
    fn a_block_the_storage_server_says_has_changed_reads_its_new_size_and_raises_the_change() {
        let sectors = Arc::new(AtomicU64::new(2048));
        let (ours, theirs) = UnixStream::pair().unwrap();
        let (giving, given) = mpsc::channel();
        let serving = std::thread::spawn({
            let sectors = sectors.clone();
            move || serve(theirs, sectors, giving)
        });
        let mut link = Link::open(ours, VolumeName::from("growing"), 4).unwrap();
        assert_eq!(link.shown.capacity(), 2048);
        let (raising, raised) = mpsc::channel();
        link.watch(Changes::new(move || raising.send(()).unwrap()))
            .unwrap();
        let mut channel = given.recv_timeout(PATIENT).unwrap();

        sectors.store(8192, Ordering::Release);
        channel
            .write_all(&header(CONFIG_CHANGE, VERSION | NEED_REPLY, 0))
            .unwrap();

        let mut answer = [0u8; 20];
        channel.read_exact(&mut answer).unwrap();
        assert_eq!(word(&answer, 0), CONFIG_CHANGE);
        assert_ne!(word(&answer, 4) & REPLY, 0);
        assert_eq!(&answer[12..], &0u64.to_le_bytes());
        raised.recv_timeout(PATIENT).unwrap();
        let mut read = [0u8; 8];
        link.shown.read(0, &mut read);
        assert_eq!(u64::from_le_bytes(read), 8192);
        let mut queues = [0u8; 2];
        link.shown.read(NUM_QUEUES as u64, &mut queues);
        assert_eq!(u16::from_le_bytes(queues), 1);

        drop(link);
        serving.join().unwrap();
    }

    #[test]
    fn a_block_shows_the_storage_server_s_configuration_with_its_own_count_of_queues() {
        let mut payload = [0u8; CONFIG_SIZE];
        payload[..8].copy_from_slice(&4096u64.to_le_bytes());
        payload[NUM_QUEUES..NUM_QUEUES + 2].copy_from_slice(&8u16.to_le_bytes());
        let shown = Shown::new(&payload, 2);
        assert_eq!(shown.capacity(), 4096);
        payload[..8].copy_from_slice(&6144u64.to_le_bytes());
        assert_eq!(shown.take(&payload), 4096);
        let mut read = [0u8; 10];
        shown.read(NUM_QUEUES as u64 - 8, &mut read);
        assert_eq!(&read[8..], &2u16.to_le_bytes());
        assert_eq!(shown.capacity(), 6144);
    }
}
