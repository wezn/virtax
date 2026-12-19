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
use vm_memory::{Bytes, GuestAddress, GuestMemoryBackend, GuestMemoryMmap};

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

/// How long a stopped ring's requests still in flight are waited for.
const IN_FLIGHT: Duration = if cfg!(test) {
    Duration::from_secs(1)
} else {
    Duration::from_secs(30)
};

/// A storage server that answered a ring's stop and did not answer, in
/// [`IN_FLIGHT`], the requests it had taken: the link to it is dropped, and
/// no state of the machine is taken until the block is joined again on a
/// new session (a state taken so would lose those writes, or have the old
/// session answer them late after the disk passed on).
#[derive(Debug, Clone, thiserror::Error)]
#[error(
    "the storage server answered the stop of ring {ring} of {volume} with {count} requests still in flight, and did not answer them in {IN_FLIGHT:?}: the block is joined again before the machine's state can be taken"
)]
pub struct InFlight {
    ring: usize,
    volume: VolumeName,
    count: u16,
}

#[cfg(test)]
impl InFlight {
    pub fn for_tests() -> Self {
        Self {
            ring: 0,
            volume: VolumeName::from("root"),
            count: 1,
        }
    }
}

/// Whether the far end of `stream` has hung up.
fn gone(stream: &UnixStream) -> bool {
    let mut polled = [libc::pollfd {
        fd: std::os::fd::AsRawFd::as_raw_fd(stream),
        events: libc::POLLRDHUP,
        revents: 0,
    }];
    // SAFETY: one pollfd of a socket this block owns, polled without waiting.
    let ready = unsafe { libc::poll(polled.as_mut_ptr(), 1, 0) };
    ready > 0 && polled[0].revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR) != 0
}

/// A ring started on the block's link: where its used ring is, so that the
/// index the storage server answers a stop with can be held to it.
struct Started {
    index: usize,
    used: GuestAddress,
    memory: GuestMemoryMmap,
}

pub struct VhostUserBlock {
    link: Option<Link>,
    /// Set when a stop was given up on: refused again until a new session.
    in_flight: Option<InFlight>,
    started: Vec<Started>,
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
            in_flight: None,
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
            in_flight: None,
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
        self.in_flight = None;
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
            self.started.push(Started {
                index,
                used: GuestAddress(queue.used_ring()),
                memory: memory.clone(),
            });
            active.kick.write(1)?;
        }
        Ok(())
    }

    /// Stops every started ring and says where each stands. A storage
    /// server must answer every request it took before it answers the stop
    /// (vhost-user's GET_VRING_BASE). One that answers first and finishes
    /// after is waited for, its session still open, until the used index in
    /// the machine's memory reaches what it answered. A session that breaks
    /// meanwhile ends the wait at once: nothing is left to answer late, and
    /// the block goes on from the used index as after any broken link. One
    /// that does not finish in [`IN_FLIGHT`] has its link dropped, so that
    /// nothing it took can be answered into the machine, and the stop fails
    /// with [`InFlight`].
    fn stop(&mut self) -> anyhow::Result<Positions> {
        let Some(link) = self.link.as_mut() else {
            return Ok(Vec::new());
        };
        let mut positions = vec![None; usize::from(link.queues)];
        let mut stopped = Vec::new();
        for started in std::mem::take(&mut self.started) {
            let next = u16::try_from(link.frontend.get_vring_base(started.index)?)?;
            stopped.push((started, next));
        }
        let asked = Instant::now();
        let mut behind = 0_u16;
        for (started, next) in stopped {
            let mut first = true;
            loop {
                let used: u16 = started
                    .memory
                    .read_obj(GuestAddress(started.used.0 + 2))
                    .context("cannot read a ring's used index")?;
                if used == next {
                    break;
                }
                if first {
                    behind = behind.saturating_add(next.wrapping_sub(used));
                    first = false;
                }
                anyhow::ensure!(
                    !gone(&link.watched),
                    "the storage server of {} hung up with {} requests of ring {} still in flight",
                    self.volume,
                    next.wrapping_sub(used),
                    started.index
                );
                if asked.elapsed() >= IN_FLIGHT {
                    let in_flight = InFlight {
                        ring: started.index,
                        volume: self.volume.clone(),
                        count: next.wrapping_sub(used),
                    };
                    tracing::error!(volume = %self.volume, error = %in_flight, "the block's link is dropped");
                    self.link = None;
                    drop(self.lease.take());
                    self.in_flight = Some(in_flight.clone());
                    return Err(in_flight.into());
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            if let Some(position) = positions.get_mut(started.index) {
                *position = Some(Position::settled(next));
            }
        }
        if behind > 0 {
            tracing::warn!(volume = %self.volume, behind, waited_us = asked.elapsed().as_micros(), "the storage server answered a stop before the requests it took: they were waited for");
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
        if let Some(in_flight) = &self.in_flight {
            return Err(in_flight.clone().into());
        }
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
    const GET_VRING_BASE: u32 = 11;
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

    fn serve(stream: UnixStream, sectors: Arc<AtomicU64>, channel: mpsc::Sender<UnixStream>) {
        serve_stopping(stream, sectors, channel, |_| (0, false));
    }

    /// A storage server's backend that answers each stop of a ring with what
    /// `stop` gives for it, hanging up right after when it also says so.
    fn serve_stopping(
        mut stream: UnixStream,
        sectors: Arc<AtomicU64>,
        channel: mpsc::Sender<UnixStream>,
        stop: impl Fn(u32) -> (u32, bool),
    ) {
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
                GET_VRING_BASE => {
                    let index = word(&body, 0);
                    let (base, hang_up) = stop(index);
                    let mut state = index.to_le_bytes().to_vec();
                    state.extend_from_slice(&base.to_le_bytes());
                    reply(&mut stream, request, &state);
                    if hang_up {
                        return;
                    }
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

    const USED: u64 = 0x3000;

    /// A block on a stub storage server whose ring 0 runs on `memory`, its
    /// used ring at USED, the server answering a stop with `base` and calling
    /// `answered` as it does.
    fn stopping(
        memory: &GuestMemoryMmap,
        base: u16,
        answered: impl Fn() + Send + 'static,
    ) -> (VhostUserBlock, std::thread::JoinHandle<()>) {
        stopping_then(memory, base, false, answered)
    }

    fn stopping_then(
        memory: &GuestMemoryMmap,
        base: u16,
        hang_up: bool,
        answered: impl Fn() + Send + 'static,
    ) -> (VhostUserBlock, std::thread::JoinHandle<()>) {
        let (ours, theirs) = UnixStream::pair().unwrap();
        let (giving, _given) = mpsc::channel();
        let serving = std::thread::spawn(move || {
            serve_stopping(theirs, Arc::new(AtomicU64::new(2048)), giving, |_| {
                answered();
                (u32::from(base), hang_up)
            });
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut block = VhostUserBlock::pending(
            crate::storage::Storage::new(
                std::path::Path::new("/nowhere/blocks.sock"),
                runtime.handle().clone(),
            ),
            VolumeName::from("stopped"),
            virtax_machine::BlockName::from("root"),
            1,
            1,
        );
        block.link = Some(Link::open(ours, VolumeName::from("stopped"), 1).unwrap());
        block.started = vec![Started {
            index: 0,
            used: GuestAddress(USED),
            memory: memory.clone(),
        }];
        (block, serving)
    }

    fn memory_answered(answered: u16) -> GuestMemoryMmap {
        let memory = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x10000)]).unwrap();
        memory.write_obj(answered, GuestAddress(USED + 2)).unwrap();
        memory
    }

    #[test]
    fn a_ring_whose_requests_are_all_answered_when_it_stops_is_saved_where_it_stopped() {
        let memory = memory_answered(5);
        let (mut block, serving) = stopping(&memory, 5, || {});
        let asked = Instant::now();
        let positions = block.stop().expect("the ring stops");
        assert_eq!(positions, vec![Some(Position::settled(5))]);
        assert!(
            asked.elapsed() < Duration::from_millis(500),
            "nothing is waited for"
        );
        drop(block);
        serving.join().unwrap();
    }

    /// A storage server that answers the stop first and the request it took
    /// after (as qemu-storage-daemon does) is waited for, so that the state
    /// saved never claims answered a request whose answer then goes nowhere.
    #[test]
    fn a_storage_server_that_answers_a_stop_before_the_request_it_took_is_waited_for() {
        let memory = memory_answered(4);
        let late = memory.clone();
        let (mut block, serving) = stopping(&memory, 5, move || {
            let late = late.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(200));
                late.write_obj(5u16, GuestAddress(USED + 2)).unwrap();
            });
        });
        let asked = Instant::now();
        let positions = block
            .stop()
            .expect("the ring stops once the request is answered");
        assert!(
            asked.elapsed() >= Duration::from_millis(200),
            "the late answer is waited for"
        );
        assert_eq!(positions, vec![Some(Position::settled(5))]);
        drop(block);
        serving.join().unwrap();
    }

    /// One that never answers what it took has its link dropped, so that it
    /// cannot answer into the machine late, and every save is refused until
    /// the block is joined again on a new session.
    #[test]
    fn a_storage_server_that_never_answers_a_request_it_took_has_its_link_dropped_and_the_save_refused()
     {
        let memory = memory_answered(3);
        let (mut block, serving) = stopping(&memory, 5, || {});
        let refused = block.quiesce().expect_err("no state that loses a write");
        let in_flight = refused
            .downcast_ref::<InFlight>()
            .expect("a refusal of its own kind");
        assert_eq!(in_flight.count, 2);
        assert_eq!(
            refused.to_string(),
            format!(
                "the storage server answered the stop of ring 0 of stopped with 2 requests still in flight, and did not answer them in {IN_FLIGHT:?}: the block is joined again before the machine's state can be taken"
            )
        );
        assert!(block.link.is_none(), "the link is dropped");
        serving
            .join()
            .expect("the storage server's session ends: it holds nothing it can answer");
        assert!(
            block
                .quiesce()
                .expect_err("refused again")
                .downcast_ref::<InFlight>()
                .is_some(),
            "and again, until a new session"
        );
    }

    /// One that hangs up while its requests are waited for ends the wait at
    /// once: the block is a broken link's, going on from the used index.
    #[test]
    fn a_storage_server_that_hangs_up_while_its_requests_are_waited_for_ends_the_wait_at_once() {
        let memory = memory_answered(3);
        let (mut block, serving) = stopping_then(&memory, 5, true, || {});
        let asked = Instant::now();
        let broken = block.stop().expect_err("its session broke");
        assert!(
            asked.elapsed() < Duration::from_millis(500),
            "not waited out"
        );
        assert!(
            broken.downcast_ref::<InFlight>().is_none(),
            "a broken link's, not a refusal"
        );
        assert!(block.in_flight.is_none());
        serving.join().unwrap();
    }
}
