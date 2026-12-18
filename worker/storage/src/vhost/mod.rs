mod channel;
mod mapped;
mod queue;
mod request;
mod room;
#[cfg(feature = "testing")]
pub use room::reserve_for_tests;
#[cfg(test)]
mod tests;
mod workers;

use std::fs::File;
use std::os::fd::{FromRawFd, IntoRawFd};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex, PoisonError};

use vhost::VhostUserMemoryRegionBase;
use vhost::vhost_user::message::{
    VhostTransferStateDirection, VhostTransferStatePhase, VhostUserConfigFlags, VhostUserInflight,
    VhostUserLog, VhostUserMemoryRegion, VhostUserProtocolFeatures, VhostUserShMemConfig,
    VhostUserSharedMsg, VhostUserSingleMemoryRegion, VhostUserVirtioFeatures,
    VhostUserVringAddrFlags, VhostUserVringState,
};
use vhost::vhost_user::{BackendReqHandler, Error, GpuBackend, VhostUserBackendReqHandlerMut};
use virtio_queue::{Queue, QueueT};
use vm_memory::{
    GuestAddress, GuestMemoryBackend, GuestMemoryMmap, GuestMemoryRegion, GuestRegionMmap,
};
use vmm_sys_util::eventfd::EventFd;

use crate::engine::{Disk, DiskError};
use queue::{Call, Running, Serving};
pub use request::ID_BYTES;
use request::{LARGEST, SECTOR};
use workers::Workers;

pub use channel::Channel;
pub use mapped::Mapped;
use room::Gate;
pub use room::{BUDGET, FileSystem, Free, Room, Watcher};

type Result<T> = std::result::Result<T, Error>;

pub trait Block: Send + Sync + 'static {
    type Error: std::fmt::Display;

    fn size(&self) -> u64;
    fn read(&self, at: u64, into: &mut [u8]) -> std::result::Result<(), Self::Error>;
    fn write(&self, at: u64, data: &[u8]) -> std::result::Result<(), Self::Error>;
    fn write_zeroes(&self, at: u64, len: u64) -> std::result::Result<(), Self::Error>;
    fn discard(&self, at: u64, len: u64) -> std::result::Result<(), Self::Error>;
    fn flush(&self) -> std::result::Result<(), Self::Error>;
    /// How much the disk has written that is not in the pool yet.
    fn unpushed(&self) -> u64 {
        0
    }
}

impl Block for Disk {
    type Error = DiskError;

    fn size(&self) -> u64 {
        Disk::size(self)
    }

    fn read(&self, at: u64, into: &mut [u8]) -> std::result::Result<(), DiskError> {
        Disk::read(self, at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> std::result::Result<(), DiskError> {
        Disk::write(self, at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> std::result::Result<(), DiskError> {
        Disk::write_zeroes(self, at, len)
    }

    fn discard(&self, at: u64, len: u64) -> std::result::Result<(), DiskError> {
        Disk::discard(self, at, len)
    }

    fn flush(&self) -> std::result::Result<(), DiskError> {
        Disk::flush(self)
    }

    fn unpushed(&self) -> u64 {
        Disk::unpushed(self)
    }
}

const QUEUE_SIZE: u16 = 1024;
const IO_THREADS: usize = 16;
const SEG_MAX: u32 = (QUEUE_SIZE - 2) as u32;
const MAX_DISCARD_SECTORS: u32 = (LARGEST / SECTOR) as u32;
const DISCARD_ALIGNMENT: u32 = (4096 / SECTOR) as u32;

const VERSION_1: u64 = 1 << 32;
const RING_EVENT_IDX: u64 = 1 << 29;
const RING_INDIRECT_DESC: u64 = 1 << 28;
const BLK_SEG_MAX: u64 = 1 << 2;
const BLK_BLK_SIZE: u64 = 1 << 6;
const BLK_FLUSH: u64 = 1 << 9;
const BLK_MQ: u64 = 1 << 12;
const BLK_DISCARD: u64 = 1 << 13;
const BLK_WRITE_ZEROES: u64 = 1 << 14;

const FEATURES: u64 = VERSION_1
    | RING_EVENT_IDX
    | RING_INDIRECT_DESC
    | BLK_SEG_MAX
    | BLK_BLK_SIZE
    | BLK_FLUSH
    | BLK_MQ
    | BLK_DISCARD
    | BLK_WRITE_ZEROES
    | VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits();

fn protocol_features() -> VhostUserProtocolFeatures {
    VhostUserProtocolFeatures::MQ
        | VhostUserProtocolFeatures::CONFIG
        | VhostUserProtocolFeatures::REPLY_ACK
        | VhostUserProtocolFeatures::BACKEND_REQ
}

#[derive(Debug, Clone, Copy)]
struct Mapping {
    user: u64,
    size: u64,
    guest: u64,
}

struct Memory {
    guest: Arc<GuestMemoryMmap>,
    mappings: Vec<Mapping>,
}

impl Memory {
    fn guest_address(&self, user: u64) -> Result<u64> {
        self.mappings
            .iter()
            .find(|mapping| user >= mapping.user && user - mapping.user < mapping.size)
            .map(|mapping| mapping.guest + (user - mapping.user))
            .ok_or(Error::InvalidParam)
    }
}

#[derive(Debug, Clone, Copy)]
struct Addresses {
    descriptors: u64,
    available: u64,
    used: u64,
}

#[derive(Default)]
struct Slot {
    size: u16,
    addresses: Option<Addresses>,
    base: u16,
    kick: Option<EventFd>,
    call: Call,
    enabled: bool,
    running: Option<Running>,
}

pub struct Device<B> {
    disk: Arc<B>,
    id: [u8; ID_BYTES],
    workers: Arc<Workers>,
    gate: Arc<Gate>,
    mapped: Arc<Mapped>,
    acked: u64,
    protocol: VhostUserProtocolFeatures,
    memory: Option<Memory>,
    slots: Vec<Slot>,
}

fn queue_error(error: impl std::fmt::Display) -> Error {
    Error::ReqHandlerError(std::io::Error::other(error.to_string()))
}

impl<B: Block> Device<B> {
    fn new(
        disk: Arc<B>,
        id: [u8; ID_BYTES],
        queues: u16,
        gate: Arc<Gate>,
        mapped: Arc<Mapped>,
    ) -> std::io::Result<Self> {
        Ok(Self {
            disk,
            id,
            workers: Arc::new(Workers::new(IO_THREADS)?),
            gate,
            mapped,
            acked: 0,
            protocol: VhostUserProtocolFeatures::empty(),
            memory: None,
            slots: (0..queues).map(|_| Slot::default()).collect(),
        })
    }

    fn slot(&mut self, index: u32) -> Result<&mut Slot> {
        usize::try_from(index)
            .ok()
            .and_then(|index| self.slots.get_mut(index))
            .ok_or(Error::InvalidParam)
    }

    fn halt(&mut self, index: usize) {
        if self
            .slots
            .get(index)
            .is_some_and(|slot| slot.running.is_some())
        {
            self.gate.force();
        }
        if let Some(slot) = self.slots.get_mut(index)
            && let Some(running) = slot.running.take()
        {
            slot.base = running.stop();
            self.mapped.ring_stopped();
        }
    }

    fn halt_all(&mut self) {
        for index in 0..self.slots.len() {
            self.halt(index);
        }
    }

    fn enabled_alone(&self) -> bool {
        self.acked & VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits() == 0
    }

    fn reconsider(&mut self, index: usize) -> Result<()> {
        let enabled_alone = self.enabled_alone();
        let event_idx = self.acked & RING_EVENT_IDX != 0;
        let Some(memory) = self.memory.as_ref().map(|memory| memory.guest.clone()) else {
            return Ok(());
        };
        let serving = Serving {
            disk: self.disk.clone(),
            id: self.id,
            memory,
            workers: self.workers.clone(),
            gate: self.gate.clone(),
        };
        let Some(slot) = self.slots.get_mut(index) else {
            return Err(Error::InvalidParam);
        };
        let wanted = slot.size > 0 && (slot.enabled || enabled_alone);
        let (Some(addresses), Some(kick), true, None) = (
            slot.addresses,
            slot.kick.as_ref(),
            wanted,
            slot.running.as_ref(),
        ) else {
            return Ok(());
        };
        let mut queue = Queue::new(QUEUE_SIZE).map_err(queue_error)?;
        queue.set_size(slot.size);
        queue
            .try_set_desc_table_address(GuestAddress(addresses.descriptors))
            .map_err(queue_error)?;
        queue
            .try_set_avail_ring_address(GuestAddress(addresses.available))
            .map_err(queue_error)?;
        queue
            .try_set_used_ring_address(GuestAddress(addresses.used))
            .map_err(queue_error)?;
        queue.set_next_avail(slot.base);
        queue.set_next_used(slot.base);
        queue.set_event_idx(event_idx);
        queue.set_ready(true);
        if !queue.is_valid(serving.memory.as_ref())
            || !parts_each_in_one_region(&queue, serving.memory.as_ref())
        {
            return Err(Error::InvalidParam);
        }
        let kick = kick.try_clone().map_err(Error::ReqHandlerError)?;
        slot.running = Some(
            Running::start(index, queue, kick, slot.call.clone(), serving)
                .map_err(Error::ReqHandlerError)?,
        );
        self.mapped.ring_started();
        tracing::debug!(queue = index, "started");
        Ok(())
    }

    fn reconsider_all(&mut self) -> Result<()> {
        (0..self.slots.len()).try_for_each(|index| self.reconsider(index))
    }

    fn config(&self) -> Vec<u8> {
        let mut config = vec![0u8; 60];
        let mut put = |at: usize, bytes: &[u8]| config[at..at + bytes.len()].copy_from_slice(bytes);
        put(0, &(self.disk.size() / SECTOR).to_le_bytes());
        put(12, &SEG_MAX.to_le_bytes());
        put(20, &(SECTOR as u32).to_le_bytes());
        put(
            34,
            &u16::try_from(self.slots.len()).unwrap_or(1).to_le_bytes(),
        );
        put(36, &MAX_DISCARD_SECTORS.to_le_bytes());
        put(40, &1u32.to_le_bytes());
        put(44, &DISCARD_ALIGNMENT.to_le_bytes());
        put(48, &MAX_DISCARD_SECTORS.to_le_bytes());
        put(52, &1u32.to_le_bytes());
        put(56, &[1]);
        config
    }
}

fn eventfd(file: File) -> EventFd {
    // SAFETY: the descriptor comes from a File that is consumed here, so the EventFd owns it alone.
    unsafe { EventFd::from_raw_fd(file.into_raw_fd()) }
}

impl<B: Block> VhostUserBackendReqHandlerMut for Device<B> {
    fn set_owner(&mut self) -> Result<()> {
        Ok(())
    }

    fn reset_owner(&mut self) -> Result<()> {
        self.reset_device()
    }

    fn reset_device(&mut self) -> Result<()> {
        self.halt_all();
        self.acked = 0;
        for slot in &mut self.slots {
            *slot = Slot::default();
        }
        Ok(())
    }

    fn get_features(&mut self) -> Result<u64> {
        Ok(FEATURES)
    }

    fn set_features(&mut self, features: u64) -> Result<()> {
        if features & !FEATURES != 0 {
            return Err(Error::InvalidParam);
        }
        self.acked = features;
        Ok(())
    }

    fn set_mem_table(
        &mut self,
        regions: &[VhostUserMemoryRegion],
        files: Vec<File>,
        postcopy: Option<bool>,
    ) -> Result<Option<Vec<VhostUserMemoryRegionBase>>> {
        if postcopy.is_some() {
            return Err(Error::InvalidOperation("postcopy is not supported"));
        }
        let mut mapped = Vec::with_capacity(regions.len());
        let mut mappings = Vec::with_capacity(regions.len());
        for (region, file) in regions.iter().zip(files) {
            let mapping = region.mmap_region(file)?;
            mapped.push(
                GuestRegionMmap::new(mapping, GuestAddress(region.guest_phys_addr))
                    .ok_or(Error::InvalidParam)?,
            );
            mappings.push(Mapping {
                user: region.user_addr,
                size: region.memory_size,
                guest: region.guest_phys_addr,
            });
        }
        let guest = Arc::new(GuestMemoryMmap::from_regions(mapped).map_err(queue_error)?);
        if !self.mapped.hold(guest.clone()) {
            return Err(Error::InvalidOperation("the vmm is gone"));
        }
        let running: Vec<usize> = (0..self.slots.len())
            .filter(|index| self.slots[*index].running.is_some())
            .collect();
        for index in &running {
            self.halt(*index);
        }
        self.memory = Some(Memory { guest, mappings });
        tracing::debug!(regions = regions.len(), "guest memory mapped");
        self.reconsider_all()?;
        Ok(None)
    }

    fn set_vring_num(&mut self, index: u32, num: u32) -> Result<()> {
        let size = u16::try_from(num).map_err(|_| Error::InvalidParam)?;
        if size == 0 || size > QUEUE_SIZE || !size.is_power_of_two() {
            return Err(Error::InvalidParam);
        }
        self.slot(index)?.size = size;
        Ok(())
    }

    fn set_vring_addr(
        &mut self,
        index: u32,
        flags: VhostUserVringAddrFlags,
        descriptor: u64,
        used: u64,
        available: u64,
        _log: u64,
    ) -> Result<()> {
        if flags.contains(VhostUserVringAddrFlags::VHOST_VRING_F_LOG) {
            return Err(Error::InvalidOperation("logging is not supported"));
        }
        let memory = self.memory.as_ref().ok_or(Error::InvalidOperation(
            "a ring's addresses come after the memory table",
        ))?;
        let addresses = Addresses {
            descriptors: memory.guest_address(descriptor)?,
            available: memory.guest_address(available)?,
            used: memory.guest_address(used)?,
        };
        self.slot(index)?.addresses = Some(addresses);
        Ok(())
    }

    fn set_vring_base(&mut self, index: u32, base: u32) -> Result<()> {
        let base = u16::try_from(base).map_err(|_| Error::InvalidParam)?;
        self.slot(index)?.base = base;
        Ok(())
    }

    fn get_vring_base(&mut self, index: u32) -> Result<VhostUserVringState> {
        let at = usize::try_from(index).map_err(|_| Error::InvalidParam)?;
        self.slot(index)?;
        self.halt(at);
        let slot = self.slot(index)?;
        slot.kick = None;
        slot.enabled = false;
        tracing::debug!(queue = index, base = slot.base, "stopped");
        Ok(VhostUserVringState::new(index, u32::from(slot.base)))
    }

    fn set_vring_kick(&mut self, index: u8, fd: Option<File>) -> Result<()> {
        let at = usize::from(index);
        let file = fd.ok_or(Error::InvalidOperation("a ring is only served with a kick"))?;
        self.slot(u32::from(index))?;
        self.halt(at);
        self.slot(u32::from(index))?.kick = Some(eventfd(file));
        self.reconsider(at)
    }

    fn set_vring_call(&mut self, index: u8, fd: Option<File>) -> Result<()> {
        let slot = self.slot(u32::from(index))?;
        *slot.call.lock().unwrap_or_else(PoisonError::into_inner) = fd.map(eventfd);
        Ok(())
    }

    fn set_vring_err(&mut self, index: u8, _fd: Option<File>) -> Result<()> {
        self.slot(u32::from(index)).map(|_| ())
    }

    fn get_protocol_features(&mut self) -> Result<VhostUserProtocolFeatures> {
        Ok(protocol_features())
    }

    fn set_protocol_features(&mut self, features: u64) -> Result<()> {
        self.protocol = VhostUserProtocolFeatures::from_bits(features)
            .filter(|features| protocol_features().contains(*features))
            .ok_or(Error::InvalidParam)?;
        Ok(())
    }

    fn get_queue_num(&mut self) -> Result<u64> {
        Ok(self.slots.len() as u64)
    }

    fn set_vring_enable(&mut self, index: u32, enable: bool) -> Result<()> {
        let at = usize::try_from(index).map_err(|_| Error::InvalidParam)?;
        self.slot(index)?.enabled = enable;
        match enable {
            true => self.reconsider(at),
            false => {
                self.halt(at);
                Ok(())
            }
        }
    }

    fn get_config(
        &mut self,
        offset: u32,
        size: u32,
        _flags: VhostUserConfigFlags,
    ) -> Result<Vec<u8>> {
        let config = self.config();
        let start = usize::try_from(offset).map_err(|_| Error::InvalidParam)?;
        let end = start
            .checked_add(usize::try_from(size).map_err(|_| Error::InvalidParam)?)
            .ok_or(Error::InvalidParam)?;
        config
            .get(start..end)
            .map(<[u8]>::to_vec)
            .ok_or(Error::InvalidParam)
    }

    fn set_config(
        &mut self,
        _offset: u32,
        _buf: &[u8],
        _flags: VhostUserConfigFlags,
    ) -> Result<()> {
        Err(Error::InvalidOperation(
            "the block's configuration is read only",
        ))
    }

    fn set_gpu_socket(&mut self, _gpu: GpuBackend) -> Result<()> {
        Err(Error::InvalidOperation("not a gpu"))
    }

    fn get_shared_object(&mut self, _uuid: VhostUserSharedMsg) -> Result<File> {
        Err(Error::InvalidOperation("no shared objects"))
    }

    fn get_inflight_fd(
        &mut self,
        _inflight: &VhostUserInflight,
    ) -> Result<(VhostUserInflight, File)> {
        Err(Error::InvalidOperation("no inflight memory"))
    }

    fn set_inflight_fd(&mut self, _inflight: &VhostUserInflight, _file: File) -> Result<()> {
        Err(Error::InvalidOperation("no inflight memory"))
    }

    fn get_max_mem_slots(&mut self) -> Result<u64> {
        Err(Error::InvalidOperation("memory comes in one table"))
    }

    fn add_mem_region(
        &mut self,
        _region: &VhostUserSingleMemoryRegion,
        _fd: File,
        _postcopy: Option<bool>,
    ) -> Result<Option<VhostUserMemoryRegionBase>> {
        Err(Error::InvalidOperation("memory comes in one table"))
    }

    fn remove_mem_region(&mut self, _region: &VhostUserSingleMemoryRegion) -> Result<()> {
        Err(Error::InvalidOperation("memory comes in one table"))
    }

    fn set_device_state_fd(
        &mut self,
        _direction: VhostTransferStateDirection,
        _phase: VhostTransferStatePhase,
        _fd: File,
    ) -> Result<Option<File>> {
        Err(Error::InvalidOperation("a block has no state to transfer"))
    }

    fn check_device_state(&mut self) -> Result<()> {
        Err(Error::InvalidOperation("a block has no state to transfer"))
    }

    fn get_shmem_config(&mut self) -> Result<VhostUserShMemConfig> {
        Err(Error::InvalidOperation("no shared memory regions"))
    }

    fn set_log_base(&mut self, _log: &VhostUserLog, _file: File) -> Result<()> {
        Err(Error::InvalidOperation("logging is not supported"))
    }
}

fn ended(error: &Error) -> bool {
    !matches!(
        error,
        Error::InvalidParam
            | Error::InvalidOperation(_)
            | Error::InactiveFeature(_)
            | Error::InactiveOperation(_)
            | Error::ReqHandlerError(_)
    )
}

fn quiet(error: &Error) -> bool {
    matches!(
        error,
        Error::Disconnected | Error::PartialMessage | Error::SocketBroken(_)
    )
}

pub fn id(name: &str) -> [u8; ID_BYTES] {
    let mut id = [0; ID_BYTES];
    let bytes = name.as_bytes();
    let length = bytes.len().min(ID_BYTES);
    id[..length].copy_from_slice(&bytes[..length]);
    id
}

/// What a disk is served with besides its blocks.
pub struct Around<'a> {
    pub channel: &'a Channel,
    pub watcher: &'a Watcher,
    pub volume: &'a str,
    pub mapped: &'a Arc<Mapped>,
}

pub fn serve<B: Block>(
    stream: UnixStream,
    disk: Arc<B>,
    id: [u8; ID_BYTES],
    queues: u16,
    around: Around<'_>,
) -> std::io::Result<()> {
    let Around {
        channel,
        watcher,
        volume,
        mapped,
    } = around;
    let peeking = stream.try_clone()?;
    let counted = disk.clone();
    let gate = watcher.gate(volume.to_owned(), move || counted.unpushed());
    let device = Arc::new(Mutex::new(Device::new(
        disk,
        id,
        queues,
        gate,
        mapped.clone(),
    )?));
    let mut handler = BackendReqHandler::from_stream(stream, device.clone());
    let outcome = loop {
        if let Err(error) = channel.peek(&peeking) {
            tracing::debug!(%error, "cannot look at the frontend's next request");
        }
        match handler.handle_request() {
            Ok(()) => {}
            Err(error) if ended(&error) => break error,
            Err(error) => tracing::warn!(%error, "the frontend's request failed"),
        }
    };
    mapped.let_go();
    let mut device = device.lock().unwrap_or_else(PoisonError::into_inner);
    device.gate.abandon();
    device.halt_all();
    drop(device);
    match quiet(&outcome) {
        true => Ok(()),
        false => Err(std::io::Error::other(outcome.to_string())),
    }
}

/// Whether the descriptor table, the available ring and the used ring of
/// `queue` each lie wholly inside one region of `memory`, at the lengths a
/// split ring of its size has: a part is read through the one mapping its
/// start falls in.
fn parts_each_in_one_region(queue: &Queue, memory: &GuestMemoryMmap) -> bool {
    let entries = u64::from(queue.size());
    [
        (queue.desc_table(), 16 * entries),
        (queue.avail_ring(), 6 + 2 * entries),
        (queue.used_ring(), 6 + 8 * entries),
    ]
    .into_iter()
    .all(|(start, length)| {
        memory
            .find_region(GuestAddress(start))
            .is_some_and(|region| {
                start
                    .checked_add(length)
                    .is_some_and(|end| end <= region.start_addr().0 + region.len())
            })
    })
}
