pub mod arch;
pub mod bus;
pub mod comeback;
pub mod hotplug;
pub mod interrupts;
pub mod memory;
pub mod pci;
pub mod processors;
pub mod serial;
pub mod vcpu;
pub mod virtio;

use std::fs::OpenOptions;
use std::sync::{Arc, Mutex};

use anyhow::Context;
use kvm_ioctls::{Kvm, VmFd};
use tokio::sync::mpsc::UnboundedSender;
use virtax_machine::{Block, HostFile, Machine, Net};
use vm_memory::GuestMemoryBackend;
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use crate::assets::Mapping;
use crate::fitting::{Fittings, Tap};
use crate::proto::saved;
use crate::storage::Storage;
use bus::{Bus, lock};
use hotplug::{Ejected, Hotplug};
use interrupts::Routes;
pub use memory::Backing;
use processors::{Presence, Removed};
use vcpu::{Buses, Gate, Processors, Wanted};
use virtio::mem::{BLOCK, Mem, Plugged};
use virtio::{Backend, Changes, Label, Transport, Windows};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ending {
    PowerOff,
    Reset,
    Crash(String),
}

pub struct Setup<'a> {
    pub machine: &'a Machine,
    pub fittings: &'a Fittings,
    pub memory: &'a Backing,
    pub storage: &'a Storage,
    pub assets: Option<Arc<Mapping>>,
    pub out: UnboundedSender<Vec<u8>>,
    pub endings: UnboundedSender<Ending>,
}

pub enum Beginning<'a> {
    Boot,
    Carry(&'a saved::State),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Room {
    pub cpus: u8,
    pub memory: u64,
}

impl Room {
    pub fn none(cpus: u8) -> Self {
        Self { cpus, memory: 0 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Size {
    pub cpus: u32,
    pub memory: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum Unresizable {
    #[error(
        "the machine has no memory to grow into: the memory it was handed holds no more than its size"
    )]
    NoRoom,
    #[error(transparent)]
    Failed(#[from] std::io::Error),
}

pub struct Vm {
    processors: Processors,
    root: Arc<Mutex<pci::Root>>,
    serial: Arc<Mutex<serial::Port>>,
    clock: Arc<Mutex<arch::Clock>>,
    _buses: Arc<Buses>,
    _routes: Arc<Routes>,
    vm: Arc<VmFd>,
    _assets: Option<memory::Shown>,
    host: arch::Host,
    shown: arch::Shown,
    size: u64,
    room: Room,
    connector: virtio::vsock::Connector,
    maker: Arc<Maker>,
    hotplug: Arc<Hotplug>,
    presence: Arc<Presence>,
    memory: Option<(usize, Arc<Plugged>)>,
    told: tokio::sync::watch::Receiver<u64>,
    given: Arc<virtio::balloon::Given>,
    kernel: bool,
    reporting: bool,
    /// How long the last pause took, from the order until every processor
    /// was out of the machine, in microseconds.
    paused_us: std::sync::atomic::AtomicU64,
}

/// What each step of taking a machine's state took, in microseconds, in
/// order.
pub type Taken = Vec<(String, u128)>;

const BAR: u64 = 0x8000;
pub const EJECT_PATIENCE: std::time::Duration = std::time::Duration::from_secs(10);

pub struct Maker {
    joins: Arc<Joins>,
    routes: Arc<Routes>,
    windows: Arc<Windows>,
    guest: vm_memory::GuestMemoryMmap,
    root: Arc<Mutex<pci::Root>>,
    cpus: u8,
}

#[derive(Debug, thiserror::Error)]
pub enum Unplugging {
    #[error("the machine has no {0}")]
    Missing(String),
    #[error(transparent)]
    Failed(#[from] std::io::Error),
}

/// The first wait between two tries to join again a device whose link broke,
/// doubled after each try that fails up to [`MEND_MOST`].
const MEND_FIRST: std::time::Duration = std::time::Duration::from_millis(50);
const MEND_MOST: std::time::Duration = std::time::Duration::from_secs(2);

/// Whether the machine's processors are held: a block whose link broke is
/// not joined again meanwhile, by the mend or by anything else, but at the
/// resume. A pause takes it at once, never waiting on a join in flight,
/// which an attach to a wedged storage server can make as long as it likes:
/// what that join opens, back while the machine is held, is let go again
/// and never started. A join back once the gate is open again is kept,
/// whatever holds came and went while it was out: its attach landed on this
/// worker's own storage server, which a move's receiving vmm never uses.
#[derive(Default)]
pub struct Joins(Mutex<bool>);

impl Joins {
    fn hold(&self) {
        *lock(&self.0) = true;
    }

    fn let_go(&self) {
        *lock(&self.0) = false;
    }

    fn held(&self) -> bool {
        *lock(&self.0)
    }

    /// Runs `keep` and answers true, unless the machine is held: then nothing
    /// runs.
    fn keep_if_open(&self, keep: &mut dyn FnMut()) -> bool {
        let held = lock(&self.0);
        if *held {
            return false;
        }
        keep();
        true
    }
}

/// What a device whose link broke does: one mend at a time, however many of
/// its link's threads say it broke. The mend runs on the thread of the old
/// link that saw it break, its hang-up watch or its listener for the storage
/// server's requests, which has nothing else to do: the other finds a mend
/// under way and ends.
fn mending(
    root: std::sync::Weak<Mutex<pci::Root>>,
    joins: Arc<Joins>,
    label: Label,
    rejoin: Option<virtio::Rejoin>,
) -> impl Fn() + Send + Sync + 'static {
    let mending = Arc::new(std::sync::atomic::AtomicBool::new(false));
    move || {
        if mending.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        mend(&root, &joins, &label, rejoin.as_ref());
        mending.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Joins the device `label` again after its link broke, until it goes on, is
/// no longer in the machine, or the machine is held: then it is lost, and
/// the resume joins it. Its backend is joined off the PCI root's lock, which
/// the machine's processors take on every PCI access, and only the start of
/// its queues on the new link is done under it. Meanwhile the machine's
/// requests to the device wait in its queues, unanswered; once it goes on,
/// each queue starts from the last request the machine was answered.
fn mend(
    root: &std::sync::Weak<Mutex<pci::Root>>,
    joins: &Joins,
    label: &Label,
    rejoin: Option<&virtio::Rejoin>,
) {
    let began = std::time::Instant::now();
    let mut wait = MEND_FIRST;
    for tries in 1u64.. {
        if tries > 1 {
            let Some(root) = root.upgrade() else {
                return;
            };
            let root = lock(&root);
            match root.slot_of(label.kind, &label.name) {
                Some(slot) if root.lost_at(slot) => {}
                _ => return,
            }
        }
        let joined = match joins.held() {
            true => Err(virtio::Unjoined::Held),
            false => {
                let keep = |keep: &mut dyn FnMut()| joins.keep_if_open(keep);
                rejoin.map_or(Ok(()), |rejoin| rejoin(&keep))
            }
        };
        let Some(root) = root.upgrade() else {
            return;
        };
        let mut root = lock(&root);
        let Some(slot) = root.slot_of(label.kind, &label.name) else {
            return;
        };
        let lost = match joined {
            Ok(()) => root.repair(slot),
            Err(virtio::Unjoined::Gone) => return,
            Err(virtio::Unjoined::Held) => {
                // Lost before the gate is looked at again, under the root's
                // lock: a resume that let the gate go before this found the
                // device not lost and left it, so it is tried again here; one
                // after this finds it lost and joins it itself.
                root.lose(slot);
                if joins.held() {
                    tracing::info!(device = %label.name, "a device whose link broke while the machine is held is joined again at its resume");
                    return;
                }
                true
            }
            Err(virtio::Unjoined::Failed(error)) => {
                if tries == 1 {
                    tracing::warn!(device = %label.name, error = format!("{error:#}"), "a device whose link broke cannot be joined again yet: it is lost, and tried again until it can be had, its requests waiting meanwhile");
                }
                root.lose(slot);
                root.lost_at(slot)
            }
        };
        drop(root);
        if !lost {
            if tries > 1 {
                tracing::info!(device = %label.name, tries, took_ms = began.elapsed().as_millis(), "a device whose link broke is joined again");
            }
            return;
        }
        std::thread::sleep(wait);
        wait = (wait * 2).min(MEND_MOST);
    }
}

impl Maker {
    fn queues(&self) -> u16 {
        u16::from(self.cpus)
    }

    fn place(&self, slot: usize, label: Label, mut device: Box<dyn Backend>) -> anyhow::Result<()> {
        let on = |act: fn(&mut pci::Root, usize)| {
            let root = Arc::downgrade(&self.root);
            let label = label.clone();
            move || {
                if let Some(root) = root.upgrade() {
                    let mut root = lock(&root);
                    if let Some(slot) = root.slot_of(label.kind, &label.name) {
                        act(&mut root, slot);
                    }
                }
            }
        };
        let rejoin = device.rejoiner();
        device.watch(Changes::with_broken(
            on(pci::Root::config_changed),
            mending(
                Arc::downgrade(&self.root),
                self.joins.clone(),
                label.clone(),
                rejoin,
            ),
        ));
        let bar = arch::bars() + (u64::try_from(slot)? - 1) * BAR;
        let transport = Transport::new(
            label,
            device,
            self.routes.clone(),
            self.windows.clone(),
            self.guest.clone(),
            bar,
            u32::try_from(slot)? << 3,
        )?;
        anyhow::ensure!(
            lock(&self.root).place(slot, Box::new(transport)),
            "the PCI slot {slot} is taken"
        );
        Ok(())
    }

    fn add(&self, label: Label, device: Box<dyn Backend>) -> anyhow::Result<usize> {
        let slot = {
            let root = lock(&self.root);
            root.free().with_context(|| root.no_free_slot())?
        };
        self.place(slot, label, device)?;
        Ok(slot)
    }

    fn block(
        &self,
        block: &Block,
        file: Option<&HostFile>,
        storage: &Storage,
        pending: Option<u16>,
    ) -> anyhow::Result<(Label, Box<dyn Backend>)> {
        let device: Box<dyn Backend> = match (file, pending) {
            (Some(path), _) => {
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(path.as_path())
                    .with_context(|| format!("cannot open {path} for the block {}", block.name))?;
                Box::new(virtio::block::Block::new(&block.name, file, self.queues())?)
            }
            (None, Some(queues)) => Box::new(virtio::vhost_user::VhostUserBlock::pending(
                storage.clone(),
                block.volume.clone(),
                block.name.clone(),
                self.queues(),
                queues,
            )),
            (None, None) => {
                let lease = storage.attach(&block.volume, &block.name)?;
                Box::new(
                    virtio::vhost_user::VhostUserBlock::new(
                        lease,
                        block.name.clone(),
                        self.queues(),
                    )
                    .with_context(|| {
                        format!(
                            "cannot take the block {} from the storage server",
                            block.name
                        )
                    })?,
                )
            }
        };
        Ok((
            Label {
                kind: saved::Kind::Block,
                name: block.name.to_string(),
            },
            device,
        ))
    }

    fn net(&self, net: &Net, tap: &Tap) -> anyhow::Result<(Label, Box<dyn Backend>)> {
        let address = net.address.as_str().parse().with_context(|| {
            format!(
                "the net {} has the address {}, which is not an IPv4 address",
                net.name, net.address
            )
        })?;
        let device = virtio::net::Net::new(
            virtio::net::mac(address),
            tap.largest.bytes(),
            tap.tap.as_str(),
            usize::from(self.cpus),
        )
        .with_context(|| {
            format!(
                "cannot open the tap {} for the net {}",
                tap.tap.as_str(),
                net.name
            )
        })?;
        Ok((
            Label {
                kind: saved::Kind::Net,
                name: net.name.to_string(),
            },
            Box::new(device),
        ))
    }
}

fn replace_stale(
    maker: &Maker,
    hotplug: &Hotplug,
    slot: usize,
    net: &Net,
    tap: &Tap,
) -> anyhow::Result<()> {
    let ejected = hotplug.eject(slot, EJECT_PATIENCE)?;
    tracing::info!(net = %net.name, ?ejected, "the net the machine was saved with is gone");
    let (label, device) = maker.net(net, tap)?;
    let new = {
        let root = lock(&maker.root);
        root.free_but(slot).with_context(|| root.no_free_slot())?
    };
    maker.place(new, label, device)?;
    hotplug.plugged(new)?;
    tracing::info!(net = %net.name, address = %net.address, slot = new, "the net is plugged in again under its new address");
    Ok(())
}

fn present(state: &saved::State) -> Vec<usize> {
    if state.present.is_empty() {
        (0..state.processors.len()).collect()
    } else {
        state
            .present
            .iter()
            .map(|id| usize::try_from(*id).unwrap_or(usize::MAX))
            .collect()
    }
}

fn fits(state: &saved::State, most: u8, memory: &Backing) -> anyhow::Result<()> {
    fits_here(state, most)?;
    anyhow::ensure!(
        memory.keeps_contents(),
        "a machine carries on from a state only in memory that holds what it had then, and plain memory starts empty"
    );
    Ok(())
}

/// Whether `state` can be set into a machine with processors up to `most`
/// on this worker.
fn fits_here(state: &saved::State, most: u8) -> anyhow::Result<()> {
    anyhow::ensure!(
        state.architecture() == arch::ARCHITECTURE,
        "the state was taken on {:?}, and this worker is {:?}",
        state.architecture(),
        arch::ARCHITECTURE
    );
    let present = present(state);
    anyhow::ensure!(
        present.len() == state.processors.len() && !present.is_empty(),
        "the state names {} processors and holds {}",
        present.len(),
        state.processors.len()
    );
    anyhow::ensure!(
        present.iter().all(|id| *id < usize::from(most)),
        "the state is of a machine with processors up to {}, and this one has at most {most}",
        present.iter().max().copied().unwrap_or(0) + 1
    );
    Ok(())
}

fn reached(state: &saved::State) -> anyhow::Result<Room> {
    let possible = match state.possible {
        0 => present(state)
            .into_iter()
            .max()
            .map_or(state.processors.len(), |last| last + 1),
        possible => usize::try_from(possible)?,
    };
    let cpus = u8::try_from(possible)
        .ok()
        .filter(|cpus| *cpus > 0)
        .context("the state's machine has 1 to 255 processors")?;
    Ok(Room {
        cpus,
        memory: state.growth,
    })
}

fn room(machine: &Machine, size: u64) -> anyhow::Result<Room> {
    let most = machine.most.cpus.max(machine.cpus);
    let cpus = u8::try_from(most)
        .ok()
        .filter(|cpus| *cpus > 0)
        .context("a machine has 1 to 255 processors")?;
    let memory = machine.most.memory.0.saturating_sub(size) / BLOCK * BLOCK;
    Ok(Room { cpus, memory })
}

/// How long each step of making a machine took, said once it is made.
struct Steps {
    started: std::time::Instant,
    last: std::time::Instant,
    marks: Vec<(&'static str, u128)>,
}

impl Steps {
    fn new() -> Self {
        let now = std::time::Instant::now();
        Self {
            started: now,
            last: now,
            marks: Vec::new(),
        }
    }

    fn mark(&mut self, step: &'static str) {
        let now = std::time::Instant::now();
        self.marks
            .push((step, now.duration_since(self.last).as_micros()));
        self.last = now;
    }

    fn log(&self, how: &'static str) {
        let steps: Vec<String> = self
            .marks
            .iter()
            .map(|(step, us)| format!("{step}={us}"))
            .collect();
        tracing::info!(
            how,
            total_us = self.started.elapsed().as_micros(),
            steps_us = steps.join(" "),
            "the machine is made"
        );
    }
}

/// What a vmm builds a machine as, from the machine or from a state: a state
/// is restored only into a machine built the same.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shape {
    pub size: u64,
    pub queues: u8,
    pub room: Room,
    pub present: Vec<bool>,
    pub reporting: bool,
    /// Each block's name and queue count, by name.
    pub blocks: Vec<(String, u16)>,
}

impl Shape {
    fn of_machine(machine: &Machine) -> anyhow::Result<Self> {
        let size = machine.memory.0;
        let queues = u8::try_from(machine.cpus)
            .ok()
            .filter(|cpus| *cpus > 0)
            .context("a machine has 1 to 255 processors")?;
        let room = room(machine, size)?;
        Ok(Self {
            size,
            queues,
            room,
            present: (0..room.cpus).map(|id| id < queues).collect(),
            reporting: true,
            blocks: Vec::new(),
        })
    }

    pub fn of_state(state: &saved::State) -> anyhow::Result<Self> {
        let queues = u8::try_from(if state.queues == 0 {
            state.cpus
        } else {
            state.queues
        })
        .ok()
        .filter(|cpus| *cpus > 0)
        .context("the state's devices have 1 to 255 queues")?;
        let room = reached(state)?;
        let present = present(state);
        Ok(Self {
            size: state.memory,
            queues,
            room,
            present: (0..usize::from(room.cpus))
                .map(|id| present.contains(&id))
                .collect(),
            reporting: state
                .devices
                .iter()
                .any(|device| device.kind() == saved::Kind::Balloon),
            blocks: {
                let mut blocks = state
                    .devices
                    .iter()
                    .filter(|device| device.kind() == saved::Kind::Block)
                    .map(|device| {
                        let queues = device
                            .transport
                            .as_ref()
                            .map_or(0, |transport| transport.queues.len());
                        Ok((device.name.clone(), u16::try_from(queues)?))
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                blocks.sort();
                blocks
            },
        })
    }

    fn cpus(&self) -> anyhow::Result<u8> {
        Ok(u8::try_from(
            self.present.iter().filter(|present| **present).count(),
        )?)
    }
}

/// How a machine came to run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum How {
    Booted,
    Carried,
    Restored,
}

impl How {
    fn said(self) -> &'static str {
        match self {
            Self::Booted => "booted",
            Self::Carried => "carried on",
            Self::Restored => "restored",
        }
    }
}

/// A machine built with all but its state: its memory mapped, its devices
/// made and its processors created, none of them running.
struct Built {
    shape: Shape,
    machine: Machine,
    fittings: Fittings,
    kvm: Kvm,
    host: arch::Host,
    shown: arch::Shown,
    vm: Arc<VmFd>,
    guest: vm_memory::GuestMemoryMmap,
    routes: Arc<Routes>,
    assets: Option<memory::Shown>,
    serial: Arc<Mutex<serial::Port>>,
    interrupt: EventFd,
    out: UnboundedSender<Vec<u8>>,
    root: Arc<Mutex<pci::Root>>,
    maker: Arc<Maker>,
    connector: virtio::vsock::Connector,
    memory: Option<(usize, Arc<Plugged>)>,
    told: tokio::sync::watch::Receiver<u64>,
    given: Arc<virtio::balloon::Given>,
    hotplug: Arc<Hotplug>,
    presence: Arc<Presence>,
    clock: Arc<Mutex<arch::Clock>>,
    gate: Arc<Gate>,
    buses: Arc<Buses>,
    endings: UnboundedSender<Ending>,
    vcpus: Vec<kvm_ioctls::VcpuFd>,
    room: Room,
    giver: Arc<memory::Giver>,
    steps: Steps,
}

impl Built {
    fn make(setup: Setup<'_>, shape: Shape, defer: bool) -> anyhow::Result<Self> {
        let Setup {
            machine,
            fittings,
            memory: backing,
            storage,
            assets,
            out,
            endings,
        } = setup;
        let size = shape.size;
        let queues = shape.queues;
        let mut room = shape.room;
        let present = shape.present.clone();
        let mut steps = Steps::new();
        let kvm = Kvm::new().context("cannot open KVM")?;
        #[cfg(target_arch = "aarch64")]
        arch::check_memory(
            kvm.get_host_ipa_limit(),
            size,
            room.memory,
            assets.as_ref().map_or(0, |mapping| mapping.bytes()),
        )?;
        #[cfg(target_arch = "x86_64")]
        let host = arch::Host::new(&kvm)?;
        #[cfg(target_arch = "x86_64")]
        let shown = arch::shown_here(&kvm, room.cpus)?;
        let vm = Arc::new(kvm.create_vm().context("cannot create a virtual machine")?);
        #[cfg(target_arch = "x86_64")]
        arch::create(&vm)?;
        // ARM KVM must know all the vCPUs before finalizing the GIC. IRQ
        // routes for PCI devices are installed after creating the ITS.
        #[cfg(target_arch = "aarch64")]
        let (vcpus, host) = {
            let vcpus = (0..room.cpus)
                .map(|id| vm.create_vcpu(u64::from(id)))
                .collect::<Result<Vec<_>, _>>()?;
            arch::initialize(&vm, &vcpus)?;
            let host = arch::Host::new(
                &vm,
                room.cpus,
                &fittings.boot,
                machine.id.as_str(),
                shape.cpus()?,
            )?;
            (vcpus, host)
        };
        #[cfg(target_arch = "aarch64")]
        let shown = arch::shown_here(vcpus.first().context("at least one ARM vCPU is required")?)?;
        let memory::Made {
            guest,
            growth,
            giver,
        } = memory::make(backing, size, room.memory)?;
        room.memory = growth.as_ref().map_or(0, |growth| growth.size);
        steps.mark("vm");
        memory::register(&vm, &guest)?;
        steps.mark("memory");
        let routes = Arc::new(Routes::new(vm.clone())?);
        #[cfg(target_arch = "aarch64")]
        let mut readonly_assets = 0..0;
        let assets = match assets {
            Some(mapping) => {
                let at = arch::assets(size, room);
                let slot = u32::try_from(guest.iter().count())?;
                let bytes = mapping.bytes();
                #[cfg(target_arch = "aarch64")]
                {
                    arch::enable_cache_exits(&vm)?;
                    readonly_assets =
                        at..at.checked_add(bytes).context("assets address overflow")?;
                }
                let shown = memory::show_readonly(&vm, slot, mapping, at)?;
                Some((shown, virtio::pmem::Pmem::new(at, bytes)))
            }
            None => None,
        };

        let interrupt = EventFd::new(EFD_NONBLOCK)?;
        vm.register_irqfd(&interrupt, arch::SERIAL_INTERRUPT)?;
        let port = serial::Port::new(interrupt.try_clone()?, out.clone());
        #[cfg(target_arch = "aarch64")]
        let port = if matches!(fittings.boot, crate::fitting::Boot::Firmware { .. }) {
            port.with_pl011()
        } else {
            port
        };
        let serial = Arc::new(Mutex::new(port));

        let windows = Arc::new(Windows(arch::windows(size, room)));
        let root = Arc::new(Mutex::new(match arch::host_bridge(&fittings.boot) {
            Some(identity) => pci::Root::with_host_bridge(&identity),
            None => pci::Root::new(),
        }));
        let maker = Arc::new(Maker {
            joins: Arc::default(),
            routes: routes.clone(),
            windows,
            guest: guest.clone(),
            root: root.clone(),
            cpus: queues,
        });
        let add = |label: Label, device: Box<dyn Backend>| -> anyhow::Result<()> {
            maker.add(label, device).map(drop)
        };
        let mut blocks: Vec<_> = machine.blocks.iter().collect();
        blocks.sort_by_key(|block| block.name != machine.boot.block);
        for block in blocks {
            let pending = match defer {
                false => None,
                true => Some(
                    shape
                        .blocks
                        .iter()
                        .find(|(name, _)| name == block.name.as_str())
                        .map(|(_, queues)| *queues)
                        .with_context(|| {
                            format!("the shape has no queues for the block {}", block.name)
                        })?,
                ),
            };
            let (label, device) =
                maker.block(block, fittings.files.get(&block.name), storage, pending)?;
            add(label, device)?;
        }
        steps.mark("disks");
        for net in &machine.nets {
            let tap = fittings
                .taps
                .get(&net.name)
                .with_context(|| format!("the net {} has no tap", net.name))?;
            let (label, device) = maker.net(net, tap)?;
            add(label, device)?;
        }
        steps.mark("nets");
        let vsock = virtio::vsock::Vsock::new().context("cannot make the machine's vsock")?;
        let connector = vsock.connector();
        add(
            Label {
                kind: saved::Kind::Vsock,
                name: "vsock".to_string(),
            },
            Box::new(vsock),
        )?;

        let assets = match assets {
            Some((shown, device)) => {
                add(
                    Label {
                        kind: saved::Kind::Assets,
                        name: "assets".to_owned(),
                    },
                    Box::new(device),
                )?;
                Some(shown)
            }
            None => None,
        };

        let (telling, told) = tokio::sync::watch::channel(0u64);
        let memory = match growth {
            Some(region) => {
                let plugged = Arc::new(Plugged::new(region, telling.clone()));
                let slot = maker.add(
                    Label {
                        kind: saved::Kind::Memory,
                        name: "memory".to_owned(),
                    },
                    Box::new(Mem::new(plugged.clone())),
                )?;
                Some((slot, plugged))
            }
            None => None,
        };

        let reporting = shape.reporting;
        let given = Arc::new(virtio::balloon::Given::default());
        if reporting {
            maker.add(
                Label {
                    kind: saved::Kind::Balloon,
                    name: "balloon".to_owned(),
                },
                Box::new(virtio::balloon::Balloon::new(given.clone(), giver.clone())),
            )?;
        }

        let hotplug = Arc::new(Hotplug::new(
            root.clone(),
            vm.clone(),
            arch::EVENT_INTERRUPT,
        ));
        let gate = Arc::new(Gate::new(Wanted::Pause, present.clone()));
        let presence = Arc::new(Presence::new(gate.clone(), hotplug.clone(), telling));
        let clock = Arc::new(Mutex::new(arch::Clock::default()));
        let mut ports = Bus::default();
        let mut mmio = Bus::default();
        arch::devices(
            &mut ports,
            &mut mmio,
            &maker.windows.0,
            serial.clone(),
            &root,
            clock.clone(),
            &endings,
        );
        #[cfg(target_arch = "aarch64")]
        host.register_firmware(&mut mmio);
        arch::firmware_devices(&mut ports, &fittings.boot);
        mmio.insert(
            arch::HOTPLUG,
            hotplug::SIZE,
            Arc::new(Mutex::new(hotplug::Registers(hotplug.clone()))),
        );
        mmio.insert(
            arch::PROCESSORS,
            processors::SIZE,
            Arc::new(Mutex::new(processors::Registers(presence.clone()))),
        );
        let buses = Arc::new(Buses {
            ports,
            memory: mmio,
            #[cfg(target_arch = "aarch64")]
            readonly_assets,
        });

        steps.mark("devices");
        #[cfg(target_arch = "x86_64")]
        let vcpus = (0..room.cpus)
            .map(|id| {
                vm.create_vcpu(u64::from(id))
                    .with_context(|| format!("cannot make processor {id}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        steps.mark("processors");
        Ok(Self {
            shape,
            machine: machine.clone(),
            fittings: fittings.clone(),
            kvm,
            host,
            shown,
            vm,
            guest,
            routes,
            assets,
            serial,
            interrupt,
            out,
            root,
            maker,
            connector,
            memory,
            told,
            given,
            hotplug,
            presence,
            clock,
            gate,
            buses,
            endings,
            vcpus,
            room,
            giver,
            steps,
        })
    }

    /// Sets the machine's devices, interrupt controllers, clock, serial port
    /// and processors from `state`.
    fn set(&mut self, state: &saved::State) -> anyhow::Result<()> {
        let legacy = state
            .legacy
            .as_ref()
            .context("the state has no legacy devices")?;
        #[cfg(target_arch = "aarch64")]
        self.host.restore_chips(
            state
                .chips
                .as_ref()
                .context("missing ARM interrupt state")?,
        )?;
        {
            let mut root = lock(&self.root);
            root.restore_owing(&state.devices, &state.owed)?;
            root.set_address(legacy.pci_address);
        }
        lock(&self.clock).set_index(u8::try_from(legacy.clock_index)?);
        #[cfg(target_arch = "x86_64")]
        arch::restore_chips(
            &self.vm,
            state
                .chips
                .as_ref()
                .context("the state has no interrupt controllers")?,
        )?;
        let port = serial::Port::restore(
            legacy
                .serial
                .as_ref()
                .context("the state has no serial port")?,
            self.interrupt.try_clone()?,
            self.out.clone(),
        )?;
        *lock(&self.serial) = port;
        let saved: Vec<_> = self::present(state)
            .into_iter()
            .zip(&state.processors)
            .collect();
        if !saved.is_empty() {
            let features = arch::shown_saved(saved.iter().map(|(_, processor)| *processor))?;
            #[cfg(target_arch = "aarch64")]
            anyhow::ensure!(
                features == self.shown,
                "incompatible ARM CPU ({})",
                features.lacks(&self.shown).join(", ")
            );
            self.shown = features;
        }
        for (id, vcpu) in self.vcpus.iter().enumerate() {
            match saved.iter().find(|(at, _)| *at == id) {
                Some((_, saved)) => arch::restore_processor(vcpu, saved, &self.host)
                    .with_context(|| format!("processor {id}"))?,
                None => match saved.first() {
                    Some((_, first)) => {
                        arch::processor_as(vcpu, first, u8::try_from(id)?, self.room.cpus)
                            .with_context(|| format!("processor {id}"))?;
                    }
                    None => arch::processor(
                        &self.kvm,
                        vcpu,
                        u8::try_from(id)?,
                        self.room.cpus,
                        arch::Entry::Later,
                    )?,
                },
            }
        }
        lock(&self.root).announce();
        self.steps.mark("set");
        Ok(())
    }

    /// Lets the processors run as `wanted`, tells the machine what `how`
    /// tells it, and hands the running machine over.
    fn finish(self, wanted: Wanted, how: How) -> anyhow::Result<Vm> {
        let Built {
            shape,
            machine,
            fittings,
            kvm: _,
            host,
            shown,
            vm,
            guest,
            routes,
            assets,
            serial,
            interrupt: _,
            out: _,
            root,
            maker,
            connector,
            memory,
            told,
            given,
            hotplug,
            presence,
            clock,
            gate,
            buses,
            endings,
            vcpus,
            room,
            giver,
            mut steps,
        } = self;
        giver.seal()?;
        let size = shape.size;
        let reporting = shape.reporting;
        let kernel = matches!(fittings.boot, crate::fitting::Boot::Kernel { .. });
        if how == How::Restored && kernel && comeback::resumed(&guest)? {
            arch::tell_module(&vm).context("cannot tell the machine it was moved")?;
        }
        if matches!(wanted, Wanted::Pause) {
            maker.joins.hold();
        }
        gate.set(wanted);
        let processors = Processors::start(gate, vcpus, buses.clone(), endings)?;
        steps.mark("started");
        if how == How::Carried {
            arch::tell(&vm, &hotplug, &fittings.boot)
                .context("cannot tell the machine it was carried on")?;
        }
        if how != How::Booted {
            let changed: Vec<usize> = lock(&root)
                .stale()
                .into_iter()
                .filter(|(_, label)| label.kind == saved::Kind::Block)
                .map(|(slot, _)| slot)
                .collect();
            if !changed.is_empty() {
                let root = root.clone();
                std::thread::Builder::new()
                    .name("virtax-grown".into())
                    .spawn(move || {
                        for _ in 0..5 {
                            for slot in &changed {
                                lock(&root).config_changed(*slot);
                            }
                            std::thread::sleep(std::time::Duration::from_millis(200));
                        }
                    })?;
            }
            let stale = match fittings.boot {
                crate::fitting::Boot::Firmware { .. } => lock(&root)
                    .stale()
                    .into_iter()
                    .filter(|(_, label)| label.kind == saved::Kind::Net)
                    .collect(),
                crate::fitting::Boot::Kernel { .. } => Vec::new(),
            };
            for (slot, label) in stale {
                let Some(net) = machine
                    .nets
                    .iter()
                    .find(|net| net.name.as_str() == label.name)
                else {
                    continue;
                };
                let Some(tap) = fittings.taps.get(&net.name) else {
                    continue;
                };
                let (maker, hotplug, net, tap) =
                    (maker.clone(), hotplug.clone(), net.clone(), tap.clone());
                std::thread::Builder::new()
                    .name("virtax-replug".into())
                    .spawn(move || {
                        if let Err(error) = replace_stale(&maker, &hotplug, slot, &net, &tap) {
                            tracing::error!(net = %net.name, error = format!("{error:#}"), "cannot plug the net in again");
                        }
                    })?;
            }
        }
        steps.mark("told");
        steps.log(how.said());
        Ok(Vm {
            paused_us: std::sync::atomic::AtomicU64::new(0),
            processors,
            root,
            serial,
            clock,
            _buses: buses,
            _routes: routes,
            vm,
            _assets: assets,
            host,
            shown,
            size,
            room,
            connector,
            maker,
            hotplug,
            presence,
            memory,
            told,
            given,
            kernel,
            reporting,
        })
    }
}

/// A machine built with all but its state, held until it is restored: what a
/// vmm keeps for a machine on its way to it.
pub struct Prepared(Built);

/// Why a prepared machine was not restored.
pub enum NotRestored {
    /// The state is of a machine built otherwise than the one prepared.
    NotAsBuilt(Shape),
    Failed(anyhow::Error),
}

impl Prepared {
    pub fn shape(&self) -> &Shape {
        &self.0.shape
    }

    /// Sets the prepared machine from `state` and lets it run, or holds it
    /// paused; the machine is told as a resume tells it, and nothing is
    /// fetched, opened or allocated for it.
    pub fn restore(mut self, state: &saved::State, paused: bool) -> Result<Vm, NotRestored> {
        let theirs = Shape::of_state(state).map_err(NotRestored::Failed)?;
        if theirs != self.0.shape {
            return Err(NotRestored::NotAsBuilt(self.0.shape.clone()));
        }
        fits_here(state, self.0.shape.room.cpus).map_err(NotRestored::Failed)?;
        self.0.giver.seal().map_err(NotRestored::Failed)?;
        let joined = lock(&self.0.root).join();
        if let Err(error) = joined {
            return Err(
                match error.downcast_ref::<virtio::vhost_user::OtherQueues>() {
                    Some(_) => NotRestored::NotAsBuilt(self.0.shape.clone()),
                    None => NotRestored::Failed(error),
                },
            );
        }
        self.0.steps.mark("joined");
        self.0.set(state).map_err(NotRestored::Failed)?;
        let wanted = match paused {
            true => Wanted::Pause,
            false => Wanted::Run,
        };
        self.0
            .finish(wanted, How::Restored)
            .map_err(NotRestored::Failed)
    }
}

impl Vm {
    pub fn start(setup: Setup<'_>, beginning: Beginning<'_>) -> anyhow::Result<Self> {
        Self::start_as(setup, beginning, Wanted::Run)
    }

    pub fn start_paused(setup: Setup<'_>, beginning: Beginning<'_>) -> anyhow::Result<Self> {
        Self::start_as(setup, beginning, Wanted::Pause)
    }

    fn start_as(
        setup: Setup<'_>,
        beginning: Beginning<'_>,
        wanted: Wanted,
    ) -> anyhow::Result<Self> {
        match beginning {
            Beginning::Boot => {
                let shape = Shape::of_machine(setup.machine)?;
                let mut built = Built::make(setup, shape, false)?;
                comeback::start(&built.guest, &built.fittings.boot, comeback::Why::Booted)?;
                let entry = arch::boot(
                    &built.guest,
                    built.shape.size,
                    built.shape.cpus()?,
                    built.room,
                    &built.fittings.boot,
                    built.machine.id.as_str(),
                )?;
                for (id, vcpu) in built.vcpus.iter().enumerate() {
                    arch::processor(&built.kvm, vcpu, u8::try_from(id)?, built.room.cpus, entry)?;
                }
                built.steps.mark("set");
                built.finish(wanted, How::Booted)
            }
            Beginning::Carry(state) => {
                let shape = Shape::of_state(state)?;
                fits(state, shape.room.cpus, setup.memory)?;
                let mut built = Built::make(setup, shape, false)?;
                comeback::start(&built.guest, &built.fittings.boot, comeback::Why::Carried)?;
                built.set(state)?;
                built.finish(wanted, How::Carried)
            }
        }
    }

    /// Builds a machine of `shape` with all but its state, to be restored
    /// from a state of a machine built the same.
    pub fn prepare(setup: Setup<'_>, shape: Shape) -> anyhow::Result<Prepared> {
        anyhow::ensure!(
            setup.memory.keeps_contents(),
            "a machine is restored only into memory that holds what was written into it, and plain memory starts empty"
        );
        let mut built = Built::make(setup, shape, true)?;
        built.steps.log("prepared");
        built.steps = Steps::new();
        Ok(Prepared(built))
    }

    /// What this machine is built as: what a machine prepared to be restored
    /// from its state must be built as.
    /// What the machine's processors show it, kept from where it started.
    pub fn shown(&self) -> &arch::Shown {
        &self.shown
    }

    pub fn shape(&self) -> Shape {
        Shape {
            size: self.size,
            queues: self.maker.cpus,
            room: self.room,
            present: self.processors.present(),
            reporting: self.reporting,
            blocks: lock(&self.root)
                .queues_of(saved::Kind::Block)
                .into_iter()
                .map(|(name, queues)| (name, u16::try_from(queues).unwrap_or(u16::MAX)))
                .collect(),
        }
    }

    pub fn size(&self) -> Size {
        Size {
            cpus: u32::try_from(self.presence.count()).unwrap_or(u32::MAX),
            memory: self.size
                + self
                    .memory
                    .as_ref()
                    .map_or(0, |(_, plugged)| plugged.plugged()),
        }
    }

    pub fn reach(&self) -> Size {
        Size {
            cpus: u32::from(self.room.cpus),
            memory: self.size + self.room.memory,
        }
    }

    pub fn given_back(&self) -> u64 {
        self.given.bytes()
    }

    pub fn press_power(&self) -> std::io::Result<()> {
        self.hotplug.raise(hotplug::Event::Power)
    }

    pub fn told(&self) -> tokio::sync::watch::Receiver<u64> {
        self.told.clone()
    }

    pub fn resize_processors(&self, cpus: u8) -> std::io::Result<()> {
        let present = self.processors.present();
        let mut count = present.iter().filter(|present| **present).count();
        let wanted = usize::from(cpus);
        if wanted > count {
            for id in (0..present.len()).filter(|id| !present[*id]) {
                if count == wanted {
                    break;
                }
                self.presence.add(id)?;
                count += 1;
            }
        } else {
            for id in (1..present.len()).rev().filter(|id| present[*id]) {
                if count <= wanted.max(1) {
                    break;
                }
                match self.presence.remove(id, EJECT_PATIENCE)? {
                    Removed::ByTheMachine => count -= 1,
                    Removed::Kept => {
                        tracing::warn!(
                            processor = id,
                            "the machine did not give up the processor in time; it keeps it"
                        );
                        break;
                    }
                }
            }
            self.processors.kick();
        }
        Ok(())
    }

    pub fn resize_memory(&self, memory: u64) -> Result<(), Unresizable> {
        let (slot, plugged) = self.memory.as_ref().ok_or(Unresizable::NoRoom)?;
        plugged.request((memory.saturating_sub(self.size) / BLOCK * BLOCK).min(plugged.size()));
        lock(&self.root).config_changed(*slot);
        plugged.settle(EJECT_PATIENCE);
        Ok(())
    }

    pub fn plug_block(
        &self,
        block: &Block,
        file: Option<&HostFile>,
        storage: &Storage,
    ) -> anyhow::Result<()> {
        let (label, device) = self.maker.block(block, file, storage, None)?;
        let slot = self.maker.add(label, device)?;
        self.hotplug.plugged(slot)?;
        Ok(())
    }

    pub fn plug_net(&self, net: &Net, tap: &Tap) -> anyhow::Result<()> {
        let (label, device) = self.maker.net(net, tap)?;
        let slot = self.maker.add(label, device)?;
        self.hotplug.plugged(slot)?;
        Ok(())
    }

    pub fn unplug(&self, kind: saved::Kind, name: &str) -> Result<Ejected, Unplugging> {
        let slot = lock(&self.maker.root)
            .slot_of(kind, name)
            .ok_or_else(|| Unplugging::Missing(name.to_owned()))?;
        Ok(self.hotplug.eject(slot, EJECT_PATIENCE)?)
    }

    pub fn pause(&self) {
        let started = std::time::Instant::now();
        self.maker.joins.hold();
        self.processors.pause();
        self.paused_us.store(
            u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// Lets the machine's processors run only `share` of the time; 1 lets
    /// them run freely again.
    pub fn throttle(&self, share: f64) {
        self.processors.throttle(share);
    }

    /// Lets a paused machine's processors run again, once each block whose
    /// link went down meanwhile is joined again; the names of those that
    /// cannot be had back, and the machine stays paused.
    pub fn resume(&self) -> Result<(), Vec<String>> {
        self.maker.joins.let_go();
        let lost = {
            let mut root = lock(&self.root);
            root.thaw();
            root.repair_lost();
            root.lost()
        };
        if !lost.is_empty() {
            self.maker.joins.hold();
            return Err(lost);
        }
        if self.kernel
            && let Err(error) = self.tell_resumed()
        {
            tracing::warn!("the machine is resumed without its clock put right: {error:#}");
        }
        self.processors.resume();
        Ok(())
    }

    /// The blocks whose link went down and that could not be had back.
    pub fn lost(&self) -> Vec<String> {
        lock(&self.root).lost()
    }

    /// The devices the machine left needing a reset, each by its kind and
    /// name: it runs on without them until it resets them.
    pub fn reset(&self) -> Vec<String> {
        lock(&self.root).reset()
    }

    fn tell_resumed(&self) -> anyhow::Result<()> {
        if comeback::resumed(&self.maker.guest)? {
            arch::tell_module(&self.vm).context("cannot tell the machine it was resumed")?;
        }
        Ok(())
    }

    pub fn save(&self) -> anyhow::Result<saved::State> {
        self.save_timed().map(|(state, _)| state)
    }

    /// Takes the machine's state as [`Vm::save`] does, and says what each
    /// step took: the pause before it, each device, each processor, the
    /// interrupt controllers.
    pub fn save_timed(&self) -> anyhow::Result<(saved::State, Taken)> {
        let mut steps: Taken = vec![(
            String::from("pause"),
            u128::from(self.paused_us.load(std::sync::atomic::Ordering::Relaxed)),
        )];
        let (devices, pci_address, owed) = {
            let mut root = lock(&self.root);
            (root.save_timed(&mut steps)?, root.address(), root.owed())
        };
        let present = self.processors.present();
        let started = std::time::Instant::now();
        let mut processors = Vec::new();
        for (id, vcpu) in self
            .processors
            .vcpus()
            .iter()
            .enumerate()
            .filter(|(id, _)| present.get(*id).copied().unwrap_or(false))
        {
            let reading = std::time::Instant::now();
            processors.push(
                arch::save_processor(&lock(vcpu), &self.host)
                    .with_context(|| format!("cannot save processor {id}"))?,
            );
            steps.push((format!("cpu{id}"), reading.elapsed().as_micros()));
        }
        steps.push((String::from("processors"), started.elapsed().as_micros()));
        let started = std::time::Instant::now();
        #[cfg(target_arch = "x86_64")]
        let chips = arch::save_chips(&self.vm)?;
        #[cfg(target_arch = "aarch64")]
        let chips = self.host.save_chips()?;
        steps.push((String::from("chips"), started.elapsed().as_micros()));
        let state = saved::State {
            architecture: arch::ARCHITECTURE.into(),
            cpus: u32::try_from(processors.len())?,
            memory: self.size,
            present: present
                .iter()
                .enumerate()
                .filter(|(_, present)| **present)
                .map(|(id, _)| u32::try_from(id))
                .collect::<Result<_, _>>()?,
            queues: u32::from(self.maker.cpus),
            possible: u32::from(self.room.cpus),
            growth: self.room.memory,
            processors,
            chips: Some(chips),
            legacy: Some(saved::Legacy {
                serial: Some(lock(&self.serial).save()),
                clock_index: u32::from(lock(&self.clock).index()),
                pci_address,
            }),
            devices,
            assets: String::new(),
            owed,
        };
        Ok((state, steps))
    }

    pub fn connector(&self) -> virtio::vsock::Connector {
        self.connector.clone()
    }

    pub fn type_in(&self, bytes: &[u8]) -> usize {
        lock(&self.serial).type_in(bytes)
    }
}

#[cfg(test)]
mod reached {
    use super::*;

    fn state(processors: usize, present: &[u32], possible: u32, growth: u64) -> saved::State {
        saved::State {
            processors: vec![saved::Processor::default(); processors],
            present: present.to_vec(),
            possible,
            growth,
            ..Default::default()
        }
    }

    #[test]
    fn an_old_state_reaches_only_what_it_had() {
        assert_eq!(
            reached(&state(1, &[], 0, 0)).unwrap(),
            Room { cpus: 1, memory: 0 }
        );
        assert_eq!(
            reached(&state(2, &[0, 3], 0, 0)).unwrap(),
            Room { cpus: 4, memory: 0 }
        );
    }

    #[test]
    fn a_new_state_reaches_what_its_machine_could() {
        assert_eq!(
            reached(&state(1, &[0], 4, 3 << 30)).unwrap(),
            Room {
                cpus: 4,
                memory: 3 << 30
            }
        );
    }
}

/// A KVM VM ready for PCI interrupts. ARM must initialize its vCPU
/// before creating the GIC and ITS, as in the normal boot path.
#[cfg(test)]
fn vm_with_irqchip() -> Arc<VmFd> {
    let kvm = Kvm::new().expect("KVM");
    let vm = kvm.create_vm().expect("a VM");
    #[cfg(target_arch = "x86_64")]
    vm.create_irq_chip().expect("an interrupt chip");
    #[cfg(target_arch = "aarch64")]
    let _interrupts = {
        let cpus = [vm.create_vcpu(0).expect("a vCPU")];
        arch::initialize(&vm, &cpus).expect("initialize the vCPU before the GIC");
        let boot = crate::fitting::Boot::Kernel {
            kernel: std::path::PathBuf::from("/unused/Image").into(),
            command_line: String::new(),
            initramfs: None,
        };
        arch::Host::new(&vm, 1, &boot, "device-test", 1).expect("GICv3 and ITS")
    };
    Arc::new(vm)
}

#[cfg(test)]
mod untouched_tests;

#[cfg(test)]
mod mend_tests;
