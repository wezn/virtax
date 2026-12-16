//! Direct Linux boot on the KVM ARM virtual platform. PCI devices are the
//! regular Virtax transports. The interrupt controller uses an ITS for MSI-X.
mod boot;
mod state;
pub use boot::boot;
pub use state::{Host, Shown, restore_processor, save_processor, shown_here, shown_saved};

use crate::fitting::Boot;
use crate::vm::{
    Ending, Room,
    bus::{Bus, Shared, shared},
    hotplug::{Event, Hotplug},
    pci::{self, Root, Window},
};
use anyhow::ensure;
use kvm_bindings::*;
use kvm_ioctls::{Kvm, VcpuFd, VmFd};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::UnboundedSender;

pub const ARCHITECTURE: crate::proto::saved::Architecture =
    crate::proto::saved::Architecture::Arm64;
const RAM: u64 = 0x4000_0000;
pub const COMEBACK: u64 = RAM;
pub const GENERATION: u64 = RAM + 4096;
const DTB: u64 = RAM + 0x10000;
const KERNEL: u64 = RAM + (2 << 20);
const DIST: u64 = 0x0800_0000;
const ITS: u64 = 0x0808_0000;
const REDIST: u64 = 0x0a00_0000;
const SERIAL: u64 = 0x0900_0000;
const ECAM: u64 = 0x1000_0000;
const MMIO: u64 = 0x2000_0000;
const MMIO_SIZE: u64 = 0x1000_0000;
pub const HOTPLUG: u64 = 0x0901_0000;
pub const PROCESSORS: u64 = 0x0902_0000;
pub const SERIAL_INTERRUPT: u32 = 1;
// The FDT numbers SPIs from zero. KVM_IRQ_LINE takes the interrupt
// type and the absolute GIC INTID. IRQFD routes use unencoded GSIs.
const EVENT_SPI: u32 = 2;
pub const EVENT_INTERRUPT: u32 =
    (KVM_ARM_IRQ_TYPE_SPI << KVM_ARM_IRQ_TYPE_SHIFT) | (32 + EVENT_SPI);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stretch {
    pub at: u64,
    pub size: u64,
    pub offset: u64,
}
pub fn ram(size: u64) -> Vec<Stretch> {
    vec![Stretch {
        at: RAM,
        size,
        offset: 0,
    }]
}
pub fn growth(size: u64) -> u64 {
    (RAM + size).next_multiple_of(1 << 30)
}
pub fn assets(size: u64, room: Room) -> u64 {
    growth(size) + room.memory
}
pub fn windows(_: u64, _: Room) -> Vec<(u64, u64)> {
    vec![(MMIO, MMIO_SIZE)]
}
pub fn bars() -> u64 {
    MMIO
}
pub fn host_bridge(_: &Boot) -> Option<pci::Identity> {
    None
}
pub fn firmware_devices(_: &mut Bus, _: &Boot) {}

// The ARM timer lives in the vCPU. There is no indexed CMOS clock on this board.
#[derive(Default)]
pub struct Clock {}
impl Clock {
    pub fn index(&self) -> u8 {
        0
    }
    pub fn set_index(&mut self, _: u8) {}
}
pub fn devices(
    _: &mut Bus,
    memory: &mut Bus,
    windows: &[(u64, u64)],
    serial: Shared,
    root: &Arc<Mutex<Root>>,
    _: Arc<Mutex<Clock>>,
    _: &UnboundedSender<Ending>,
) {
    memory.insert(SERIAL, 8, serial);
    let (ecam, _) = pci::devices(root);
    memory.insert(ECAM, 1 << 20, ecam);
    for &(base, len) in windows {
        memory.insert(
            base,
            len,
            shared(Window {
                root: root.clone(),
                base,
            }),
        );
    }
}
pub fn tell(_: &VmFd, hotplug: &Hotplug, _: &Boot) -> anyhow::Result<()> {
    hotplug.raise(Event::Generation)?;
    Ok(())
}
pub fn tell_module(vm: &VmFd) -> anyhow::Result<()> {
    vm.set_irq_line(EVENT_INTERRUPT, true)?;
    vm.set_irq_line(EVENT_INTERRUPT, false)?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entry {
    Kernel(u64),
    Later,
}
pub fn initialize(vm: &VmFd, cpus: &[VcpuFd]) -> anyhow::Result<()> {
    ensure!(
        u8::try_from(cpus.len()).is_ok(),
        "ARM guest exceeds 255 vCPUs"
    );
    let mut target = kvm_vcpu_init::default();
    vm.get_preferred_target(&mut target)?;
    target.features[0] |= 1 << KVM_ARM_VCPU_PSCI_0_2;
    for (i, cpu) in cpus.iter().enumerate() {
        if i != 0 {
            target.features[0] |= 1 << KVM_ARM_VCPU_POWER_OFF;
        }
        cpu.vcpu_init(&target)?;
    }
    Ok(())
}
pub fn processor(_: &Kvm, cpu: &VcpuFd, id: u8, _: u8, entry: Entry) -> anyhow::Result<()> {
    if id == 0
        && let Entry::Kernel(pc) = entry
    {
        // Offsets in 32-bit words within struct kvm_regs. x0 holds the FDT,
        // x1..x3 are reserved. Enter EL1h with DAIF masked.
        for (word, value) in [(0, DTB), (2, 0), (4, 0), (6, 0), (64, pc), (66, 0x3c5)] {
            cpu.set_one_reg(
                KVM_REG_ARM64 | KVM_REG_SIZE_U64 | u64::from(KVM_REG_ARM_CORE) | word,
                &value.to_le_bytes(),
            )?;
        }
    }
    Ok(())
}
pub fn processor_as(
    cpu: &VcpuFd,
    _: &crate::proto::saved::Processor,
    id: u8,
    _: u8,
) -> anyhow::Result<()> {
    // KVM initialized every secondary as powered off. A CPU absent from
    // the snapshot stays there until the guest issues PSCI CPU_ON.
    ensure!(
        id != 0 && cpu.get_mp_state()?.mp_state == KVM_MP_STATE_STOPPED,
        "absent processor {id} is not powered off"
    );
    Ok(())
}
