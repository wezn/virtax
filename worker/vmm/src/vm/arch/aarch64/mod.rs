//! Direct Linux boot on the KVM ARM virtual platform. PCI devices are the
//! regular Virtax transports. The interrupt controller uses an ITS for MSI-X.
mod acpi;
pub mod affinity;
mod boot;
mod flash;
mod fw_cfg;
#[path = "../smbios.rs"]
mod smbios;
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
// ArmVirt reads its FDT from RAM, where a directly booted kernel has
// the comeback page. Keep the firmware generation ID clear of that FDT.
pub const FIRMWARE_GENERATION: u64 = RAM + 0xf000;
const DTB: u64 = RAM + 0x10000;
const KERNEL: u64 = RAM + (2 << 20);
const DIST: u64 = 0x0800_0000;
const ITS: u64 = 0x0808_0000;
const REDIST: u64 = 0x0a00_0000;
const SERIAL: u64 = 0x0900_0000;
const RTC: u64 = 0x0903_0000;
const ECAM: u64 = 0x1000_0000;
const MMIO: u64 = 0x2000_0000;
const MMIO_SIZE: u64 = 0x1000_0000;
pub const HOTPLUG: u64 = 0x0901_0000;
pub const PROCESSORS: u64 = 0x0902_0000;
pub const SERIAL_INTERRUPT: u32 = 1;
// The FDT numbers SPIs from zero. KVM_IRQ_LINE takes the interrupt
// type and the absolute GIC INTID. IRQFD routes use unencoded GSIs.
const EVENT_SPI: u32 = 2;
const GENID_SPI: u32 = 4;
pub const EVENT_INTERRUPT: u32 =
    (KVM_ARM_IRQ_TYPE_SPI << KVM_ARM_IRQ_TYPE_SHIFT) | (32 + EVENT_SPI);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stretch {
    pub at: u64,
    pub size: u64,
    pub offset: u64,
}
/// Kvm::create_vm selects the host's IPA width, or the 40-bit KVM
/// default when the capability is absent. Reserve the entire hotplug
/// window and any DAX mapping before sizing memory or creating vCPUs.
pub fn check_memory(bits: i32, size: u64, more: u64, assets: u64) -> anyhow::Result<()> {
    let bits = if bits == 0 { 40 } else { bits };
    ensure!((32..64).contains(&bits), "invalid ARM IPA width {bits}");
    let limit = 1u64 << bits;
    ensure!(
        size >= KERNEL - RAM && size <= limit - RAM,
        "ARM guest RAM does not fit the {bits}-bit address space"
    );
    let available = limit - growth(size);
    ensure!(
        more <= available && assets <= available - more,
        "ARM memory growth and assets do not fit the {bits}-bit address space"
    );
    Ok(())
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
    memory.insert(SERIAL, 0x1000, serial);
    memory.insert(RTC, 0x1000, shared(Pl031));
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
pub fn tell(vm: &VmFd, hotplug: &Hotplug, _boot: &Boot) -> anyhow::Result<()> {
    let genid = (KVM_ARM_IRQ_TYPE_SPI << KVM_ARM_IRQ_TYPE_SHIFT) | (32 + GENID_SPI);
    vm.set_irq_line(genid, true)?;
    vm.set_irq_line(genid, false)?;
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
    Firmware,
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
// Linux synchronizes the instruction cache before executing DAX pages.
// KVM reports some cache maintenance operations on read-only memslots as
// data aborts without an instruction syndrome (otherwise KVM_RUN fails
// with ENOSYS). Keep the memslot read-only throughout.
pub fn enable_cache_exits(vm: &VmFd) -> anyhow::Result<()> {
    vm.enable_cap(&kvm_enable_cap {
        cap: KVM_CAP_ARM_NISV_TO_USER,
        ..Default::default()
    })?;
    Ok(())
}

pub fn cache_exit(cpu: &mut VcpuFd, assets: &std::ops::Range<u64>) -> anyhow::Result<()> {
    let run = cpu.get_kvm_run();
    ensure!(run.exit_reason == KVM_EXIT_ARM_NISV, "not an NISV exit");
    // SAFETY: the exit reason selects arm_nisv in kvm_run's union.
    let abort = unsafe { run.__bindgen_anon_1.arm_nisv };
    const CM: u64 = 1 << 8;
    ensure!(
        abort.esr_iss & CM != 0 && assets.contains(&abort.fault_ipa),
        "unsupported NISV syndrome {:#x} at {:#x}",
        abort.esr_iss,
        abort.fault_ipa
    );
    // The guest cannot dirty these pages. Stage two synchronizes the
    // instruction cache on an executable mapping. Complete just this
    // AArch64 cache operation, never an unknown load or store.
    let core = KVM_REG_ARM64 | KVM_REG_SIZE_U64 | u64::from(KVM_REG_ARM_CORE);
    let mut state = [0; 8];
    cpu.get_one_reg(core | 66, &mut state)?;
    ensure!(
        u64::from_le_bytes(state) & (1 << 4) == 0,
        "not in AArch64 state"
    );
    cpu.get_one_reg(core | 64, &mut state)?;
    let next = u64::from_le_bytes(state).wrapping_add(4);
    cpu.set_one_reg(core | 64, &next.to_le_bytes())?;
    Ok(())
}
pub fn processor(_: &Kvm, cpu: &VcpuFd, id: u8, _: u8, entry: Entry) -> anyhow::Result<()> {
    if id == 0 {
        let (pc, x0) = match entry {
            Entry::Kernel(pc) => (pc, DTB),
            Entry::Firmware => (0, 0),
            Entry::Later => return Ok(()),
        };
        // Offsets in 32-bit words within struct kvm_regs. x0 holds the FDT,
        // x1..x3 are reserved. Enter EL1h with DAIF masked.
        for (word, value) in [(0, x0), (2, 0), (4, 0), (6, 0), (64, pc), (66, 0x3c5)] {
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

// ArmVirt uses an AMBA real-time clock during DXE. Writes from a guest
// never change the host wall clock.
struct Pl031;
impl crate::vm::bus::Device for Pl031 {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        use std::time::{SystemTime, UNIX_EPOCH};
        let value = match offset {
            0 => SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            0xc => 1,
            0xfe0..=0xfff => {
                [0x31, 0x10, 4, 0, 0x0d, 0xf0, 5, 0xb1][((offset - 0xfe0) / 4) as usize]
            }
            _ => 0,
        };
        crate::vm::bus::write_le(data, value);
    }
    fn write(&mut self, _: u64, _: &[u8]) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_follows_the_kvm_address_space() {
        assert!(check_memory(0, 256 << 30, 0, 0).is_ok());
        assert!(check_memory(40, (1 << 40) - RAM, 0, 0).is_ok());
        assert!(check_memory(40, (1 << 40) - RAM + 4096, 0, 0).is_err());
        assert!(check_memory(48, 1 << 40, 1 << 40, 1 << 30).is_ok());
        assert!(check_memory(0, 0, 0, 0).is_err());
        assert!(check_memory(48, u64::MAX, 0, 0).is_err());
        assert!(check_memory(64, 1 << 30, 0, 0).is_err());
    }

    #[test]
    fn memory_accounts_for_alignment_hotplug_and_assets() {
        // In a 32-bit IPA space, 96 MiB at 1 GiB leaves 2 GiB after
        // aligning the growth area up to the next GiB.
        let size = 96 << 20;
        assert!(check_memory(32, size, 1 << 30, 1 << 30).is_ok());
        assert!(check_memory(32, size, 1 << 30, (1 << 30) + 4096).is_err());
        assert!(check_memory(32, size, u64::MAX, 4096).is_err());
        assert!(check_memory(32, size, 4096, u64::MAX).is_err());
    }
}
