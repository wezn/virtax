mod acpi;
mod boot;
mod cpu;
mod firmware;
mod layout;
mod legacy;
mod shown;
#[path = "../smbios.rs"]
mod smbios;
mod state;

use std::sync::{Arc, Mutex};

use kvm_bindings::kvm_msi;
use kvm_ioctls::{Kvm, VcpuFd, VmFd};
use tokio::sync::mpsc::UnboundedSender;
use vm_memory::GuestMemoryMmap;

pub use layout::{COMEBACK, GENERATION, Stretch, ram};
pub use legacy::Clock;
pub use shown::{NotShown, Shown};
pub use state::{
    Host, processor_as, restore_chips, restore_processor, save_chips, save_processor, shown_here,
    shown_saved,
};

pub const ARCHITECTURE: crate::proto::saved::Architecture =
    crate::proto::saved::Architecture::X8664;

use crate::fitting::Boot;
use crate::vm::bus::{Bus, Shared, shared};
use crate::vm::hotplug::{Event, Hotplug};
use crate::vm::pci::{self, Root, Window};
use crate::vm::{Ending, Room};

pub const SERIAL_INTERRUPT: u32 = layout::SERIAL_IRQ;
pub const EVENT_INTERRUPT: u32 = layout::EVENT_IRQ;
pub const HOTPLUG: u64 = layout::HOTPLUG;
pub const PROCESSORS: u64 = layout::PROCESSORS;

pub fn create(vm: &VmFd) -> anyhow::Result<()> {
    vm.set_tss_address(0xfffb_d000)?;
    vm.create_irq_chip()?;
    Ok(())
}

const FIRST_PROCESSOR: u32 = layout::LAPIC as u32;
const NMI: u32 = 0b100 << 8;

pub fn tell(vm: &VmFd, hotplug: &Hotplug, how: &Boot) -> anyhow::Result<()> {
    hotplug.raise(Event::Generation)?;
    if let Boot::Kernel { .. } = how {
        tell_module(vm)?;
    }
    Ok(())
}

pub fn tell_module(vm: &VmFd) -> anyhow::Result<()> {
    vm.signal_msi(kvm_msi {
        address_lo: FIRST_PROCESSOR,
        data: NMI,
        ..Default::default()
    })?;
    Ok(())
}

pub fn windows(size: u64, room: Room) -> Vec<(u64, u64)> {
    let below = layout::above(size) - layout::top(size);
    [
        (layout::MMIO32, layout::MMIO32_SIZE),
        (layout::top(size), below),
        (layout::mmio64(size, room.memory), layout::MMIO64_SIZE),
    ]
    .into_iter()
    .filter(|(_, length)| *length > 0)
    .collect()
}

pub fn host_bridge(how: &Boot) -> Option<pci::Identity> {
    match how {
        Boot::Kernel { .. } => None,
        Boot::Firmware { .. } => Some(pci::Identity {
            vendor: HOST_BRIDGE_VENDOR,
            device: HOST_BRIDGE_DEVICE,
            revision: 0,
            class: HOST_BRIDGE_CLASS,
            subsystem_vendor: 0,
            subsystem: 0,
        }),
    }
}

const HOST_BRIDGE_VENDOR: u16 = 0x8086;
const HOST_BRIDGE_DEVICE: u16 = 0x0d57;
const HOST_BRIDGE_CLASS: u32 = 0x06_0000;

pub fn assets(size: u64, room: Room) -> u64 {
    layout::assets(size, room.memory)
}

pub fn growth(size: u64) -> u64 {
    layout::above(size)
}

pub fn bars() -> u64 {
    layout::MMIO32
}

pub fn devices(
    ports: &mut Bus,
    memory: &mut Bus,
    windows: &[(u64, u64)],
    serial: Shared,
    root: &Arc<Mutex<Root>>,
    clock: Arc<Mutex<Clock>>,
    endings: &UnboundedSender<Ending>,
) {
    ports.insert(u64::from(layout::SERIAL), 8, serial);
    ports.insert(
        u64::from(layout::I8042),
        5,
        shared(legacy::Keyboard::new(endings.clone())),
    );
    ports.insert(
        u64::from(layout::POWER),
        3,
        shared(legacy::Power::new(endings.clone())),
    );
    ports.insert(u64::from(layout::CLOCK), 2, clock);
    let (ecam, configuration) = pci::devices(root);
    ports.insert(u64::from(layout::PCI_PORTS), 8, configuration);
    memory.insert(layout::ECAM, layout::ECAM_SIZE, ecam);
    for (base, length) in windows.iter().copied() {
        memory.insert(
            base,
            length,
            shared(Window {
                root: root.clone(),
                base,
            }),
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entry {
    Kernel(u64),
    Firmware(u64),
    Later,
}

pub fn firmware_devices(ports: &mut Bus, how: &Boot) {
    if let Boot::Firmware { .. } = how {
        ports.insert(
            u64::from(layout::ACPI_TIMER),
            4,
            shared(legacy::AcpiTimer::default()),
        );
    }
}

pub fn boot(
    memory: &GuestMemoryMmap,
    size: u64,
    cpus: u8,
    room: Room,
    how: &Boot,
    machine: &str,
) -> anyhow::Result<Entry> {
    let timer = match how {
        Boot::Kernel { .. } => None,
        Boot::Firmware { .. } => Some(layout::ACPI_TIMER),
    };
    acpi::write(memory, size, cpus, room, timer)?;
    match how {
        Boot::Kernel {
            kernel,
            command_line,
            initramfs,
        } => {
            let entry = boot::load(
                memory,
                size,
                &boot::Kernel {
                    kernel,
                    command_line,
                    initramfs: initramfs.as_ref(),
                },
            )?;
            cpu::long_mode(memory)?;
            Ok(Entry::Kernel(entry))
        }
        Boot::Firmware { firmware } => {
            let entry = firmware::load(memory, size, firmware)?;
            smbios::write(memory, machine)?;
            cpu::protected_mode(memory)?;
            Ok(Entry::Firmware(entry))
        }
    }
}

pub fn processor(kvm: &Kvm, vcpu: &VcpuFd, id: u8, count: u8, entry: Entry) -> anyhow::Result<()> {
    vcpu.set_cpuid2(&cpu::cpuid(kvm, u32::from(id), u32::from(count))?)?;
    cpu::msrs(vcpu)?;
    match entry {
        Entry::Kernel(entry) => cpu::registers(vcpu, entry)?,
        Entry::Firmware(entry) if id == 0 => cpu::pvh_registers(vcpu, entry)?,
        Entry::Firmware(_) | Entry::Later => {}
    }
    cpu::local_interrupts(vcpu)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_that_ends_between_two_gib_is_followed_by_a_window() {
        assert_eq!(windows(1 << 30, Room::none(1)).len(), 2);
        let size = (7 << 29) + (1 << 28);
        let top = layout::HIGH + size - layout::LOW_END;
        assert!(windows(size, Room::none(1)).contains(&(top, layout::above(size) - top)));
    }
}
