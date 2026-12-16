use crate::vm::arch::acpi::{OEM, REVISION, TABLE, bytes, events, revise, slots};
use acpi_tables::Aml;
use acpi_tables::aml::{
    self, AddressSpace, AddressSpaceCacheable, EISAName, IO, Interrupt, Memory32Fixed, Name,
    Package, ResourceTemplate,
};
use acpi_tables::fadt::{FADTBuilder, Flags};
use acpi_tables::gas::{AccessSize, AddressSpace as Space, GAS};
use acpi_tables::madt::{
    EnabledStatus, IoApic, LocalInterruptController, MADT, ProcessorLocalApic,
};
use acpi_tables::mcfg::MCFG;
use acpi_tables::rsdp::Rsdp;
use acpi_tables::sdt::Sdt;
use acpi_tables::xsdt::XSDT;
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

use super::layout;
use super::legacy::{RESET, RESET_VALUE, SLEEP_CONTROL, SLEEP_STATUS, SLEEP_TYPE_OFF};
use crate::vm::Room;

const MADT_REVISION: u8 = 5;

fn local_apic(id: u8, flags: u8) -> Vec<u8> {
    vec![0, 8, id, id, flags, 0, 0, 0]
}

fn dsdt(size: u64, room: Room) -> Vec<u8> {
    let mmio64 = layout::mmio64(size, room.memory);
    let buses = AddressSpace::new_bus_number(0u16, 0u16);
    let low = AddressSpace::new_memory(
        AddressSpaceCacheable::NotCacheable,
        true,
        layout::MMIO32 as u32,
        (layout::MMIO32 + layout::MMIO32_SIZE - 1) as u32,
        None,
    );
    let high = AddressSpace::new_memory(
        AddressSpaceCacheable::NotCacheable,
        true,
        mmio64,
        mmio64 + layout::MMIO64_SIZE - 1,
        None,
    );
    let pci_resources = ResourceTemplate::new(vec![&buses, &low, &high]);
    let pci_hid = EISAName::new("PNP0A08");
    let pci_cid = EISAName::new("PNP0A03");
    let pci_names = [
        Name::new("_HID".into(), &pci_hid),
        Name::new("_CID".into(), &pci_cid),
        Name::new("_ADR".into(), &0u32),
        Name::new("_SEG".into(), &0u32),
        Name::new("_UID".into(), &0u32),
        Name::new("_BBN".into(), &0u32),
        Name::new("_CRS".into(), &pci_resources),
    ];
    let slots = slots(layout::HOTPLUG);
    let mut pci_children: Vec<&dyn Aml> = pci_names.iter().map(|name| name as &dyn Aml).collect();
    pci_children.push(&slots);
    let pci = aml::Device::new("_SB_.PCI0".into(), pci_children);

    let serial_ports = IO::new(layout::SERIAL, layout::SERIAL, 1, 8);
    let serial_interrupt = Interrupt::new(true, true, false, false, layout::SERIAL_IRQ);
    let serial_resources = ResourceTemplate::new(vec![&serial_ports, &serial_interrupt]);
    let serial_hid = EISAName::new("PNP0501");
    let serial_names = [
        Name::new("_HID".into(), &serial_hid),
        Name::new("_UID".into(), &0u32),
        Name::new("_CRS".into(), &serial_resources),
    ];
    let serial = aml::Device::new(
        "_SB_.COM1".into(),
        serial_names.iter().map(|name| name as &dyn Aml).collect(),
    );

    let ecam = Memory32Fixed::new(false, layout::ECAM as u32, layout::ECAM_SIZE as u32);
    let hotplug_registers =
        Memory32Fixed::new(true, layout::HOTPLUG as u32, layout::HOTPLUG_SIZE as u32);
    let processor_registers = Memory32Fixed::new(
        true,
        layout::PROCESSORS as u32,
        layout::PROCESSORS_SIZE as u32,
    );
    let reserved_resources =
        ResourceTemplate::new(vec![&ecam, &hotplug_registers, &processor_registers]);
    let reserved_hid = EISAName::new("PNP0C02");
    let reserved_names = [
        Name::new("_HID".into(), &reserved_hid),
        Name::new("_UID".into(), &1u32),
        Name::new("_CRS".into(), &reserved_resources),
    ];
    let reserved = aml::Device::new(
        "_SB_.MRES".into(),
        reserved_names.iter().map(|name| name as &dyn Aml).collect(),
    );

    let sleep = Package::new(vec![&SLEEP_TYPE_OFF, &0u8, &0u8, &0u8]);
    let off = Name::new("_S5_".into(), &sleep);
    let mut body = Vec::new();
    for item in [&off as &dyn Aml, &pci, &serial, &reserved] {
        item.to_aml_bytes(&mut body);
    }
    body.extend(events(
        room,
        layout::GENERATION,
        layout::EVENT_IRQ,
        layout::PROCESSORS,
        |id| local_apic(id, 1),
    ));
    let mut table = Sdt::new(*b"DSDT", 36, 6, OEM, TABLE, REVISION);
    table.append_slice(&body);
    table.as_slice().to_vec()
}

fn fadt(dsdt: u64, timer: Option<u16>) -> Vec<u8> {
    let port = |address: u16| {
        GAS::new(
            Space::SystemIo,
            8,
            0,
            AccessSize::ByteAccess,
            u64::from(address),
        )
    };
    let mut builder = FADTBuilder::new(OEM, TABLE, REVISION)
        .dsdt_64(dsdt)
        .flag(Flags::HwReducedAcpi)
        .flag(Flags::ResetRegSup)
        .flag(Flags::PwrButton)
        .flag(Flags::SlpButton);
    builder.reset_reg = port(layout::POWER + RESET);
    builder.reset_value = RESET_VALUE;
    builder.sleep_control_reg = port(layout::POWER + SLEEP_CONTROL);
    builder.sleep_status_reg = port(layout::POWER + SLEEP_STATUS);
    builder.hypervisor_vendor_identity = u64::from_le_bytes(*b"VIRTAX\0\0").into();
    if let Some(timer) = timer {
        builder.pm_tmr_blk = u32::from(timer).into();
        builder.pm_tmr_len = 4;
        builder.x_pm_tmr_blk = GAS::new(
            Space::SystemIo,
            32,
            0,
            AccessSize::DwordAccess,
            u64::from(timer),
        );
    }
    bytes(&builder.finalize())
}

fn madt(cpus: u8, room: Room) -> Vec<u8> {
    let mut table = MADT::new(
        OEM,
        TABLE,
        REVISION,
        LocalInterruptController::Address(layout::LAPIC as u32),
    );
    for id in 0..room.cpus.max(cpus) {
        let status = if id < cpus {
            EnabledStatus::Enabled
        } else {
            EnabledStatus::DisabledOnlineCapable
        };
        table.add_structure(ProcessorLocalApic::new(id, id, status));
    }
    table.add_structure(IoApic::new(0, layout::IOAPIC as u32, 0));
    let mut table = bytes(&table);
    revise(&mut table, MADT_REVISION);
    table
}

fn mcfg() -> Vec<u8> {
    let mut table = MCFG::new(OEM, TABLE, REVISION);
    table.add_ecam(layout::ECAM, 0, 0, 0);
    bytes(&table)
}

pub fn write(
    memory: &GuestMemoryMmap,
    size: u64,
    cpus: u8,
    room: Room,
    timer: Option<u16>,
) -> anyhow::Result<()> {
    let mut at = layout::ACPI + 0x100;
    let mut place = |table: Vec<u8>| -> anyhow::Result<u64> {
        let here = at;
        anyhow::ensure!(
            here + table.len() as u64 <= layout::ACPI_END,
            "the ACPI tables do not fit below 1 MiB"
        );
        memory.write_slice(&table, GuestAddress(here))?;
        at = (here + table.len() as u64).next_multiple_of(16);
        Ok(here)
    };
    let dsdt = place(dsdt(size, room))?;
    let fadt = place(fadt(dsdt, timer))?;
    let madt = place(madt(cpus, room))?;
    let mcfg = place(mcfg())?;
    let mut xsdt = XSDT::new(OEM, TABLE, REVISION);
    for entry in [fadt, madt, mcfg] {
        xsdt.add_entry(entry);
    }
    let xsdt = place(bytes(&xsdt))?;
    memory.write_slice(&bytes(&Rsdp::new(OEM, xsdt)), GuestAddress(layout::ACPI))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn has(table: &[u8], name: &[u8]) -> bool {
        table.windows(name.len()).any(|window| window == name)
    }

    #[test]
    fn only_a_machine_with_the_acpi_timer_names_it() {
        const PM_TMR_BLK: usize = 76;
        const PM_TMR_LEN: usize = 91;
        let without = fadt(0x1000, None);
        assert_eq!(&without[PM_TMR_BLK..PM_TMR_BLK + 4], &[0; 4]);
        assert_eq!(without[PM_TMR_LEN], 0);
        let with = fadt(0x1000, Some(0x608));
        assert_eq!(&with[PM_TMR_BLK..PM_TMR_BLK + 4], &0x608u32.to_le_bytes());
        assert_eq!(with[PM_TMR_LEN], 4);
        assert_eq!(with.len(), without.len());
    }

    #[test]
    fn every_slot_can_be_plugged_and_ejected() {
        let table = dsdt(1 << 30, Room::none(2));
        for name in [
            &b"PCST"[..],
            b"PCIU",
            b"PCID",
            b"B0EJ",
            b"EVTS",
            b"PCNT",
            b"_EJ0",
            b"S001",
            b"S01F",
        ] {
            assert!(
                has(&table, name),
                "the DSDT lacks {}",
                String::from_utf8_lossy(name)
            );
        }
        assert!(!has(&table, b"S020"));
    }

    #[test]
    fn every_processor_up_to_the_most_has_a_device_and_answers_the_scan() {
        let table = dsdt(1 << 30, Room::none(4));
        for name in [
            &b"CPUS"[..],
            b"ACPI0010",
            b"ACPI0007",
            b"PRST",
            b"CSCN",
            b"C000",
            b"C003",
            b"P003",
            b"_MAT",
        ] {
            assert!(
                has(&table, name),
                "the DSDT lacks {}",
                String::from_utf8_lossy(name)
            );
        }
        assert!(!has(&table, b"C004"));
    }

    #[test]
    fn processors_beyond_those_running_are_online_capable_in_a_revised_madt() {
        let table = madt(2, Room::none(4));
        assert_eq!(table[8], MADT_REVISION);
        assert_eq!(
            table.iter().fold(0u8, |sum, byte| sum.wrapping_add(*byte)),
            0
        );
        let flags: Vec<u8> = table[44..]
            .chunks(8)
            .take_while(|entry| entry[0] == 0)
            .map(|entry| entry[4])
            .collect();
        assert_eq!(flags, [1, 1, 2, 2]);
    }

    #[test]
    fn the_tables_of_the_most_processors_fit_below_the_smbios_tables() {
        let memory = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 1 << 20)]).unwrap();
        write(&memory, 1 << 20, 255, Room::none(255), None).unwrap();
    }
}
