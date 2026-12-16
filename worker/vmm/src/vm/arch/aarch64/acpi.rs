//! Tables consumed by ArmVirt's ACPI platform driver. The firmware still
//! discovers the board through the FDT. Linux uses these tables once UEFI
//! has installed them, including the same GED protocol as an x86 guest.
use super::{
    DIST, ECAM, EVENT_SPI, FIRMWARE_GENERATION, HOTPLUG, ITS, MMIO, MMIO_SIZE, PROCESSORS, REDIST,
    SERIAL, SERIAL_INTERRUPT, boot::mpidr,
};
use crate::vm::Room;
use crate::vm::arch::acpi::{OEM, REVISION, TABLE, bytes, events, revise, slots};
use acpi_tables::Aml;
use acpi_tables::aml::{
    self, AddressSpace, AddressSpaceCacheable, EISAName, Interrupt, Memory32Fixed, Name,
    ResourceTemplate,
};
use acpi_tables::fadt::{FADTBuilder, Flags};
use acpi_tables::madt::{
    EnabledStatus, GicIts, GicVersion, Gicc, Gicd, Gicr, LocalInterruptController, MADT,
};
use acpi_tables::mcfg::MCFG;
use acpi_tables::sdt::Sdt;
use acpi_tables::xsdt::XSDT;

const UART_IRQ: u32 = 32 + SERIAL_INTERRUPT;
const EVENT_IRQ: u32 = 32 + EVENT_SPI;

fn gicc(id: u8, status: EnabledStatus) -> Gicc {
    Gicc::new(status)
        .acpi_processor_uid(u32::from(id))
        .mpidr(u64::from(mpidr(id)))
}

fn madt(online: u8, cpus: u8) -> Vec<u8> {
    let mut table = MADT::new(OEM, TABLE, REVISION, LocalInterruptController::Address(0));
    for id in 0..cpus {
        let status = if id < online {
            EnabledStatus::Enabled
        } else {
            EnabledStatus::DisabledOnlineCapable
        };
        table.add_structure(gicc(id, status));
    }
    table.add_structure(Gicd::new(0, DIST, GicVersion::GICv3));
    table.add_structure(Gicr::new(REDIST, u32::from(cpus) * 0x20000));
    table.add_structure(GicIts::new(0, ITS));
    let mut data = bytes(&table);
    // acpi_tables starts at revision 1. These GICC entries include TRBE.
    revise(&mut data, 6);
    data
}

fn dsdt(cpus: u8) -> Vec<u8> {
    let mut body = Vec::new();
    let buses = AddressSpace::new_bus_number(0u16, 0u16);
    let low = AddressSpace::new_memory(
        AddressSpaceCacheable::NotCacheable,
        true,
        MMIO as u32,
        (MMIO + MMIO_SIZE - 1) as u32,
        None,
    );
    let resources = ResourceTemplate::new(vec![&buses, &low]);
    let hid = EISAName::new("PNP0A08");
    let cid = EISAName::new("PNP0A03");
    let hotplug = slots(HOTPLUG);
    aml::Device::new(
        "_SB_.PCI0".into(),
        vec![
            &Name::new("_HID".into(), &hid),
            &Name::new("_CID".into(), &cid),
            &Name::new("_SEG".into(), &0u32),
            &Name::new("_UID".into(), &0u32),
            &Name::new("_BBN".into(), &0u32),
            &Name::new("_CCA".into(), &1u32),
            &Name::new("_CRS".into(), &resources),
            &hotplug,
        ],
    )
    .to_aml_bytes(&mut body);
    let ecam = Memory32Fixed::new(false, ECAM as u32, 1 << 20);
    let changes = Memory32Fixed::new(true, HOTPLUG as u32, crate::vm::hotplug::SIZE as u32);
    let processors =
        Memory32Fixed::new(true, PROCESSORS as u32, crate::vm::processors::SIZE as u32);
    let reserved = ResourceTemplate::new(vec![&ecam, &changes, &processors]);
    aml::Device::new(
        "_SB_.MRES".into(),
        vec![
            &Name::new("_HID".into(), &EISAName::new("PNP0C02")),
            &Name::new("_UID".into(), &1u32),
            &Name::new("_CRS".into(), &reserved),
        ],
    )
    .to_aml_bytes(&mut body);
    let uart: aml::AmlStr = "ARMH0011";
    let regs = Memory32Fixed::new(true, SERIAL as u32, 4096);
    let irq = Interrupt::new(true, true, false, false, UART_IRQ);
    let serial = ResourceTemplate::new(vec![&regs, &irq]);
    aml::Device::new(
        "_SB_.COM0".into(),
        vec![
            &Name::new("_HID".into(), &uart),
            &Name::new("_UID".into(), &0u32),
            &Name::new("_CRS".into(), &serial),
        ],
    )
    .to_aml_bytes(&mut body);
    body.extend(events(
        Room::none(cpus),
        FIRMWARE_GENERATION,
        EVENT_IRQ,
        PROCESSORS,
        |id| bytes(&gicc(id, EnabledStatus::Enabled)),
    ));
    let mut table = Sdt::new(*b"DSDT", 36, 6, OEM, TABLE, REVISION);
    table.append_slice(&body);
    bytes(&table)
}

fn fadt() -> Vec<u8> {
    let mut builder = FADTBuilder::new(OEM, TABLE, REVISION)
        .dsdt_64(0)
        .flag(Flags::HwReducedAcpi)
        .flag(Flags::PwrButton)
        .flag(Flags::SlpButton);
    // PSCI via HVC supplies CPU on/off, system reset and power off.
    builder.arm_boot_arch = 3u16.into();
    builder.hypervisor_vendor_identity = u64::from_le_bytes(*b"VIRTAX\0\0").into();
    bytes(&builder.finalize())
}

fn spcr() -> Vec<u8> {
    let mut s = Sdt::new(*b"SPCR", 80, 2, OEM, TABLE, REVISION);
    s.write_u8(36, 3); // ARM PL011
    s.write_u8(41, 32);
    s.write_u8(43, 3); // dword MMIO
    s.write_u64(44, SERIAL);
    s.write_u8(52, 1 << 3); // GIC
    s.write_u32(54, UART_IRQ);
    s.write_u8(58, 7); // 115200 baud
    s.write_u8(60, 1); // one stop bit
    s.write_u32(64, u32::MAX); // no PCI vendor or device
    bytes(&s)
}

fn gtdt() -> Vec<u8> {
    let mut t = Sdt::new(*b"GTDT", 96, 2, OEM, TABLE, REVISION);
    t.write_u64(36, u64::MAX);
    // The same per-CPU timer interrupts as in the device tree.
    for (offset, irq) in [(48, 29), (56, 30), (64, 27), (72, 26)] {
        t.write_u32(offset, irq);
        t.write_u32(offset + 4, 4); // always on, active high, level
    }
    t.write_u64(80, u64::MAX);
    bytes(&t)
}

fn iort() -> Vec<u8> {
    // One PCI root complex on segment 0. All 256 requester IDs on bus
    // zero map one-to-one to device IDs in the GIC ITS group at byte 48.
    let mut t = Sdt::new(*b"IORT", 128, 0, OEM, TABLE, REVISION);
    t.write_u32(36, 2);
    t.write_u32(40, 48);
    t.write_u16(49, 24); // ITS group, type 0, one ITS with ID 0
    t.write_u32(64, 1);
    t.write_u8(72, 2); // PCI root complex
    t.write_u16(73, 56);
    t.write_u8(75, 1);
    t.write_u32(80, 1);
    t.write_u32(84, 36);
    t.write_u32(88, 1); // cache coherent
    t.write_u8(104, 48); // DMA address width
    t.write_u32(112, 255); // number of IDs minus one
    t.write_u32(120, 48);
    bytes(&t)
}

pub const TABLES: &str = "etc/acpi/tables";

// ArmVirt's table loader uses 128-byte records. It allocates the blob,
// relocates the table references, then installs the tables they point to.
// Each relocated table needs a fresh checksum including its new pointers.
#[derive(Default)]
struct Loader(Vec<u8>);

impl Loader {
    fn command(&mut self, kind: u32) -> &mut [u8] {
        let n = self.0.len();
        self.0.resize(n + 128, 0);
        let cmd = &mut self.0[n..];
        cmd[..4].copy_from_slice(&kind.to_le_bytes());
        cmd[4..4 + TABLES.len()].copy_from_slice(TABLES.as_bytes());
        cmd
    }

    fn allocate(&mut self) {
        let cmd = self.command(1);
        cmd[60..64].copy_from_slice(&64u32.to_le_bytes());
        cmd[64] = 1; // high memory
    }

    fn pointer(&mut self, at: usize) {
        let cmd = self.command(2);
        cmd[60..60 + TABLES.len()].copy_from_slice(TABLES.as_bytes());
        cmd[116..120].copy_from_slice(&(at as u32).to_le_bytes());
        cmd[120] = 8;
    }

    fn checksum(&mut self, tables: &mut [u8], start: usize) {
        let cmd = self.command(3);
        let result = start + 9;
        tables[result] = 0;
        cmd[60..64].copy_from_slice(&(result as u32).to_le_bytes());
        cmd[64..68].copy_from_slice(&(start as u32).to_le_bytes());
        cmd[68..72].copy_from_slice(&tables[start + 4..start + 8]);
    }
}

pub fn files(online: u8, cpus: u8) -> [(&'static str, Vec<u8>); 2] {
    let mut loader = Loader::default();
    loader.allocate();
    let mut tables = dsdt(cpus);
    let mut mcfg = MCFG::new(OEM, TABLE, REVISION);
    mcfg.add_ecam(ECAM, 0, 0, 0);
    let mut xsdt = XSDT::new(OEM, TABLE, REVISION);
    let fadt_at = tables.len();
    let children = [
        fadt(),
        madt(online, cpus),
        bytes(&mcfg),
        gtdt(),
        iort(),
        spcr(),
    ];
    let count = children.len();
    for table in children {
        xsdt.add_entry(tables.len() as u64);
        tables.extend(table);
    }
    loader.pointer(fadt_at + 140); // X_DSDT points to the start of the blob
    loader.checksum(&mut tables, fadt_at);
    let xsdt_at = tables.len();
    tables.extend(bytes(&xsdt));
    for i in 0..count {
        loader.pointer(xsdt_at + 36 + 8 * i);
    }
    loader.checksum(&mut tables, xsdt_at);
    [(TABLES, tables), ("etc/table-loader", loader.0)]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn u32_at(data: &[u8], offset: usize) -> u32 {
        u32::from_le_bytes(data[offset..offset + 4].try_into().expect("u32"))
    }

    fn u64_at(data: &[u8], offset: usize) -> u64 {
        u64::from_le_bytes(data[offset..offset + 8].try_into().expect("u64"))
    }

    fn sum(data: &[u8]) -> u8 {
        data.iter().fold(0u8, |a, b| a.wrapping_add(*b))
    }

    #[test]
    fn each_cpu_has_its_own_uid_and_the_mpidr_used_by_kvm() {
        let data = madt(16, 18);
        let mut entry = &data[44..];
        for id in 0..18 {
            assert_eq!(entry[0], 11);
            assert_eq!(u32_at(entry, 8), u32::from(id));
            assert_eq!(u32_at(entry, 12), if id < 16 { 1 } else { 8 });
            assert_eq!(u64_at(entry, 68), u64::from(mpidr(id)));
            entry = &entry[usize::from(entry[1])..];
        }
        assert_eq!(entry[0], 12);
        assert_eq!(sum(&data), 0);
    }

    #[test]
    fn relocating_the_tables_fixes_up_every_reference_and_checksum() {
        let [(_, mut tables), (_, loader)] = files(2, 4);
        let base = 0x8123_4000u64;
        let mut targets = Vec::new();
        assert!(loader.len().is_multiple_of(128));
        for cmd in loader.as_chunks::<128>().0 {
            assert!(cmd[4..].starts_with(TABLES.as_bytes()));
            match u32_at(cmd, 0) {
                1 => assert_eq!(u32_at(cmd, 60), 64),
                2 => {
                    assert!(cmd[60..].starts_with(TABLES.as_bytes()));
                    assert_eq!(cmd[120], 8);
                    let pos = u32_at(cmd, 116) as usize;
                    let offset = u64_at(&tables, pos);
                    targets.push(offset as usize);
                    tables[pos..pos + 8].copy_from_slice(&(base + offset).to_le_bytes());
                }
                3 => {
                    let pos = u32_at(cmd, 60) as usize;
                    let start = u32_at(cmd, 64) as usize;
                    let len = u32_at(cmd, 68) as usize;
                    assert_eq!(pos, start + 9);
                    assert_eq!(tables[pos], 0);
                    tables[pos] = 0u8.wrapping_sub(sum(&tables[start..start + len]));
                }
                _ => panic!("unknown table-loader command"),
            }
        }
        let signatures = [
            b"DSDT", b"FACP", b"APIC", b"MCFG", b"GTDT", b"IORT", b"SPCR",
        ];
        assert_eq!(targets.len(), signatures.len());
        let mut offset = 0;
        for (start, name) in targets.into_iter().zip(signatures) {
            assert_eq!(start, offset);
            assert_eq!(&tables[start..start + 4], name);
            offset += u32_at(&tables, start + 4) as usize;
            assert_eq!(sum(&tables[start..offset]), 0);
        }
        assert_eq!(&tables[offset..offset + 4], b"XSDT");
        assert_eq!(sum(&tables[offset..]), 0);
    }
}
