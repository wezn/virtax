//! Read-only firmware configuration for ArmVirt. The MMIO selector and the
//! file directory are big endian. Item contents are byte streams, including
//! on 64-bit MMIO reads. We advertise no DMA or writable files.
use super::smbios;
use crate::proto::saved::ArmFwCfg;
use crate::vm::bus::Device;
use std::collections::BTreeMap;

pub const BASE: u64 = 0x0904_0000;
pub const SIZE: u64 = 0x18;
const DIRECTORY: u16 = 0x19;
const FIRST_FILE: u16 = 0x20;

pub struct FwCfg {
    items: BTreeMap<u16, Vec<u8>>,
    pub cursor: ArmFwCfg,
}

impl FwCfg {
    pub fn new(machine: &str, online: u8, cpus: u8) -> Self {
        let mut items = BTreeMap::from([
            (0, b"QEMU".to_vec()),
            (1, 1u32.to_le_bytes().to_vec()),
            (5, u16::from(online).to_le_bytes().to_vec()),
            (0xf, u16::from(cpus).to_le_bytes().to_vec()),
        ]);
        let tables = smbios::tables(machine);
        let mut files = vec![
            (
                "etc/smbios/smbios-anchor",
                smbios::entry(0, tables.len()).to_vec(),
            ),
            ("etc/smbios/smbios-tables", tables),
        ];
        files.extend(super::acpi::files(online, cpus));
        let mut directory = (files.len() as u32).to_be_bytes().to_vec();
        for (selector, (name, contents)) in (FIRST_FILE..).zip(files) {
            let mut entry = [0u8; 64];
            entry[0..4].copy_from_slice(&(contents.len() as u32).to_be_bytes());
            entry[4..6].copy_from_slice(&selector.to_be_bytes());
            entry[8..8 + name.len()].copy_from_slice(name.as_bytes());
            directory.extend(entry);
            items.insert(selector, contents);
        }
        items.insert(DIRECTORY, directory);
        Self {
            items,
            cursor: ArmFwCfg::default(),
        }
    }

    pub fn restore(&mut self, cursor: ArmFwCfg) -> anyhow::Result<()> {
        u16::try_from(cursor.selector)?;
        self.cursor = cursor;
        Ok(())
    }
}

impl Device for FwCfg {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        data.fill(0);
        if offset != 0 {
            return;
        }
        let Some(item) = self.items.get(&(self.cursor.selector as u16)) else {
            return;
        };
        let start = self.cursor.offset as usize;
        let count = data.len().min(item.len().saturating_sub(start));
        if count != 0 {
            data[..count].copy_from_slice(&item[start..start + count]);
            self.cursor.offset += count as u32;
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        if let (8, [hi, lo]) = (offset, data) {
            self.cursor.selector = u16::from_be_bytes([*hi, *lo]).into();
            self.cursor.offset = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_firmware_discovers_smbios_and_can_resume_halfway_through_a_read() {
        let mut cfg = FwCfg::new("machine", 2, 4);
        let mut data = [0; 8];
        cfg.read(0, &mut data);
        assert_eq!(&data, b"QEMU\0\0\0\0");
        cfg.write(8, &DIRECTORY.to_be_bytes());
        let mut head = [0; 4];
        cfg.read(0, &mut head);
        let count = u32::from_be_bytes(head);
        let mut selected = None;
        for _ in 0..count {
            let mut entry = [0; 64];
            cfg.read(0, &mut entry);
            if entry[8..].starts_with(b"etc/smbios/smbios-anchor\0") {
                selected = Some([entry[4], entry[5]]);
            }
        }
        cfg.write(8, &selected.expect("SMBIOS anchor"));
        cfg.read(0, &mut head);
        assert_eq!(&head, b"_SM3");
        let mut next = FwCfg::new("machine", 2, 4);
        next.restore(cfg.cursor).expect("saved cursor");
        next.read(0, &mut head);
        assert_eq!(head[0], b'_');
        assert_eq!(head[2], 24);
        next.write(8, &u16::MAX.to_be_bytes());
        next.read(0, &mut data);
        assert_eq!(data, [0; 8]);
    }
}
