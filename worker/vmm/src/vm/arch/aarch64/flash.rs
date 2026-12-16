//! The second ArmVirt CFI bank stores UEFI variables. It belongs to one
//! machine and travels with its device state. The firmware code bank is
//! mapped separately, read-only. Two 16-bit chips share a 32-bit bus.
use crate::proto::saved::ArmFlash;
use crate::vm::bus::{Device, read_le, write_le};
use anyhow::ensure;

pub const BASE: u64 = 0x0400_0000;
pub const SIZE: u64 = 0x0400_0000;
const BLOCK: u64 = 256 << 10;
const PAGE: u64 = 4096;
const READY: u64 = 0x0080_0080;

#[derive(Default)]
pub struct Flash(pub ArmFlash);

impl Flash {
    pub fn restore(&mut self, state: &ArmFlash) -> anyhow::Result<()> {
        ensure!(
            state.pages.iter().all(|(&index, page)| {
                u64::from(index) < SIZE / PAGE && page.len() == PAGE as usize
            }),
            "invalid ARM flash page"
        );
        ensure!(state.remaining <= 65536, "invalid ARM flash write count");
        self.0 = state.clone();
        Ok(())
    }

    fn program(&mut self, offset: u64, data: &[u8]) {
        for (address, &byte) in (offset..SIZE).zip(data) {
            let page = self
                .0
                .pages
                .entry((address / PAGE) as u32)
                .or_insert_with(|| vec![0xff; PAGE as usize]);
            page[(address % PAGE) as usize] &= byte;
        }
    }
}

impl Device for Flash {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        match self.0.mode {
            0 | 0xff => {
                data.fill(0xff);
                for (address, byte) in (offset..SIZE).zip(data) {
                    if let Some(page) = self.0.pages.get(&((address / PAGE) as u32)) {
                        *byte = page[(address % PAGE) as usize];
                    }
                }
            }
            0x90 => write_le(
                data,
                match (offset % BLOCK) / 4 {
                    0 => 0x0089_0089,
                    1 => 0x0018_0018,
                    _ => 0, // unlocked
                },
            ),
            _ => write_le(data, READY),
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        let value = read_le(data);
        let cmd = value as u8;
        if self.0.remaining != 0 {
            self.program(offset, data);
            self.0.remaining -= 1;
            if self.0.remaining == 0 {
                self.0.mode = 0x70;
            }
            return;
        }
        if self.0.mode == 0xe8 {
            self.0.remaining = (value as u16 as u32) + 1;
            return;
        }
        match cmd {
            0x10 | 0x40 => self.0.remaining = 1,
            0xd0 if self.0.mode == 0x20 => {
                let block = offset / BLOCK;
                self.0
                    .pages
                    .retain(|&page, _| u64::from(page) * PAGE / BLOCK != block);
                self.0.mode = 0x70;
            }
            0x20 | 0x60 | 0x90 | 0xe8 | 0xff => self.0.mode = u32::from(cmd),
            _ => self.0.mode = 0x70,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn word(flash: &mut Flash, at: u64) -> u32 {
        let mut bytes = [0; 4];
        flash.read(at, &mut bytes);
        u32::from_le_bytes(bytes)
    }

    #[test]
    fn buffered_program_can_be_carried_and_erase_only_affects_one_block() {
        let mut flash = Flash::default();
        assert_eq!(word(&mut flash, 0), u32::MAX);
        flash.write(0, &[0xe8]);
        assert_eq!(word(&mut flash, 0), READY as u32);
        flash.write(0, &[1]); // two words
        flash.write(0, &[0xf0; 4]);
        let mut carried = Flash::default();
        carried.restore(&flash.0).unwrap();
        carried.write(4, &[0x44; 4]);
        carried.write(0, &[0xd0]);
        carried.write(0, &[0x40]);
        carried.write(0, &[0x55; 4]);
        carried.write(BLOCK, &[0x10]);
        carried.write(BLOCK, &[0x12; 4]);
        carried.write(0, &[0xff]);
        assert_eq!(word(&mut carried, 0), 0x5050_5050);
        assert_eq!(word(&mut carried, 4), 0x4444_4444);
        carried.write(0, &[0x20]);
        carried.write(0, &[0xd0]);
        carried.write(0, &[0xff]);
        assert_eq!(word(&mut carried, 0), u32::MAX);
        assert_eq!(word(&mut carried, 4), u32::MAX);
        assert_eq!(word(&mut carried, BLOCK), 0x1212_1212);
    }

    #[test]
    fn invalid_flash_is_rejected_before_the_next_access() {
        let mut flash = Flash::default();
        let mut state = ArmFlash::default();
        state.pages.insert(0, vec![0; 1]);
        assert!(flash.restore(&state).is_err());
        state.pages.clear();
        state
            .pages
            .insert((SIZE / PAGE) as u32, vec![0; PAGE as usize]);
        assert!(flash.restore(&state).is_err());
        state.pages.clear();
        state.remaining = 65537;
        assert!(flash.restore(&state).is_err());
        assert_eq!(word(&mut flash, 0), u32::MAX);
    }
}
