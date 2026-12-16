use sha2::{Digest, Sha256};
#[cfg(target_arch = "x86_64")]
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

#[cfg(target_arch = "x86_64")]
use super::layout;

const MAKER: &str = "virtax";
const PRODUCT: &str = "virtax machine";
const FIRMWARE_VERSION: &str = "1";
const FIRMWARE_DATE: &str = "12/01/2026";
#[cfg(target_arch = "x86_64")]
const TABLES: u64 = 0x20;
const POWER_SWITCH: u8 = 6;
const CHARACTERISTICS_UNSUPPORTED: u64 = 1 << 3;
const UEFI: u8 = 1 << 3;
const VIRTUAL_MACHINE: u8 = 1 << 4;
const NO_RELEASE: u8 = 0xff;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Uuid([u8; 16]);

impl Uuid {
    pub fn of(id: &str) -> Self {
        Self::parse(id).unwrap_or_else(|| {
            let digest = Sha256::digest(id.as_bytes());
            let mut bytes = [0; 16];
            bytes.copy_from_slice(&digest[..16]);
            bytes[6] = (bytes[6] & 0x0f) | 0x80;
            bytes[8] = (bytes[8] & 0x3f) | 0x80;
            Self(bytes)
        })
    }

    fn parse(text: &str) -> Option<Self> {
        let groups: Vec<&str> = text.split('-').collect();
        let lengths: Vec<usize> = groups.iter().map(|group| group.len()).collect();
        if lengths != [8, 4, 4, 4, 12] {
            return None;
        }
        let digits = groups.concat();
        let mut bytes = [0; 16];
        for (byte, pair) in bytes.iter_mut().zip(digits.as_bytes().chunks(2)) {
            *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
        }
        Some(Self(bytes))
    }

    fn smbios(self) -> [u8; 16] {
        let mut bytes = self.0;
        bytes[0..4].reverse();
        bytes[4..6].reverse();
        bytes[6..8].reverse();
        bytes
    }
}

fn structure(kind: u8, handle: u16, body: &[u8], strings: &[&str]) -> Vec<u8> {
    let mut out = vec![kind, 0];
    out.extend_from_slice(&handle.to_le_bytes());
    out.extend_from_slice(body);
    out[1] = u8::try_from(out.len()).unwrap_or(u8::MAX);
    for string in strings {
        out.extend(string.bytes().filter(|byte| *byte != 0));
        out.push(0);
    }
    if strings.is_empty() {
        out.push(0);
    }
    out.push(0);
    out
}

fn firmware() -> Vec<u8> {
    let mut body = vec![1, 2];
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(&[3, 0]);
    body.extend_from_slice(&CHARACTERISTICS_UNSUPPORTED.to_le_bytes());
    body.extend_from_slice(&[0, UEFI | VIRTUAL_MACHINE]);
    body.extend_from_slice(&[NO_RELEASE; 4]);
    structure(0, 0, &body, &[MAKER, FIRMWARE_VERSION, FIRMWARE_DATE])
}

fn system(id: &str) -> Vec<u8> {
    let mut body = vec![1, 2, 0, 3];
    body.extend_from_slice(&Uuid::of(id).smbios());
    body.extend_from_slice(&[POWER_SWITCH, 0, 0]);
    structure(1, 1, &body, &[MAKER, PRODUCT, id])
}

pub fn tables(id: &str) -> Vec<u8> {
    let mut out = firmware();
    out.extend(system(id));
    out.extend(structure(127, 2, &[], &[]));
    out
}

pub fn entry(tables: u64, size: usize) -> [u8; 24] {
    let mut out = [0; 24];
    out[0..5].copy_from_slice(b"_SM3_");
    out[6] = 24;
    out[7] = 3;
    out[8] = 0;
    out[9] = 0;
    out[10] = 1;
    out[12..16].copy_from_slice(&u32::try_from(size).unwrap_or(u32::MAX).to_le_bytes());
    out[16..24].copy_from_slice(&tables.to_le_bytes());
    let sum = out.iter().fold(0u8, |sum, byte| sum.wrapping_add(*byte));
    out[5] = 0u8.wrapping_sub(sum);
    out
}

#[cfg(target_arch = "x86_64")]
pub fn write(memory: &GuestMemoryMmap, id: &str) -> anyhow::Result<()> {
    let tables = tables(id);
    let at = layout::SMBIOS + TABLES;
    anyhow::ensure!(
        at + tables.len() as u64 <= layout::SMBIOS_END,
        "the SMBIOS tables do not fit below 1 MiB"
    );
    memory.write_slice(&tables, GuestAddress(at))?;
    memory.write_slice(&entry(at, tables.len()), GuestAddress(layout::SMBIOS))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn structures(mut tables: &[u8]) -> Vec<(u8, Vec<String>)> {
        let mut found = Vec::new();
        while let [kind, length, ..] = *tables {
            let mut strings = Vec::new();
            let mut rest = &tables[usize::from(length)..];
            if rest.starts_with(&[0, 0]) {
                rest = &rest[2..];
            } else {
                while let Some(end) = rest.iter().position(|byte| *byte == 0) {
                    if end == 0 {
                        rest = &rest[1..];
                        break;
                    }
                    strings.push(String::from_utf8(rest[..end].to_vec()).unwrap());
                    rest = &rest[end + 1..];
                }
            }
            found.push((kind, strings));
            tables = rest;
        }
        found
    }

    #[test]
    fn the_tables_hold_the_firmware_the_system_and_an_end() {
        let tables = tables("m-1");
        let found = structures(&tables);
        assert_eq!(
            found,
            vec![
                (
                    0,
                    vec![
                        MAKER.to_owned(),
                        FIRMWARE_VERSION.to_owned(),
                        FIRMWARE_DATE.to_owned()
                    ]
                ),
                (
                    1,
                    vec![MAKER.to_owned(), PRODUCT.to_owned(), "m-1".to_owned()]
                ),
                (127, vec![]),
            ]
        );
        assert_eq!(tables[1], 0x18);
        assert_eq!(system("m-1")[1], 0x1b);
    }

    #[test]
    fn the_entry_point_sums_to_zero_and_points_at_the_tables() {
        let entry = entry(0xf0020, 100);
        assert_eq!(&entry[0..5], b"_SM3_");
        assert_eq!(
            entry.iter().fold(0u8, |sum, byte| sum.wrapping_add(*byte)),
            0
        );
        assert_eq!(
            u64::from_le_bytes(entry[16..24].try_into().unwrap()),
            0xf0020
        );
        assert_eq!(u32::from_le_bytes(entry[12..16].try_into().unwrap()), 100);
    }

    #[test]
    fn a_machine_id_that_is_a_uuid_is_its_own_uuid() {
        let uuid = Uuid::of("00112233-4455-6677-8899-aabbccddeeff");
        assert_eq!(
            uuid.smbios(),
            [
                0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff
            ]
        );
    }

    #[test]
    fn any_other_machine_id_gives_a_stable_version_8_uuid() {
        let uuid = Uuid::of("virtax-try");
        assert_eq!(uuid, Uuid::of("virtax-try"));
        assert_ne!(uuid, Uuid::of("virtax-try-2"));
        assert_eq!(uuid.0[6] >> 4, 8);
        assert_eq!(uuid.0[8] >> 6, 0b10);
    }
}
