use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout};

use super::arch;

pub const MAGIC: [u8; 8] = *b"virtaxcb";
pub const VERSION: u32 = 1;
pub const RANDOM: usize = 64;
pub const GENERATION: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum Why {
    Booted = 0,
    Carried = 1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C)]
pub struct Page {
    pub magic: [u8; 8],
    pub version: u32,
    pub why: u32,
    pub sequence: u64,
    pub time: u64,
    pub random: [u8; RANDOM],
    pub knows: u32,
    pub reserved: u32,
    pub resumes: u64,
    pub resumed: u64,
}

pub const KNOWS_RESUMES: u32 = 1;

fn random<const N: usize>() -> anyhow::Result<[u8; N]> {
    let mut bytes = [0; N];
    let mut filled = 0;
    while filled < N {
        let rest = &mut bytes[filled..];
        // SAFETY: the pointer and length are those of a live, writable slice.
        let got = unsafe { libc::getrandom(rest.as_mut_ptr().cast(), rest.len(), 0) };
        match usize::try_from(got) {
            Ok(got) => filled += got,
            Err(_) => {
                let error = std::io::Error::last_os_error();
                if error.kind() != std::io::ErrorKind::Interrupted {
                    return Err(error).context("the host gives no random bytes");
                }
            }
        }
    }
    Ok(bytes)
}

fn now() -> anyhow::Result<u64> {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("the host's clock is before 1970")?;
    Ok(u64::try_from(since.as_nanos())?)
}

pub fn read(memory: &GuestMemoryMmap) -> anyhow::Result<Option<Page>> {
    let mut bytes = [0; size_of::<Page>()];
    memory.read_slice(&mut bytes, GuestAddress(arch::COMEBACK))?;
    let page = Page::read_from_bytes(&bytes)
        .map_err(|_| anyhow::anyhow!("the page does not fit its layout"))?;
    Ok((page.magic == MAGIC && page.version == VERSION).then_some(page))
}

fn write(memory: &GuestMemoryMmap, page: &Page) -> anyhow::Result<()> {
    memory.write_slice(page.as_bytes(), GuestAddress(arch::COMEBACK))?;
    memory.write_slice(&random::<GENERATION>()?, GuestAddress(arch::GENERATION))?;
    Ok(())
}

fn blank() -> Page {
    Page {
        magic: MAGIC,
        version: VERSION,
        why: Why::Booted as u32,
        sequence: 0,
        time: 0,
        random: [0; RANDOM],
        knows: 0,
        reserved: 0,
        resumes: 0,
        resumed: 0,
    }
}

pub fn start(
    memory: &GuestMemoryMmap,
    _boot: &crate::fitting::Boot,
    why: Why,
) -> anyhow::Result<()> {
    // The ArmVirt firmware has no Virtax driver. The first pages of RAM
    // contain its FDT, which a snapshot can catch before firmware reads it.
    #[cfg(target_arch = "aarch64")]
    if matches!(_boot, crate::fitting::Boot::Firmware { .. }) {
        memory.write_slice(
            &random::<GENERATION>()?,
            GuestAddress(arch::FIRMWARE_GENERATION),
        )?;
        return Ok(());
    }
    match why {
        Why::Booted => booted(memory),
        Why::Carried => carried(memory),
    }
}

fn booted(memory: &GuestMemoryMmap) -> anyhow::Result<()> {
    write(memory, &blank())
}

fn carried(memory: &GuestMemoryMmap) -> anyhow::Result<()> {
    let before = read(memory)?.unwrap_or_else(blank);
    write(
        memory,
        &Page {
            why: Why::Carried as u32,
            sequence: before.sequence.wrapping_add(1),
            time: now()?,
            random: random()?,
            ..before
        },
    )
}

/// Tells a guest module that knows of resumes that its machine was resumed,
/// with the host's clock: the count of resumes goes on and nothing else on
/// the page changes, so a carry not yet taken in is not lost and the
/// machine's generation stays what it is. A page whose module does not know
/// of resumes is left alone, and `false` says that the machine is not to be
/// told.
pub fn resumed(memory: &GuestMemoryMmap) -> anyhow::Result<bool> {
    let Some(before) = read(memory)? else {
        return Ok(false);
    };
    if before.knows & KNOWS_RESUMES == 0 {
        return Ok(false);
    }
    let page = Page {
        resumes: before.resumes.wrapping_add(1),
        resumed: now()?,
        ..before
    };
    memory.write_slice(page.as_bytes(), GuestAddress(arch::COMEBACK))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory() -> GuestMemoryMmap {
        GuestMemoryMmap::from_ranges(&[(GuestAddress(arch::ram(1 << 20)[0].at), 1 << 20)]).unwrap()
    }

    fn generation(memory: &GuestMemoryMmap) -> [u8; GENERATION] {
        let mut id = [0; GENERATION];
        memory
            .read_slice(&mut id, GuestAddress(arch::GENERATION))
            .unwrap();
        id
    }

    #[cfg(target_arch = "aarch64")]
    #[test]
    fn carrying_firmware_refreshes_the_id_without_overwriting_the_device_tree() {
        let memory = memory();
        let boot = crate::fitting::Boot::Firmware {
            firmware: "/firmware.fd".to_string().into(),
        };
        let first = GuestAddress(arch::COMEBACK);
        let length = (arch::FIRMWARE_GENERATION - arch::COMEBACK) as usize;
        let tree = vec![0xa5; length];
        memory.write_slice(&tree, first).unwrap();
        let id = || {
            let mut bytes = [0; GENERATION];
            memory
                .read_slice(&mut bytes, GuestAddress(arch::FIRMWARE_GENERATION))
                .unwrap();
            bytes
        };
        start(&memory, &boot, Why::Booted).unwrap();
        let before = id();
        start(&memory, &boot, Why::Carried).unwrap();
        assert_ne!(before, id());
        let mut after = vec![0; length];
        memory.read_slice(&mut after, first).unwrap();
        assert_eq!(after, tree);
    }

    #[test]
    fn the_page_is_laid_out_for_the_guest_module() {
        assert_eq!(size_of::<Page>(), 120);
        assert_eq!(std::mem::offset_of!(Page, sequence), 16);
        assert_eq!(std::mem::offset_of!(Page, time), 24);
        assert_eq!(std::mem::offset_of!(Page, random), 32);
        assert_eq!(std::mem::offset_of!(Page, knows), 96);
        assert_eq!(std::mem::offset_of!(Page, resumes), 104);
        assert_eq!(std::mem::offset_of!(Page, resumed), 112);
    }

    fn knows(memory: &GuestMemoryMmap) {
        memory
            .write_slice(
                &KNOWS_RESUMES.to_ne_bytes(),
                GuestAddress(arch::COMEBACK + 96),
            )
            .unwrap();
    }

    #[test]
    fn a_resume_sets_only_the_clock_and_counts_on() {
        let memory = memory();
        booted(&memory).unwrap();
        knows(&memory);
        carried(&memory).unwrap();
        let carried = read(&memory).unwrap().unwrap();
        let generation_before = generation(&memory);
        assert!(resumed(&memory).unwrap());
        let page = read(&memory).unwrap().unwrap();
        assert_eq!(page.resumes, 1);
        assert!(page.resumed >= carried.time);
        assert_eq!(page.sequence, carried.sequence);
        assert_eq!(page.why, Why::Carried as u32);
        assert_eq!(page.random, carried.random);
        assert_eq!(page.time, carried.time);
        assert_eq!(page.knows, KNOWS_RESUMES);
        assert_eq!(generation(&memory), generation_before);
        assert!(resumed(&memory).unwrap());
        assert_eq!(read(&memory).unwrap().unwrap().resumes, 2);
    }

    #[test]
    fn a_carry_keeps_the_count_of_resumes_and_what_the_module_knows() {
        let memory = memory();
        booted(&memory).unwrap();
        knows(&memory);
        assert!(resumed(&memory).unwrap());
        carried(&memory).unwrap();
        let page = read(&memory).unwrap().unwrap();
        assert_eq!(page.resumes, 1);
        assert_eq!(page.knows, KNOWS_RESUMES);
        assert_eq!(page.sequence, 1);
    }

    #[test]
    fn a_machine_whose_module_does_not_know_of_resumes_is_not_told() {
        let memory = memory();
        booted(&memory).unwrap();
        let before = read(&memory).unwrap().unwrap();
        assert!(!resumed(&memory).unwrap());
        assert_eq!(read(&memory).unwrap().unwrap(), before);
        let empty = super::tests::memory();
        assert!(!resumed(&empty).unwrap());
    }

    #[test]
    fn each_carry_counts_on_and_changes_the_generation() {
        let memory = memory();
        booted(&memory).unwrap();
        let first = generation(&memory);
        assert_eq!(read(&memory).unwrap().unwrap().sequence, 0);
        carried(&memory).unwrap();
        let page = read(&memory).unwrap().unwrap();
        assert_eq!(page.sequence, 1);
        assert_eq!(page.why, Why::Carried as u32);
        assert!(page.time > 1_700_000_000_000_000_000);
        assert_ne!(page.random, [0; RANDOM]);
        let second = generation(&memory);
        assert_ne!(first, second);
        carried(&memory).unwrap();
        assert_eq!(read(&memory).unwrap().unwrap().sequence, 2);
        assert_ne!(generation(&memory), second);
    }

    #[test]
    fn a_machine_from_before_the_page_starts_counting_at_one() {
        let memory = memory();
        assert_eq!(read(&memory).unwrap(), None);
        carried(&memory).unwrap();
        assert_eq!(read(&memory).unwrap().unwrap().sequence, 1);
    }
}
