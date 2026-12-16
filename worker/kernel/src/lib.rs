mod abi;
mod control;
pub mod externs;
mod failures;
pub mod frames;
mod memory;
mod names;
mod pages;
mod region;
mod storage;

use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;

pub use control::{Control, Held, Keeping, Listed, Told};
pub use failures::{
    CreateFailure, Error, ExportFailure, ForgetFailure, FreezeFailure, LayerExists, LayerInUse,
    LayerIncomplete, MergeFailure, NoRoom, NoSuchLayer, NoSuchMemory, NoSuchRegion, NotShared,
    NotTogether, OutgoingFailure, RegionInUse, RemoveFailure, Unencodable, WriteFailure,
};
pub use memory::{Memory, Sealed};
pub use names::{BadName, MemoryLayerName, MemoryName, RegionName};
pub use pages::Pages;
pub use region::{Chain, Region, Under};
pub use storage::{Incoming, Outgoing, Storage};

pub const CONTROL: &str = "/dev/virtax-control";
pub const MEMORY: &str = "/dev/virtax-memory";
pub const STORAGE: &str = "/dev/virtax-storage";
pub const PAGE: u64 = 4096;

const COPIES_OUTSIDE_LOCKS: &str = "/sys/module/virtax_host/parameters/copies_outside_locks";
/// Where the loaded host module says the number of the ABI it speaks.
pub const ABI_PARAMETER: &str = "/sys/module/virtax_host/parameters/abi";
const MODULE: &str = "/sys/module/virtax_host";

/// The numbers of the module's ABI this build can use: 2, and 1, which has
/// no regions listing ([`Control::regions`] says None) and lays past keep
/// with no bound (no [`NoRoom`]).
pub const KNOWN_ABIS: &[u32] = &[1, abi::VERSION];

/// The number of the ABI the loaded host module speaks, from its parameter
/// `abi`; None when no host module is loaded. A module from before it said
/// its number speaks ABI 1.
pub fn module_abi() -> io::Result<Option<u32>> {
    module_abi_at(Path::new(MODULE))
}

fn module_abi_at(module: &Path) -> io::Result<Option<u32>> {
    if !module.is_dir() {
        return Ok(None);
    }
    match std::fs::read_to_string(module.join("parameters/abi")) {
        Ok(value) => value
            .trim()
            .parse()
            .map(Some)
            .map_err(|_| io::Error::other(format!("the host module's ABI reads as {value:?}"))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Some(1)),
        Err(error) => Err(error),
    }
}

/// The loaded host module's ABI number when this build knows it, None when
/// no host module is loaded (a program may start without one, and fails on
/// its device when it uses it); an error that names both numbers when the
/// module speaks one this build does not know, for a program to refuse to
/// start with.
pub fn known_abi() -> io::Result<Option<u32>> {
    known_abi_at(Path::new(MODULE))
}

fn known_abi_at(module: &Path) -> io::Result<Option<u32>> {
    match module_abi_at(module)? {
        None => Ok(None),
        Some(speaks) if KNOWN_ABIS.contains(&speaks) => Ok(Some(speaks)),
        Some(speaks) => Err(io::Error::other(format!(
            "the host module speaks ABI {speaks}; this build knows {KNOWN_ABIS:?}: load the module built with it"
        ))),
    }
}

/// Whether the loaded host module copies to and from its callers only with
/// none of its locks held, so that a process may read a region through
/// [`Control::read`] and ask [`Control::written`] while its own threads
/// fault on a mapping of that region. A module from before that held a
/// region's lock through the copy, and such a process could deadlock; it
/// says nothing here, as does a host with no module loaded.
pub fn copies_outside_locks() -> io::Result<bool> {
    match std::fs::read_to_string(COPIES_OUTSIDE_LOCKS) {
        Ok(value) => Ok(value.trim() == "Y"),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn open_device(device: &Path) -> io::Result<File> {
    OpenOptions::new().read(true).write(true).open(device)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_abi_is_none_with_no_module_one_with_a_module_that_does_not_say_and_its_number_otherwise()
    {
        let dir = std::env::temp_dir().join(format!("virtax-abi-{}", std::process::id()));
        let module = dir.join("virtax_host");
        assert_eq!(module_abi_at(&module).unwrap(), None, "no module loaded");
        assert_eq!(
            known_abi_at(&module).unwrap(),
            None,
            "no module is not refused"
        );
        std::fs::create_dir_all(module.join("parameters")).unwrap();
        assert_eq!(
            module_abi_at(&module).unwrap(),
            Some(1),
            "a module that says no number"
        );
        std::fs::write(module.join("parameters/abi"), format!("{}\n", abi::VERSION)).unwrap();
        assert_eq!(known_abi_at(&module).unwrap(), Some(abi::VERSION));
        std::fs::write(module.join("parameters/abi"), "99\n").unwrap();
        let refused = known_abi_at(&module).unwrap_err().to_string();
        assert!(refused.contains("speaks ABI 99"), "{refused}");
        std::fs::write(module.join("parameters/abi"), "x\n").unwrap();
        assert!(
            module_abi_at(&module).is_err(),
            "a number that does not read"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn the_module_is_built_from_the_c_and_the_zig() {
        let module = std::fs::read(concat!(env!("OUT_DIR"), "/module/virtax_host.ko")).unwrap();
        assert!(module.starts_with(b"\x7fELF"));
        for wanted in [
            &b"license=GPL"[..],
            b"vermagic=",
            b"virtax-control",
            b"virtax-memory",
            b"virtax-storage",
        ] {
            assert!(module.windows(wanted.len()).any(|window| window == wanted));
        }
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn every_control_command_is_in_the_module_that_was_built() {
        let module = std::fs::read(concat!(env!("OUT_DIR"), "/module/virtax_host.ko")).unwrap();
        let commands = [
            (
                "import",
                nix::request_code_readwrite!(b'x', 1, size_of::<abi::Import>()),
            ),
            (
                "create",
                nix::request_code_readwrite!(b'x', 2, size_of::<abi::Create>()),
            ),
            (
                "export",
                nix::request_code_readwrite!(b'x', 3, size_of::<abi::Export>()),
            ),
            (
                "map",
                nix::request_code_readwrite!(b'x', 4, size_of::<abi::Map>()),
            ),
            (
                "freeze",
                nix::request_code_readwrite!(b'x', 5, size_of::<abi::Freeze>()),
            ),
            (
                "written",
                nix::request_code_readwrite!(b'x', 6, size_of::<abi::Written>()),
            ),
            (
                "receive",
                nix::request_code_readwrite!(b'x', 7, size_of::<abi::Receive>()),
            ),
            (
                "holds",
                nix::request_code_readwrite!(b'x', 8, size_of::<abi::Holds>()),
            ),
            (
                "remove",
                nix::request_code_readwrite!(b'x', 9, size_of::<abi::Remove>()),
            ),
            (
                "forget",
                nix::request_code_readwrite!(b'x', 10, size_of::<abi::Forget>()),
            ),
            (
                "put away",
                nix::request_code_readwrite!(b'x', 11, size_of::<abi::PutAway>()),
            ),
            (
                "held",
                nix::request_code_readwrite!(b'x', 12, size_of::<abi::Held>()),
            ),
            (
                "merge",
                nix::request_code_readwrite!(b'x', 13, size_of::<abi::Merge>()),
            ),
            (
                "read",
                nix::request_code_readwrite!(b'x', 14, size_of::<abi::Read>()),
            ),
            (
                "write",
                nix::request_code_readwrite!(b'x', 15, size_of::<abi::Write>()),
            ),
        ];
        let missing: Vec<_> = commands
            .iter()
            .filter(|(_, code)| {
                let bytes = u32::try_from(*code).unwrap().to_le_bytes();
                !module.windows(4).any(|window| window == bytes)
            })
            .map(|(name, code)| format!("{name} ({code:#x})"))
            .collect();
        assert!(
            missing.is_empty(),
            "the module was built without these commands, as this crate sends them: {missing:?}"
        );
    }

    #[test]
    fn the_arguments_have_the_sizes_the_module_reads() {
        assert_eq!(size_of::<abi::Layer>(), 72);
        assert_eq!(size_of::<abi::Region>(), 80 + abi::MOST_LAYERS * 72);
        assert_eq!(size_of::<abi::Import>(), 64 + 4096 + 8);
        assert_eq!(
            size_of::<abi::Create>(),
            16 + abi::MOST_LAYERS * 64 + 64 + 64 + size_of::<abi::Region>()
        );
        assert_eq!(size_of::<abi::Freeze>(), 8 + 64 + size_of::<abi::Region>());
        assert_eq!(size_of::<abi::Map>(), 64 + 64 + 8 + 8);
        assert_eq!(size_of::<abi::Written>(), 64 + 40 + 8);
        assert_eq!(size_of::<abi::Read>(), 64 + 48 + 8);
        assert_eq!(size_of::<abi::Write>(), 64 + 32 + 8);
        assert_eq!(size_of::<abi::Take>(), 64 + 16);
        assert_eq!(size_of::<abi::Release>(), 24);
        assert_eq!(size_of::<abi::Receive>(), 64 + 16);
        assert_eq!(size_of::<abi::Holds>(), 64 + 24 + 8);
        assert_eq!(size_of::<abi::Remove>(), 64 + 8);
        assert_eq!(size_of::<abi::Forget>(), 64 + 8);
        assert_eq!(size_of::<abi::PutAway>(), 4096 + 32);
        assert_eq!(size_of::<abi::Held>(), 40);
        assert_eq!(size_of::<abi::Open>(), 64 + 16);
        assert_eq!(size_of::<abi::Runs>(), 24);
    }
}
