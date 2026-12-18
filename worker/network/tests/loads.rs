//! Every packet program of the worker and of the ingress loads in the kernel this runs on: the verifier of each kernel
//! virtax supports takes them. worker/kernel/try/in-stock-vm runs this on each stock kernel.

use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;

use aya::EbpfLoader;
use aya::programs::{Program, ProgramError, SchedClassifier};
use tempfile::TempDir;

/// Half the instructions a verifier goes through before it refuses a
/// program (BPF_COMPLEXITY_LIMIT_INSNS): kernels count differently, and 7.0
/// counts past the million what 6.17 counts at three quarters of it.
const HEADROOM: u32 = 500_000;

struct Pins {
    directory: TempDir,
}

impl Pins {
    fn mount() -> Self {
        let directory = tempfile::tempdir().expect("a directory for the pins");
        let path = CString::new(directory.path().as_os_str().as_bytes()).expect("a path");
        // SAFETY: every argument is a NUL-terminated string that outlives the call.
        let mounted = unsafe {
            libc::mount(
                c"bpf".as_ptr(),
                path.as_ptr(),
                c"bpf".as_ptr(),
                0,
                std::ptr::null(),
            )
        };
        assert_eq!(
            mounted,
            0,
            "mounting a bpf filesystem for the pins: {}",
            std::io::Error::last_os_error()
        );
        Self { directory }
    }
}

impl Drop for Pins {
    fn drop(&mut self) {
        let path = CString::new(self.directory.path().as_os_str().as_bytes()).expect("a path");
        // SAFETY: the path is a NUL-terminated string that outlives the call.
        unsafe { libc::umount2(path.as_ptr(), libc::MNT_DETACH) };
    }
}

/// Loads every program of `object`, and says of each one the verifier refuses why, with its log's last lines, and of
/// each one that needs more than [`HEADROOM`] how much.
fn refusals(object: &[u8]) -> Vec<String> {
    let pins = Pins::mount();
    let mut ebpf = EbpfLoader::new()
        .default_map_pin_directory(pins.directory.path())
        .load(object)
        .expect("the object and its maps load");
    let mut refused = Vec::new();
    let mut loaded = 0;
    for (name, program) in ebpf.programs_mut() {
        let classifier: &mut SchedClassifier = match program {
            Program::SchedClassifier(classifier) => classifier,
            _ => panic!("{name} is not a classifier"),
        };
        match classifier.load() {
            Ok(()) => {
                loaded += 1;
                let verified = classifier
                    .info()
                    .ok()
                    .and_then(|info| info.verified_instruction_count());
                println!("{name}: the verifier went through {verified:?} instructions");
                if let Some(verified) = verified
                    && verified > HEADROOM
                {
                    refused.push(format!(
                        "{name}: loads, but the verifier went through {verified} instructions, more than {HEADROOM}: a kernel that counts twice as many refuses it"
                    ));
                }
            }
            Err(ProgramError::LoadError {
                io_error,
                verifier_log,
            }) => {
                let log = verifier_log.to_string();
                let lines: Vec<&str> = log.lines().collect();
                let tail = lines[lines.len().saturating_sub(12)..].join("\n    ");
                refused.push(format!("{name}: {io_error}\n    {tail}"));
            }
            Err(other) => refused.push(format!("{name}: {other}")),
        }
    }
    assert!(loaded + refused.len() > 0, "the object has programs");
    refused
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn every_program_of_the_worker_the_ingress_and_a_single_node_loads() {
    let mut refused = refusals(virtax_network::programs());
    refused.extend(refusals(virtax_network::edge_programs()));
    refused.extend(refusals(virtax_network::single_node_programs()));
    assert!(
        refused.is_empty(),
        "the verifier of {} refuses:\n{}",
        release(),
        refused.join("\n")
    );
}

fn release() -> String {
    std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .map(|release| release.trim().to_owned())
        .unwrap_or_default()
}
