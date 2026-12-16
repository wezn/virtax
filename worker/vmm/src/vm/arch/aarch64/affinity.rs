//! Linux can reject a PSCI CPU_ON if a secondary CPU needs an erratum
//! workaround the boot CPU did not enable. By default KVM reports its boot
//! MIDR to userspace but passes the executing CPU's MIDR to the guest. Bind
//! only the vCPU threads, and only when the host exposes distinct models.
use std::io;

use kvm_ioctls::VcpuFd;

fn midr(cpu: usize) -> io::Result<u64> {
    let value = std::fs::read_to_string(format!(
        "/sys/devices/system/cpu/cpu{cpu}/regs/identification/midr_el1"
    ))?;
    u64::from_str_radix(value.trim().trim_start_matches("0x"), 16).map_err(io::Error::other)
}

pub fn bind(vcpu: &VcpuFd) -> anyhow::Result<()> {
    // SAFETY: cpu_set_t can be zero-initialized. The mask is exactly the
    // size supplied, and pid 0 refers only to the calling vCPU thread.
    let mut mask: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let size = size_of_val(&mask);
    // SAFETY: the kernel writes at most size bytes into mask.
    if unsafe { libc::sched_getaffinity(0, size, &mut mask) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    let expected = super::state::shown_here(vcpu)?.midr();
    let mut any = false;
    let mut different = false;
    for cpu in 0..libc::CPU_SETSIZE as usize {
        // SAFETY: cpu is a valid index and mask was initialized above.
        if !unsafe { libc::CPU_ISSET(cpu, &mask) } {
            continue;
        }
        match midr(cpu) {
            Ok(value) if value == expected => any = true,
            Ok(_) => {
                different = true;
                // SAFETY: cpu is in bounds.
                unsafe { libc::CPU_CLR(cpu, &mut mask) };
            }
            Err(_) => {
                // A host without the identification sysfs entries keeps its
                // existing affinity. Exclude unknown CPUs on a mixed host.
                // SAFETY: cpu is in bounds.
                unsafe { libc::CPU_CLR(cpu, &mut mask) };
            }
        }
    }
    if different {
        anyhow::ensure!(
            any,
            "no CPU in the allowed set has KVM's MIDR {expected:#x}"
        );
        // SAFETY: restrict only this thread to a subset of its allowed CPUs.
        if unsafe { libc::sched_setaffinity(0, size, &mask) } != 0 {
            return Err(io::Error::last_os_error().into());
        }
    }
    Ok(())
}
