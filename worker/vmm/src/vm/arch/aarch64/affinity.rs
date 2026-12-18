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
    if let Some(matching) = compatible(mask, expected, midr)? {
        // SAFETY: restrict only this thread to a subset of its allowed CPUs.
        if unsafe { libc::sched_setaffinity(0, size, &matching) } != 0 {
            return Err(io::Error::last_os_error().into());
        }
    }
    Ok(())
}

fn compatible(
    mut mask: libc::cpu_set_t,
    expected: u64,
    identify: impl Fn(usize) -> io::Result<u64>,
) -> anyhow::Result<Option<libc::cpu_set_t>> {
    let mut any = false;
    let mut different = false;
    for cpu in 0..libc::CPU_SETSIZE as usize {
        // SAFETY: cpu is a valid index and mask was initialized above.
        if !unsafe { libc::CPU_ISSET(cpu, &mask) } {
            continue;
        }
        match identify(cpu) {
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
    if !different {
        return Ok(None);
    }
    anyhow::ensure!(
        any,
        "no CPU in the allowed set has KVM's MIDR {expected:#x}"
    );
    Ok(Some(mask))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allowed() -> libc::cpu_set_t {
        // SAFETY: zero initializes the set and all three indices are in bounds.
        unsafe {
            let mut mask = std::mem::zeroed();
            for cpu in [1, 3, 4] {
                libc::CPU_SET(cpu, &mut mask);
            }
            mask
        }
    }

    #[test]
    fn mixed_cores_keep_only_known_matches_inside_the_allowed_set() {
        let mask = compatible(allowed(), 7, |cpu| match cpu {
            1 => Ok(7),
            3 => Ok(9),
            4 => Err(io::ErrorKind::NotFound.into()),
            _ => panic!("CPU {cpu} was outside the allowed set"),
        })
        .unwrap()
        .expect("mixed CPU models");
        // SAFETY: the mask is initialized and CPU 1 is in bounds.
        unsafe {
            assert_eq!(libc::CPU_COUNT(&mask), 1);
            assert!(libc::CPU_ISSET(1, &mask));
        }
        assert!(compatible(allowed(), 7, |_| Ok(9)).is_err());
    }

    #[test]
    fn uniform_or_unreported_models_leave_affinity_alone() {
        assert!(compatible(allowed(), 7, |_| Ok(7)).unwrap().is_none());
        assert!(
            compatible(allowed(), 7, |_| Err(io::ErrorKind::NotFound.into()))
                .unwrap()
                .is_none()
        );
    }
}
