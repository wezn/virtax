//! State for a local ARM64 point. KVM stores the ITS tables and pending
//! LPIs in guest RAM, so callers must copy RAM *after* saving the chips.
use super::{DIST, ITS, REDIST, boot::mpidr};
use crate::proto::saved;
use anyhow::{Context, ensure};
use kvm_bindings::*;
use kvm_ioctls::{DeviceFd, Kvm, VcpuFd, VmFd};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Shown;
impl std::fmt::Display for Shown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("aarch64-gicv3-its-v1")
    }
}
impl std::str::FromStr for Shown {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> anyhow::Result<Self> {
        ensure!(s == Self.to_string(), "not an ARM64 local snapshot");
        Ok(Self)
    }
}
impl Shown {
    pub fn here() -> anyhow::Result<Self> {
        Kvm::new()?;
        Ok(Self)
    }
    pub fn lacks(&self, _: &Self) -> Vec<String> {
        Vec::new()
    }
}
pub fn shown_here(_: &Kvm, _: u8) -> anyhow::Result<Shown> {
    Ok(Shown)
}
pub fn shown_saved<'a>(
    cpus: impl IntoIterator<Item = &'a saved::Processor>,
) -> anyhow::Result<Shown> {
    ensure!(
        cpus.into_iter().all(|p| !p.arm_registers.is_empty()),
        "missing ARM64 registers"
    );
    Ok(Shown)
}

pub struct Host {
    gic: DeviceFd,
    its: DeviceFd,
    cpus: u8,
}

fn device(vm: &VmFd, type_: u32) -> anyhow::Result<DeviceFd> {
    Ok(vm.create_device(&mut kvm_create_device {
        type_,
        ..Default::default()
    })?)
}

fn put(dev: &DeviceFd, group: u32, attr: u64, value: u64) -> anyhow::Result<()> {
    dev.set_device_attr(&kvm_device_attr {
        group,
        attr,
        addr: std::ptr::from_ref(&value) as u64,
        flags: 0,
    })
    .with_context(|| format!("setting interrupt group {group}, register {attr:#x} to {value:#x}"))
}
fn read(dev: &DeviceFd, group: u32, attr: u64) -> anyhow::Result<u64> {
    let mut value = 0u64;
    let mut arg = kvm_device_attr {
        group,
        attr,
        addr: std::ptr::from_mut(&mut value) as u64,
        flags: 0,
    };
    // SAFETY: all groups selected below return at most 64 bits and value
    // remains writable until the ioctl completes.
    unsafe { dev.get_device_attr(&mut arg) }
        .with_context(|| format!("reading interrupt group {group}, register {attr:#x}"))?;
    Ok(value)
}
fn control(dev: &DeviceFd, command: u32) -> anyhow::Result<()> {
    dev.set_device_attr(&kvm_device_attr {
        group: KVM_DEV_ARM_VGIC_GRP_CTRL,
        attr: command.into(),
        ..Default::default()
    })
    .with_context(|| format!("interrupt controller command {command}"))
}

const D: u32 = KVM_DEV_ARM_VGIC_GRP_DIST_REGS;
const R: u32 = KVM_DEV_ARM_VGIC_GRP_REDIST_REGS;
const I: u32 = KVM_DEV_ARM_VGIC_GRP_ITS_REGS;
const C: u32 = KVM_DEV_ARM_VGIC_GRP_CPU_SYSREGS;
const L: u32 = KVM_DEV_ARM_VGIC_GRP_LEVEL_INFO;
const ADDR: u32 = KVM_DEV_ARM_VGIC_GRP_ADDR;
const INIT: u32 = KVM_DEV_ARM_VGIC_CTRL_INIT;

impl Host {
    pub fn new(vm: &VmFd, cpus: u8) -> anyhow::Result<Self> {
        let gic = device(vm, kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_V3)?;
        put(&gic, ADDR, KVM_VGIC_V3_ADDR_TYPE_DIST.into(), DIST)?;
        put(&gic, ADDR, KVM_VGIC_V3_ADDR_TYPE_REDIST.into(), REDIST)?;
        put(&gic, KVM_DEV_ARM_VGIC_GRP_NR_IRQS, 0, 64)?;
        let its =
            device(vm, kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_ITS).context("create virtual ITS")?;
        put(&gic, D, 8, read(&gic, D, 8)?)?;
        control(&gic, INIT)?;
        put(&its, ADDR, KVM_VGIC_ITS_ADDR_TYPE.into(), ITS)?;
        control(&its, INIT)?;
        Ok(Self { gic, its, cpus })
    }

    // Layout and ordering follow the KVM VGICv3 and ITS device ABIs. The
    // distributor has 32 shared IRQs. Save W1S registers, never their clear aliases.
    fn registers(&self) -> Vec<(u32, u64)> {
        let mut regs = Vec::new();
        let mut add = |group, base, offset| regs.push((group, base | offset));
        for off in [0x84, 0xc08, 0xc0c, 0x104, 0x204, 0x304]
            .into_iter()
            .chain((0x420..0x440).step_by(4))
            .chain((0x6100..0x6200).step_by(4))
        {
            add(D, 0, off);
        }
        add(L, 0, 32);
        for id in 0..self.cpus {
            let base = u64::from(mpidr(id)) << 32;
            for off in [
                0x70, 0x74, 0x78, 0x7c, 0x10080, 0x10c04, 0x10100, 0x10200, 0x10300,
            ]
            .into_iter()
            .chain((0x10400..0x10420).step_by(4))
            {
                add(R, base, off);
            }
            add(L, base, 0);
            // ICC_SRE_EL1, CTLR, PMR, BPR0, BPR1, AP0R0, AP1R0, IGRPEN0/1.
            for reg in [
                0xc665, 0xc664, 0xc230, 0xc643, 0xc663, 0xc644, 0xc648, 0xc666, 0xc667,
            ] {
                add(C, base, reg);
            }
            add(R, base, 0);
        }
        add(D, 0, 0);
        // CBASER must precede CREADR. Restore CTLR only once the tables are installed.
        for off in [0x80, 0x4, 0x88, 0x90]
            .into_iter()
            .chain((0x100..0x140).step_by(8))
            .chain([0])
        {
            add(I, 0, off);
        }
        regs
    }

    pub fn save_chips(&self) -> anyhow::Result<saved::Chips> {
        control(&self.its, KVM_DEV_ARM_ITS_SAVE_TABLES)?;
        control(&self.gic, KVM_DEV_ARM_VGIC_SAVE_PENDING_TABLES)?;
        let mut chips = saved::Chips::default();
        for (group, attr) in self.registers() {
            let value = read(if group == I { &self.its } else { &self.gic }, group, attr)?;
            chips
                .arm_interrupts
                .push(saved::ArmInterrupt { group, attr, value });
        }
        Ok(chips)
    }
    pub fn restore_chips(&self, chips: &saved::Chips) -> anyhow::Result<()> {
        let regs = self.registers();
        ensure!(
            regs.len() == chips.arm_interrupts.len(),
            "incompatible GIC register count"
        );
        for ((group, attr), reg) in regs.into_iter().zip(&chips.arm_interrupts) {
            ensure!(
                (reg.group, reg.attr) == (group, attr),
                "incompatible GIC register layout"
            );
            if group == I && attr == 0 && reg.value & 1 != 0 {
                control(&self.its, KVM_DEV_ARM_ITS_RESTORE_TABLES)?;
            }
            put(
                if group == I { &self.its } else { &self.gic },
                group,
                attr,
                reg.value,
            )?;
        }
        Ok(())
    }
}

fn registers(cpu: &VcpuFd) -> anyhow::Result<Vec<u64>> {
    let mut list = RegList::new(500).map_err(|e| anyhow::anyhow!("{e:?}"))?;
    cpu.get_reg_list(&mut list)?;
    Ok(list.as_slice().to_owned())
}
fn width(id: u64) -> usize {
    1usize << ((id & KVM_REG_SIZE_MASK) >> KVM_REG_SIZE_SHIFT)
}
pub fn save_processor(cpu: &VcpuFd, _: &Host) -> anyhow::Result<saved::Processor> {
    let mut saved = saved::Processor::default();
    for id in registers(cpu)? {
        let mut value = vec![0; width(id)];
        cpu.get_one_reg(id, &mut value)
            .with_context(|| format!("reading vCPU register {id:#x}"))?;
        saved.arm_registers.push(saved::ArmRegister { id, value });
    }
    saved.mp_state = cpu.get_mp_state()?.mp_state.to_le_bytes().to_vec();
    let e = cpu.get_vcpu_events()?.exception;
    saved.events = vec![e.serror_pending, e.serror_has_esr, e.ext_dabt_pending];
    saved.events.extend(e.serror_esr.to_le_bytes());
    Ok(saved)
}
pub fn restore_processor(cpu: &VcpuFd, saved: &saved::Processor, _: &Host) -> anyhow::Result<()> {
    let ids = registers(cpu)?;
    ensure!(
        ids.len() == saved.arm_registers.len(),
        "incompatible vCPU register count"
    );
    for (id, r) in ids.into_iter().zip(&saved.arm_registers) {
        ensure!(
            r.id == id && r.value.len() == width(id),
            "incompatible vCPU register {id:#x}"
        );
        let mut current = vec![0; width(id)];
        cpu.get_one_reg(id, &mut current)?;
        if current != r.value {
            cpu.set_one_reg(id, &r.value)
                .with_context(|| format!("writing vCPU register {id:#x}"))?;
        }
    }
    let mut events = kvm_vcpu_events::default();
    ensure!(saved.events.len() == 11, "bad ARM exception state");
    events.exception.serror_pending = saved.events[0];
    events.exception.serror_has_esr = saved.events[1];
    events.exception.ext_dabt_pending = saved.events[2];
    events.exception.serror_esr = u64::from_le_bytes(saved.events[3..].try_into()?);
    cpu.set_vcpu_events(&events)?;
    cpu.set_mp_state(kvm_mp_state {
        mp_state: u32::from_le_bytes(saved.mp_state.as_slice().try_into()?),
    })?;
    Ok(())
}
