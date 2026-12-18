//! State for an ARM64 point. KVM stores the ITS tables and pending
//! LPIs in guest RAM, so callers must copy RAM *after* saving the chips.
use super::flash::{self, Flash};
use super::fw_cfg::{self, FwCfg};
use super::{DIST, ITS, REDIST, boot::mpidr};
use crate::proto::saved;
use crate::vm::bus::{Bus, lock};
use anyhow::{Context, ensure};
use kvm_bindings::*;
use kvm_ioctls::{DeviceFd, Kvm, VcpuFd, VmFd};
use std::sync::{Arc, Mutex};
use vmm_sys_util::fam::FamStruct;

// ARM64 points require the same CPU model and feature registers. A bit-by-bit
// superset test would be wrong for ARM's multi-bit architectural fields.
// MIDR, PFR0..2, DFR0..1, ISAR0..2, MMFR0..3, CTR.
const FEATURES: [u16; 14] = [
    0xc000, 0xc020, 0xc021, 0xc022, 0xc028, 0xc029, 0xc030, 0xc031, 0xc032, 0xc038, 0xc039, 0xc03a,
    0xc03b, 0xd801,
];
fn sysreg(id: u16) -> u64 {
    KVM_REG_ARM64 | KVM_REG_SIZE_U64 | u64::from(KVM_REG_ARM64_SYSREG) | u64::from(id)
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Shown([u64; FEATURES.len()]);
impl std::fmt::Display for Shown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("aarch64-gicv3-its-v1")?;
        for value in self.0 {
            write!(f, "/{value:x}")?;
        }
        Ok(())
    }
}
impl std::str::FromStr for Shown {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> anyhow::Result<Self> {
        let mut parts = s.split('/');
        ensure!(
            parts.next() == Some("aarch64-gicv3-its-v1"),
            "unrecognized ARM64 CPU model"
        );
        let mut shown = Self::default();
        for value in &mut shown.0 {
            *value = u64::from_str_radix(parts.next().context("missing CPU feature")?, 16)?;
        }
        ensure!(parts.next().is_none(), "unexpected CPU feature");
        Ok(shown)
    }
}
impl Shown {
    pub(super) fn midr(&self) -> u64 {
        self.0[0]
    }
    pub fn here() -> anyhow::Result<Self> {
        let vm = Kvm::new()?.create_vm()?;
        let cpu = vm.create_vcpu(0)?;
        super::initialize(&vm, std::slice::from_ref(&cpu))?;
        shown_here(&cpu)
    }
    pub fn lacks(&self, host: &Self) -> Vec<String> {
        FEATURES
            .iter()
            .zip(self.0)
            .zip(host.0)
            .filter(|((_, a), b)| a != b)
            .map(|((id, a), b)| format!("ARM CPU register {id:#06x} requires {a:#x}, has {b:#x}"))
            .collect()
    }
}
pub fn shown_here(cpu: &VcpuFd) -> anyhow::Result<Shown> {
    let mut shown = Shown::default();
    for (id, value) in FEATURES.into_iter().zip(&mut shown.0) {
        let mut bytes = [0; 8];
        cpu.get_one_reg(sysreg(id), &mut bytes)?;
        *value = u64::from_le_bytes(bytes);
    }
    Ok(shown)
}
pub fn shown_saved<'a>(
    cpus: impl IntoIterator<Item = &'a saved::Processor>,
) -> anyhow::Result<Shown> {
    let mut found = None;
    for p in cpus {
        let mut shown = Shown::default();
        for (id, value) in FEATURES.into_iter().zip(&mut shown.0) {
            let reg = p
                .arm_registers
                .iter()
                .find(|r| r.id == sysreg(id))
                .context("missing ARM CPU feature")?;
            *value = u64::from_le_bytes(reg.value.as_slice().try_into()?);
        }
        ensure!(
            found.as_ref().is_none_or(|first| first == &shown),
            "inconsistent saved vCPU features"
        );
        found = Some(shown);
    }
    found.context("missing ARM64 registers")
}

pub struct Host {
    _flash: Option<crate::vm::memory::Shown>,
    config: Option<Arc<Mutex<FwCfg>>>,
    variables: Option<Arc<Mutex<Flash>>>,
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

// KVM drives the virtual and non-secure physical timer PPIs from the
// restored timer registers. A sampled high level in the VGIC would swallow
// the first assertion from the new timer, leaving the guest asleep forever.
// Preserve the pending and active registers and every non-timer input.
fn restored_level(group: u32, attr: u64, value: u64) -> u64 {
    if group == L && attr as u32 == 0 {
        value & !((1 << 27) | (1 << 30))
    } else {
        value
    }
}

impl Host {
    pub fn new(
        vm: &VmFd,
        cpus: u8,
        boot: &crate::fitting::Boot,
        machine: &str,
        online: u8,
    ) -> anyhow::Result<Self> {
        let flash = if let crate::fitting::Boot::Firmware { firmware } = boot {
            let file = std::fs::File::open(firmware.as_path())
                .with_context(|| format!("opening ARM firmware {firmware}"))?;
            let size = file.metadata()?.len();
            ensure!(
                size.is_multiple_of(4096) && (4096..=64 << 20).contains(&size),
                "ARM firmware must be a page-aligned ArmVirt flash image up to 64 MiB"
            );
            let mapping = crate::assets::Mapping::private(&file, 0, size)?;
            // Slots 0..=2 hold RAM, optional memory growth and assets.
            Some(crate::vm::memory::show_readonly(
                vm,
                3,
                std::sync::Arc::new(mapping),
                0,
            )?)
        } else {
            None
        };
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
        Ok(Self {
            config: flash
                .as_ref()
                .map(|_| Arc::new(Mutex::new(FwCfg::new(machine, online, cpus)))),
            variables: flash
                .as_ref()
                .map(|_| Arc::new(Mutex::new(Flash::default()))),
            _flash: flash,
            gic,
            its,
            cpus,
        })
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

    pub fn register_firmware(&self, bus: &mut Bus) {
        if let Some(config) = &self.config {
            bus.insert(fw_cfg::BASE, fw_cfg::SIZE, config.clone());
        }
        if let Some(variables) = &self.variables {
            bus.insert(flash::BASE, flash::SIZE, variables.clone());
        }
    }

    pub fn save_chips(&self) -> anyhow::Result<saved::Chips> {
        control(&self.its, KVM_DEV_ARM_ITS_SAVE_TABLES)?;
        control(&self.gic, KVM_DEV_ARM_VGIC_SAVE_PENDING_TABLES)?;
        let mut chips = saved::Chips {
            arm_fw_cfg: self.config.as_ref().map(|cfg| lock(cfg).cursor),
            arm_flash: self.variables.as_ref().map(|flash| lock(flash).0.clone()),
            ..Default::default()
        };
        for (group, attr) in self.registers() {
            let value = read(if group == I { &self.its } else { &self.gic }, group, attr)?;
            chips
                .arm_interrupts
                .push(saved::ArmInterrupt { group, attr, value });
        }
        Ok(chips)
    }
    pub fn restore_chips(&self, chips: &saved::Chips) -> anyhow::Result<()> {
        if let Some(cursor) = chips.arm_fw_cfg {
            let config = self
                .config
                .as_ref()
                .context("saved firmware configuration requires UEFI")?;
            lock(config).restore(cursor)?;
        }
        match (&self.variables, &chips.arm_flash) {
            (Some(flash), Some(state)) => lock(flash).restore(state)?,
            (None, None) => {}
            _ => anyhow::bail!("ARM firmware and saved flash differ"),
        }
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
                restored_level(group, attr, reg.value),
            )?;
        }
        Ok(())
    }
}

fn registers(cpu: &VcpuFd) -> anyhow::Result<Vec<u64>> {
    let mut list = RegList::new(kvm_reg_list::max_len()).map_err(|e| anyhow::anyhow!("{e:?}"))?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_cpu_features_must_be_an_exact_match() {
        let cpu = Shown(std::array::from_fn(|i| i as u64));
        assert_eq!(cpu.to_string().parse::<Shown>().unwrap(), cpu);
        assert!("aarch64-gicv3-its-v1".parse::<Shown>().is_err());
        assert!(shown_saved([]).is_err());
        let mut other = cpu.clone();
        other.0[1] |= 4;
        assert_eq!(cpu.lacks(&other).len(), 1);
        assert!(cpu.lacks(&cpu).is_empty());
    }

    #[test]
    fn every_saved_processor_must_supply_the_same_complete_feature_set() {
        let cpu = saved::Processor {
            arm_registers: FEATURES
                .into_iter()
                .map(|id| saved::ArmRegister {
                    id: sysreg(id),
                    value: u64::from(id).to_le_bytes().to_vec(),
                })
                .collect(),
            ..Default::default()
        };
        let mut other = cpu.clone();
        let shown = shown_saved([&cpu, &other]).unwrap();
        assert_eq!(shown.midr(), u64::from(FEATURES[0]));
        other.arm_registers[0].value[0] ^= 1;
        assert!(shown_saved([&cpu, &other]).is_err());
        other.arm_registers[0].value.pop();
        assert!(shown_saved([&other]).is_err());
        other.arm_registers.remove(0);
        assert!(shown_saved([&other]).is_err());
    }

    #[test]
    fn timer_levels_are_regenerated_only_for_private_inputs() {
        let high = (1 << 27) | (1 << 30) | 0x8001;
        for cpu in [0, 1, 0x100] {
            assert_eq!(restored_level(L, cpu << 32, high), 0x8001);
        }
        assert_eq!(restored_level(L, 32, high), high);
        assert_eq!(restored_level(R, 0x10200, high), high);
        assert_eq!(restored_level(I, 0, high), high);
    }
}
