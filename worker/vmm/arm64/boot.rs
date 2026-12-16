use crate::{bus, serial};
use anyhow::{Context, bail, ensure};
use kvm_bindings::*;
use kvm_ioctls::{DeviceFd, Kvm, VcpuExit, VmFd};
use std::io::{Read, Write};
use vm_memory::{Bytes, GuestAddress, GuestMemoryBackend, GuestMemoryMmap};
use vmm_sys_util::eventfd::EventFd;

const BASE: u64 = 0x40000000;
const SIZE: usize = 512 << 20;
const TREE: u64 = BASE + 0x10000000;
const INIT: u64 = BASE + 0x11000000;

fn gic(vm: &VmFd) -> anyhow::Result<DeviceFd> {
    let chip = vm.create_device(&mut kvm_create_device {
        type_: kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_V3,
        ..Default::default()
    })?;
    for (attr, addr) in [
        (KVM_VGIC_V3_ADDR_TYPE_DIST, 0x8000000u64),
        (KVM_VGIC_V3_ADDR_TYPE_REDIST, 0x80a0000),
    ] {
        chip.set_device_attr(&kvm_device_attr {
            group: KVM_DEV_ARM_VGIC_GRP_ADDR,
            attr: attr.into(),
            addr: std::ptr::from_ref(&addr) as u64,
            flags: 0,
        })?;
    }
    chip.set_device_attr(&kvm_device_attr {
        group: KVM_DEV_ARM_VGIC_GRP_CTRL,
        attr: KVM_DEV_ARM_VGIC_CTRL_INIT.into(),
        ..Default::default()
    })?;
    Ok(chip)
}

pub fn run() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let mut load = || -> anyhow::Result<Vec<u8>> {
        Ok(std::fs::read(
            args.next()
                .context("expected Image board.dtb initramfs.cpio")?,
        )?)
    };
    let image = load()?;
    let tree = load()?;
    let init = load()?;
    ensure!(
        image.get(56..60) == Some(b"ARM\x64"),
        "expected uncompressed ARM64 Linux Image"
    );
    let field = |i| {
        u64::from_le_bytes(
            image[i..i + 8]
                .try_into()
                .expect("validated ARM64 Image header"),
        )
    };
    let offset = field(8);
    ensure!(
        offset
            .checked_add(field(16).max(image.len() as u64))
            .is_some_and(|end| end <= TREE - BASE),
        "Image overlaps DTB"
    );
    ensure!(
        tree.len() <= 2 << 20 && init.len() <= SIZE - (INIT - BASE) as usize,
        "boot payload too large"
    );
    let ram = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(BASE), SIZE)])?;
    ram.write_slice(&image, GuestAddress(BASE + offset))?;
    ram.write_slice(&tree, GuestAddress(TREE))?;
    ram.write_slice(&init, GuestAddress(INIT))?;
    let kvm = Kvm::new()?;
    let vm = kvm.create_vm()?;
    // SAFETY: one disjoint region backed by ram, which outlives the VM and its vCPU.
    unsafe {
        vm.set_user_memory_region(kvm_userspace_memory_region {
            guest_phys_addr: BASE,
            memory_size: SIZE as u64,
            userspace_addr: ram.get_host_address(GuestAddress(BASE))? as u64,
            ..Default::default()
        })?;
    }
    let mut cpu = vm.create_vcpu(0)?;
    let mut target = kvm_vcpu_init::default();
    vm.get_preferred_target(&mut target)?;
    target.features[0] |= 1 << KVM_ARM_VCPU_PSCI_0_2;
    cpu.vcpu_init(&target)?;
    let _chip = gic(&vm).context("create GICv3")?;
    // KVM core register offsets are in 32-bit words. x0 = FDT, PC = Image, PSTATE = masked EL1h.
    for (word, value) in [(0, TREE), (64, BASE + offset), (66, 0x3c5)] {
        cpu.set_one_reg(
            KVM_REG_ARM64 | KVM_REG_SIZE_U64 | u64::from(KVM_REG_ARM_CORE) | word,
            &value.to_le_bytes(),
        )?;
    }
    let irq = EventFd::new(0)?;
    // The default ARM IRQ routing table indexes SPIs from zero (SPI 1 = INTID 33).
    vm.register_irqfd(&irq, 1)?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut bus = bus::Bus::default();
    let port = std::sync::Arc::new(std::sync::Mutex::new(serial::Port::new(irq, tx)));
    bus.insert(0x9000000, 8, port.clone());
    std::thread::spawn(move || {
        let mut buf = [0; 64];
        let mut input = std::io::stdin().lock();
        while let Ok(n @ 1..) = input.read(&mut buf) {
            let mut pending = &buf[..n];
            while !pending.is_empty() {
                let taken = bus::lock(&port).type_in(pending);
                if taken == 0 {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                pending = &pending[taken..];
            }
        }
    });
    let mut stdout = std::io::stdout().lock();
    loop {
        match cpu.run()? {
            VcpuExit::MmioRead(a, d) => bus.read(a, d),
            VcpuExit::MmioWrite(a, d) => {
                bus.write(a, d);
                while let Ok(bytes) = rx.try_recv() {
                    stdout.write_all(&bytes)?;
                    stdout.flush()?;
                }
            }
            VcpuExit::SystemEvent(KVM_SYSTEM_EVENT_SHUTDOWN, _) | VcpuExit::Shutdown => {
                return Ok(());
            }
            other => bail!("unexpected KVM exit {other:?}"),
        }
    }
}
