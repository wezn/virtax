use super::{
    COMEBACK, DIST, DTB, ECAM, EVENT_SPI, Entry, HOTPLUG, ITS, KERNEL, MMIO, MMIO_SIZE, PROCESSORS,
    RAM, REDIST, SERIAL, SERIAL_INTERRUPT,
};
use crate::{fitting::Boot, vm::Room};
use anyhow::{Context, ensure};
use vm_fdt::{FdtReserveEntry, FdtWriter};
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

fn tree(size: u64, cpus: u8, args: &str, init: Option<(u64, u64)>) -> anyhow::Result<Vec<u8>> {
    let mut f = FdtWriter::new_with_mem_reserv(&[FdtReserveEntry::new(RAM, 8192)?])?;
    let root = f.begin_node("")?;
    f.property_string("compatible", "linux,dummy-virt")?;
    f.property_string("model", "Virtax ARM64")?;
    f.property_u32("#address-cells", 2)?;
    f.property_u32("#size-cells", 2)?;
    f.property_u32("interrupt-parent", 1)?;
    let aliases = f.begin_node("aliases")?;
    f.property_string("serial0", &format!("/serial@{SERIAL:x}"))?;
    f.end_node(aliases)?;
    let chosen = f.begin_node("chosen")?;
    f.property_string("bootargs", args)?;
    f.property_string("stdout-path", "serial0:115200n8")?;
    if let Some((start, end)) = init {
        f.property_u64("linux,initrd-start", start)?;
        f.property_u64("linux,initrd-end", end)?;
    }
    f.end_node(chosen)?;
    let mem = f.begin_node(&format!("memory@{RAM:x}"))?;
    f.property_string("device_type", "memory")?;
    f.property_array_u64("reg", &[RAM, size])?;
    f.end_node(mem)?;
    let processors = f.begin_node("cpus")?;
    f.property_u32("#address-cells", 1)?;
    f.property_u32("#size-cells", 0)?;
    for i in 0..cpus {
        let mpidr = mpidr(i);
        let cpu = f.begin_node(&format!("cpu@{mpidr:x}"))?;
        f.property_string("device_type", "cpu")?;
        f.property_string("compatible", "arm,arm-v8")?;
        f.property_u32("reg", mpidr)?;
        f.property_string("enable-method", "psci")?;
        f.end_node(cpu)?;
    }
    f.end_node(processors)?;
    let psci = f.begin_node("psci")?;
    f.property_string("compatible", "arm,psci-0.2")?;
    f.property_string("method", "hvc")?;
    f.end_node(psci)?;
    let timer = f.begin_node("timer")?;
    f.property_string("compatible", "arm,armv8-timer")?;
    f.property_array_u32("interrupts", &[1, 13, 4, 1, 14, 4, 1, 11, 4, 1, 10, 4])?;
    f.property_null("always-on")?;
    f.end_node(timer)?;
    let gic = f.begin_node(&format!("interrupt-controller@{DIST:x}"))?;
    f.property_string("compatible", "arm,gic-v3")?;
    f.property_phandle(1)?;
    f.property_u32("#interrupt-cells", 3)?;
    f.property_u32("#address-cells", 2)?;
    f.property_u32("#size-cells", 2)?;
    f.property_null("ranges")?;
    f.property_null("interrupt-controller")?;
    f.property_array_u64("reg", &[DIST, 0x10000, REDIST, u64::from(cpus) * 0x20000])?;
    let its = f.begin_node(&format!("msi-controller@{ITS:x}"))?;
    f.property_string("compatible", "arm,gic-v3-its")?;
    f.property_phandle(2)?;
    f.property_null("msi-controller")?;
    f.property_u32("#msi-cells", 1)?;
    f.property_array_u64("reg", &[ITS, 0x20000])?;
    f.end_node(its)?;
    f.end_node(gic)?;
    let uart = f.begin_node(&format!("serial@{SERIAL:x}"))?;
    f.property_string("compatible", "ns16550a")?;
    f.property_array_u64("reg", &[SERIAL, 8])?;
    f.property_array_u32("interrupts", &[0, SERIAL_INTERRUPT, 1])?;
    f.property_u32("clock-frequency", 1843200)?;
    f.end_node(uart)?;
    let guest = f.begin_node(&format!("virtax@{COMEBACK:x}"))?;
    f.property_string("compatible", "virtax,guest-v1")?;
    f.property_array_u64(
        "reg",
        &[
            COMEBACK,
            4096,
            HOTPLUG,
            crate::vm::hotplug::SIZE,
            PROCESSORS,
            crate::vm::processors::SIZE,
        ],
    )?;
    f.property_array_u32("interrupts", &[0, EVENT_SPI, 1])?;
    f.end_node(guest)?;
    let pci = f.begin_node(&format!("pcie@{ECAM:x}"))?;
    f.property_string("compatible", "pci-host-ecam-generic")?;
    f.property_string("device_type", "pci")?;
    f.property_u32("#address-cells", 3)?;
    f.property_u32("#size-cells", 2)?;
    f.property_u32("#interrupt-cells", 1)?;
    f.property_array_u32("bus-range", &[0, 0])?;
    f.property_array_u64("reg", &[ECAM, 1 << 20])?;
    f.property_array_u32(
        "ranges",
        &[
            0x02000000,
            0,
            MMIO as u32,
            0,
            MMIO as u32,
            0,
            MMIO_SIZE as u32,
        ],
    )?;
    f.property_array_u32("msi-map", &[0, 2, 0, 256])?;
    f.property_null("dma-coherent")?;
    f.end_node(pci)?;
    f.end_node(root)?;
    Ok(f.finish()?)
}

// KVM places sixteen uniprocessor cores per affinity level 1 group.
pub(super) fn mpidr(id: u8) -> u32 {
    u32::from(id & 15) | (u32::from(id >> 4) << 8)
}

pub fn boot(
    memory: &GuestMemoryMmap,
    size: u64,
    cpus: u8,
    room: Room,
    how: &Boot,
    _: &str,
) -> anyhow::Result<Entry> {
    let Boot::Kernel {
        kernel,
        command_line,
        initramfs,
    } = how
    else {
        anyhow::bail!("ARM64 requires direct Linux boot")
    };
    ensure!(
        cpus > 0 && cpus <= room.cpus,
        "invalid initial ARM CPU count"
    );
    ensure!(
        (128 << 20..=128u64 << 30).contains(&size),
        "unsupported ARM64 RAM size"
    );
    let image =
        std::fs::read(kernel.as_path()).with_context(|| format!("reading kernel {kernel}"))?;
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
    let pc = KERNEL
        .checked_add(field(8))
        .context("kernel address overflow")?;
    let end = pc
        .checked_add(field(16).max(image.len() as u64))
        .context("kernel size overflow")?;
    ensure!(end <= RAM + size, "kernel does not fit RAM");
    memory.write_slice(&image, GuestAddress(pc))?;
    let init = if let Some(path) = initramfs {
        let data = std::fs::read(path.as_path())?;
        // Keep the kernel and initrd in the same 32 GiB window.
        let start = (RAM + size.min(31 << 30))
            .checked_sub(data.len() as u64)
            .context("initrd too large")?
            & !0xfff;
        ensure!(start >= end, "initrd overlaps the kernel");
        memory.write_slice(&data, GuestAddress(start))?;
        Some((start, start + data.len() as u64))
    } else {
        None
    };
    // Linux discovers the full PSCI topology at boot. Only start the
    // requested subset until the guest driver receives an insertion event.
    let mut args = String::new();
    if cpus < room.cpus {
        args.push_str(&format!("maxcpus={cpus} "));
    }
    if room.memory > 0 {
        args.push_str("memhp_default_state=online_movable ");
    }
    args.push_str(command_line);
    let dtb = tree(size, room.cpus, &args, init)?;
    ensure!(dtb.len() as u64 <= KERNEL - DTB, "tree overlaps the kernel");
    memory.write_slice(&dtb, GuestAddress(DTB))?;
    Ok(Entry::Kernel(pc))
}
