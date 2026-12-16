use anyhow::Context;
use kvm_bindings::{
    CpuId, KVM_IRQCHIP_IOAPIC, KVM_IRQCHIP_PIC_MASTER, KVM_IRQCHIP_PIC_SLAVE,
    KVM_MAX_CPUID_ENTRIES, Msrs, kvm_clock_data, kvm_cpuid_entry2, kvm_irqchip, kvm_msr_entry,
    kvm_xsave,
};
use kvm_ioctls::{Cap, Kvm, VcpuFd, VmFd};
use zerocopy::{FromBytes, Immutable, IntoBytes};

use super::cpu;
use super::shown::Shown;
use crate::proto::saved;

const CHUNK: usize = 128;
const TSC: u32 = 0x10;
const TSC_DEADLINE: u32 = 0x6e0;
const CHIPS: [u32; 3] = [
    KVM_IRQCHIP_PIC_MASTER,
    KVM_IRQCHIP_PIC_SLAVE,
    KVM_IRQCHIP_IOAPIC,
];

fn bytes<T: IntoBytes + Immutable>(value: &T) -> Vec<u8> {
    value.as_bytes().to_vec()
}

fn read<T: FromBytes>(bytes: &[u8], what: &str) -> anyhow::Result<T> {
    T::read_from_bytes(bytes).map_err(|_| {
        anyhow::anyhow!(
            "the saved {what} has {} bytes where this vmm keeps {}",
            bytes.len(),
            size_of::<T>()
        )
    })
}

pub struct Host {
    msrs: Vec<u32>,
    cpuid: CpuId,
}

impl Host {
    pub fn new(kvm: &Kvm) -> anyhow::Result<Self> {
        let msrs = kvm
            .get_msr_index_list()
            .context("cannot list the processor's MSRs")?
            .as_slice()
            .to_vec();
        let cpuid = kvm.get_supported_cpuid(KVM_MAX_CPUID_ENTRIES)?;
        let xsave = kvm.check_extension_int(Cap::Xsave2);
        anyhow::ensure!(
            usize::try_from(xsave).unwrap_or(0) <= size_of::<kvm_xsave>(),
            "the processor's XSAVE area of {xsave} bytes is larger than this vmm keeps"
        );
        Ok(Self { msrs, cpuid })
    }
}

fn read_msrs(vcpu: &VcpuFd, indices: &[u32]) -> anyhow::Result<Vec<kvm_msr_entry>> {
    let mut read = Vec::with_capacity(indices.len());
    let mut rest = indices;
    while !rest.is_empty() {
        let chunk = &rest[..rest.len().min(CHUNK)];
        let entries: Vec<_> = chunk
            .iter()
            .map(|&index| kvm_msr_entry {
                index,
                ..Default::default()
            })
            .collect();
        let mut msrs =
            Msrs::from_entries(&entries).map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let count = vcpu.get_msrs(&mut msrs)?.min(chunk.len());
        read.extend_from_slice(&msrs.as_slice()[..count]);
        rest = &rest[count..];
        if count < chunk.len() {
            rest = &rest[1..];
        }
    }
    Ok(read)
}

pub fn save_processor(vcpu: &VcpuFd, host: &Host) -> anyhow::Result<saved::Processor> {
    let mut last = std::time::Instant::now();
    let mut took = Vec::with_capacity(11);
    let mut step = |name: &'static str| {
        took.push(format!("{name}={}", last.elapsed().as_micros()));
        last = std::time::Instant::now();
    };
    let mp_state = vcpu.get_mp_state()?;
    step("mp_state");
    let regs = vcpu.get_regs()?;
    step("regs");
    let sregs = vcpu.get_sregs()?;
    step("sregs");
    let xsave = vcpu.get_xsave()?;
    step("xsave");
    let xcrs = vcpu.get_xcrs()?;
    step("xcrs");
    let debug_regs = vcpu.get_debug_regs()?;
    step("debug_regs");
    let lapic = vcpu.get_lapic()?;
    step("lapic");
    let tsc_khz = vcpu.get_tsc_khz().unwrap_or(0);
    step("tsc_khz");
    let cpuid = vcpu.get_cpuid2(KVM_MAX_CPUID_ENTRIES)?;
    step("cpuid");
    let msrs = read_msrs(vcpu, &host.msrs)?;
    step("msrs");
    let events = vcpu.get_vcpu_events()?;
    step("events");
    tracing::debug!(
        steps_us = took.join(" "),
        msrs = msrs.len(),
        "a processor's state is read"
    );
    Ok(saved::Processor {
        cpuid: cpuid.as_slice().iter().map(bytes).collect(),
        mp_state: bytes(&mp_state),
        regs: bytes(&regs),
        sregs: bytes(&sregs),
        xsave: bytes(&xsave),
        xcrs: bytes(&xcrs),
        debug_regs: bytes(&debug_regs),
        lapic: bytes(&lapic),
        msrs: msrs
            .iter()
            .map(|entry| saved::Msr {
                index: entry.index,
                data: entry.data,
            })
            .collect(),
        events: bytes(&events),
        tsc_khz,
        arm_registers: Vec::new(),
    })
}

fn entries(saved: &saved::Processor) -> anyhow::Result<Vec<kvm_cpuid_entry2>> {
    saved
        .cpuid
        .iter()
        .map(|entry| read::<kvm_cpuid_entry2>(entry, "CPUID entry"))
        .collect()
}

/// What the machine whose processors are `saved` was shown, by any of them,
/// kept by it for life: on whichever host it is restored, it is shown this
/// again, and the restore asks the host for no more than this.
pub fn shown_saved<'a>(
    saved: impl IntoIterator<Item = &'a saved::Processor>,
) -> anyhow::Result<Shown> {
    let mut all = Vec::new();
    for processor in saved {
        all.extend(entries(processor)?);
    }
    Ok(Shown::of_machine(&all))
}

/// What a machine started here with `count` processors is shown.
pub fn shown_here(kvm: &Kvm, count: u8) -> anyhow::Result<Shown> {
    Ok(Shown::of_machine(
        cpu::cpuid(kvm, 0, u32::from(count))?.as_slice(),
    ))
}

/// The CPUID of processor `id` of `count` of the machine whose processor 0
/// is `first`: what `first` shows it, wherever it now runs.
fn placed_as(first: &saved::Processor, id: u8, count: u8) -> anyhow::Result<CpuId> {
    let mut entries = entries(first)?;
    cpu::place(&mut entries, u32::from(id), u32::from(count));
    CpuId::from_entries(&entries).map_err(|error| anyhow::anyhow!("{error:?}"))
}

/// Sets processor `id` of `count`, which the saved state does not hold, to
/// show the machine what `first`, its processor 0, shows it, so that it
/// shows no more when it is plugged in on a host that has more.
pub fn processor_as(
    vcpu: &VcpuFd,
    first: &saved::Processor,
    id: u8,
    count: u8,
) -> anyhow::Result<()> {
    vcpu.set_cpuid2(&placed_as(first, id, count)?)
        .context("this host does not take the machine's CPUID")?;
    count_as(vcpu, first)?;
    cpu::msrs(vcpu)?;
    cpu::local_interrupts(vcpu)
}

/// The rate, in kHz, at which a processor of the machine whose processor
/// was saved counting at `saved` is set to count, here where it would count
/// at `here`: none when it already counts so, or when the state is of a vmm
/// that did not keep it.
fn rate(saved: u32, here: Option<u32>) -> Option<u32> {
    (saved != 0 && here != Some(saved)).then_some(saved)
}

/// Sets `vcpu` to count time at the rate `saved` was saved counting at.
fn count_as(vcpu: &VcpuFd, saved: &saved::Processor) -> anyhow::Result<()> {
    if let Some(khz) = rate(saved.tsc_khz, vcpu.get_tsc_khz().ok()) {
        vcpu.set_tsc_khz(khz)
            .with_context(|| format!("this host cannot run the machine's clock at {khz} kHz"))?;
    }
    Ok(())
}

fn check_features(saved: &[kvm_cpuid_entry2], host: &CpuId) -> anyhow::Result<()> {
    let missing = Shown::of_machine(saved).lacks(&Shown::of_host(host));
    anyhow::ensure!(
        missing.is_empty(),
        "this host's processor lacks features the machine uses: {}",
        missing.join(", ")
    );
    Ok(())
}

pub fn restore_processor(
    vcpu: &VcpuFd,
    saved: &saved::Processor,
    host: &Host,
) -> anyhow::Result<()> {
    let entries = entries(saved)?;
    check_features(&entries, &host.cpuid)?;
    let cpuid = CpuId::from_entries(&entries).map_err(|error| anyhow::anyhow!("{error:?}"))?;
    vcpu.set_cpuid2(&cpuid)
        .context("this host does not take the machine's CPUID")?;
    count_as(vcpu, saved)?;
    vcpu.set_mp_state(read(&saved.mp_state, "processor state")?)?;
    vcpu.set_regs(&read(&saved.regs, "registers")?)?;
    vcpu.set_sregs(&read(&saved.sregs, "special registers")?)?;
    let xsave: kvm_xsave = read(&saved.xsave, "XSAVE area")?;
    // SAFETY: the area is a whole kvm_xsave, the size KVM_SET_XSAVE reads.
    unsafe { vcpu.set_xsave(&xsave) }
        .context("this host does not take the machine's XSAVE area")?;
    vcpu.set_xcrs(&read(&saved.xcrs, "extended control registers")?)?;
    vcpu.set_debug_regs(&read(&saved.debug_regs, "debug registers")?)?;
    vcpu.set_lapic(&read(&saved.lapic, "local APIC")?)?;
    let mut msrs: Vec<_> = saved
        .msrs
        .iter()
        .map(|msr| kvm_msr_entry {
            index: msr.index,
            data: msr.data,
            ..Default::default()
        })
        .collect();
    msrs.sort_by_key(|entry| match entry.index {
        TSC => 0,
        TSC_DEADLINE => 2,
        _ => 1,
    });
    for chunk in msrs.chunks(CHUNK) {
        let wrapped = Msrs::from_entries(chunk).map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let written = vcpu.set_msrs(&wrapped)?;
        if let Some(refused) = chunk.get(written) {
            anyhow::bail!(
                "this host does not take the machine's MSR {:#x}",
                refused.index
            );
        }
    }
    vcpu.set_vcpu_events(&read(&saved.events, "pending events")?)?;
    Ok(())
}

pub fn save_chips(vm: &VmFd) -> anyhow::Result<saved::Chips> {
    let clock = vm.get_clock()?;
    let irqchips = CHIPS
        .iter()
        .map(|&chip_id| {
            let mut chip = kvm_irqchip {
                chip_id,
                ..Default::default()
            };
            vm.get_irqchip(&mut chip)?;
            Ok(bytes(&chip))
        })
        .collect::<anyhow::Result<_>>()?;
    Ok(saved::Chips {
        clock: bytes(&clock),
        irqchips,
        arm_interrupts: Vec::new(),
        arm_flash: None,
        arm_fw_cfg: None,
    })
}

pub fn restore_chips(vm: &VmFd, saved: &saved::Chips) -> anyhow::Result<()> {
    anyhow::ensure!(
        saved.irqchips.len() == CHIPS.len(),
        "the state has {} interrupt controllers where a machine has {}",
        saved.irqchips.len(),
        CHIPS.len()
    );
    for (chip, &chip_id) in saved.irqchips.iter().zip(&CHIPS) {
        let chip: kvm_irqchip = read(chip, "interrupt controller")?;
        anyhow::ensure!(
            chip.chip_id == chip_id,
            "the state's interrupt controllers are out of order"
        );
        vm.set_irqchip(&chip)?;
    }
    let mut clock: kvm_clock_data = read(&saved.clock, "clock")?;
    clock.flags = 0;
    vm.set_clock(&clock)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(function: u32, ecx: u32, edx: u32) -> kvm_cpuid_entry2 {
        kvm_cpuid_entry2 {
            function,
            ecx,
            edx,
            ..Default::default()
        }
    }

    #[test]
    fn a_feature_the_host_lacks_keeps_the_machine_from_carrying_on() {
        let host = CpuId::from_entries(&[entry(1, 0b0110, 0)]).expect("a CPUID fits");
        assert!(check_features(&[entry(1, 0b0010, 0)], &host).is_ok());
        let refused =
            check_features(&[entry(1, 0b1010, 0)], &host).expect_err("the host lacks bit 3");
        assert!(refused.to_string().contains("0x8"), "{refused}");
    }

    #[test]
    fn a_machine_restored_keeps_what_it_was_shown_where_it_started_not_what_this_host_shows() {
        let older = [entry(1, 0b0010, 0)];
        let saved = saved::Processor {
            cpuid: older.iter().map(bytes).collect(),
            ..Default::default()
        };
        let host = CpuId::from_entries(&[entry(1, 0b0110, 0b1)]).expect("a CPUID fits");
        let kept = shown_saved([&saved]).expect("its CPUID reads");
        assert_eq!(kept, Shown::of_machine(&older));
        assert_ne!(kept, Shown::of_machine(host.as_slice()));
        assert!(kept.lacks(&Shown::of_host(&host)).is_empty());
    }

    #[test]
    fn a_processor_given_after_a_restore_shows_what_processor_0_was_shown_not_what_this_host_shows()
    {
        let older = [
            kvm_cpuid_entry2 {
                function: 1,
                ebx: 2 << 16,
                ecx: 0b0010,
                ..Default::default()
            },
            kvm_cpuid_entry2 {
                function: 0xb,
                index: 1,
                ..Default::default()
            },
        ];
        let first = saved::Processor {
            cpuid: older.iter().map(bytes).collect(),
            ..Default::default()
        };
        let host = CpuId::from_entries(&[entry(1, 0b0110, 0b1)]).expect("a CPUID fits");
        let given = placed_as(&first, 1, 2).expect("its CPUID reads");
        let shown = Shown::of_machine(given.as_slice());
        assert_eq!(shown, shown_saved([&first]).expect("its CPUID reads"));
        assert_ne!(shown, Shown::of_machine(host.as_slice()));
        let leaf = |function| {
            given
                .as_slice()
                .iter()
                .find(|entry| entry.function == function)
                .copied()
                .expect("the leaf is kept")
        };
        assert_eq!(leaf(1).ebx >> 24, 1);
        assert_eq!(leaf(0xb).edx, 1);
    }

    #[test]
    fn a_processor_given_after_a_restore_counts_time_at_processor_0_s_saved_rate_not_this_host_s() {
        let first = saved::Processor {
            tsc_khz: 2_100_000,
            ..Default::default()
        };
        let other_host = Some(3_000_000);
        assert_eq!(rate(first.tsc_khz, other_host), Some(2_100_000));
        assert_eq!(
            rate(first.tsc_khz, Some(2_100_000)),
            None,
            "a host that counts so already is left as it is"
        );
        assert_eq!(
            rate(0, other_host),
            None,
            "a state of a vmm that kept no rate leaves the host's"
        );
    }

    /// On a real vcpu: a machine saved with one processor present, on a set
    /// older than this host's and at another clock rate, is restored with a
    /// room of two; processor 1, which the state does not hold, is given
    /// processor 0's set and rate, and its own place.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_a_processor_the_state_does_not_hold_is_given_processor_0_s_set_and_rate() {
        let kvm = Kvm::new().expect("KVM");
        let made = || {
            let vm = kvm.create_vm().expect("a VM");
            super::super::create(&vm).expect("its interrupt controllers");
            vm
        };
        let leaf = |cpuid: &CpuId, function: u32| {
            cpuid
                .as_slice()
                .iter()
                .find(|entry| entry.function == function && entry.index == 0)
                .copied()
                .unwrap_or_else(|| panic!("leaf {function:#x} is there"))
        };

        let saving = made();
        let first = saving.create_vcpu(0).expect("processor 0");
        let mut older = cpu::cpuid(&kvm, 0, 2).expect("this host's CPUID, for a room of two");
        let dropped = {
            let used = cpu::FEATURES
                .iter()
                .find(|feature| feature.function == 7 && feature.index == 0)
                .and_then(|feature| {
                    feature
                        .registers
                        .iter()
                        .find(|(register, _)| *register == cpu::Register::Ebx)
                })
                .map(|(_, mask)| *mask)
                .expect("leaf 7 is a feature leaf");
            let entry = older
                .as_mut_slice()
                .iter_mut()
                .find(|entry| entry.function == 7 && entry.index == 0)
                .expect("leaf 7");
            let given = entry.ebx & used;
            assert_ne!(given, 0, "this host shows something of leaf 7 Ebx");
            let bit = given.isolate_lowest_one();
            entry.ebx &= !bit;
            bit
        };
        first.set_cpuid2(&older).expect("KVM takes the older set");
        cpu::msrs(&first).expect("its MSRs");
        let here_khz = first.get_tsc_khz().expect("this host's rate");
        let scales =
            kvm.check_extension(Cap::TscControl) && first.set_tsc_khz(here_khz / 10 * 9).is_ok();
        let host = Host::new(&kvm).expect("the host");
        let saved = save_processor(&first, &host).expect("processor 0 is saved");

        let restoring = made();
        let zero = restoring.create_vcpu(0).expect("processor 0");
        let one = restoring.create_vcpu(1).expect("processor 1");
        restore_processor(&zero, &saved, &host).expect("processor 0 is restored");
        processor_as(&one, &saved, 1, 2).expect("KVM takes processor 0's set for processor 1");

        let given = one
            .get_cpuid2(KVM_MAX_CPUID_ENTRIES)
            .expect("processor 1's CPUID reads back");
        let kept =
            CpuId::from_entries(&entries(&saved).expect("its CPUID reads")).expect("a CPUID fits");
        assert_eq!(
            leaf(&given, 7),
            leaf(&kept, 7),
            "processor 1 shows leaf 7 as processor 0 was saved with it"
        );
        assert_eq!(leaf(&given, 7).ebx & dropped, 0, "not this host's leaf 7");
        let here = shown_here(&kvm, 2).expect("this host's set");
        let older = shown_saved([&saved]).expect("its CPUID reads");
        assert!(
            older.lacks(&here).is_empty() && !here.lacks(&older).is_empty(),
            "the saved set has fewer bits than this host's: {older} against {here}"
        );
        assert_eq!(
            Shown::of_machine(given.as_slice()),
            older,
            "processor 1 keeps the older set"
        );
        let (one_leaf, kept_leaf) = (leaf(&given, 1), leaf(&kept, 1));
        assert_eq!(
            (
                one_leaf.eax,
                one_leaf.ecx,
                one_leaf.edx,
                one_leaf.ebx & 0x00ff_ffff
            ),
            (
                kept_leaf.eax,
                kept_leaf.ecx,
                kept_leaf.edx,
                kept_leaf.ebx & 0x00ff_ffff
            ),
            "processor 1 shows leaf 1 as processor 0 was saved with it"
        );
        assert_eq!(one_leaf.ebx >> 24, 1, "its APIC id is its own");
        assert_eq!(leaf(&given, 0xb).edx, 1, "its topology id is its own");
        assert_eq!(
            Shown::of_machine(given.as_slice()),
            shown_saved([&saved]).expect("its CPUID reads")
        );
        assert_ne!(
            Shown::of_machine(given.as_slice()),
            shown_here(&kvm, 2).expect("this host's set"),
            "it is not this host's set"
        );

        if scales {
            assert_eq!(
                one.get_tsc_khz().expect("its rate reads"),
                saved.tsc_khz,
                "processor 1 counts at processor 0's saved rate"
            );
            assert_ne!(saved.tsc_khz, here_khz, "not this host's rate");
        } else {
            eprintln!(
                "this host cannot scale the TSC from {here_khz} kHz: the rate given to processor 1 is not checked here"
            );
        }
    }

    #[test]
    fn a_machine_is_shown_what_any_of_its_saved_processors_shows_it() {
        let processor = |ecx| saved::Processor {
            cpuid: vec![bytes(&entry(1, ecx, 0))],
            ..Default::default()
        };
        let (first, second) = (processor(0b0010), processor(0b1000));
        let shown = shown_saved([&first, &second]).expect("their CPUIDs read");
        assert_eq!(shown, Shown::of_machine(&[entry(1, 0b1010, 0)]));
        let host = CpuId::from_entries(&[entry(1, 0b0010, 0)]).expect("a CPUID fits");
        assert!(
            !shown.lacks(&Shown::of_host(&host)).is_empty(),
            "a host that lacks what only the second processor shows is found lacking early, as its restore would find it"
        );
    }

    #[test]
    fn what_the_vmm_or_the_guest_sets_itself_is_not_asked_of_the_host() {
        let host = CpuId::from_entries(&[entry(1, 0, 0)]).expect("a CPUID fits");
        let ours = (1 << 31) | (1 << 24) | (1 << 27);
        assert!(check_features(&[entry(1, ours, (1 << 28) | (1 << 9))], &host).is_ok());
    }

    #[test]
    fn a_saved_structure_of_the_wrong_size_is_refused() {
        let wrong = read::<kvm_clock_data>(&[0; 12], "clock").expect_err("12 bytes are no clock");
        assert!(wrong.to_string().contains("48"), "{wrong}");
    }
}
