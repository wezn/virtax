//! AML shared by the x86 and Arm firmware.
use crate::vm::Room;
use crate::vm::processors::{EJECT, INSERTING, PRESENT, REMOVING};
use acpi_tables::aml::{
    self, And, BufferData, EISAName, Field, FieldAccessType, FieldEntry, FieldLockRule,
    FieldUpdateRule, If, Interrupt, Local, Method, MethodCall, Name, Notify, OpRegion,
    OpRegionSpace, Package, Path, ResourceTemplate, Return, Store, ZERO,
};
use acpi_tables::{Aml, AmlSink};

pub(super) const OEM: [u8; 6] = *b"VIRTAX";
pub(super) const TABLE: [u8; 8] = *b"VIRTAXVM";
pub(super) const REVISION: u32 = 1;
const GENERATION: &str = "\\_SB_.VGEN";
const GENERATION_CHANGED: u8 = 0x80;
const POWER_BUTTON: &str = "\\_SB_.PWRB";
const BUTTON_PRESSED: u8 = 0x80;
const SLOTS_EVENT: &str = "\\_SB_.PCI0.EVTS";
const SLOTS_CHANGED: &str = "\\_SB_.PCI0.PCNT";
const EJECTED: &str = "\\_SB_.PCI0.B0EJ";
const PROCESSORS_CHANGED: &str = "\\_SB_.CPUS.CSCN";
const DEVICE_CHECK: u8 = 1;
const EJECT_REQUEST: u8 = 3;

pub(super) struct Raw(Vec<u8>);

impl Aml for Raw {
    fn to_aml_bytes(&self, sink: &mut dyn AmlSink) {
        sink.vec(&self.0);
    }
}

fn slot_name(slot: usize) -> String {
    format!("S{slot:03X}")
}

pub(super) fn slots(at: u64) -> Raw {
    let mut out = Vec::new();
    let base = at as u32;
    let length = crate::vm::hotplug::SIZE as u32;
    OpRegion::new("PCST".into(), OpRegionSpace::SystemMemory, &base, &length)
        .to_aml_bytes(&mut out);
    Field::new(
        "PCST".into(),
        FieldAccessType::DWord,
        FieldLockRule::NoLock,
        FieldUpdateRule::WriteAsZeroes,
        vec![
            FieldEntry::Named(*b"PCIU", 32),
            FieldEntry::Named(*b"PCID", 32),
            FieldEntry::Named(*b"B0EJ", 32),
            FieldEntry::Named(*b"EVTS", 32),
        ],
    )
    .to_aml_bytes(&mut out);
    for slot in 1..crate::vm::pci::SLOTS {
        let address = (slot as u32) << 16;
        let number = slot as u32;
        let mask = 1u32 << slot;
        let ejected: Path = EJECTED.into();
        let store = Store::new(&ejected, &mask);
        let eject = Method::new("_EJ0".into(), 1, false, vec![&store]);
        let names = [
            Name::new("_ADR".into(), &address),
            Name::new("_SUN".into(), &number),
        ];
        aml::Device::new(
            slot_name(slot).as_str().into(),
            vec![&names[0], &names[1], &eject],
        )
        .to_aml_bytes(&mut out);
    }
    let up = Local(0);
    let down = Local(1);
    let read_up: Path = "PCIU".into();
    let read_down: Path = "PCID".into();
    let store_up = Store::new(&up, &read_up);
    let store_down = Store::new(&down, &read_down);
    let mut checks = Vec::new();
    for slot in 1..crate::vm::pci::SLOTS {
        let mut check = Vec::new();
        let mask = 1u32 << slot;
        let path: Path = slot_name(slot).as_str().into();
        If::new(
            &And::new(&ZERO, &up, &mask),
            vec![&Notify::new(&path, &DEVICE_CHECK)],
        )
        .to_aml_bytes(&mut check);
        If::new(
            &And::new(&ZERO, &down, &mask),
            vec![&Notify::new(&path, &EJECT_REQUEST)],
        )
        .to_aml_bytes(&mut check);
        checks.push(Raw(check));
    }
    let mut body: Vec<&dyn Aml> = vec![&store_up, &store_down];
    body.extend(checks.iter().map(|check| check as &dyn Aml));
    Method::new("PCNT".into(), 0, true, body).to_aml_bytes(&mut out);
    Raw(out)
}

fn processor_name(id: u8) -> String {
    format!("C{id:03X}")
}

fn processor_field(id: u8) -> String {
    format!("P{id:03X}")
}

fn processors(room: Room, at: u64, interrupt: impl Fn(u8) -> Vec<u8>) -> Raw {
    let mut out = Vec::new();
    let base = at as u32;
    let length = 4 * u32::from(room.cpus);
    OpRegion::new("PRST".into(), OpRegionSpace::SystemMemory, &base, &length)
        .to_aml_bytes(&mut out);
    let fields: Vec<[u8; 4]> = (0..room.cpus)
        .map(|id| {
            let mut name = [0; 4];
            name.copy_from_slice(processor_field(id).as_bytes());
            name
        })
        .collect();
    Field::new(
        "PRST".into(),
        FieldAccessType::DWord,
        FieldLockRule::NoLock,
        FieldUpdateRule::WriteAsZeroes,
        fields
            .iter()
            .map(|name| FieldEntry::Named(*name, 32))
            .collect(),
    )
    .to_aml_bytes(&mut out);
    let hid: aml::AmlStr = "ACPI0007";
    for id in 0..room.cpus {
        let field: Path = processor_field(id).as_str().into();
        let uid = u32::from(id);
        let mat = BufferData::new(interrupt(id));
        let present = And::new(&ZERO, &field, &PRESENT);
        let yes = Return::new(&0x0fu8);
        let no = Return::new(&ZERO);
        let is_present = If::new(&present, vec![&yes]);
        let status = Method::new("_STA".into(), 0, false, vec![&is_present, &no]);
        let eject = Store::new(&field, &EJECT);
        let ejecting = Method::new("_EJ0".into(), 1, false, vec![&eject]);
        let names = [
            Name::new("_HID".into(), &hid),
            Name::new("_UID".into(), &uid),
            Name::new("_MAT".into(), &mat),
        ];
        aml::Device::new(
            processor_name(id).as_str().into(),
            vec![&names[0], &names[1], &names[2], &status, &ejecting],
        )
        .to_aml_bytes(&mut out);
    }
    let seen = Local(0);
    let mut checks = Vec::new();
    for id in 0..room.cpus {
        let mut check = Vec::new();
        let field: Path = processor_field(id).as_str().into();
        let path: Path = processor_name(id).as_str().into();
        Store::new(&seen, &field).to_aml_bytes(&mut check);
        let clear_inserting = Store::new(&field, &INSERTING);
        let clear_removing = Store::new(&field, &REMOVING);
        If::new(
            &And::new(&ZERO, &seen, &INSERTING),
            vec![&clear_inserting, &Notify::new(&path, &DEVICE_CHECK)],
        )
        .to_aml_bytes(&mut check);
        If::new(
            &And::new(&ZERO, &seen, &REMOVING),
            vec![&clear_removing, &Notify::new(&path, &EJECT_REQUEST)],
        )
        .to_aml_bytes(&mut check);
        checks.push(Raw(check));
    }
    Method::new(
        "CSCN".into(),
        0,
        true,
        checks.iter().map(|check| check as &dyn Aml).collect(),
    )
    .to_aml_bytes(&mut out);
    Raw(out)
}

pub(super) fn bytes(table: &dyn Aml) -> Vec<u8> {
    let mut sink = Vec::new();
    table.to_aml_bytes(&mut sink);
    sink
}

/// The same GED and register protocol drives ACPI hotplug on both
/// platforms. Each processor supplies its architecture's MADT entry.
pub(super) fn events(
    room: Room,
    generation: u64,
    irq: u32,
    registers: u64,
    interrupt: impl Fn(u8) -> Vec<u8>,
) -> Vec<u8> {
    let generation_low = (generation & 0xffff_ffff) as u32;
    let generation_high = (generation >> 32) as u32;
    let generation_address = Package::new(vec![&generation_low, &generation_high]);
    let generation_return = Return::new(&generation_address);
    let generation_hid: aml::AmlStr = "VMGENCTR";
    let generation_cid: aml::AmlStr = "VM_Gen_Counter";
    let generation_names = [
        Name::new("_HID".into(), &generation_hid),
        Name::new("_CID".into(), &generation_cid),
        Name::new("_DDN".into(), &generation_cid),
    ];
    let generation_method = Method::new("ADDR".into(), 0, false, vec![&generation_return]);
    let mut generation_children: Vec<&dyn Aml> = generation_names
        .iter()
        .map(|name| name as &dyn Aml)
        .collect();
    generation_children.push(&generation_method);
    let generation = aml::Device::new(GENERATION.into(), generation_children);

    let event_interrupt = Interrupt::new(true, true, false, false, irq);
    let event_resources = ResourceTemplate::new(vec![&event_interrupt]);
    let event_hid: aml::AmlStr = "ACPI0013";
    let event_names = [
        Name::new("_HID".into(), &event_hid),
        Name::new("_UID".into(), &0u32),
        Name::new("_CRS".into(), &event_resources),
    ];
    let generation_path: Path = GENERATION.into();
    let changed = Notify::new(&generation_path, &GENERATION_CHANGED);
    let events = Local(0);
    let read_events: Path = SLOTS_EVENT.into();
    let take_events = Store::new(&events, &read_events);
    let generation_bit = crate::vm::hotplug::Event::Generation as u32;
    let slots_bit = crate::vm::hotplug::Event::Slots as u32;
    let is_generation = And::new(&ZERO, &events, &generation_bit);
    let generation_event = If::new(&is_generation, vec![&changed]);
    let slots_changed = MethodCall::new(SLOTS_CHANGED.into(), vec![]);
    let is_slots = And::new(&ZERO, &events, &slots_bit);
    let slots_event = If::new(&is_slots, vec![&slots_changed]);
    let processors_bit = crate::vm::hotplug::Event::Processors as u32;
    let processors_changed = MethodCall::new(PROCESSORS_CHANGED.into(), vec![]);
    let is_processors = And::new(&ZERO, &events, &processors_bit);
    let processors_event = If::new(&is_processors, vec![&processors_changed]);
    let power_bit = crate::vm::hotplug::Event::Power as u32;
    let power_path: Path = POWER_BUTTON.into();
    let pressed = Notify::new(&power_path, &BUTTON_PRESSED);
    let is_power = And::new(&ZERO, &events, &power_bit);
    let power_event = If::new(&is_power, vec![&pressed]);
    let event_method = Method::new(
        "_EVT".into(),
        1,
        true,
        vec![
            &take_events,
            &generation_event,
            &slots_event,
            &processors_event,
            &power_event,
        ],
    );
    let mut event_children: Vec<&dyn Aml> =
        event_names.iter().map(|name| name as &dyn Aml).collect();
    event_children.push(&event_method);
    let event_device = aml::Device::new("_SB_.GED_".into(), event_children);

    let container_hid: aml::AmlStr = "ACPI0010";
    let container_cid = EISAName::new("PNP0A05");
    let container_names = [
        Name::new("_HID".into(), &container_hid),
        Name::new("_CID".into(), &container_cid),
    ];
    let processor_devices = processors(room, registers, interrupt);
    let mut container_children: Vec<&dyn Aml> = container_names
        .iter()
        .map(|name| name as &dyn Aml)
        .collect();
    container_children.push(&processor_devices);
    let container = aml::Device::new("_SB_.CPUS".into(), container_children);

    let button_hid = EISAName::new("PNP0C0C");
    let button_names = [
        Name::new("_HID".into(), &button_hid),
        Name::new("_UID".into(), &0u32),
    ];
    let button = aml::Device::new(
        POWER_BUTTON.into(),
        button_names.iter().map(|name| name as &dyn Aml).collect(),
    );

    let mut body = Vec::new();
    for item in [&generation as &dyn Aml, &container, &button, &event_device] {
        item.to_aml_bytes(&mut body);
    }
    body
}

pub(super) fn revise(table: &mut [u8], revision: u8) {
    const REVISION_AT: usize = 8;
    const CHECKSUM_AT: usize = 9;
    table[REVISION_AT] = revision;
    table[CHECKSUM_AT] = 0;
    let sum = table.iter().fold(0u8, |sum, byte| sum.wrapping_add(*byte));
    table[CHECKSUM_AT] = 0u8.wrapping_sub(sum);
}
