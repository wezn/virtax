use std::sync::{Arc, Mutex};

use super::bus::{Device, Shared, lock, read_le, write_le};
use super::virtio::Label;
use crate::proto::saved;

pub const CONFIG_SIZE: usize = 4096;
pub const SLOTS: usize = 32;
pub const COMMAND: usize = 0x04;
pub const COMMAND_MEMORY: u16 = 1 << 1;
pub const STATUS_CAPABILITIES: u16 = 1 << 4;
pub const BAR0: usize = 0x10;
pub const CAPABILITIES: usize = 0x34;
pub const INTERRUPT_LINE: usize = 0x3c;
pub const CAPABILITY_MSIX: u8 = 0x11;
pub const CAPABILITY_EXPRESS: u8 = 0x10;
pub const CAPABILITY_VENDOR: u8 = 0x09;

pub trait Function: Send {
    fn label(&self) -> &Label;
    fn stale(&self) -> bool {
        false
    }
    fn config_read(&mut self, offset: usize, data: &mut [u8]);
    fn config_write(&mut self, offset: usize, data: &[u8]);
    fn bar(&self) -> Option<(u64, u64)>;
    fn bar_read(&mut self, offset: u64, data: &mut [u8]);
    fn bar_write(&mut self, offset: u64, data: &[u8]);
    fn quiesce(&mut self) -> anyhow::Result<()>;
    fn thaw(&mut self);
    fn save(&mut self) -> anyhow::Result<saved::Device>;
    fn restore(&mut self, device: &saved::Device) -> anyhow::Result<()>;
    fn config_changed(&mut self) {}
    /// Joins what was made without its backend to that backend.
    fn join(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    /// How many queues the function has.
    fn queues(&self) -> usize {
        0
    }
    /// Whether what serves the function was lost and could not be had back.
    fn lost(&self) -> bool {
        false
    }
    /// What serves the function is lost until it can be had back.
    fn lose(&mut self) {}
    /// What the function is, by its kind and name, when the machine left it
    /// needing a reset: it cannot run until the machine resets it.
    fn reset(&self) -> Option<String> {
        None
    }
    /// Sets the function going again after the link to what serves it broke.
    fn repair(&mut self) {}
    /// Tells the driver once of what the function's queues hold.
    fn announce(&self) {}
}

pub struct Config {
    bytes: Box<[u8; CONFIG_SIZE]>,
    writable: Box<[u8; CONFIG_SIZE]>,
    next: usize,
    last: Option<usize>,
}

pub struct Identity {
    pub vendor: u16,
    pub device: u16,
    pub revision: u8,
    pub class: u32,
    pub subsystem_vendor: u16,
    pub subsystem: u16,
}

impl Config {
    pub fn new(identity: &Identity) -> Self {
        let mut config = Self {
            bytes: Box::new([0; CONFIG_SIZE]),
            writable: Box::new([0; CONFIG_SIZE]),
            next: 0x40,
            last: None,
        };
        config.set16(0x00, identity.vendor);
        config.set16(0x02, identity.device);
        config.set32(0x08, (identity.class << 8) | u32::from(identity.revision));
        config.set16(0x2c, identity.subsystem_vendor);
        config.set16(0x2e, identity.subsystem);
        config.set16(0x06, STATUS_CAPABILITIES);
        config.writable(COMMAND, &0x0406u16.to_le_bytes());
        config.writable(INTERRUPT_LINE, &[0xff]);
        config
    }

    pub fn set8(&mut self, offset: usize, value: u8) {
        self.bytes[offset] = value;
    }

    pub fn set16(&mut self, offset: usize, value: u16) {
        self.bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
    }

    pub fn set32(&mut self, offset: usize, value: u32) {
        self.bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
    }

    pub fn get16(&self, offset: usize) -> u16 {
        u16::from_le_bytes([self.bytes[offset], self.bytes[offset + 1]])
    }

    pub fn get32(&self, offset: usize) -> u32 {
        let mut bytes = [0; 4];
        bytes.copy_from_slice(&self.bytes[offset..offset + 4]);
        u32::from_le_bytes(bytes)
    }

    pub fn writable(&mut self, offset: usize, mask: &[u8]) {
        self.writable[offset..offset + mask.len()].copy_from_slice(mask);
    }

    pub fn capability(&mut self, id: u8, body: &[u8]) -> usize {
        let at = self.next;
        self.bytes[at] = id;
        self.bytes[at + 2..at + 2 + body.len()].copy_from_slice(body);
        match self.last {
            Some(last) => self.bytes[last + 1] = at as u8,
            None => self.bytes[CAPABILITIES] = at as u8,
        }
        self.last = Some(at);
        self.next = (at + 2 + body.len()).next_multiple_of(4);
        at
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes[..]
    }

    pub fn restore(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        anyhow::ensure!(
            bytes.len() == CONFIG_SIZE,
            "a saved PCI configuration has {} bytes, not {CONFIG_SIZE}",
            bytes.len()
        );
        self.bytes.copy_from_slice(bytes);
        Ok(())
    }

    pub fn read(&self, offset: usize, data: &mut [u8]) {
        match self.bytes.get(offset..offset + data.len()) {
            Some(bytes) => data.copy_from_slice(bytes),
            None => data.fill(0xff),
        }
    }

    pub fn write(&mut self, offset: usize, data: &[u8]) {
        for (index, byte) in data.iter().enumerate() {
            let at = offset + index;
            if at < CONFIG_SIZE {
                let mask = self.writable[at];
                self.bytes[at] = (self.bytes[at] & !mask) | (byte & mask);
            }
        }
    }
}

/// The bit of `slot` in a word of one bit per slot.
pub fn slot_bit(slot: usize) -> u32 {
    u32::try_from(slot)
        .ok()
        .and_then(|slot| 1u32.checked_shl(slot))
        .unwrap_or(0)
}

pub struct Root {
    functions: Vec<Option<Box<dyn Function>>>,
    host: Option<Config>,
    address: u32,
    /// The slots whose device was taken away before the machine let go of
    /// it, one bit each: its driver may still reach the slot's window, and
    /// its eject comes late. No device goes there until it does, and that
    /// eject takes nothing away.
    owed: u32,
}

impl Default for Root {
    fn default() -> Self {
        Self::new()
    }
}

impl Root {
    pub fn new() -> Self {
        Self {
            functions: (0..SLOTS).map(|_| None).collect(),
            host: None,
            address: 0,
            owed: 0,
        }
    }

    pub fn with_host_bridge(identity: &Identity) -> Self {
        let mut host = Config::new(identity);
        host.set16(0x06, 0);
        Self {
            host: Some(host),
            ..Self::new()
        }
    }

    pub fn free(&self) -> Option<usize> {
        (1..SLOTS).find(|slot| self.open(*slot))
    }

    pub fn free_but(&self, not: usize) -> Option<usize> {
        (1..SLOTS).find(|slot| *slot != not && self.open(*slot))
    }

    fn open(&self, slot: usize) -> bool {
        self.functions[slot].is_none() && self.owed & slot_bit(slot) == 0
    }

    /// Takes away the device in `slot` though the machine has not let go of
    /// it: the slot stays empty until the machine ejects it.
    pub fn take_away(&mut self, slot: usize) -> Option<Box<dyn Function>> {
        self.owed |= slot_bit(slot);
        tracing::warn!(
            slot,
            owed = self.owed.count_ones(),
            "a device is taken away before the machine let go of it: its slot takes no device until the machine ejects it"
        );
        self.remove(slot)
    }

    /// The slots whose eject the machine owes, for its saved state.
    pub fn owed(&self) -> Vec<u32> {
        (0..SLOTS)
            .filter(|slot| self.owed & slot_bit(*slot) != 0)
            .filter_map(|slot| u32::try_from(slot).ok())
            .collect()
    }

    /// Why no device can be put in the machine: no slot is free, some of
    /// them waiting for the machine to let go.
    pub fn no_free_slot(&self) -> String {
        match self.owed.count_ones() {
            0 => String::from("the machine has no free PCI slot"),
            1 => String::from(
                "the machine has no free PCI slot: 1 slot waits for the machine to let go of a device",
            ),
            owed => format!(
                "the machine has no free PCI slot: {owed} slots wait for the machine to let go of devices"
            ),
        }
    }

    /// The machine ejected the device in `slot`: it is taken away, unless it
    /// was taken away already, when only the slot is free again.
    pub fn ejected(&mut self, slot: usize) -> Option<Box<dyn Function>> {
        match self.owed & slot_bit(slot) {
            0 => self.remove(slot),
            _ => {
                self.owed &= !slot_bit(slot);
                tracing::info!(
                    slot,
                    "the machine let go late of a device taken away: its slot is free again"
                );
                None
            }
        }
    }

    pub fn place(&mut self, slot: usize, function: Box<dyn Function>) -> bool {
        match self.functions.get_mut(slot) {
            Some(place @ None) if slot > 0 => {
                *place = Some(function);
                true
            }
            _ => false,
        }
    }

    pub fn remove(&mut self, slot: usize) -> Option<Box<dyn Function>> {
        self.functions.get_mut(slot).and_then(Option::take)
    }

    pub fn slot_of(&self, kind: saved::Kind, name: &str) -> Option<usize> {
        self.functions.iter().position(|function| {
            function.as_ref().is_some_and(|function| {
                function.label().kind == kind && function.label().name == name
            })
        })
    }

    pub fn stale(&self) -> Vec<(usize, Label)> {
        self.functions
            .iter()
            .enumerate()
            .filter_map(|(slot, function)| {
                let function = function.as_ref()?;
                function.stale().then(|| (slot, function.label().clone()))
            })
            .collect()
    }

    pub fn config_changed(&mut self, slot: usize) {
        if let Some(Some(function)) = self.functions.get_mut(slot) {
            function.config_changed();
        }
    }

    pub fn functions(&mut self) -> impl Iterator<Item = &mut Box<dyn Function>> {
        self.functions.iter_mut().flatten()
    }

    pub fn address(&self) -> u32 {
        self.address
    }

    pub fn set_address(&mut self, address: u32) {
        self.address = address;
    }

    /// Joins every function made without its backend to that backend, all
    /// of them at once.
    pub fn join(&mut self) -> anyhow::Result<()> {
        let functions: Vec<&mut Box<dyn Function>> = self.functions().collect();
        std::thread::scope(|scope| {
            let joining: Vec<_> = functions
                .into_iter()
                .map(|function| scope.spawn(move || function.join()))
                .collect();
            joining.into_iter().try_for_each(|joined| {
                joined
                    .join()
                    .map_err(|_| anyhow::anyhow!("joining a device panicked"))?
            })
        })
    }

    /// The names of the functions whose backends were lost and could not be
    /// had back.
    pub fn lost(&self) -> Vec<String> {
        self.functions
            .iter()
            .flatten()
            .filter(|function| function.lost())
            .map(|function| function.label().name.clone())
            .collect()
    }

    /// The functions the machine left needing a reset, each by its kind and
    /// name.
    pub fn reset(&self) -> Vec<String> {
        self.functions
            .iter()
            .flatten()
            .filter_map(|function| function.reset())
            .collect()
    }

    /// Tells every function's driver once of what its queues hold.
    pub fn announce(&self) {
        for function in self.functions.iter().flatten() {
            function.announce();
        }
    }

    /// Tries again each function whose backend was lost.
    pub fn repair_lost(&mut self) {
        for function in self.functions().filter(|function| function.lost()) {
            function.repair();
        }
    }

    /// What serves the function in `slot` is lost until it can be had back:
    /// a resume meanwhile tries it and, failing, refuses.
    pub fn lose(&mut self, slot: usize) {
        if let Some(Some(function)) = self.functions.get_mut(slot) {
            function.lose();
        }
    }

    /// Whether what serves the function in `slot` is lost.
    pub fn lost_at(&self, slot: usize) -> bool {
        matches!(self.functions.get(slot), Some(Some(function)) if function.lost())
    }

    /// Sets the function in `slot` going again after its link broke, and
    /// answers whether it is lost still.
    pub fn repair(&mut self, slot: usize) -> bool {
        match self.functions.get_mut(slot) {
            Some(Some(function)) => {
                function.repair();
                function.lost()
            }
            _ => false,
        }
    }

    /// The name and queue count of each function of `kind`.
    pub fn queues_of(&self, kind: saved::Kind) -> Vec<(String, usize)> {
        let mut found: Vec<(String, usize)> = self
            .functions
            .iter()
            .flatten()
            .filter(|function| function.label().kind == kind)
            .map(|function| (function.label().name.clone(), function.queues()))
            .collect();
        found.sort();
        found
    }

    pub fn quiesce(&mut self) -> anyhow::Result<()> {
        self.functions().try_for_each(|function| function.quiesce())
    }

    pub fn thaw(&mut self) {
        self.functions().for_each(|function| function.thaw());
    }

    pub fn save(&mut self) -> anyhow::Result<Vec<saved::Device>> {
        self.save_timed(&mut Vec::new())
    }

    /// Saves every device, quieting it first, and adds what each took to
    /// `steps`, under the device's name.
    pub fn save_timed(
        &mut self,
        steps: &mut Vec<(String, u128)>,
    ) -> anyhow::Result<Vec<saved::Device>> {
        let started = std::time::Instant::now();
        let quiesced: Vec<(String, anyhow::Result<()>, u128)> = std::thread::scope(|scope| {
            let quiescing: Vec<_> = self
                .functions()
                .map(|function| {
                    scope.spawn(move || {
                        let started = std::time::Instant::now();
                        let quiet = function.quiesce();
                        (
                            function.label().name.clone(),
                            quiet,
                            started.elapsed().as_micros(),
                        )
                    })
                })
                .collect();
            quiescing
                .into_iter()
                .map(|quiescing| {
                    quiescing.join().unwrap_or_else(|_| {
                        (
                            String::from("device"),
                            Err(anyhow::anyhow!("quieting a device panicked")),
                            0,
                        )
                    })
                })
                .collect()
        });
        for (name, quiet, us) in quiesced {
            quiet.map_err(|error| error.context(format!("device {name} cannot be quieted")))?;
            steps.push((name, us));
        }
        steps.push((String::from("quiesce"), started.elapsed().as_micros()));
        let started = std::time::Instant::now();
        let saved = self
            .functions
            .iter_mut()
            .enumerate()
            .filter_map(|(slot, function)| Some((slot, function.as_mut()?)))
            .map(|(slot, function)| {
                let mut saved = function.save()?;
                saved.slot = u32::try_from(slot)?;
                Ok(saved)
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        steps.push((String::from("save"), started.elapsed().as_micros()));
        Ok(saved)
    }

    /// Restores the devices of a saved state, and the slots whose eject the
    /// machine owes in it, where no device of it may be.
    pub fn restore_owing(&mut self, devices: &[saved::Device], owed: &[u32]) -> anyhow::Result<()> {
        let mut bits = 0;
        for slot in owed {
            let slot = usize::try_from(*slot)?;
            anyhow::ensure!(
                (1..SLOTS).contains(&slot),
                "the state owes slot {slot}, which is out of range"
            );
            bits |= slot_bit(slot);
        }
        if let Some(device) = devices
            .iter()
            .find(|device| bits & slot_bit(device.slot as usize) != 0 && device.slot != 0)
        {
            anyhow::bail!(
                "the state puts {} in slot {}, whose eject the machine owes",
                device.name,
                device.slot
            );
        }
        self.restore(devices)?;
        self.owed = bits;
        Ok(())
    }

    pub fn restore(&mut self, devices: &[saved::Device]) -> anyhow::Result<()> {
        let count = self.functions().count();
        anyhow::ensure!(
            devices.len() == count,
            "the state has {} devices where the machine has {count}",
            devices.len()
        );
        if devices.iter().all(|device| device.slot == 0) {
            return self
                .functions()
                .zip(devices)
                .try_for_each(|(function, device)| function.restore(device));
        }
        let mut taken: Vec<Box<dyn Function>> =
            self.functions.iter_mut().filter_map(Option::take).collect();
        for device in devices {
            let name = &device.name;
            let at = taken
                .iter()
                .position(|function| {
                    function.label().kind == device.kind() && &function.label().name == name
                })
                .ok_or_else(|| {
                    anyhow::anyhow!("the state has the device {name}, which the machine lacks")
                })?;
            let mut function = taken.swap_remove(at);
            function.restore(device)?;
            let slot = usize::try_from(device.slot)?;
            anyhow::ensure!(
                self.place(slot, function),
                "the state puts {name} in slot {slot}, which is taken or out of range"
            );
        }
        Ok(())
    }

    fn function(&mut self, bus: u64, slot: u64, number: u64) -> Option<&mut Box<dyn Function>> {
        if bus != 0 || number != 0 {
            return None;
        }
        self.functions
            .get_mut(usize::try_from(slot).ok()?)
            .and_then(Option::as_mut)
    }

    fn config_read(&mut self, bus: u64, slot: u64, number: u64, offset: usize, data: &mut [u8]) {
        if let (0, 0, 0, Some(host)) = (bus, slot, number, &self.host) {
            return host.read(offset, data);
        }
        match self.function(bus, slot, number) {
            Some(function) => function.config_read(offset, data),
            None => data.fill(0xff),
        }
    }

    fn config_write(&mut self, bus: u64, slot: u64, number: u64, offset: usize, data: &[u8]) {
        if let (0, 0, 0, Some(host)) = (bus, slot, number, &mut self.host) {
            return host.write(offset, data);
        }
        if let Some(function) = self.function(bus, slot, number) {
            function.config_write(offset, data);
        }
    }

    fn at(&mut self, address: u64) -> Option<(&mut Box<dyn Function>, u64)> {
        self.functions.iter_mut().flatten().find_map(|function| {
            let (base, size) = function.bar()?;
            let offset = address.checked_sub(base)?;
            (offset < size).then_some((function, offset))
        })
    }
}

pub struct Ecam(pub Arc<Mutex<Root>>);

impl Device for Ecam {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        let (bus, slot, number, register) = ecam(offset);
        lock(&self.0).config_read(bus, slot, number, register, data);
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        let (bus, slot, number, register) = ecam(offset);
        lock(&self.0).config_write(bus, slot, number, register, data);
    }
}

fn ecam(offset: u64) -> (u64, u64, u64, usize) {
    (
        offset >> 20,
        (offset >> 15) & 0x1f,
        (offset >> 12) & 0x7,
        usize::try_from(offset & 0xfff).unwrap_or(0),
    )
}

pub struct Ports(pub Arc<Mutex<Root>>);

impl Ports {
    fn target(address: u32, offset: u64) -> Option<(u64, u64, u64, usize)> {
        (address & (1 << 31) != 0 && offset >= 4).then(|| {
            let address = u64::from(address);
            (
                (address >> 16) & 0xff,
                (address >> 11) & 0x1f,
                (address >> 8) & 0x7,
                usize::try_from((address & 0xfc) + (offset - 4)).unwrap_or(0),
            )
        })
    }
}

impl Device for Ports {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        let mut root = lock(&self.0);
        if offset < 4 {
            let address = root.address.to_le_bytes();
            let start = usize::try_from(offset).unwrap_or(0);
            for (index, byte) in data.iter_mut().enumerate() {
                *byte = address.get(start + index).copied().unwrap_or(0xff);
            }
            return;
        }
        match Self::target(root.address, offset) {
            Some((bus, slot, number, register)) => {
                root.config_read(bus, slot, number, register, data);
            }
            None => data.fill(0xff),
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        let mut root = lock(&self.0);
        if offset < 4 {
            if offset == 0 && data.len() == 4 {
                root.address = read_le(data) as u32;
            }
            return;
        }
        if let Some((bus, slot, number, register)) = Self::target(root.address, offset) {
            root.config_write(bus, slot, number, register, data);
        }
    }
}

pub struct Window {
    pub root: Arc<Mutex<Root>>,
    pub base: u64,
}

impl Device for Window {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        let mut root = lock(&self.root);
        match root.at(self.base + offset) {
            Some((function, offset)) => function.bar_read(offset, data),
            None => write_le(data, u64::MAX),
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        let mut root = lock(&self.root);
        if let Some((function, offset)) = root.at(self.base + offset) {
            function.bar_write(offset, data);
        }
    }
}

pub fn devices(root: &Arc<Mutex<Root>>) -> (Shared, Shared) {
    (
        Arc::new(Mutex::new(Ecam(root.clone()))),
        Arc::new(Mutex::new(Ports(root.clone()))),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_are_chained_from_the_pointer() {
        let mut config = Config::new(&Identity {
            vendor: 0x1af4,
            device: 0x1042,
            revision: 1,
            class: 0x018000,
            subsystem_vendor: 0x1af4,
            subsystem: 0x40,
        });
        let first = config.capability(CAPABILITY_MSIX, &[0; 10]);
        let second = config.capability(CAPABILITY_VENDOR, &[0; 14]);
        let mut byte = [0];
        config.read(CAPABILITIES, &mut byte);
        assert_eq!(usize::from(byte[0]), first);
        config.read(first + 1, &mut byte);
        assert_eq!(usize::from(byte[0]), second);
        config.read(second + 1, &mut byte);
        assert_eq!(byte[0], 0);
    }

    struct Fake {
        label: Label,
        restored: Option<u32>,
    }

    impl Fake {
        fn boxed(kind: saved::Kind, name: &str) -> Box<dyn Function> {
            Box::new(Self {
                label: Label {
                    kind,
                    name: name.to_owned(),
                },
                restored: None,
            })
        }
    }

    impl Function for Fake {
        fn label(&self) -> &Label {
            &self.label
        }
        fn config_read(&mut self, _offset: usize, data: &mut [u8]) {
            let slot = self.restored.unwrap_or(u32::MAX).to_le_bytes();
            for (byte, value) in data.iter_mut().zip(slot) {
                *byte = value;
            }
        }
        fn config_write(&mut self, _offset: usize, _data: &[u8]) {}
        fn bar(&self) -> Option<(u64, u64)> {
            None
        }
        fn bar_read(&mut self, _offset: u64, _data: &mut [u8]) {}
        fn bar_write(&mut self, _offset: u64, _data: &[u8]) {}
        fn quiesce(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
        fn thaw(&mut self) {}
        fn save(&mut self) -> anyhow::Result<saved::Device> {
            Ok(saved::Device {
                kind: self.label.kind.into(),
                name: self.label.name.clone(),
                ..Default::default()
            })
        }
        fn restore(&mut self, device: &saved::Device) -> anyhow::Result<()> {
            self.restored = Some(device.slot);
            Ok(())
        }
    }

    /// A slot owed by the machine, through a save, the bytes a state is kept
    /// as, and a restore into a machine whose devices were put elsewhere: it
    /// takes no device there either, and the machine's late eject of it
    /// takes nothing away. A state without it owes nothing.
    #[test]
    fn a_slot_the_machine_owes_stays_owed_through_a_saved_state() {
        let mut root = Root::new();
        assert!(root.place(1, Fake::boxed(saved::Kind::Block, "data")));
        assert!(root.place(2, Fake::boxed(saved::Kind::Block, "root")));
        assert!(root.take_away(1).is_some());
        let state = saved::State {
            devices: root.save().unwrap(),
            owed: root.owed(),
            ..Default::default()
        };
        let state = crate::saved::decode(&crate::saved::encode(&state)).unwrap();
        assert_eq!(state.owed, [1]);

        let mut there = Root::new();
        assert!(there.place(5, Fake::boxed(saved::Kind::Block, "root")));
        there.restore_owing(&state.devices, &state.owed).unwrap();
        assert_eq!(there.slot_of(saved::Kind::Block, "root"), Some(2));
        let free = there.free().unwrap();
        assert_ne!(
            free, 1,
            "a new device goes where the machine still owes an eject"
        );
        assert!(there.place(free, Fake::boxed(saved::Kind::Block, "data")));
        assert!(there.ejected(1).is_none());
        assert_eq!(
            there.slot_of(saved::Kind::Block, "data"),
            Some(free),
            "the late eject of the old device takes the new one away"
        );
        assert_eq!(there.free(), Some(1), "the slot is free once ejected");

        let mut before = Root::new();
        assert!(before.place(5, Fake::boxed(saved::Kind::Block, "root")));
        before.restore_owing(&state.devices, &[]).unwrap();
        assert!(before.owed().is_empty());
        assert_eq!(before.free(), Some(1));
    }

    #[test]
    fn a_state_that_puts_a_device_where_it_owes_an_eject_is_refused() {
        let mut root = Root::new();
        assert!(root.place(5, Fake::boxed(saved::Kind::Block, "root")));
        let devices = [saved::Device {
            kind: saved::Kind::Block.into(),
            name: "root".into(),
            slot: 2,
            ..Default::default()
        }];
        let refused = root.restore_owing(&devices, &[2]).unwrap_err();
        assert!(refused.to_string().contains("owes"), "{refused:#}");
    }

    #[test]
    fn a_machine_with_no_free_slot_says_how_many_wait_for_it_to_let_go() {
        let mut root = Root::new();
        for slot in 1..SLOTS {
            assert!(root.place(slot, Fake::boxed(saved::Kind::Block, &format!("d{slot}"))));
        }
        assert_eq!(root.no_free_slot(), "the machine has no free PCI slot");
        root.take_away(3);
        root.take_away(4);
        assert_eq!(root.free(), None);
        assert_eq!(
            root.no_free_slot(),
            "the machine has no free PCI slot: 2 slots wait for the machine to let go of devices"
        );
    }

    fn slot_seen(root: &mut Root, slot: u64) -> u32 {
        let mut data = [0; 4];
        root.config_read(0, slot, 0, 0, &mut data);
        u32::from_le_bytes(data)
    }

    #[test]
    fn a_device_is_found_removed_and_its_slot_given_again() {
        let mut root = Root::new();
        assert!(root.place(1, Fake::boxed(saved::Kind::Block, "boot")));
        assert!(root.place(2, Fake::boxed(saved::Kind::Net, "eth0")));
        assert!(!root.place(2, Fake::boxed(saved::Kind::Net, "eth1")));
        assert!(!root.place(0, Fake::boxed(saved::Kind::Net, "eth1")));
        assert_eq!(root.slot_of(saved::Kind::Net, "eth0"), Some(2));
        assert_eq!(root.slot_of(saved::Kind::Block, "eth0"), None);
        assert!(root.remove(2).is_some());
        assert_eq!(root.slot_of(saved::Kind::Net, "eth0"), None);
        assert_eq!(root.free(), Some(2));
        assert_eq!(root.free_but(2), Some(3));
    }

    #[test]
    fn a_saved_device_goes_back_to_its_slot() {
        let mut root = Root::new();
        assert!(root.place(1, Fake::boxed(saved::Kind::Block, "boot")));
        assert!(root.place(3, Fake::boxed(saved::Kind::Net, "eth0")));
        let saved = root.save().unwrap();
        assert_eq!(
            saved.iter().map(|device| device.slot).collect::<Vec<_>>(),
            [1, 3]
        );

        let mut fresh = Root::new();
        assert!(fresh.place(1, Fake::boxed(saved::Kind::Block, "boot")));
        assert!(fresh.place(2, Fake::boxed(saved::Kind::Net, "eth0")));
        fresh.restore(&saved).unwrap();
        assert_eq!(fresh.slot_of(saved::Kind::Net, "eth0"), Some(3));
        assert_eq!(slot_seen(&mut fresh, 3), 3);
        assert_eq!(slot_seen(&mut fresh, 2), u32::MAX);
    }

    #[test]
    fn a_state_without_slots_is_restored_in_order() {
        let mut root = Root::new();
        assert!(root.place(1, Fake::boxed(saved::Kind::Block, "boot")));
        assert!(root.place(2, Fake::boxed(saved::Kind::Net, "eth0")));
        let mut saved = root.save().unwrap();
        for device in &mut saved {
            device.slot = 0;
        }
        root.restore(&saved).unwrap();
        assert_eq!(root.slot_of(saved::Kind::Net, "eth0"), Some(2));
    }

    #[test]
    fn a_host_bridge_answers_in_slot_0_and_takes_no_slot() {
        let mut root = Root::with_host_bridge(&Identity {
            vendor: 0x8086,
            device: 0x0d57,
            revision: 0,
            class: 0x06_0000,
            subsystem_vendor: 0,
            subsystem: 0,
        });
        assert_eq!(slot_seen(&mut root, 0), 0x0d57_8086);
        let mut class = [0; 4];
        root.config_read(0, 0, 0, 0x08, &mut class);
        assert_eq!(u32::from_le_bytes(class) >> 8, 0x06_0000);
        assert_eq!(root.free(), Some(1));
        assert!(root.save().unwrap().is_empty());
        assert_eq!(slot_seen(&mut Root::new(), 0), u32::MAX);
    }

    #[test]
    fn only_writable_bits_change() {
        let mut config = Config::new(&Identity {
            vendor: 1,
            device: 2,
            revision: 0,
            class: 0,
            subsystem_vendor: 0,
            subsystem: 0,
        });
        config.write(0, &[0xff; 4]);
        assert_eq!(config.get16(0), 1);
        config.write(COMMAND, &0xffffu16.to_le_bytes());
        assert_eq!(config.get16(COMMAND), 0x0406);
    }
}
