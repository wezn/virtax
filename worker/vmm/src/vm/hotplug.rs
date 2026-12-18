use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use kvm_ioctls::VmFd;

use super::bus::{Device, lock};
use super::pci::{Root, slot_bit as bit};

pub const SIZE: u64 = 0x10;
pub const UP: u64 = 0x0;
pub const DOWN: u64 = 0x4;
pub const EJECTED: u64 = 0x8;
pub const EVENTS: u64 = 0xc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Generation = 1,
    Slots = 2,
    Processors = 4,
    Power = 8,
}

#[derive(Default)]
struct Pending {
    up: u32,
    down: u32,
    events: u32,
    ejected: u32,
}

pub struct Hotplug {
    pending: Mutex<Pending>,
    ejecting: Condvar,
    root: Arc<Mutex<Root>>,
    vm: Arc<VmFd>,
    line: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ejected {
    ByTheMachine,
    TakenAway,
}

impl Hotplug {
    pub fn new(root: Arc<Mutex<Root>>, vm: Arc<VmFd>, line: u32) -> Self {
        Self {
            pending: Mutex::new(Pending::default()),
            ejecting: Condvar::new(),
            root,
            vm,
            line,
        }
    }

    pub fn raise(&self, event: Event) -> std::io::Result<()> {
        lock(&self.pending).events |= event as u32;
        self.vm.set_irq_line(self.line, true)?;
        self.vm.set_irq_line(self.line, false)?;
        Ok(())
    }

    pub fn plugged(&self, slot: usize) -> std::io::Result<()> {
        {
            let mut pending = lock(&self.pending);
            pending.up |= bit(slot);
            pending.ejected &= !bit(slot);
        }
        self.raise(Event::Slots)
    }

    pub fn eject(&self, slot: usize, patience: Duration) -> std::io::Result<Ejected> {
        lock(&self.pending).down |= bit(slot);
        self.raise(Event::Slots)?;
        let deadline = Instant::now() + patience;
        let mut pending = lock(&self.pending);
        while pending.ejected & bit(slot) == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                pending.down &= !bit(slot);
                drop(pending);
                lock(&self.root).take_away(slot);
                return Ok(Ejected::TakenAway);
            }
            pending = self
                .ejecting
                .wait_timeout(pending, left)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
        pending.ejected &= !bit(slot);
        Ok(Ejected::ByTheMachine)
    }

    fn take(&self, which: impl FnOnce(&mut Pending) -> &mut u32) -> u32 {
        std::mem::take(which(&mut lock(&self.pending)))
    }

    fn ejected(&self, slots: u32) {
        let removed: Vec<usize> = (0..32).filter(|slot| slots & bit(*slot) != 0).collect();
        {
            let mut root = lock(&self.root);
            for slot in &removed {
                if root.ejected(*slot).is_some() {
                    tracing::info!(slot, "the machine ejected a device");
                }
            }
        }
        lock(&self.pending).ejected |= slots;
        self.ejecting.notify_all();
    }
}

pub struct Registers(pub Arc<Hotplug>);

impl Device for Registers {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        let value = match offset {
            UP => self.0.take(|pending| &mut pending.up),
            DOWN => self.0.take(|pending| &mut pending.down),
            EVENTS => self.0.take(|pending| &mut pending.events),
            _ => 0,
        };
        let bytes = value.to_le_bytes();
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = bytes.get(index).copied().unwrap_or(0);
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        if offset == EJECTED {
            let mut bytes = [0; 4];
            for (slot, byte) in bytes.iter_mut().zip(data) {
                *slot = *byte;
            }
            self.0.ejected(u32::from_le_bytes(bytes));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::saved;
    use crate::vm::virtio::Label;

    /// A device that is only its name.
    struct Named(Label);

    impl super::super::pci::Function for Named {
        fn label(&self) -> &Label {
            &self.0
        }
        fn config_read(&mut self, _offset: usize, data: &mut [u8]) {
            data.fill(0);
        }
        fn config_write(&mut self, _offset: usize, _data: &[u8]) {}
        fn bar(&self) -> Option<(u64, u64)> {
            None
        }
        fn bar_read(&mut self, _offset: u64, data: &mut [u8]) {
            data.fill(0);
        }
        fn bar_write(&mut self, _offset: u64, _data: &[u8]) {}
        fn quiesce(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
        fn thaw(&mut self) {}
        fn save(&mut self) -> anyhow::Result<saved::Device> {
            Ok(saved::Device::default())
        }
        fn restore(&mut self, _device: &saved::Device) -> anyhow::Result<()> {
            Ok(())
        }
    }

    fn disk(name: &str) -> Box<dyn super::super::pci::Function> {
        Box::new(Named(Label {
            kind: saved::Kind::Block,
            name: name.to_owned(),
        }))
    }

    /// A disk taken away after the machine was given its patience to let go
    /// of it, and a disk of the same name plugged again at once, as a detach
    /// and an attach of the same name are: the machine, slow to let go, has
    /// read that the slot goes and ejects it late. The new disk is never put
    /// where the machine's driver of the old one may still reach, and that
    /// late eject never takes it away.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn a_disk_plugged_again_by_the_same_name_is_neither_put_where_the_old_one_was_let_go_late_nor_ejected_with_it()
     {
        let vm = crate::vm::vm_with_irqchip();
        let root = Arc::new(Mutex::new(Root::new()));
        let hotplug = Arc::new(Hotplug::new(
            root.clone(),
            vm,
            crate::vm::arch::EVENT_INTERRUPT,
        ));
        let mut registers = Registers(hotplug.clone());
        let old = lock(&root).free().expect("a free slot");
        assert!(lock(&root).place(old, disk("data")));
        hotplug.plugged(old).expect("raised");
        let mut read = [0u8; 4];
        registers.read(UP, &mut read);

        let going = std::thread::spawn({
            let hotplug = hotplug.clone();
            move || hotplug.eject(old, Duration::from_millis(200))
        });
        let asked = Instant::now();
        loop {
            registers.read(DOWN, &mut read);
            if u32::from_le_bytes(read) & bit(old) != 0 {
                break;
            }
            assert!(
                asked.elapsed() < Duration::from_secs(5),
                "the machine is never asked to let go"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(going.join().unwrap().expect("ejected"), Ejected::TakenAway);

        let again = lock(&root).free().expect("a free slot");
        assert!(lock(&root).place(again, disk("data")));
        hotplug.plugged(again).expect("raised");
        registers.write(EJECTED, &bit(old).to_le_bytes());
        assert_eq!(
            lock(&root).slot_of(saved::Kind::Block, "data"),
            Some(again),
            "the machine's late eject of the old disk takes the new one away"
        );
        assert_ne!(
            again, old,
            "the new disk is put in the slot, and so behind the window, the machine's driver of the old one has not let go of"
        );
    }

    #[test]
    fn a_slot_is_one_bit() {
        assert_eq!(bit(0), 1);
        assert_eq!(bit(5), 32);
        assert_eq!(bit(31), 1 << 31);
        assert_eq!(bit(32), 0);
    }
}
