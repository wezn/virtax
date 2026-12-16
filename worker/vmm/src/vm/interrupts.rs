use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use kvm_bindings::{
    KVM_IRQ_ROUTING_IRQCHIP, KVM_IRQ_ROUTING_MSI, KvmIrqRouting, kvm_irq_routing_entry,
};
use kvm_ioctls::VmFd;
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::bus::{lock, read_le, write_le};
use crate::proto::saved;

pub const PINS: u32 = 24;
const ENTRY: u64 = 16;
const VECTOR_MASKED: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Msi {
    address_lo: u32,
    address_hi: u32,
    data: u32,
    requester: u32,
}

pub struct Routes {
    vm: Arc<VmFd>,
    next: AtomicU32,
    msi: Mutex<BTreeMap<u32, Msi>>,
}

impl Routes {
    pub fn new(vm: Arc<VmFd>) -> io::Result<Self> {
        let routes = Self {
            vm,
            next: AtomicU32::new(PINS),
            msi: Mutex::new(BTreeMap::new()),
        };
        routes.commit(&BTreeMap::new())?;
        Ok(routes)
    }

    pub fn vm(&self) -> &VmFd {
        &self.vm
    }

    fn allocate(&self) -> u32 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    fn commit(&self, msi: &BTreeMap<u32, Msi>) -> io::Result<()> {
        let pins = (0..PINS).map(|pin| {
            let mut entry = kvm_irq_routing_entry {
                gsi: pin,
                type_: KVM_IRQ_ROUTING_IRQCHIP,
                ..Default::default()
            };
            #[cfg(target_arch = "x86_64")]
            {
                entry.u.irqchip.irqchip = kvm_bindings::KVM_IRQCHIP_IOAPIC;
            }
            // ARM uses chip 0, with pins numbered from the first SPI.
            entry.u.irqchip.pin = pin;
            entry
        });
        let messages = msi.iter().map(|(gsi, route)| {
            let mut entry = kvm_irq_routing_entry {
                gsi: *gsi,
                type_: KVM_IRQ_ROUTING_MSI,
                ..Default::default()
            };
            entry.u.msi.address_lo = route.address_lo;
            entry.u.msi.address_hi = route.address_hi;
            entry.u.msi.data = route.data;
            #[cfg(target_arch = "aarch64")]
            {
                entry.flags = kvm_bindings::KVM_MSI_VALID_DEVID;
                entry.u.msi.__bindgen_anon_1.devid = route.requester;
            }
            entry
        });
        let entries: Vec<_> = pins.chain(messages).collect();
        let routing = KvmIrqRouting::from_entries(&entries)
            .map_err(|error| io::Error::other(format!("{error:?}")))?;
        self.vm.set_gsi_routing(&routing).map_err(io::Error::from)
    }

    fn update(&self, changes: impl IntoIterator<Item = (u32, Option<Msi>)>) {
        let mut msi = lock(&self.msi);
        let mut changed = false;
        for (gsi, route) in changes {
            let before = match route {
                Some(route) => msi.insert(gsi, route),
                None => msi.remove(&gsi),
            };
            changed |= before != route;
        }
        if changed && let Err(error) = self.commit(&msi) {
            tracing::warn!(%error, "cannot route interrupts");
        }
    }
}

struct Vector {
    gsi: u32,
    event: EventFd,
}

#[derive(Clone, Copy, Default)]
struct Entry {
    msi: Option<Msi>,
    address_lo: u32,
    address_hi: u32,
    data: u32,
    control: u32,
}

impl Entry {
    fn message(&self, requester: u32) -> Msi {
        Msi {
            address_lo: self.address_lo,
            address_hi: self.address_hi,
            data: self.data,
            requester,
        }
    }
}

struct State {
    requester: u32,
    enabled: bool,
    masked: bool,
    entries: Vec<Entry>,
    pending: Vec<bool>,
}

pub struct Msix {
    routes: Arc<Routes>,
    vectors: Vec<Vector>,
    state: Mutex<State>,
}

impl Msix {
    pub fn new(routes: Arc<Routes>, count: u16, requester: u32) -> io::Result<Self> {
        let vectors = (0..count)
            .map(|_| {
                let vector = Vector {
                    gsi: routes.allocate(),
                    event: EventFd::new(EFD_NONBLOCK)?,
                };
                routes
                    .vm()
                    .register_irqfd(&vector.event, vector.gsi)
                    .map_err(io::Error::from)?;
                Ok(vector)
            })
            .collect::<io::Result<Vec<_>>>()?;
        let count = usize::from(count);
        Ok(Self {
            routes,
            vectors,
            state: Mutex::new(State {
                requester,
                enabled: false,
                masked: false,
                entries: vec![
                    Entry {
                        control: VECTOR_MASKED,
                        ..Entry::default()
                    };
                    count
                ],
                pending: vec![false; count],
            }),
        })
    }

    pub fn count(&self) -> u16 {
        u16::try_from(self.vectors.len()).unwrap_or(u16::MAX)
    }

    pub fn table_size(&self) -> u64 {
        self.vectors.len() as u64 * ENTRY
    }

    pub fn event(&self, vector: u16) -> Option<&EventFd> {
        self.vectors
            .get(usize::from(vector))
            .map(|vector| &vector.event)
    }

    pub fn trigger(&self, vector: u16) {
        let index = usize::from(vector);
        let mut state = lock(&self.state);
        let Some(entry) = state.entries.get(index).copied() else {
            return;
        };
        if deliverable(&state, &entry) {
            self.signal(index);
        } else {
            state.pending[index] = true;
        }
    }

    fn signal(&self, index: usize) {
        if let Err(error) = self.vectors[index].event.write(1) {
            tracing::warn!(%error, "cannot raise an interrupt");
        }
    }

    pub fn set_control(&self, enabled: bool, masked: bool) {
        let mut state = lock(&self.state);
        state.enabled = enabled;
        state.masked = masked;
        self.sync(&mut state);
    }

    pub fn read_table(&self, offset: u64, data: &mut [u8]) {
        let state = lock(&self.state);
        let Some(entry) = usize::try_from(offset / ENTRY)
            .ok()
            .and_then(|index| state.entries.get(index))
        else {
            data.fill(0);
            return;
        };
        let words = [
            entry.address_lo,
            entry.address_hi,
            entry.data,
            entry.control,
        ];
        let mut bytes = [0u8; 16];
        for (chunk, word) in bytes.as_chunks_mut::<4>().0.iter_mut().zip(words) {
            chunk.copy_from_slice(&word.to_le_bytes());
        }
        let start = usize::try_from(offset % ENTRY).unwrap_or(0);
        let end = (start + data.len()).min(16);
        data[..end - start].copy_from_slice(&bytes[start..end]);
    }

    pub fn write_table(&self, offset: u64, data: &[u8]) {
        let mut state = lock(&self.state);
        let Some(index) = usize::try_from(offset / ENTRY)
            .ok()
            .filter(|index| *index < state.entries.len())
        else {
            return;
        };
        let entry = &mut state.entries[index];
        let mut words = [
            entry.address_lo,
            entry.address_hi,
            entry.data,
            entry.control,
        ];
        let start = offset % ENTRY;
        let value = read_le(data);
        match (start, data.len()) {
            (0 | 8, 8) => {
                let word = usize::try_from(start / 4).unwrap_or(0);
                words[word] = value as u32;
                words[word + 1] = (value >> 32) as u32;
            }
            (0 | 4 | 8 | 12, 4) => {
                words[usize::try_from(start / 4).unwrap_or(0)] = value as u32;
            }
            _ => return,
        }
        [
            entry.address_lo,
            entry.address_hi,
            entry.data,
            entry.control,
        ] = words;
        self.sync(&mut state);
    }

    pub fn read_pending(&self, offset: u64, data: &mut [u8]) {
        let state = lock(&self.state);
        let mut bits = 0u64;
        for (bit, pending) in state
            .pending
            .iter()
            .enumerate()
            .skip(usize::try_from(offset * 8).unwrap_or(usize::MAX))
            .take(64)
        {
            if *pending {
                bits |= 1 << (bit % 64);
            }
        }
        write_le(data, bits);
    }

    fn sync(&self, state: &mut State) {
        let mut changes = Vec::new();
        for index in 0..state.entries.len() {
            let entry = state.entries[index];
            let route = deliverable(state, &entry).then(|| entry.message(state.requester));
            if route != entry.msi {
                state.entries[index].msi = route;
                changes.push((self.vectors[index].gsi, route));
            }
        }
        self.routes.update(changes);
        for index in 0..state.entries.len() {
            if state.pending[index] && deliverable(state, &state.entries[index]) {
                state.pending[index] = false;
                self.signal(index);
            }
        }
    }
}

impl Msix {
    pub fn save(&self) -> saved::Msix {
        let state = lock(&self.state);
        saved::Msix {
            enabled: state.enabled,
            masked: state.masked,
            vectors: state
                .entries
                .iter()
                .zip(&state.pending)
                .map(|(entry, pending)| saved::Vector {
                    address_lo: entry.address_lo,
                    address_hi: entry.address_hi,
                    data: entry.data,
                    control: entry.control,
                    pending: *pending,
                })
                .collect(),
        }
    }

    pub fn restore(&self, saved: &saved::Msix, slot: u32) -> anyhow::Result<()> {
        let mut state = lock(&self.state);
        state.restore(saved, slot)?;
        self.sync(&mut state);
        Ok(())
    }
}

impl State {
    fn restore(&mut self, saved: &saved::Msix, slot: u32) -> anyhow::Result<()> {
        // A prepared machine enumerates disks before nets. A hot-plugged
        // disk can therefore change every later device's provisional slot.
        // The ARM ITS routes by the saved PCI requester ID. Update it before
        // publishing any routes or signaling pending vectors. A zero slot
        // means an older image that restores devices in enumeration order.
        anyhow::ensure!(
            (slot as usize) < super::pci::SLOTS,
            "invalid MSI-X slot {slot}"
        );
        if slot != 0 {
            self.requester = slot << 3;
        }
        anyhow::ensure!(
            saved.vectors.len() == self.entries.len(),
            "the state has {} interrupt vectors for a device that has {}",
            saved.vectors.len(),
            self.entries.len()
        );
        self.enabled = saved.enabled;
        self.masked = saved.masked;
        for ((entry, pending), vector) in self
            .entries
            .iter_mut()
            .zip(self.pending.iter_mut())
            .zip(&saved.vectors)
        {
            *entry = Entry {
                msi: entry.msi,
                address_lo: vector.address_lo,
                address_hi: vector.address_hi,
                data: vector.data,
                control: vector.control,
            };
            *pending = vector.pending;
        }
        Ok(())
    }
}

fn deliverable(state: &State, entry: &Entry) -> bool {
    state.enabled
        && !state.masked
        && entry.control & VECTOR_MASKED == 0
        && (entry.address_lo != 0 || entry.address_hi != 0)
}

impl Drop for Msix {
    fn drop(&mut self) {
        for vector in &self.vectors {
            let _ = self.routes.vm().unregister_irqfd(&vector.event, vector.gsi);
        }
        self.routes
            .update(self.vectors.iter().map(|vector| (vector.gsi, None)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupt_routes_follow_saved_slots_after_hotplug() {
        let mut state = State {
            requester: 4 << 3,
            enabled: false,
            masked: false,
            entries: vec![Entry::default()],
            pending: vec![false],
        };
        let saved = saved::Msix {
            enabled: true,
            masked: false,
            vectors: vec![Default::default()],
        };
        state.restore(&saved, 0).unwrap();
        assert_eq!(state.requester, 4 << 3);
        state.restore(&saved, 3).unwrap();
        assert_eq!(state.entries[0].message(state.requester).requester, 3 << 3);
        assert!(state.restore(&saved, 32).is_err());
    }
}
