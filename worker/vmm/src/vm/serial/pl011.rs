//! PrimeCell UART for the ArmVirt EDK2 boot path. Reuse the regular port's
//! input FIFO, output stream and interrupt event, including across a carry.
use super::{Out, Raise};
use vm_superio::{Serial, Trigger, serial::NoEvents};

type Port = Serial<Raise, NoEvents, Out>;

const RX: u32 = 1 << 4;
const TX: u32 = 1 << 5;
const IDS: [u8; 8] = [0x11, 0x10, 0x14, 0, 0x0d, 0xf0, 0x05, 0xb1];

// IBRD, FBRD, LCR_H, CR, IFLS, IMSC, pending transmit, DMACR.
#[derive(Debug)]
pub struct Pl011([u32; 8]);

impl Default for Pl011 {
    fn default() -> Self {
        Self([13, 1, 0x70, 0x301, 0x12, 0, 0, 0])
    }
}

impl Pl011 {
    pub fn save(&self) -> Vec<u32> {
        self.0.to_vec()
    }

    pub fn restore(regs: &[u32]) -> anyhow::Result<Option<Self>> {
        if regs.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self(regs.try_into()?)))
    }

    fn pending(&self, port: &mut Port) -> u32 {
        self.0[6] | if port.read(5) & 1 != 0 { RX } else { 0 }
    }

    pub fn read(&mut self, port: &mut Port, offset: u64) -> u32 {
        match offset {
            0 => u32::from(port.read(0)),
            0x18 => 0x87 | if port.read(5) & 1 == 0 { 0x10 } else { 0 },
            0x24..=0x38 => self.0[((offset - 0x24) / 4) as usize],
            0x3c => self.pending(port),
            0x40 => self.pending(port) & self.0[5],
            0x48 => self.0[7],
            0xfe0..=0xfff => u32::from(IDS[((offset - 0xfe0) / 4) as usize]),
            _ => 0,
        }
    }

    pub fn write(&mut self, port: &mut Port, offset: u64, value: u32) {
        match offset {
            0 => {
                let _ = port.write(0, value as u8);
                self.0[6] = TX;
            }
            0x24..=0x34 => self.0[((offset - 0x24) / 4) as usize] = value,
            0x38 => {
                self.0[5] = value;
                // Translate receive enable to the backing FIFO's IER.
                let _ = port.write(1, u8::from(value & RX != 0));
            }
            0x44 => self.0[6] &= !value,
            0x48 => self.0[7] = value,
            _ => {}
        }
        if self.pending(port) & self.0[5] != 0 {
            let _ = port.interrupt_evt().trigger();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Device, Port};
    use super::{RX, TX};
    use tokio::sync::mpsc::unbounded_channel;
    use vmm_sys_util::eventfd::EventFd;

    fn read(port: &mut Port, offset: u64) -> u32 {
        let mut bytes = [0; 4];
        port.read(offset, &mut bytes);
        u32::from_le_bytes(bytes)
    }

    #[test]
    fn firmware_uart_carries_its_fifo_and_interrupt_mask() {
        let (tx, mut rx) = unbounded_channel();
        let mut port = Port::new(EventFd::new(0).unwrap(), tx.clone()).with_pl011();
        assert_eq!(read(&mut port, 0xfe0), 0x11);
        assert_ne!(read(&mut port, 0x18) & 0x10, 0);
        port.write(0x38, &RX.to_le_bytes());
        assert_eq!(port.type_in(b"ab"), 2);
        assert_eq!(read(&mut port, 0x40), RX);
        assert_eq!(read(&mut port, 0), u32::from(b'a'));
        let mut state = port.save();
        let mut port = Port::restore(&state, EventFd::new(0).unwrap(), tx.clone()).unwrap();
        assert_eq!(read(&mut port, 0x40), RX);
        assert_eq!(read(&mut port, 0), u32::from(b'b'));
        assert_eq!(read(&mut port, 0x40), 0);
        port.write(0, b"c");
        assert_eq!(rx.try_recv().unwrap(), b"c");
        assert_eq!(read(&mut port, 0x3c), TX);
        assert_eq!(read(&mut port, 0x40), 0);
        port.write(0x44, &TX.to_le_bytes());
        assert_eq!(read(&mut port, 0x3c), 0);
        state.pl011.pop();
        assert!(Port::restore(&state, EventFd::new(0).unwrap(), tx).is_err());
    }
}
