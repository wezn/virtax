#[cfg(target_arch = "aarch64")]
#[path = "serial/pl011.rs"]
mod pl011;

use std::io;

use tokio::sync::mpsc::UnboundedSender;
use vm_superio::serial::{NoEvents, SerialState};
use vm_superio::{Serial, Trigger};
use vmm_sys_util::eventfd::EventFd;

use super::bus::Device;
use crate::proto::saved;

pub struct Raise(pub EventFd);

impl Trigger for Raise {
    type E = io::Error;

    fn trigger(&self) -> io::Result<()> {
        self.0.write(1)
    }
}

pub struct Out(pub UnboundedSender<Vec<u8>>);

impl io::Write for Out {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let _ = self.0.send(bytes.to_vec());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub struct Port(
    Serial<Raise, NoEvents, Out>,
    #[cfg(target_arch = "aarch64")] Option<pl011::Pl011>,
);

impl Port {
    pub fn new(interrupt: EventFd, out: UnboundedSender<Vec<u8>>) -> Self {
        Self(
            Serial::new(Raise(interrupt), Out(out)),
            #[cfg(target_arch = "aarch64")]
            None,
        )
    }

    #[cfg(target_arch = "aarch64")]
    pub fn with_pl011(mut self) -> Self {
        self.1 = Some(pl011::Pl011::default());
        self
    }

    pub fn restore(
        saved: &saved::Serial,
        interrupt: EventFd,
        out: UnboundedSender<Vec<u8>>,
    ) -> anyhow::Result<Self> {
        let byte = |value: u32| u8::try_from(value);
        let state = SerialState {
            baud_divisor_low: byte(saved.baud_divisor_low)?,
            baud_divisor_high: byte(saved.baud_divisor_high)?,
            interrupt_enable: byte(saved.interrupt_enable)?,
            interrupt_identification: byte(saved.interrupt_identification)?,
            line_control: byte(saved.line_control)?,
            line_status: byte(saved.line_status)?,
            modem_control: byte(saved.modem_control)?,
            modem_status: byte(saved.modem_status)?,
            scratch: byte(saved.scratch)?,
            in_buffer: saved.in_buffer.clone(),
        };
        let serial = Serial::from_state(&state, Raise(interrupt), NoEvents, Out(out))
            .map_err(|error| anyhow::anyhow!("the serial port cannot be restored: {error:?}"))?;
        Ok(Self(
            serial,
            #[cfg(target_arch = "aarch64")]
            pl011::Pl011::restore(&saved.pl011)?,
        ))
    }

    pub fn save(&self) -> saved::Serial {
        let state = self.0.state();
        saved::Serial {
            baud_divisor_low: u32::from(state.baud_divisor_low),
            baud_divisor_high: u32::from(state.baud_divisor_high),
            interrupt_enable: u32::from(state.interrupt_enable),
            interrupt_identification: u32::from(state.interrupt_identification),
            line_control: u32::from(state.line_control),
            line_status: u32::from(state.line_status),
            modem_control: u32::from(state.modem_control),
            modem_status: u32::from(state.modem_status),
            scratch: u32::from(state.scratch),
            in_buffer: state.in_buffer,
            #[cfg(target_arch = "aarch64")]
            pl011: self.1.as_ref().map_or_else(Vec::new, pl011::Pl011::save),
            #[cfg(target_arch = "x86_64")]
            pl011: Vec::new(),
        }
    }

    pub fn type_in(&mut self, bytes: &[u8]) -> usize {
        match self.0.enqueue_raw_bytes(bytes) {
            Ok(taken) => taken,
            Err(error) => {
                tracing::debug!(?error, "the serial port takes no more for now");
                0
            }
        }
    }
}

impl Device for Port {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        #[cfg(target_arch = "aarch64")]
        if let Some(uart) = &mut self.1 {
            super::bus::write_le(data, u64::from(uart.read(&mut self.0, offset)));
            return;
        }
        if let (Some(byte), Ok(offset)) = (data.first_mut(), u8::try_from(offset)) {
            *byte = self.0.read(offset);
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        #[cfg(target_arch = "aarch64")]
        if let Some(uart) = &mut self.1 {
            uart.write(&mut self.0, offset, super::bus::read_le(data) as u32);
            return;
        }
        if let (Some(byte), Ok(offset)) = (data.first(), u8::try_from(offset))
            && let Err(error) = self.0.write(offset, *byte)
        {
            tracing::debug!(?error, "the serial port refused a write");
        }
    }
}
