use std::num::NonZeroU32;
use std::time::Duration;

use tokio::time::Instant;

pub const PORT: u16 = 3784;
const VERSION: u8 = 1;
const LENGTH: u8 = 24;
const FAST: Duration = Duration::from_millis(300);
const SLOW: Duration = Duration::from_secs(1);
const MULTIPLIER: u8 = 3;
const POLL: u8 = 0x20;
const FINAL: u8 = 0x10;
const DEMAND: u8 = 0x02;
// RFC 5880 4.1 and 6.8.6: C (0x08) is read and needs nothing; A (0x04, no
// authentication is used) and M (0x01) make a packet discarded.
const DISCARDED: u8 = 0x04 | 0x01;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    AdminDown,
    Down,
    Init,
    Up,
}

impl State {
    const fn bits(self) -> u8 {
        match self {
            Self::AdminDown => 0,
            Self::Down => 1,
            Self::Init => 2,
            Self::Up => 3,
        }
    }

    const fn from_bits(bits: u8) -> Self {
        match bits & 3 {
            0 => Self::AdminDown,
            1 => Self::Down,
            2 => Self::Init,
            _ => Self::Up,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Diagnostic {
    None,
    DetectionTimeExpired,
    NeighborSignaledDown,
}

impl Diagnostic {
    const fn code(self) -> u8 {
        match self {
            Self::None => 0,
            Self::DetectionTimeExpired => 1,
            Self::NeighborSignaledDown => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Packet {
    pub diagnostic: u8,
    pub state: State,
    pub poll: bool,
    pub fin: bool,
    pub demand: bool,
    pub multiplier: u8,
    pub mine: u32,
    pub yours: u32,
    pub min_tx: Duration,
    pub min_rx: Duration,
}

fn micros(duration: Duration) -> u32 {
    u32::try_from(duration.as_micros()).unwrap_or(u32::MAX)
}

impl Packet {
    #[must_use]
    pub fn write(&self) -> [u8; 24] {
        let mut bytes = [0u8; 24];
        bytes[0] = (VERSION << 5) | (self.diagnostic & 0x1f);
        bytes[1] = (self.state.bits() << 6)
            | if self.poll { POLL } else { 0 }
            | if self.fin { FINAL } else { 0 };
        bytes[2] = self.multiplier;
        bytes[3] = LENGTH;
        bytes[4..8].copy_from_slice(&self.mine.to_be_bytes());
        bytes[8..12].copy_from_slice(&self.yours.to_be_bytes());
        bytes[12..16].copy_from_slice(&micros(self.min_tx).to_be_bytes());
        bytes[16..20].copy_from_slice(&micros(self.min_rx).to_be_bytes());
        bytes
    }

    #[must_use]
    pub fn read(bytes: &[u8]) -> Option<Self> {
        let [first, flags, multiplier, length, ..] = *bytes else {
            return None;
        };
        let word = |at: usize| {
            bytes
                .get(at..at + 4)
                .and_then(|four| <[u8; 4]>::try_from(four).ok())
                .map(u32::from_be_bytes)
        };
        let usable = first >> 5 == VERSION
            && multiplier != 0
            && usize::from(length) <= bytes.len()
            && length >= LENGTH
            && flags & DISCARDED == 0;
        let mine = word(4).filter(|mine| *mine != 0)?;
        usable.then_some(Self {
            diagnostic: first & 0x1f,
            state: State::from_bits(flags >> 6),
            poll: flags & POLL != 0,
            fin: flags & FINAL != 0,
            demand: flags & DEMAND != 0,
            multiplier,
            mine,
            yours: word(8)?,
            min_tx: Duration::from_micros(u64::from(word(12)?)),
            min_rx: Duration::from_micros(u64::from(word(16)?)),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Why {
    DetectionTimeExpired,
    NeighborSignaledDown,
    PeerAdminDown,
}

impl Why {
    #[must_use]
    pub const fn is_path_failure(self) -> bool {
        match self {
            Self::DetectionTimeExpired | Self::NeighborSignaledDown => true,
            Self::PeerAdminDown => false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entered {
    Init,
    Up,
    Down(Why),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    Up,
    Down(Why),
}

#[derive(Debug)]
pub struct Bfd {
    mine: u32,
    yours: u32,
    state: State,
    diagnostic: Diagnostic,
    their_min_rx: Duration,
    their_min_tx: Duration,
    their_multiplier: u8,
    heard_at: Option<Instant>,
    polling: bool,
    answer: bool,
    remote_demand: bool,
    remote_state: State,
}

impl Bfd {
    #[must_use]
    pub const fn new(mine: NonZeroU32) -> Self {
        Self {
            mine: mine.get(),
            yours: 0,
            state: State::Down,
            diagnostic: Diagnostic::None,
            their_min_rx: Duration::from_micros(1),
            their_min_tx: SLOW,
            their_multiplier: MULTIPLIER,
            heard_at: None,
            polling: false,
            answer: false,
            remote_demand: false,
            remote_state: State::Down,
        }
    }

    #[must_use]
    pub const fn state(&self) -> State {
        self.state
    }

    const fn desired_tx(&self) -> Duration {
        match self.state {
            State::Up => FAST,
            State::AdminDown | State::Down | State::Init => SLOW,
        }
    }

    /// How often to send, or nothing periodic at all: when the peer wants no packets
    /// (RFC 5880 6.8.7), or asks for demand mode while both ends are up (6.6). A Poll
    /// is answered all the same.
    #[must_use]
    pub fn interval(&self) -> Option<Duration> {
        let demanded =
            self.remote_demand && self.state == State::Up && self.remote_state == State::Up;
        (!self.their_min_rx.is_zero() && !demanded)
            .then(|| self.desired_tx().max(self.their_min_rx))
    }

    #[must_use]
    pub fn detection(&self) -> Duration {
        FAST.max(self.their_min_tx) * u32::from(self.their_multiplier)
    }

    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        match self.state {
            State::Init | State::Up => self.heard_at.map(|at| at + self.detection()),
            State::AdminDown | State::Down => None,
        }
    }

    fn enter(&mut self, entered: Entered) -> Option<Change> {
        let was = self.state;
        let (state, diagnostic) = match entered {
            Entered::Init => (State::Init, Diagnostic::None),
            Entered::Up => (State::Up, Diagnostic::None),
            Entered::Down(Why::DetectionTimeExpired) => {
                (State::Down, Diagnostic::DetectionTimeExpired)
            }
            Entered::Down(Why::NeighborSignaledDown | Why::PeerAdminDown) => {
                (State::Down, Diagnostic::NeighborSignaledDown)
            }
        };
        self.state = state;
        self.diagnostic = diagnostic;
        match (was == State::Up, entered) {
            (false, Entered::Up) => {
                self.polling = true;
                Some(Change::Up)
            }
            (true, Entered::Down(why)) => {
                self.polling = false;
                Some(Change::Down(why))
            }
            _ => None,
        }
    }

    pub fn received(&mut self, packet: &Packet, now: Instant) -> Option<Change> {
        if packet.yours != 0 && packet.yours != self.mine {
            return None;
        }
        if packet.yours == 0 && matches!(packet.state, State::Init | State::Up) {
            return None;
        }
        self.yours = packet.mine;
        self.their_min_rx = packet.min_rx;
        self.their_min_tx = packet.min_tx;
        self.their_multiplier = packet.multiplier;
        self.heard_at = Some(now);
        self.remote_demand = packet.demand;
        self.remote_state = packet.state;
        self.answer |= packet.poll;
        if packet.fin {
            self.polling = false;
        }
        match (self.state, packet.state) {
            (_, State::AdminDown) if self.state != State::Down => {
                self.enter(Entered::Down(Why::PeerAdminDown))
            }
            (State::Down, State::Down) => self.enter(Entered::Init),
            (State::Down, State::Init) | (State::Init, State::Init | State::Up) => {
                self.enter(Entered::Up)
            }
            (State::Up, State::Down) => self.enter(Entered::Down(Why::NeighborSignaledDown)),
            _ => None,
        }
    }

    pub fn expired(&mut self, now: Instant) -> Option<Change> {
        let past = self.deadline().is_some_and(|deadline| now >= deadline);
        if !past {
            return None;
        }
        self.yours = 0;
        self.heard_at = None;
        self.enter(Entered::Down(Why::DetectionTimeExpired))
    }

    pub fn packet(&mut self) -> Packet {
        let fin = std::mem::take(&mut self.answer);
        Packet {
            diagnostic: self.diagnostic.code(),
            state: self.state,
            poll: self.polling && !fin,
            fin,
            demand: false,
            multiplier: MULTIPLIER,
            mine: self.mine,
            yours: self.yours,
            min_tx: self.desired_tx(),
            min_rx: FAST,
        }
    }

    #[must_use]
    pub const fn must_answer(&self) -> bool {
        self.answer
    }
}

#[cfg(test)]
#[path = "bfd_tests.rs"]
mod tests;
