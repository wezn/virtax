//! A moving machine's memory sent straight to the worker it moves to, in
//! rounds, while it runs: what each round carries, how it is cut and sent, and
//! the rule that ends the rounds.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use anyhow::anyhow;

use crate::memory::PagesOut;

/// A guest page.
pub const PAGE: u64 = 4096;
/// The most a sender takes at once, and the most one chunk carries.
pub const UNIT: u64 = 2 << 20;
/// How many calls carry a round at once.
pub const STREAMS: usize = 8;
/// Rounds at most before the switch.
pub const MOST_ROUNDS: u32 = 30;
/// How long the switch holds the machine still, when the configuration does
/// not say.
pub const STILL: Duration = Duration::from_millis(50);
/// The least time a round may take before the move is called off, and the
/// slowest rate it is allowed beyond that.
#[cfg(not(test))]
pub const ROUND_FLOOR: Duration = Duration::from_secs(30);
#[cfg(test)]
pub const ROUND_FLOOR: Duration = Duration::from_secs(2);
pub const ROUND_SLOWEST: u64 = 20 << 20;
/// The longest all of a move's rounds may take together.
#[cfg(not(test))]
pub const ROUNDS_AT_MOST: Duration = Duration::from_secs(600);
#[cfg(test)]
pub const ROUNDS_AT_MOST: Duration = Duration::from_secs(5);

/// How long a round of `bytes` may take: [`ROUND_FLOOR`] and the bytes at
/// [`ROUND_SLOWEST`], within what is left of [`ROUNDS_AT_MOST`] after
/// `spent`.
pub fn round_bound(bytes: u64, spent: Duration) -> Duration {
    let own = ROUND_FLOOR + Duration::from_secs_f64(bytes as f64 / ROUND_SLOWEST as f64);
    own.min(ROUNDS_AT_MOST.saturating_sub(spent))
}

/// What the rounds aim at: the stillness the move asked for when it is
/// shorter than the configured aim, else the configured aim.
pub fn aim(configured: Duration, asked: Option<Duration>) -> Duration {
    asked.map_or(configured, |asked| asked.min(configured))
}

/// What the switch costs besides sending the last pages, until this worker
/// has measured its own switches: boxd measured its own at 30 ms.
pub const SWITCH_FIXED: Duration = Duration::from_millis(30);
/// What the last may take when `still` leaves nothing after the rest of the
/// switch: the aim is then missed by the rest, not by the rounds.
pub const LAST_FLOOR: Duration = Duration::from_millis(10);
/// The least share of the time a slowed machine's processors run.
pub const SHARE_FLOOR: f64 = 0.1;
/// A share at or below which a machine is slowed for at most [`LOW_AT_MOST`]
/// before its move is called off: a safety net only, since a large dirty set
/// halves round by round and takes a while to close; the rule that calls a
/// move off is that its rounds do not close at [`SHARE_FLOOR`].
pub const SHARE_LOW: f64 = 0.5;
pub const LOW_AT_MOST: Duration = Duration::from_secs(60);
/// A round that ran at less than this part of the rounds before it is a
/// sick round: one more round is sent before anything is decided on it.
pub const SICK: f64 = 0.5;
/// The least a round carries to be judged sick or to count among the rates a
/// worker keeps: a smaller round is bound by its calls' round trips, not by
/// the connection's rate.
pub const SICK_LEAST: u64 = 64 << 20;
/// How many of its last healthy rounds' rates into each worker a worker keeps.
pub const RECENT_RATES: usize = 8;

/// A run of a machine's memory: where it starts in the machine's memory, and
/// its bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Run {
    pub at: u64,
    pub len: u64,
}

/// What comes after a round.
#[derive(Clone, Debug, PartialEq)]
pub enum Next {
    /// One more round.
    Round,
    /// One more round, on fresh connections: the last was a sick round.
    FreshRound,
    /// One more round, the machine's processors running this share of the
    /// time from now on.
    Slow(f64),
    /// The rounds end; the switch follows.
    Switch(&'static str),
    /// The move is called off, for this reason.
    CallOff(String),
}

/// How a round ran, as the rule reads it.
#[derive(Clone, Copy, Debug)]
pub struct Ran {
    pub round: u32,
    /// What is left to send after the round: what the machine wrote while
    /// it ran.
    pub left: u64,
    /// What was left after the round before, if any.
    pub before: Option<u64>,
    /// Bytes a second the round was carried at.
    pub rate: f64,
    /// Bytes a second the machine wrote while the round ran.
    pub written: f64,
    /// Bytes the round carried.
    pub sent: u64,
}

/// The rule that ends a move's rounds, round after round: boxd's rule (the
/// rounds end when what is left would take no longer than `still` leaves
/// after the rest of the switch, at the rate the last round ran at), with
/// the machine slowed through its vmm, in steps, when it writes faster than
/// the rounds can carry; never held still on a last that would not fit.
#[derive(Debug)]
pub struct Ending {
    rates: Vec<f64>,
    sick: bool,
    counted: bool,
    /// The median of this worker's recent round 0s into the same worker:
    /// what round 0 is judged against, since later rounds read warm pages.
    round0: Option<f64>,
    /// The rate of the round the rule said the rounds end on.
    ended_at: Option<f64>,
    share: f64,
    low_since: Option<Instant>,
}

impl Default for Ending {
    fn default() -> Self {
        Self {
            rates: Vec::new(),
            sick: false,
            counted: false,
            round0: None,
            ended_at: None,
            share: 1.0,
            low_since: None,
        }
    }
}

impl Ending {
    /// The share of the time the machine's processors run now.
    pub fn share(&self) -> f64 {
        self.share
    }

    /// An ending that judges round 0 against `round0`, the median of this
    /// worker's recent round 0s into the same worker: a round 0 far slower is
    /// a sick round too. Later rounds are judged against this move's own.
    pub fn with_recent(round0: Option<f64>) -> Self {
        Self {
            round0,
            ..Self::default()
        }
    }

    /// The rate a round sent while the switch waits is judged by: the healthy
    /// rounds' median, else the rate of the round the rule ended on.
    pub fn waiting_rate(&self) -> Option<f64> {
        self.healthy().or(self.ended_at)
    }

    /// The rate the rule goes by: the median of the healthy rounds so far.
    pub fn healthy(&self) -> Option<f64> {
        median(&self.rates)
    }

    /// Whether the last round's rate counted as a healthy one: carried enough
    /// to tell, and not judged sick.
    pub fn counted(&self) -> bool {
        self.counted
    }

    /// Time that does not count against the machine's slowed time: a round
    /// that stalled and was sent again.
    pub fn excuse(&mut self, lost: Duration) {
        if let Some(since) = self.low_since.as_mut() {
            *since += lost;
        }
    }

    pub fn next(
        &mut self,
        ran: Ran,
        still: Duration,
        rest: Duration,
        most: u32,
        now: Instant,
    ) -> Next {
        if ran.left == 0 {
            if ran.rate > 0.0 {
                self.ended_at = Some(ran.rate);
            }
            return Next::Switch("nothing written");
        }
        self.counted = false;
        let judged = ran.sent >= SICK_LEAST;
        let healthy = match ran.round {
            0 => self.round0,
            _ => median(&self.rates),
        };
        if judged && !self.sick && healthy.is_some_and(|healthy| ran.rate < SICK * healthy) {
            self.sick = true;
            return Next::FreshRound;
        }
        self.sick = false;
        if judged {
            self.rates.push(ran.rate);
            self.counted = true;
        }
        let budget = budget(still, rest);
        if ran.rate > 0.0 && ran.left as f64 / ran.rate <= budget.as_secs_f64() {
            self.ended_at = Some(ran.rate);
            return Next::Switch("converged");
        }
        let says = |share: f64| {
            format!(
                "it writes {:.0} MB/s at share {:.2} against {:.0} MB/s carried",
                ran.written / 1e6,
                share,
                ran.rate / 1e6
            )
        };
        if let Some(since) = self.low_since
            && now.saturating_duration_since(since) > LOW_AT_MOST
        {
            return Next::CallOff(format!(
                "its rounds cannot close: slowed to share {SHARE_LOW} or less for more than {} s, {}",
                LOW_AT_MOST.as_secs(),
                says(self.share)
            ));
        }
        let shrinking = !(ran.round >= 3
            && ran
                .before
                .is_some_and(|before| ran.left.saturating_mul(10) > before.saturating_mul(9)));
        if shrinking && ran.round + 1 < most {
            return Next::Round;
        }
        if self.share <= SHARE_FLOOR + f64::EPSILON {
            return Next::CallOff(format!("its rounds cannot close: {}", says(self.share)));
        }
        let wanted = if ran.written > 0.0 {
            self.share * 0.5 * ran.rate / ran.written
        } else {
            self.share / 2.0
        };
        self.share = wanted.min(self.share / 2.0).max(SHARE_FLOOR);
        if self.share <= SHARE_LOW && self.low_since.is_none() {
            self.low_since = Some(now);
        }
        Next::Slow(self.share)
    }
}

/// Whether a round sent while the switch waits, after the rule said the rounds
/// end, still lets them end: what it left would take no longer than twice the
/// budget at the healthy rate. Such a round is small, so its own rate is all
/// overhead and says nothing of the connection.
pub fn still_ends(left: u64, healthy: Option<f64>, budget: Duration) -> bool {
    left == 0
        || healthy
            .is_some_and(|rate| rate > 0.0 && left as f64 / rate <= 2.0 * budget.as_secs_f64())
}

/// Why a move asked with `asked` as the longest its machine may be held still
/// is refused before the machine is held still: a span shorter than the least
/// a switch takes on this worker, the last at its floor and `rest`.
pub fn too_short(asked: Option<Duration>, rest: Duration) -> Option<String> {
    let asked = asked?;
    let least = LAST_FLOOR + rest;
    (asked < least).then(|| {
        format!(
            "it may be held still {} ms, less than the least a switch takes on this worker ({} ms: {} ms for the last at the least and {} ms for the rest of a switch here): it is not held still only to be called off",
            asked.as_millis(),
            least.as_millis(),
            LAST_FLOOR.as_millis(),
            rest.as_millis()
        )
    })
}

/// What the last may take: what `still` leaves after the rest of the switch,
/// and never less than [`LAST_FLOOR`].
pub fn budget(still: Duration, rest: Duration) -> Duration {
    still.saturating_sub(rest).max(LAST_FLOOR)
}

/// Whether what a machine wrote while its switch was made ready, `more`
/// bytes on top of the `left` the rounds ended with, passes the rounds' own
/// rule at the last round's `rate`: the last would then take longer than
/// [`budget`] allows, and one more round is taken before the pause.
pub fn one_more_round(left: u64, more: u64, rate: f64, still: Duration, rest: Duration) -> bool {
    more > 0 && (rate <= 0.0 || (left + more) as f64 / rate > budget(still, rest).as_secs_f64())
}

fn median(values: &[f64]) -> Option<f64> {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted.get(sorted.len().saturating_sub(1) / 2).copied()
}

/// `runs`, merged where they touch and cut into pieces of at most [`UNIT`]
/// bytes, page aligned, in order.
pub fn units(runs: &[Run]) -> Vec<Run> {
    let mut sorted: Vec<Run> = runs.iter().copied().filter(|run| run.len > 0).collect();
    sorted.sort_by_key(|run| run.at);
    let mut merged: Vec<Run> = Vec::new();
    for run in sorted {
        match merged.last_mut() {
            Some(last) if run.at <= last.at + last.len => {
                let end = (run.at + run.len).max(last.at + last.len);
                last.len = end - last.at;
            }
            _ => merged.push(run),
        }
    }
    let mut out = Vec::new();
    for run in merged {
        let mut done = 0;
        while done < run.len {
            let len = (run.len - done).min(UNIT);
            out.push(Run {
                at: run.at + done,
                len,
            });
            done += len;
        }
    }
    out
}

/// A piece of a unit as it goes on the wire: pages, or a run of zeros only
/// named.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Piece {
    Data { at: u64, data: bytes::Bytes },
    Zeros { at: u64, len: u64 },
}

/// One unit read out of the machine's memory into a buffer of its own, which
/// the unit's pieces then share without another copy.
fn read(memory: &dyn PagesOut, unit: Run) -> anyhow::Result<bytes::Bytes> {
    let mut buffer = bytes::BytesMut::zeroed(unit.len as usize);
    memory.read(unit.at, &mut buffer)?;
    Ok(buffer.freeze())
}

fn nanos(took: Duration) -> u64 {
    u64::try_from(took.as_nanos()).unwrap_or(u64::MAX)
}

/// Whether `page` is all zeros, read 64 bytes at a time: the words of each
/// block are or-ed together without a branch, which the compiler turns into
/// vector instructions, and the first block with a bit set ends the check.
fn all_zero(page: &[u8]) -> bool {
    let (blocks, rest) = page.as_chunks::<64>();
    blocks.iter().all(|block| {
        block
            .as_chunks::<8>()
            .0
            .iter()
            .map(|word| u64::from_ne_bytes(*word))
            .fold(0, |seen, word| seen | word)
            == 0
    }) && rest.iter().all(|byte| *byte == 0)
}

/// The pages of `bytes`, which lie at `at`: runs of pages that are not all
/// zeros as data, and runs that are as zeros.
pub fn pieces(at: u64, bytes: &bytes::Bytes) -> Vec<Piece> {
    let mut out = Vec::new();
    let page = PAGE as usize;
    let mut start = 0usize;
    let mut zero_run: Option<bool> = None;
    let mut offset = 0usize;
    while offset < bytes.len() {
        let end = (offset + page).min(bytes.len());
        let zero = all_zero(&bytes[offset..end]);
        match zero_run {
            Some(was) if was != zero => {
                out.push(piece(at, bytes, start, offset, was));
                start = offset;
            }
            _ => {}
        }
        zero_run = Some(zero);
        offset = end;
    }
    if let Some(was) = zero_run {
        out.push(piece(at, bytes, start, bytes.len(), was));
    }
    out
}

fn piece(at: u64, bytes: &bytes::Bytes, start: usize, end: usize, zero: bool) -> Piece {
    let at = at + start as u64;
    if zero {
        Piece::Zeros {
            at,
            len: (end - start) as u64,
        }
    } else {
        Piece::Data {
            at,
            data: bytes.slice(start..end),
        }
    }
}

/// What the worker a machine moves to said it takes of a move.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Takes {
    /// Chunks of several runs.
    pub runs: bool,
    /// The last over several calls at once.
    pub parts: bool,
}

/// What one chunk carries: a piece alone, at `at`, as data or as `zeros`; or,
/// to a worker that takes them, several runs whose data lies in `data` one
/// after the other.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Carried {
    pub at: u64,
    pub data: bytes::Bytes,
    pub zeros: u64,
    pub runs: Vec<crate::proto::Run>,
}

/// The most data a chunk of several runs carries.
pub const PACKED: usize = 1 << 20;
/// The most runs a chunk carries.
pub const PACKED_RUNS: usize = 512;

/// Gathers a sender's pieces into chunks. To a worker that takes runs, small
/// pieces go together, up to [`PACKED`] bytes of data or [`PACKED_RUNS`]
/// runs a chunk, so that scattered pages do not cost a chunk each; a piece of
/// data half as large as that goes alone, as it is, with no copy. To a worker
/// that does not take runs, every piece goes alone, as before.
pub struct Packer {
    takes_runs: bool,
    runs: Vec<crate::proto::Run>,
    data: bytes::BytesMut,
}

impl Packer {
    pub fn new(takes_runs: bool) -> Self {
        Self {
            takes_runs,
            runs: Vec::new(),
            data: bytes::BytesMut::new(),
        }
    }

    /// Takes `piece`; answers the chunks ready to go, in order.
    pub fn push(&mut self, piece: Piece) -> Vec<Carried> {
        let mut ready = Vec::new();
        if !self.takes_runs {
            ready.push(alone(piece));
            return ready;
        }
        match piece {
            Piece::Data { .. } if piece_len(&piece) >= PACKED / 2 => {
                ready.extend(self.finish());
                ready.push(alone(piece));
            }
            Piece::Data { at, data } => {
                if self.runs.len() == PACKED_RUNS || self.data.len() + data.len() > PACKED {
                    ready.extend(self.finish());
                }
                self.runs.push(crate::proto::Run {
                    at,
                    len: data.len() as u64,
                    zeros: false,
                });
                self.data.extend_from_slice(&data);
            }
            Piece::Zeros { at, len } => {
                if self.runs.len() == PACKED_RUNS {
                    ready.extend(self.finish());
                }
                self.runs.push(crate::proto::Run {
                    at,
                    len,
                    zeros: true,
                });
            }
        }
        ready
    }

    /// The chunk of the runs gathered so far, if any.
    pub fn finish(&mut self) -> Option<Carried> {
        if self.runs.is_empty() {
            return None;
        }
        Some(Carried {
            at: 0,
            data: std::mem::take(&mut self.data).freeze(),
            zeros: 0,
            runs: std::mem::take(&mut self.runs),
        })
    }
}

fn piece_len(piece: &Piece) -> usize {
    match piece {
        Piece::Data { data, .. } => data.len(),
        Piece::Zeros { .. } => 0,
    }
}

fn alone(piece: Piece) -> Carried {
    match piece {
        Piece::Data { at, data } => Carried {
            at,
            data,
            zeros: 0,
            runs: Vec::new(),
        },
        Piece::Zeros { at, len } => Carried {
            at,
            data: bytes::Bytes::new(),
            zeros: len,
            runs: Vec::new(),
        },
    }
}

/// What a round carried.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sent {
    pub data: u64,
    pub zeros: u64,
    pub took: Duration,
    /// Whether the other worker said, holding the round, that a vmm is built
    /// ahead there for the machine.
    pub prepared: bool,
    /// Time the senders spent telling zero pages from the rest, and waiting
    /// for room on their calls, all senders together.
    pub scanned: Duration,
    pub blocked: Duration,
    /// What the other worker said of its calls: the longest any waited for
    /// chunks and the longest any spent laying them.
    pub waited_most: Duration,
    pub laid_most: Duration,
}

impl Sent {
    /// Bytes a second, zeros named included: what the rule goes by.
    pub fn rate(&self) -> f64 {
        let seconds = self.took.as_secs_f64();
        if seconds > 0.0 {
            (self.data + self.zeros) as f64 / seconds
        } else {
            0.0
        }
    }
}

/// How long a round's calls may make no progress, no chunk taken by the
/// other worker on any call and no call answered, before the round is given
/// up as stalled; round 0 waits longer, while the other worker makes the
/// machine's regions and brings their layers.
#[cfg(not(test))]
pub const NO_PROGRESS: Duration = Duration::from_secs(5);
#[cfg(test)]
pub const NO_PROGRESS: Duration = Duration::from_millis(500);
#[cfg(not(test))]
pub const NO_PROGRESS_ROUND_0: Duration = Duration::from_secs(65);
#[cfg(test)]
pub const NO_PROGRESS_ROUND_0: Duration = Duration::from_millis(500);
/// How long a step of a call lasts before it is named in the log.
pub const SLOW_STEP: Duration = Duration::from_secs(1);
/// How often a round looks at its calls' steps.
const LOOK: Duration = Duration::from_millis(250);

/// The most times a move's calls change to fresh connections, whatever asks
/// for it: a stalled round, or a round too slow to judge the rounds by.
pub const MOST_AGAIN: u32 = 2;
/// How many times a move's rounds go on fresh connections after a sick round,
/// apart from the times a stalled round is sent again on them.
pub const MOST_FRESH: u32 = 2;

/// A round whose calls stopped making progress, or whose connection broke:
/// what each call was doing. The round may be sent again on a fresh
/// connection.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct Stalled(pub String);

/// What a call of a round is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Doing {
    Reading,
    Sending,
    Answering,
    Answered,
}

impl Doing {
    fn of(value: u8) -> Self {
        match value {
            0 => Self::Reading,
            1 => Self::Sending,
            2 => Self::Answering,
            _ => Self::Answered,
        }
    }

    fn says(self) -> &'static str {
        match self {
            Self::Reading => "reads the machine's memory",
            Self::Sending => "waits for the other worker to take a chunk",
            Self::Answering => "has sent its last chunk and waits for the other worker's answer",
            Self::Answered => "is answered",
        }
    }
}

/// One call's step, where and since when, with what it carried so far.
#[derive(Default)]
struct Call {
    doing: std::sync::atomic::AtomicU8,
    since: AtomicU64,
    at: AtomicU64,
    len: AtomicU64,
    chunks: AtomicU64,
    bytes: AtomicU64,
    read_most: AtomicU64,
    send_most: AtomicU64,
}

impl Call {
    fn now(&self, doing: Doing, started: Instant, at: u64, len: u64) {
        self.at.store(at, Ordering::Relaxed);
        self.len.store(len, Ordering::Relaxed);
        self.since
            .store(nanos(started.elapsed()), Ordering::Relaxed);
        self.doing.store(doing as u8, Ordering::Relaxed);
    }

    /// Marks the call waiting for its answer, unless it is answered already.
    fn answering(&self, started: Instant) {
        self.since
            .store(nanos(started.elapsed()), Ordering::Relaxed);
        let _ = self
            .doing
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |doing| {
                (Doing::of(doing) != Doing::Answered).then_some(Doing::Answering as u8)
            });
    }

    fn doing(&self) -> Doing {
        Doing::of(self.doing.load(Ordering::Relaxed))
    }

    fn says(&self, call: usize, started: Instant) -> String {
        let doing = self.doing();
        let since = started
            .elapsed()
            .saturating_sub(Duration::from_nanos(self.since.load(Ordering::Relaxed)));
        let place = match doing {
            Doing::Reading | Doing::Sending => format!(
                " ({} bytes at {:#x})",
                self.len.load(Ordering::Relaxed),
                self.at.load(Ordering::Relaxed)
            ),
            Doing::Answering | Doing::Answered => String::new(),
        };
        format!(
            "call {call} {}{place} for {} ms, after {} chunks of {} bytes",
            doing.says(),
            since.as_millis(),
            self.chunks.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
        )
    }
}

/// Whether a call's failure is a stall that a fresh connection may cure:
/// the other worker running out one of its own bounds or its connection
/// timing out its pings (both Unavailable), its server cancelling the call's
/// stream (Cancelled), or the connection failing under
/// the call (an I/O error under the status). Anything else, a refusal or a
/// fault in the other worker's handler, is taken as it is.
fn stalled(status: &tonic::Status) -> bool {
    if matches!(
        status.code(),
        tonic::Code::Unavailable | tonic::Code::Cancelled
    ) {
        return true;
    }
    let mut cause = std::error::Error::source(status);
    while let Some(error) = cause {
        if error.is::<std::io::Error>() {
            return true;
        }
        cause = error.source();
    }
    false
}

/// Sends one round: `units` read out of `memory` and taken in turn by
/// [`STREAMS`] calls of `peer.pages`; the round is held when every call has
/// answered. The first chunk of each call names the machine and the round,
/// and in round 0 the frozen layers its pages stand for. A round whose calls
/// make no progress for [`NO_PROGRESS`], or whose connection breaks, ends
/// [`Stalled`], naming what each call was doing; a step that lasts over
/// [`SLOW_STEP`] is named in the log while it lasts.
#[expect(clippy::too_many_arguments, reason = "the parts of one round")]
#[expect(clippy::too_many_lines, reason = "one round's calls and their watch")]
pub async fn send_round(
    peers: &[crate::peers::Client],
    memory: Arc<dyn PagesOut>,
    units: Vec<Run>,
    machine: &str,
    round: u32,
    over: &str,
    takes_runs: bool,
    attempt: &str,
    again: u32,
) -> anyhow::Result<Sent> {
    let started = Instant::now();
    let units = Arc::new(units);
    let next = Arc::new(AtomicUsize::new(0));
    let data = Arc::new(AtomicU64::new(0));
    let zeros = Arc::new(AtomicU64::new(0));
    let prepared = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let scanned = Arc::new(AtomicU64::new(0));
    let blocked = Arc::new(AtomicU64::new(0));
    let waited_most = Arc::new(AtomicU64::new(0));
    let laid_most = Arc::new(AtomicU64::new(0));
    let mut calls = tokio::task::JoinSet::new();
    let first_peer = peers
        .first()
        .ok_or_else(|| anyhow!("no client reaches the other worker"))?;
    let count = STREAMS.min(units.len().max(1));
    let steps: Arc<Vec<Call>> = Arc::new((0..count).map(|_| Call::default()).collect());
    for call in 0..count {
        let (sending, chunks) = tokio::sync::mpsc::channel::<crate::proto::PageChunk>(4);
        let mut peer = peers.get(call % peers.len()).unwrap_or(first_peer).clone();
        let told = Arc::clone(&prepared);
        let (waited, laid) = (Arc::clone(&waited_most), Arc::clone(&laid_most));
        let answered = Arc::clone(&steps);
        calls.spawn(async move {
            let held = peer
                .pages(tokio_stream::wrappers::ReceiverStream::new(chunks))
                .await;
            let step = &answered[call];
            step.now(Doing::Answered, started, 0, 0);
            match held {
                Ok(held) => {
                    let held = held.into_inner();
                    if held.prepared {
                        told.store(true, Ordering::Relaxed);
                    }
                    waited.fetch_max(held.waited_us, Ordering::Relaxed);
                    laid.fetch_max(held.laid_us, Ordering::Relaxed);
                    tracing::info!(
                        machine = %held.machine,
                        round,
                        call,
                        chunks = step.chunks.load(Ordering::Relaxed),
                        bytes = step.bytes.load(Ordering::Relaxed),
                        read_most_us = step.read_most.load(Ordering::Relaxed) / 1000,
                        send_most_us = step.send_most.load(Ordering::Relaxed) / 1000,
                        to_waited_us = held.waited_us,
                        to_laid_us = held.laid_us,
                        took_us = started.elapsed().as_micros(),
                        "a call of a round is answered"
                    );
                    Ok(())
                }
                Err(status) if stalled(&status) => Err(anyhow::Error::new(Stalled(format!(
                    "call {call} stalled on the other worker or its connection: {}",
                    status.message()
                )))),
                Err(status) => Err(anyhow!(
                    "the other worker did not hold round {round}: {}",
                    status.message()
                )),
            }
        });
        let (units, next, data, zeros, memory) = (
            Arc::clone(&units),
            Arc::clone(&next),
            Arc::clone(&data),
            Arc::clone(&zeros),
            Arc::clone(&memory),
        );
        let (scanned, blocked, steps) = (
            Arc::clone(&scanned),
            Arc::clone(&blocked),
            Arc::clone(&steps),
        );
        let (machine, over, attempt) = (machine.to_owned(), over.to_owned(), attempt.to_owned());
        calls.spawn(async move {
            let step = &steps[call];
            let mut first = true;
            let mut packer = Packer::new(takes_runs);
            let mut carried = Vec::new();
            let mut index = next.fetch_add(1, Ordering::Relaxed);
            loop {
                let unit = units.get(index).copied();
                match unit {
                    Some(unit) => {
                        step.now(Doing::Reading, started, unit.at, unit.len);
                        let reading = Instant::now();
                        let memory = Arc::clone(&memory);
                        let bytes = tokio::task::spawn_blocking(move || read(&*memory, unit))
                            .await
                            .map_err(anyhow::Error::from)??;
                        step.read_most
                            .fetch_max(nanos(reading.elapsed()), Ordering::Relaxed);
                        let scanning = Instant::now();
                        let cut = pieces(unit.at, &bytes);
                        scanned.fetch_add(nanos(scanning.elapsed()), Ordering::Relaxed);
                        for piece in cut {
                            match &piece {
                                Piece::Data { data: pages, .. } => {
                                    data.fetch_add(pages.len() as u64, Ordering::Relaxed);
                                }
                                Piece::Zeros { len, .. } => {
                                    zeros.fetch_add(*len, Ordering::Relaxed);
                                }
                            }
                            carried.extend(packer.push(piece));
                        }
                        index = next.fetch_add(1, Ordering::Relaxed);
                    }
                    None => carried.extend(packer.finish()),
                }
                for Carried {
                    at,
                    data: pages,
                    zeros: named,
                    runs,
                } in carried.drain(..)
                {
                    let len = pages.len() as u64;
                    let mut chunk = crate::proto::PageChunk {
                        at,
                        data: pages,
                        zeros: named,
                        runs,
                        ..Default::default()
                    };
                    if first {
                        chunk.machine.clone_from(&machine);
                        chunk.attempt.clone_from(&attempt);
                        chunk.again = again;
                        chunk.round = round;
                        if round == 0 {
                            chunk.over.clone_from(&over);
                        }
                        first = false;
                    }
                    step.now(Doing::Sending, started, at, len);
                    let sent_at = Instant::now();
                    if sending.send(chunk).await.is_err() {
                        return Ok(());
                    }
                    let took = nanos(sent_at.elapsed());
                    blocked.fetch_add(took, Ordering::Relaxed);
                    step.send_most.fetch_max(took, Ordering::Relaxed);
                    step.chunks.fetch_add(1, Ordering::Relaxed);
                    step.bytes.fetch_add(len, Ordering::Relaxed);
                }
                if unit.is_none() {
                    break;
                }
            }
            if first {
                let chunk = crate::proto::PageChunk {
                    machine,
                    attempt,
                    again,
                    round,
                    over: if round == 0 { over } else { String::new() },
                    ..Default::default()
                };
                step.now(Doing::Sending, started, 0, 0);
                if sending.send(chunk).await.is_err() {
                    return Ok(());
                }
                step.chunks.fetch_add(1, Ordering::Relaxed);
            }
            step.answering(started);
            anyhow::Ok(())
        });
    }
    let no_progress = match round {
        0 => NO_PROGRESS_ROUND_0,
        _ => NO_PROGRESS,
    };
    let progress = |steps: &[Call]| -> u64 {
        steps
            .iter()
            .map(|step| {
                step.chunks.load(Ordering::Relaxed) + u64::from(step.doing() == Doing::Answered)
            })
            .sum()
    };
    let mut seen = progress(&steps);
    let mut moved = Instant::now();
    let mut named = vec![0_u64; count];
    let mut look = tokio::time::interval(LOOK);
    look.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            done = calls.join_next() => {
                let Some(done) = done else { break };
                let done = done.map_err(anyhow::Error::from).and_then(|done| done);
                if let Err(error) = done {
                    calls.abort_all();
                    if error.is::<Stalled>() {
                        let calls: Vec<String> = steps
                            .iter()
                            .enumerate()
                            .map(|(call, step)| step.says(call, started))
                            .collect();
                        return Err(anyhow::Error::new(Stalled(format!(
                            "{error}; {}",
                            calls.join("; ")
                        ))));
                    }
                    return Err(error);
                }
            }
            _ = look.tick() => {
                let now = progress(&steps);
                if now != seen {
                    seen = now;
                    moved = Instant::now();
                }
                for (call, step) in steps.iter().enumerate() {
                    let since = step.since.load(Ordering::Relaxed);
                    let lasted = started
                        .elapsed()
                        .saturating_sub(Duration::from_nanos(since));
                    if step.doing() != Doing::Answered && lasted >= SLOW_STEP && named[call] != since + 1 {
                        named[call] = since + 1;
                        tracing::info!(%machine, round, "a step of a round lasts: {}", step.says(call, started));
                    }
                }
                if moved.elapsed() >= no_progress {
                    calls.abort_all();
                    let calls: Vec<String> = steps
                        .iter()
                        .enumerate()
                        .map(|(call, step)| step.says(call, started))
                        .collect();
                    let anyone_reading = steps.iter().any(|step| step.doing() == Doing::Reading);
                    let whose = match anyone_reading {
                        true => "a read of the machine's memory did not return",
                        false => "the other worker took no chunk and answered no call",
                    };
                    return Err(anyhow::Error::new(Stalled(format!(
                        "no progress for {} s: {whose}; {}",
                        no_progress.as_secs_f64(),
                        calls.join("; ")
                    ))));
                }
            }
        }
    }
    Ok(Sent {
        data: data.load(Ordering::Relaxed),
        zeros: zeros.load(Ordering::Relaxed),
        took: started.elapsed(),
        prepared: prepared.load(Ordering::Relaxed),
        scanned: Duration::from_nanos(scanned.load(Ordering::Relaxed)),
        blocked: Duration::from_nanos(blocked.load(Ordering::Relaxed)),
        waited_most: Duration::from_micros(waited_most.load(Ordering::Relaxed)),
        laid_most: Duration::from_micros(laid_most.load(Ordering::Relaxed)),
    })
}

/// Sends the last of a machine held still: its state in the first chunk,
/// then `units` read out of `memory`. To a worker that takes parts, the
/// units go over as many calls of `peer.last` at once as a round uses, the
/// state on the first, each call naming its part; otherwise over one call.
/// Answers what it sent and how long the other worker says it took to have
/// the machine ready, every part laid.
#[expect(clippy::too_many_arguments, reason = "the parts of the last")]
pub async fn send_last(
    peers: &[crate::peers::Client],
    memory: Arc<dyn PagesOut>,
    units: Vec<Run>,
    machine: &str,
    state: Vec<u8>,
    takes: Takes,
    attempt: &str,
    again: u32,
) -> anyhow::Result<(Sent, u64)> {
    let started = Instant::now();
    let parts = match takes.parts {
        true => STREAMS.min(units.len().max(1)),
        false => 1,
    };
    let units = Arc::new(units);
    let next = Arc::new(AtomicUsize::new(0));
    let data = Arc::new(AtomicU64::new(0));
    let zeros = Arc::new(AtomicU64::new(0));
    let mut state = Some(state);
    let mut calls = tokio::task::JoinSet::new();
    let mut sending = tokio::task::JoinSet::new();
    let first_peer = peers
        .first()
        .ok_or_else(|| anyhow!("no client reaches the other worker"))?;
    for part in 0..parts {
        let (chunks_out, chunks) = tokio::sync::mpsc::channel::<crate::proto::LastChunk>(8);
        let mut peer = peers.get(part % peers.len()).unwrap_or(first_peer).clone();
        calls.spawn(async move {
            peer.last(tokio_stream::wrappers::ReceiverStream::new(chunks))
                .await
                .map(tonic::Response::into_inner)
        });
        let first = crate::proto::LastChunk {
            machine: machine.to_owned(),
            attempt: attempt.to_owned(),
            again,
            state: match part {
                0 => state.take().unwrap_or_default(),
                _ => Vec::new(),
            },
            part: u32::try_from(part)?,
            parts: match takes.parts {
                true => u32::try_from(parts)?,
                false => 0,
            },
            ..Default::default()
        };
        let (units, next, data, zeros, memory) = (
            Arc::clone(&units),
            Arc::clone(&next),
            Arc::clone(&data),
            Arc::clone(&zeros),
            Arc::clone(&memory),
        );
        sending.spawn(async move {
            let ended = || anyhow!("a call that carries the last of the machine ended early");
            chunks_out.send(first).await.map_err(|_| ended())?;
            let mut packer = Packer::new(takes.runs);
            let mut carried = Vec::new();
            loop {
                let unit = units.get(next.fetch_add(1, Ordering::Relaxed)).copied();
                match unit {
                    Some(unit) => {
                        let bytes = read(&*memory, unit)?;
                        for piece in pieces(unit.at, &bytes) {
                            match &piece {
                                Piece::Data { data: pages, .. } => {
                                    data.fetch_add(pages.len() as u64, Ordering::Relaxed);
                                }
                                Piece::Zeros { len, .. } => {
                                    zeros.fetch_add(*len, Ordering::Relaxed);
                                }
                            }
                            carried.extend(packer.push(piece));
                        }
                    }
                    None => carried.extend(packer.finish()),
                }
                for Carried {
                    at,
                    data: pages,
                    zeros: named,
                    runs,
                } in carried.drain(..)
                {
                    chunks_out
                        .send(crate::proto::LastChunk {
                            at,
                            data: pages,
                            zeros: named,
                            runs,
                            ..Default::default()
                        })
                        .await
                        .map_err(|_| ended())?;
                }
                if unit.is_none() {
                    return anyhow::Ok(());
                }
            }
        });
    }
    while let Some(sent) = sending.join_next().await {
        if let Err(error) = sent.map_err(anyhow::Error::from).and_then(|sent| sent) {
            calls.abort_all();
            return Err(error);
        }
    }
    let mut ready_us = 0;
    while let Some(answered) = calls.join_next().await {
        let ready = answered?.map_err(|status| {
            anyhow!(
                "the other worker did not take the last of the machine: {}",
                status.message()
            )
        })?;
        ready_us = ready_us.max(ready.ready_us);
    }
    Ok((
        Sent {
            data: data.load(Ordering::Relaxed),
            zeros: zeros.load(Ordering::Relaxed),
            took: started.elapsed(),
            ..Sent::default()
        },
        ready_us,
    ))
}
