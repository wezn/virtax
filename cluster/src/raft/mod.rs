pub(crate) mod entry;
mod log;
mod machine;
pub(crate) mod made;
#[cfg(feature = "telemetry")]
pub mod metrics;
#[cfg(not(feature = "telemetry"))]
pub mod metrics {
    use std::sync::Arc;

    use crate::{Control, Repository};

    pub struct MetricsGuard;

    pub fn observe(_: &super::Raft, _: &[Control], _: Arc<Repository>) -> MetricsGuard {
        MetricsGuard
    }

    pub fn proposed(_: &'static str) {}

    pub fn copy_differed() {}

    pub fn places_first_missed() {}

    pub fn copy_brought_up() {}

    pub fn copy_copied() {}
}
mod network;

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::apply::Outcome;
use crate::node::NodeName;

pub use log::Log;
pub(crate) use machine::receiving_place;
pub use machine::{Current, Machine, Shared, Snapshot};
pub use network::Network;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceEnvelope {
    pub traceparent: String,
    pub tracestate: Option<String>,
}

impl From<virtax_program::TraceContext> for TraceEnvelope {
    fn from(trace: virtax_program::TraceContext) -> Self {
        Self {
            traceparent: trace.traceparent,
            tracestate: trace.tracestate,
        }
    }
}

impl From<TraceEnvelope> for virtax_program::TraceContext {
    fn from(trace: TraceEnvelope) -> Self {
        Self {
            traceparent: trace.traceparent,
            tracestate: trace.tracestate,
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Proposal {
    pub from: String,
    pub change: Vec<u8>,
    #[serde(default)]
    pub trace: Option<TraceEnvelope>,
}

/// A change's bytes are never shown: a change may carry a license's text or
/// a credential.
impl fmt::Debug for Proposal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Proposal")
            .field("from", &self.from)
            .field("change", &format_args!("<{} bytes>", self.change.len()))
            .field("trace", &self.trace)
            .finish()
    }
}

impl fmt::Display for Proposal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a change from {}", self.from)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Applied {
    pub at: u64,
    pub outcome: Option<Outcome>,
}

openraft::declare_raft_types!(
    pub Types:
        D = Proposal,
        R = Applied,
        Node = openraft::BasicNode,
);

pub type Raft = openraft::Raft<Types, Machine>;

pub fn id(name: &NodeName) -> u64 {
    name.as_str()
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        })
}

#[derive(Debug, thiserror::Error)]
pub enum Unstarted {
    #[error("cannot keep the log")]
    Log(#[source] std::io::Error),
    #[error("cannot keep the state")]
    State(#[source] std::io::Error),
    #[error("raft would not start")]
    Raft(#[source] anyhow::Error),
}

pub const ELECTION_TIMEOUT_MAX: u64 = 2000;

pub async fn start(
    name: &NodeName,
    keep: &Path,
    network: Network,
) -> Result<(Raft, Arc<Shared>), Unstarted> {
    start_applying(name, keep, network, crate::APPLIES).await
}

/// Why a node of a build that applies `applies` does not start on `keep`:
/// it holds `state.sqlite`, the whole copy a build before rules 5 kept the
/// state in, and no store of rows. Nothing is opened, written or removed
/// to find it out.
fn older_keep(keep: &Path, applies: crate::proto::Applies) -> std::io::Result<Option<String>> {
    let whole = keep.join("state.sqlite");
    if !whole.try_exists()? || made::finished(&machine::store_place(&whole))? {
        return Ok(None);
    }
    Ok(Some(format!(
        "the state kept at {} is in state.sqlite alone, with no store of rows beside it: either a build before rules 5 kept it, and it is from rules older than {}, the oldest this node's build knows, or a node of rules 5 lost its state.rows, and its state.sqlite is the copy written at the raise. In the first case the cluster first runs a build that knows both those rules and newer ones, and raises its rules; in the second the node is given its state again (its keep emptied, it joins anew). Until then this node changes nothing in its keep and does not start",
        keep.display(),
        applies.from
    )))
}

/// Why a node does not start on the store of rows in `keep`: a store made
/// whole that cannot be read, such as one holding rows and no position. It
/// is read before the log is opened or anything is made, so that a keep a
/// node refuses is left as it was; a store being put in place of another (a
/// snapshot installed when the node stopped) is left to the open, which
/// finishes that first.
fn unreadable_keep(keep: &Path) -> std::io::Result<Option<String>> {
    let place = machine::store_place(&keep.join("state.sqlite"));
    if !made::finished(&place)? || crate::state::Keeper::replacing(&place)? {
        return Ok(None);
    }
    let keeper = crate::state::Keeper::open(&place)?;
    Ok(keeper.read().err().map(|unreadable| {
        format!(
            "the state kept at {} cannot be read: {unreadable}; this node changes nothing in its keep and does not start, and a person must look at it",
            place.display()
        )
    }))
}

/// What [`replay`] came to.
#[derive(Debug)]
pub struct Replayed {
    /// Where it started: the snapshot set aside, the row store, the replay
    /// base or the kept state.
    pub from: Option<u64>,
    /// The last entry applied.
    pub at: u64,
    pub state: crate::state::State,
    /// Why this build applied nothing past `at`, when it is held up there:
    /// the state is then the one it was held up on.
    pub held: Option<String>,
}

/// Brings a COPY of a node's keep from a snapshot it set aside (which this
/// build installs, or is held up on), else from its store of rows, to
/// everything its log has committed (to `upto` when given), by this build's
/// rules. It refuses a log that lacks an entry after the state it starts
/// from (purged past it), and a keep a build before rules 5 kept whole. A
/// build held up on the copy stops where it is held, and says why. Never
/// point it at a keep a node uses.
pub async fn replay(keep: &Path, upto: Option<u64>) -> std::io::Result<Replayed> {
    replay_applying(keep, upto, crate::APPLIES).await
}

/// [`replay`], for a build that applies `applies`.
pub(crate) async fn replay_applying(
    keep: &Path,
    upto: Option<u64>,
    applies: crate::proto::Applies,
) -> std::io::Result<Replayed> {
    use openraft::RaftLogReader;
    use openraft::storage::RaftLogStorage;
    if let Some(why) = older_keep(keep, applies)? {
        return Err(std::io::Error::other(why));
    }
    let mut log = Log::open(&keep.join("log"))?;
    let purged = log
        .get_log_state()
        .await?
        .last_purged_log_id
        .map(|id| id.index);
    let kept: Option<u64> = {
        let keeper = crate::state::Keeper::open(&machine::store_place(&keep.join("state.sqlite")))?;
        let aside = keeper
            .aside()?
            .and_then(|(meta, _)| {
                serde_json::from_slice::<openraft::type_config::alias::SnapshotMetaOf<Types>>(&meta)
                    .ok()
            })
            .and_then(|meta| meta.last_log_id)
            .map(|id| id.index);
        let rows = keeper
            .position()
            .map_err(std::io::Error::from)?
            .and_then(|at| at.applied)
            .map(|id| id.index);
        aside.or(rows)
    };
    if let Some(purged) = purged
        && kept.is_none_or(|kept| purged > kept)
    {
        return Err(std::io::Error::other(format!(
            "the log is purged up to {purged}, past the kept state at {kept:?}: entries after the kept state are missing, so nothing can be replayed"
        )));
    }
    if let Some(committed) = log.read_committed().await?.map(|id| id.index) {
        let next = kept.map_or(0, |kept| kept + 1);
        if committed >= next && log.try_get_log_entries(next..next + 1).await?.is_empty() {
            return Err(std::io::Error::other(format!(
                "the log lacks entry {next}, the one after the kept state: nothing can be replayed"
            )));
        }
        if let Some(upto) = upto
            && upto < committed
        {
            if kept.is_some_and(|kept| kept > upto) {
                return Err(std::io::Error::other(format!(
                    "the copy starts at {kept:?}, past {upto}, where the replay was asked to stop"
                )));
            }
            let stop = log
                .try_get_log_entries(upto..=upto)
                .await?
                .first()
                .map(|entry| entry.log_id)
                .ok_or_else(|| std::io::Error::other(format!("the log lacks entry {upto}")))?;
            log.save_committed(Some(stop)).await?;
        }
    }
    let machine = Machine::open_applying(&keep.join("state.sqlite"), &mut log, applies).await?;
    let held = machine.shared().held();
    let current = machine.shared().current();
    Ok(Replayed {
        from: kept,
        at: current.at.0,
        state: crate::state::State::clone(&current.state),
        held,
    })
}

/// `start`, for a build that applies `applies`.
///
/// Its work is boxed here, so that a caller's future holds a pointer to it
/// and no caller has to box it to fit a thread's stack.
pub(crate) async fn start_applying(
    name: &NodeName,
    keep: &Path,
    network: Network,
    applies: crate::proto::Applies,
) -> Result<(Raft, Arc<Shared>), Unstarted> {
    Box::pin(started(name, keep, network, applies)).await
}

async fn started(
    name: &NodeName,
    keep: &Path,
    network: Network,
    applies: crate::proto::Applies,
) -> Result<(Raft, Arc<Shared>), Unstarted> {
    if let Some(why) = older_keep(keep, applies).map_err(Unstarted::State)? {
        return Err(Unstarted::State(std::io::Error::other(why)));
    }
    if let Some(why) = unreadable_keep(keep).map_err(Unstarted::State)? {
        return Err(Unstarted::State(std::io::Error::other(why)));
    }
    std::fs::create_dir_all(keep).map_err(Unstarted::Log)?;
    let mut log = Log::open(&keep.join("log")).map_err(Unstarted::Log)?;
    let machine = Box::pin(Machine::open_applying(
        &keep.join("state.sqlite"),
        &mut log,
        applies,
    ))
    .await
    .map_err(Unstarted::State)?;
    let shared = machine.shared();
    shared.follow_log(log.figured());
    let config = openraft::Config {
        cluster_name: "virtax".to_owned(),
        heartbeat_interval: 250,
        election_timeout_min: 1000,
        election_timeout_max: ELECTION_TIMEOUT_MAX,
        allow_log_reversion: Some(true),
        max_payload_entries: crate::sizes::ENTRIES_AT_ONCE,
        ..Default::default()
    }
    .validate()
    .map_err(|error| Unstarted::Raft(error.into()))?;
    let network = network.following(log.rules());
    let raft = Box::pin(Raft::new(id(name), Arc::new(config), network, log, machine))
        .await
        .map_err(|error| Unstarted::Raft(error.into()))?;
    Ok((raft, shared))
}

pub(crate) fn io(error: impl std::error::Error + Send + Sync + 'static) -> std::io::Error {
    std::io::Error::other(error)
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Appended {
    Done(Option<openraft::type_config::alias::LogIdOf<Types>>),
    Conflict(openraft::type_config::alias::LogIdOf<Types>),
    HigherVote(openraft::type_config::alias::VoteOf<Types>),
}

impl From<openraft::raft::AppendResult<Types>> for Appended {
    fn from(result: openraft::raft::AppendResult<Types>) -> Self {
        match result {
            Ok(last) => Self::Done(last),
            Err(openraft::raft::AppendError::Conflict { log_id, .. }) => Self::Conflict(log_id),
            Err(openraft::raft::AppendError::HigherVote(vote)) => Self::HigherVote(vote),
        }
    }
}

impl From<Appended> for openraft::raft::AppendResult<Types> {
    fn from(appended: Appended) -> Self {
        match appended {
            Appended::Done(last) => Ok(last),
            Appended::Conflict(log_id) => {
                Err(openraft::raft::AppendError::Conflict { log_id, hint: None })
            }
            Appended::HigherVote(vote) => Err(openraft::raft::AppendError::HigherVote(vote)),
        }
    }
}
