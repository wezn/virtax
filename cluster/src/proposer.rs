use openraft::async_runtime::watch::WatchReceiver;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use prost::Message;
use tonic::service::interceptor::InterceptedService;
use tonic::{Request, Response, Status};

use crate::apply::Outcome;
use crate::configuration::Common;
use crate::node::NodeName;
use crate::proof::{Carry, NodeProof};
use crate::proto::nodes_client::NodesClient;
use crate::proto::{
    Change, HereAnswer, HereRequest, ProposeAnswer, ProposeRequest, UsageAnswer, UsageRequest,
    nodes_server,
};
use crate::raft::{Proposal, Raft, id};
use crate::sizes::{LARGEST_CHANGE, LARGEST_MESSAGE};
use crate::{Position, ports};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NotProposed {
    #[error("no control node is leading right now")]
    NoLeader,
    #[error("the change may or may not have been made: {0}")]
    Unknown(String),
    #[error("the change takes {size} bytes, more than the {most} the cluster takes in one change")]
    TooLarge { size: usize, most: usize },
    #[error(
        "the change makes a row of {kind} whose key takes {length} bytes, more than the {most} the cluster keeps"
    )]
    KeyTooLong {
        kind: String,
        length: usize,
        most: usize,
    },
}

const PROPOSED: &str = "virtax-proposed";

impl NotProposed {
    pub fn status(&self) -> Status {
        let (mut status, said) = match self {
            Self::NoLeader => (Status::unavailable(self.to_string()), "no"),
            Self::Unknown(_) => (Status::unavailable(self.to_string()), "unknown"),
            Self::TooLarge { .. } => (Status::invalid_argument(self.to_string()), TOO_LARGE),
            Self::KeyTooLong { .. } => (Status::invalid_argument(self.to_string()), KEY_TOO_LONG),
        };
        let metadata = status.metadata_mut();
        metadata.insert(PROPOSED, tonic::metadata::MetadataValue::from_static(said));
        if let Self::KeyTooLong { kind, length, .. } = self
            && let Ok(kind) = kind.parse()
        {
            metadata.insert(KEY_KIND, kind);
            metadata.insert(
                KEY_LENGTH,
                tonic::metadata::MetadataValue::from(*length as u64),
            );
        }
        status
    }
}

const TOO_LARGE: &str = "too-large";
const KEY_TOO_LONG: &str = "key-too-long";

/// The kind and the length a refusal of a key too long names, carried to
/// the node that sent the change on.
const KEY_KIND: &str = "virtax-key-kind";
const KEY_LENGTH: &str = "virtax-key-length";

/// How long a change is, encoded, before the door looks at the keys of the
/// rows it makes: a key is made of the change's strings, each at most twice
/// as long in a key as in the change, and of short ones the state holds.
pub(crate) const LOOKED_AT_FROM: usize = crate::state::LONGEST_KEY / 4;

/// Whether `change`, applied to `state`, makes a row whose key the store
/// cannot keep. Only a change long enough to make one is applied, to a copy.
pub(crate) fn keys_fit(state: &crate::state::State, change: &Change) -> Result<(), NotProposed> {
    if change.encoded_len() < LOOKED_AT_FROM {
        return Ok(());
    }
    let mut after = state.clone();
    let noted = crate::apply::applied_noting(&mut after, change.clone());
    match crate::state::unkeepable_key(&after, &noted.touched) {
        None => Ok(()),
        Some(crate::state::Unkeepable::LongKey { kind, length }) => Err(NotProposed::KeyTooLong {
            kind,
            length,
            most: crate::state::LONGEST_KEY,
        }),
        Some(
            crate::state::Unkeepable::EmptyKey { .. } | crate::state::Unkeepable::LongValue { .. },
        ) => Ok(()),
    }
}

/// The refusal of a key too long a control node sent back, as it said it.
fn key_too_long(status: &Status) -> Option<NotProposed> {
    let metadata = status.metadata();
    let said = metadata.get(PROPOSED)?;
    if said.as_bytes() != KEY_TOO_LONG.as_bytes() {
        return None;
    }
    let kind = metadata.get(KEY_KIND)?.to_str().ok()?.to_owned();
    let length = metadata.get(KEY_LENGTH)?.to_str().ok()?.parse().ok()?;
    Some(NotProposed::KeyTooLong {
        kind,
        length,
        most: crate::state::LONGEST_KEY,
    })
}

/// Whether `change` is small enough for the cluster to take.
pub fn fits(change: &Change) -> Result<(), NotProposed> {
    let size = change.encoded_len();
    match size > LARGEST_CHANGE {
        true => Err(NotProposed::TooLarge {
            size,
            most: LARGEST_CHANGE,
        }),
        false => Ok(()),
    }
}

fn too_large(status: &Status) -> bool {
    status
        .metadata()
        .get(PROPOSED)
        .is_some_and(|said| said.as_bytes() == TOO_LARGE.as_bytes())
}

pub fn never_proposed(status: &Status) -> bool {
    let said_no = status
        .metadata()
        .get(PROPOSED)
        .is_some_and(|said| said.as_bytes() == b"no");
    said_no || never_sent(status)
}

/// Whether the call that failed with `status` never reached the control
/// node: its connection was refused, or not made within [`CONNECT`].
fn never_sent(status: &Status) -> bool {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(status);
    while let Some(error) = cause {
        if let Some(io) = error.downcast_ref::<std::io::Error>()
            && io.kind() == std::io::ErrorKind::ConnectionRefused
        {
            return true;
        }
        if error.is::<virtax_program::Unconnected>() {
            return true;
        }
        cause = error.source();
    }
    false
}

/// How long a connection to a control node may take to be made.
const CONNECT: std::time::Duration = std::time::Duration::from_secs(1);
/// How long a control node not known to lead may take to answer a change
/// once connected: it refuses at once, unless it leads after all. A
/// connection not made in time ends the call first, as one never sent.
const NOT_LEADING_PATIENCE: std::time::Duration = CONNECT
    .checked_add(crate::heard::LEADER_LOST_AFTER)
    .expect("a few seconds");

fn written(
    error: &openraft::errors::RaftError<
        crate::raft::Types,
        openraft::errors::ClientWriteError<crate::raft::Types>,
    >,
) -> NotProposed {
    use openraft::errors::{ClientWriteError, RaftError};
    match error {
        RaftError::APIError(
            ClientWriteError::ForwardToLeader(_)
            | ClientWriteError::ChangeMembershipError(_)
            | ClientWriteError::PreconditionFailed(_),
        ) => NotProposed::NoLeader,
        RaftError::APIError(ClientWriteError::LogEntryDiscarded(_)) | RaftError::Fatal(_) => {
            NotProposed::Unknown(error.to_string())
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Usage {
    pub load: f64,
    pub cpu: f64,
    pub memory: f64,
    pub cpus: u32,
    pub memory_total: u64,
    pub memory_in_use: Option<u64>,
    pub memory_reclaimable: Option<u64>,
    pub memory_put_away: Option<u64>,
    pub put_away_room: Option<u64>,
    pub disk: Option<u64>,
    pub disk_used: Option<u64>,
    pub disk_unpushed: Option<u64>,
    pub disk_cached: Option<u64>,
}

type Up = NodesClient<InterceptedService<crate::traced::Up, Carry>>;

pub struct Proposer {
    from: NodeName,
    raft: Option<Raft>,
    /// The state as this node applied it, to see whether the cluster is a
    /// new one that its founding raise has not raised yet.
    shared: Option<Arc<crate::raft::Shared>>,
    /// One founding raise at a time.
    founding: tokio::sync::Mutex<()>,
    heard: Arc<crate::heard::Heard>,
    up: Vec<(u64, Up)>,
    lane: Lane,
}

/// How many changes other than a switch the leader has agreed at once: a
/// switch waits behind no more than these.
const AT_ONCE: usize = 4;

/// The leader's way in for changes: a moving machine's switch goes straight
/// in, every other change waits until fewer than [`AT_ONCE`] are on their
/// way, in the order they came.
pub(crate) struct Lane(tokio::sync::Semaphore);

impl Default for Lane {
    fn default() -> Self {
        Self(tokio::sync::Semaphore::new(AT_ONCE))
    }
}

impl Lane {
    /// Waits for `change`'s turn; it lasts until what is returned is dropped.
    pub(crate) async fn enter(&self, change: &Change) -> Option<tokio::sync::SemaphorePermit<'_>> {
        if matches!(change.change, Some(crate::proto::change::Change::Switch(_))) {
            return None;
        }
        self.0.acquire().await.ok()
    }
}

#[cfg(test)]
mod lane_tests;

impl Proposer {
    pub(crate) fn new(
        from: NodeName,
        common: &Common,
        proof: &NodeProof,
        raft: Option<Raft>,
        shared: Option<Arc<crate::raft::Shared>>,
        heard: Arc<crate::heard::Heard>,
    ) -> Result<Self, virtax_program::Error> {
        let up = common
            .controls
            .iter()
            .map(|control| {
                virtax_program::pinged_tcp_channel(control.at.as_str(), ports::NODES, CONNECT).map(
                    |channel| {
                        let channel = crate::traced::up(channel);
                        (
                            id(&control.name),
                            NodesClient::with_interceptor(channel, proof.carry())
                                .max_decoding_message_size(LARGEST_MESSAGE)
                                .max_encoding_message_size(LARGEST_MESSAGE),
                        )
                    },
                )
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            from,
            raft,
            shared,
            founding: tokio::sync::Mutex::new(()),
            heard,
            up,
            lane: Lane::default(),
        })
    }

    /// The control node this node takes to lead: the one Raft names, while
    /// this node has heard from it lately, as [`crate::Cluster::leader`] judges.
    fn leader(&self) -> Option<u64> {
        let raft = self.raft.as_ref()?;
        crate::heard::effective(
            raft.metrics().borrow_watched().current_leader,
            id(&self.from),
            &self.heard,
        )
    }

    /// Returns once `node` is no longer the control node this node takes to
    /// lead.
    async fn gone(&self, node: u64) {
        while self.leader() == Some(node) {
            tokio::time::sleep(crate::heard::LEADER_LOST_AFTER / 8).await;
        }
    }

    pub fn from(&self) -> &NodeName {
        &self.from
    }

    /// Raises a new cluster, before `change` and anything else is agreed, to
    /// the newest rules this build applies: its first change. A change asked
    /// before it waits for that one entry. Nothing is done for that raise
    /// itself, nor once the cluster's rules are raised.
    async fn founded(&self, from: &str, change: &Change) -> Result<(), NotProposed> {
        if matches!(
            &change.change,
            Some(crate::proto::change::Change::RaiseRules(raise)) if raise.to == crate::APPLIES.to
        ) {
            return Ok(());
        }
        let founding = || {
            self.shared
                .as_ref()
                .is_some_and(|shared| crate::rules::founding(&shared.current().state))
        };
        if !founding() {
            return Ok(());
        }
        let _one = self.founding.lock().await;
        if !founding() {
            return Ok(());
        }
        let raise = Change {
            change: Some(crate::proto::change::Change::RaiseRules(
                crate::proto::RaiseRules {
                    to: crate::APPLIES.to,
                },
            )),
        };
        tracing::info!(
            to = crate::APPLIES.to,
            "a new cluster is raised to the newest rules this build applies, by its first change"
        );
        self.propose_from_traced(from, raise, None).await.map(drop)
    }

    pub async fn propose(
        &self,
        change: Change,
    ) -> Result<(Position, Option<Outcome>), NotProposed> {
        self.propose_from(self.from.as_str(), change).await
    }

    pub async fn propose_traced(
        &self,
        change: Change,
        trace: Option<virtax_program::TraceContext>,
    ) -> Result<(Position, Option<Outcome>), NotProposed> {
        self.propose_from_traced(self.from.as_str(), change, trace)
            .await
    }

    pub(crate) async fn propose_from(
        &self,
        from: &str,
        change: Change,
    ) -> Result<(Position, Option<Outcome>), NotProposed> {
        let trace = crate::traced::current();
        self.propose_from_traced(from, change, trace).await
    }

    pub(crate) async fn propose_from_traced(
        &self,
        from: &str,
        change: Change,
        trace: Option<virtax_program::TraceContext>,
    ) -> Result<(Position, Option<Outcome>), NotProposed> {
        let change = stamped(change);
        if let Err(refused) = fits(&change) {
            tracing::warn!(%refused, from, "a change too large for the cluster is refused");
            crate::raft::metrics::proposed("too_large");
            return Err(refused);
        }
        if let Some(shared) = &self.shared
            && let Err(refused) = keys_fit(&shared.current().state, &change)
        {
            tracing::warn!(%refused, from, "a change that makes a key too long for the store is refused");
            crate::raft::metrics::proposed("key_too_long");
            return Err(refused);
        }
        let proposal = Proposal {
            from: from.to_owned(),
            change: change.encode_to_vec(),
            trace: trace.clone().map(Into::into),
        };
        if let Some(raft) = &self.raft
            && raft.is_leader()
        {
            Box::pin(self.founded(from, &change)).await?;
            let _turn = self.lane.enter(&change).await;
            let res = raft
                .client_write(proposal)
                .await
                .map(|written| {
                    tracing::debug!(at = written.data.at, "a change is agreed and answered");
                    (Position(written.data.at), written.data.outcome)
                })
                .map_err(|error| {
                    tracing::warn!(%error, "a change was not agreed");
                    written(&error)
                });
            crate::raft::metrics::proposed(match &res {
                Ok(_) => "ok",
                Err(NotProposed::NoLeader) => "no_leader",
                Err(NotProposed::Unknown(_)) => "unknown",
                Err(NotProposed::TooLarge { .. }) => "too_large",
                Err(NotProposed::KeyTooLong { .. }) => "key_too_long",
            });
            return res;
        }
        let leader = self.leader();
        let ordered = self
            .up
            .iter()
            .filter(|(node, _)| leader.is_none_or(|leader| leader == *node))
            .chain(
                self.up
                    .iter()
                    .filter(|(node, _)| leader.is_some_and(|leader| leader != *node)),
            );
        for (node, up) in ordered {
            let request = ProposeRequest {
                from: from.to_owned(),
                change: Some(change.clone()),
                trace: trace.as_ref().map(|t| crate::proto::TraceContext {
                    traceparent: t.traceparent.clone(),
                    tracestate: t.tracestate.clone(),
                }),
            };
            let mut up = up.clone();
            let call = up.propose(request);
            let answered = if leader == Some(*node) {
                tokio::select! {
                    answered = call => Some(answered),
                    () = self.gone(*node) => None,
                }
            } else {
                tokio::time::timeout(NOT_LEADING_PATIENCE, call).await.ok()
            };
            let Some(answered) = answered else {
                tracing::warn!(
                    node,
                    "a control node did not answer a change in time: it may or may not have taken it"
                );
                return Err(NotProposed::Unknown(
                    "the control node it was sent to did not answer".to_owned(),
                ));
            };
            match answered {
                Ok(answer) => {
                    let answer = answer.into_inner();
                    let outcome = (!answer.outcome.is_empty())
                        .then(|| serde_json::from_slice(&answer.outcome).ok())
                        .flatten();
                    return Ok((Position(answer.at), outcome));
                }
                Err(status) if too_large(&status) => {
                    return Err(NotProposed::TooLarge {
                        size: change.encoded_len(),
                        most: LARGEST_CHANGE,
                    });
                }
                Err(status) if let Some(refused) = key_too_long(&status) => {
                    return Err(refused);
                }
                Err(status) if never_proposed(&status) => {
                    tracing::debug!(%status, "a control node did not take a change");
                }
                Err(status) => {
                    tracing::warn!(%status, "a control node may or may not have taken a change");
                    return Err(NotProposed::Unknown(status.message().to_owned()));
                }
            }
        }
        Err(NotProposed::NoLeader)
    }
}

pub type Usages = Arc<Mutex<BTreeMap<String, Usage>>>;
pub type Seen = Arc<Mutex<BTreeMap<String, std::time::Instant>>>;
/// What holds each node up, as it last said, by name.
pub type Helds = Arc<Mutex<BTreeMap<String, String>>>;
/// What each node, member or not yet, last said its build applies, by name.
pub type Said = Arc<Mutex<BTreeMap<String, crate::proto::Applies>>>;

pub struct Nodes {
    proposer: Arc<Proposer>,
    usage: Usages,
    seen: Seen,
    helds: Helds,
    said: Said,
    ranges: Vec<crate::configuration::RangeConfig>,
    repository: Arc<crate::Repository>,
    builds: Mutex<std::collections::HashSet<(String, String)>>,
    raise_due: crate::RaiseDue,
    raise_answer: crate::RaiseAnswer,
    reports_answer: crate::ReportsAnswer,
    fabric: Arc<crate::fabric::Fabric>,
}

fn parse_v4(text: &str) -> Option<(u32, u32)> {
    let (address, prefix) = text.split_once('/').unwrap_or((text, "32"));
    let address: std::net::Ipv4Addr = address.parse().ok()?;
    let prefix: u32 = prefix.parse().ok().filter(|prefix| *prefix <= 32)?;
    Some((u32::from(address), prefix))
}

fn within(address: u32, block: &str) -> bool {
    parse_v4(block).is_some_and(|(base, prefix)| {
        let mask = u32::MAX.checked_shl(32 - prefix).unwrap_or(0);
        address & mask == base & mask
    })
}

fn held(
    ranges: &[crate::configuration::RangeConfig],
    addresses: &[String],
) -> Vec<crate::proto::RangeHeld> {
    let mut held: Vec<crate::proto::RangeHeld> = addresses
        .iter()
        .filter_map(|text| parse_v4(text))
        .flat_map(|(address, _)| {
            ranges
                .iter()
                .filter(move |range| {
                    range
                        .blocks
                        .iter()
                        .any(|block| within(address, block.as_str()))
                })
                .map(move |range| crate::proto::RangeHeld {
                    range: range.name.to_string(),
                    address: std::net::Ipv4Addr::from(address).to_string(),
                    r#use: match range.r#use {
                        crate::configuration::RangeUse::Ports => crate::proto::RangeUse::Ports,
                        crate::configuration::RangeUse::Hosts => crate::proto::RangeUse::Hosts,
                    } as i32,
                    blocks: range.blocks.iter().map(ToString::to_string).collect(),
                    only: range.spans(),
                })
        })
        .collect();
    held.sort_by(|a, b| (&a.range, &a.address).cmp(&(&b.range, &b.address)));
    held
}

#[cfg(test)]
mod held_tests;

impl Nodes {
    fn held(&self, addresses: &[String]) -> Vec<crate::proto::RangeHeld> {
        held(&self.ranges, addresses)
    }

    /// `held` but the addresses another node holds, from the fifth rules:
    /// the first holder keeps an address, so a node never asks for one.
    fn not_held_by_others(
        &self,
        node: &str,
        held: Vec<crate::proto::RangeHeld>,
    ) -> Vec<crate::proto::RangeHeld> {
        let (_, state) = self.repository.agreed();
        held.into_iter()
            .filter(|held| !crate::apply::held_by_another(&state, &held.address, node))
            .collect()
    }

    fn holds(&self, node: &str) -> Vec<crate::proto::RangeHeld> {
        let holder = String::from(node);
        let mut held: Vec<crate::proto::RangeHeld> = self
            .repository
            .agreed()
            .1
            .table::<crate::state::Ranges>()
            .by_in_order::<crate::state::RangeByHolder>(&holder..=&holder)
            .flat_map(|range| {
                range
                    .held
                    .iter()
                    .filter(|held| held.by == node)
                    .map(|held| crate::proto::RangeHeld {
                        range: range.name.clone(),
                        address: held.address.clone(),
                        r#use: range.r#use,
                        blocks: range.blocks.clone(),
                        only: range.only.clone(),
                    })
            })
            .collect();
        held.sort_by(|a, b| (&a.range, &a.address).cmp(&(&b.range, &b.address)));
        held
    }
}

/// A call-off told without its time is told at the time it is proposed.
fn stamped(mut change: Change) -> Change {
    let reports: Vec<&mut crate::proto::Reported> = match &mut change.change {
        Some(crate::proto::change::Change::Reported(reported)) => vec![reported],
        Some(crate::proto::change::Change::ReportedMany(many)) => many.reports.iter_mut().collect(),
        _ => Vec::new(),
    };
    for reported in reports {
        if let Some(crate::proto::reported::Reported::Stayed(stayed)) = &mut reported.reported
            && stayed.at.is_none()
        {
            stayed.at = Some(prost_types::Timestamp::from(std::time::SystemTime::now()));
        }
    }
    change
}

/// A worker's report that a point was taken, for a point the agreed state has
/// as failed, is never proposed: a failed point never becomes ready. Takes
/// such reports out of `change`, alone or in a batch, and says where each
/// stood with its refusal, and what is left to propose, if anything.
fn without_taken_of_failed(
    state: &crate::state::State,
    change: Change,
) -> (Option<Change>, Vec<(usize, crate::apply::Refusal)>) {
    use crate::proto::change::Change as C;
    use crate::proto::reported::Reported;
    let failed = |reported: &crate::proto::Reported| -> Option<crate::apply::Refusal> {
        let Some(Reported::Taken(taken)) = reported.reported.as_ref() else {
            return None;
        };
        crate::apply::taken_of_failed(state, &taken.point)
    };
    match change.change {
        Some(C::Reported(reported)) => match failed(&reported) {
            Some(refusal) => (None, vec![(0, refusal)]),
            None => (
                Some(Change {
                    change: Some(C::Reported(reported)),
                }),
                Vec::new(),
            ),
        },
        Some(C::ReportedMany(many)) => {
            let mut refused = Vec::new();
            let mut left = Vec::new();
            for (at, reported) in many.reports.into_iter().enumerate() {
                match failed(&reported) {
                    Some(refusal) => refused.push((at, refusal)),
                    None => left.push(reported),
                }
            }
            let left = (!left.is_empty()).then_some(Change {
                change: Some(C::ReportedMany(crate::proto::ReportedMany {
                    reports: left,
                })),
            });
            (left, refused)
        }
        other => (Some(Change { change: other }), Vec::new()),
    }
}

/// The outcome of a batch of reports some of which were refused at the door
/// (`refused`, each where it stood), from the outcome of the rest (`left`,
/// one for each of them, or none when nothing was left to propose).
fn with_refused(
    left: Option<Outcome>,
    refused: Vec<(usize, crate::apply::Refusal)>,
) -> Option<Outcome> {
    use crate::proto::report_outcomes::{Outcome as Told, Refused, outcome::Outcome as One};
    let mut outcomes = match left {
        None => Vec::new(),
        Some(Outcome::Done(answer)) => {
            match crate::proto::ReportOutcomes::decode(answer.bytes.as_slice()) {
                Ok(told) => told.outcomes,
                Err(_) => return Some(Outcome::Done(answer)),
            }
        }
        Some(other) => return Some(other),
    };
    for (at, refusal) in refused {
        let told = Told {
            outcome: Some(One::Refused(Refused {
                code: refusal.code,
                reason: refusal.reason,
                detail_type: refusal.detail_type,
                detail: refusal.detail,
            })),
        };
        outcomes.insert(at.min(outcomes.len()), told);
    }
    Some(Outcome::Done(crate::apply::Answer::of(
        &crate::proto::ReportOutcomes { outcomes },
    )))
}

#[cfg(test)]
mod failed_taken_tests;

fn report_kind(change: &Change) -> Option<&'static str> {
    use crate::proto::reported::Reported;
    let Some(crate::proto::change::Change::Reported(reported)) = &change.change else {
        return None;
    };
    Some(match reported.reported.as_ref() {
        None => "unknown",
        Some(Reported::Transition(_)) => "Transition",
        Some(Reported::Granted(_)) => "Granted",
        Some(Reported::Whole(_)) => "Whole",
        Some(Reported::Frozen(_)) => "Frozen",
        Some(Reported::Here(_)) => "Here",
        Some(Reported::Gone(_)) => "Gone",
        Some(Reported::Kept(_)) => "Kept",
        Some(Reported::Ready(_)) => "Ready",
        Some(Reported::Failed(_)) => "Failed",
        Some(Reported::Resolved(_)) => "Resolved",
        Some(Reported::Unreadable(_)) => "Unreadable",
        Some(Reported::Moved(_)) => "Moved",
        Some(Reported::Stayed(_)) => "Stayed",
        Some(Reported::Empty(_)) => "Empty",
        Some(Reported::Waiting(_)) => "Waiting",
        Some(Reported::Taken(_)) => "Taken",
        Some(Reported::Regions(_)) => "Regions",
        Some(Reported::Ended(_)) => "Ended",
        Some(Reported::DiskWaiting(_)) => "DiskWaiting",
        Some(Reported::RoomWanted(_)) => "RoomWanted",
        Some(Reported::RoomGiven(_)) => "RoomGiven",
        Some(Reported::GivenBack(_)) => "GivenBack",
        Some(Reported::Dropped(_)) => "Dropped",
        Some(Reported::Local(_)) => "Local",
    })
}

pub(crate) fn changes_nothing(state: &crate::state::State, change: &Change) -> Option<Outcome> {
    let Some(crate::proto::change::Change::Reported(reported)) = &change.change else {
        return None;
    };
    crate::apply::unchanged::by(state, reported)
}

#[cfg(test)]
mod unchanged_tests;

const IN_USE_STEP: u64 = 1 << 30;

fn in_use_moved(recorded: Option<u64>, told: u64, total: u64) -> bool {
    let Some(recorded) = recorded else {
        return true;
    };
    recorded.abs_diff(told) > IN_USE_STEP.max(total / 100)
}

const FIGURE_STEP: u64 = 64 << 20;

/// Whether a figure a worker tells has moved enough to be recorded: by more
/// than a hundredth of itself and 64 MiB, to or from nothing, or not told
/// any more.
fn figure_moved(recorded: Option<u64>, told: Option<u64>) -> bool {
    match (recorded, told) {
        (None, None) => false,
        (Some(_), None) | (None, Some(_)) => true,
        (Some(recorded), Some(told)) => {
            recorded != told
                && (recorded == 0
                    || told == 0
                    || recorded.abs_diff(told) > FIGURE_STEP.max(recorded.max(told) / 100))
        }
    }
}

pub(crate) fn capacity_told(
    member: &crate::proto::Member,
    kept: Option<&crate::proto::WorkerPool>,
    sizes: &std::collections::HashMap<String, u64>,
    from: &str,
    usage: &crate::proto::Usage,
) -> Option<crate::proto::Capacity> {
    let sized = (usage.cpus, usage.memory_total) != (0, 0)
        && (member.cpus.unwrap_or(0), member.memory_total.unwrap_or(0))
            != (usage.cpus, usage.memory_total);
    let moved = |recorded: Option<u64>, told: Option<u64>| {
        told.is_some_and(|told| in_use_moved(recorded, told, usage.memory_total))
    };
    let memory = moved(member.memory_in_use, usage.memory_in_use)
        || moved(member.memory_reclaimable, usage.memory_reclaimable);
    let (in_use, reclaimable) = match memory {
        true => (usage.memory_in_use, usage.memory_reclaimable),
        false => (None, None),
    };
    let away = figure_moved(member.memory_put_away, usage.memory_put_away)
        || figure_moved(member.put_away_room, usage.put_away_room);
    let (put_away, room) = match away {
        true => (usage.memory_put_away, usage.put_away_room),
        false => (None, None),
    };
    let disk = member.disk != usage.disk
        || figure_moved(member.disk_used, usage.disk_used)
        || figure_moved(member.disk_unpushed, usage.disk_unpushed)
        || figure_moved(member.disk_cached, usage.disk_cached);
    let overcommit = usage
        .overcommit
        .filter(|told| member.overcommit.as_ref() != Some(told));
    let pool = !usage.pool.is_empty() && kept.is_none();
    let grown = usage.volumes.iter().any(|volume| {
        sizes
            .get(&volume.pool)
            .is_none_or(|size| volume.size > *size)
    });
    (sized || memory || away || overcommit.is_some() || pool || grown || disk).then(|| {
        crate::proto::Capacity {
            node: from.to_owned(),
            cpus: usage.cpus,
            memory_total: usage.memory_total,
            memory_in_use: in_use,
            overcommit,
            memory_reclaimable: reclaimable,
            memory_put_away: put_away,
            put_away_room: room,
            put_away_told: away,
            disk_told: disk,
            pool: if pool { usage.pool.clone() } else { Vec::new() },
            segment: if pool { usage.segment } else { 0 },
            volumes: if grown {
                usage.volumes.clone()
            } else {
                Vec::new()
            },
            disk: usage.disk.filter(|_| disk),
            disk_used: usage.disk_used.filter(|_| disk),
            disk_unpushed: usage.disk_unpushed.filter(|_| disk),
            disk_cached: usage.disk_cached.filter(|_| disk),
        }
    })
}

#[cfg(test)]
mod capacity_tests;

/// The change a leader proposes for what `from` said of its host's endpoint
/// in a fabric with its usage, when that differs from its member's in
/// `agreed`: a worker says only its own, so the change names the reporter
/// and nobody else. Nothing below the seventh rules, nor for a node that is
/// not a worker of the cluster.
pub(crate) fn endpoint_told(
    agreed: &crate::state::State,
    from: &str,
    usage: &crate::proto::Usage,
) -> Option<crate::proto::EndpointSaid> {
    agreed
        .table::<crate::state::Members>()
        .get(&String::from(from))
        .filter(|member| crate::state::is_worker(member))
        .filter(|_| crate::rules::seventh(agreed))
        .filter(|member| member.endpoint != usage.endpoint)
        .map(|_| crate::proto::EndpointSaid {
            node: String::from(from),
            endpoint: usage.endpoint.clone(),
        })
}

#[cfg(test)]
mod endpoint_told_tests;

/// The record of the build a member `from` says it runs, with the rules it
/// applies and its size, when that differs from what `agreed` holds of it:
/// what the leader proposes. The rules are told as the node says them,
/// whatever build the other nodes run, so that a node that comes back on
/// another build in a roll keeps a range and is not taken for one that
/// knows nothing; every build since the rules were numbered applies a Built
/// that carries them alike. None for a node that is not a member.
pub(crate) fn built_told(
    agreed: &crate::state::State,
    from: &str,
    build: &str,
    applies: Option<crate::proto::Applies>,
    size: Option<crate::proto::Sized>,
) -> Option<crate::proto::Built> {
    let member = agreed
        .table::<crate::state::Members>()
        .get(&from.to_owned())?;
    let applies_known = applies.is_none() || member.applies == applies;
    let size = size.filter(|size| {
        crate::rules::sixth(agreed)
            && (member.cpus, member.memory_total) != (Some(size.cpus), Some(size.memory_total))
    });
    if member.build.as_deref() == Some(build) && applies_known && size.is_none() {
        return None;
    }
    Some(crate::proto::Built {
        node: from.to_owned(),
        build: build.to_owned(),
        applies,
        size,
    })
}

#[cfg(test)]
mod built_told_tests;

impl Nodes {
    async fn record_build(
        &self,
        from: &str,
        build: &str,
        applies: Option<crate::proto::Applies>,
        size: Option<crate::proto::Sized>,
    ) {
        let leading = self.proposer.raft.as_ref().is_some_and(Raft::is_leader);
        let state = self.repository.agreed().1;
        let Some(built) = built_told(&state, from, build, applies, size).filter(|_| leading) else {
            return;
        };
        let change = Change {
            change: Some(crate::proto::change::Change::Built(built)),
        };
        if let Err(error) = self.proposer.propose(change).await {
            tracing::warn!(%error, node = from, "the node's build is not recorded");
        }
    }

    fn built(&self, from: &str, build: &str) {
        if build == crate::BUILD {
            return;
        }
        let first = self
            .builds
            .lock()
            .is_ok_and(|mut seen| seen.insert((from.to_owned(), build.to_owned())));
        if first {
            tracing::error!(
                node = from,
                theirs = if build.is_empty() {
                    "none (an older build)"
                } else {
                    build
                },
                ours = crate::BUILD,
                "a node applies the cluster's changes with another build than this one: its copy of the state can differ"
            );
        }
    }

    fn saw(&self, from: &str) {
        if let Ok(mut seen) = self.seen.lock() {
            seen.insert(from.to_owned(), std::time::Instant::now());
        }
    }

    fn told_applies(&self, from: &str, applies: Option<crate::proto::Applies>) {
        if let (Some(applies), Ok(mut said)) = (applies, self.said.lock()) {
            said.insert(from.to_owned(), applies);
        }
    }

    /// Records in the state, under the second rules, what holds a member up
    /// when that changed: the leader proposes it from a task of its own, so
    /// that the node's report is answered at once.
    fn record_held(&self, from: &str, held: Option<&String>) {
        let leading = self.proposer.raft.as_ref().is_some_and(Raft::is_leader);
        let state = self.repository.agreed().1;
        if !leading {
            return;
        }
        let told = held.filter(|held| !held.is_empty()).cloned();
        let recorded = state
            .table::<crate::state::Members>()
            .get(&from.to_owned())
            .map(|member| member.held.clone());
        let Some(recorded) = recorded else {
            return;
        };
        if recorded == told {
            return;
        }
        let change = Change {
            change: Some(crate::proto::change::Change::NodeHeld(
                crate::proto::NodeHeld {
                    node: from.to_owned(),
                    held: told,
                },
            )),
        };
        let (proposer, node) = (Arc::clone(&self.proposer), from.to_owned());
        tokio::spawn(async move {
            if let Err(error) = proposer.propose(change).await {
                tracing::warn!(%error, node, "what holds the node up is not recorded");
            }
        });
    }

    fn told_held(&self, from: &str, held: Option<String>) {
        if let Ok(mut helds) = self.helds.lock() {
            match held.filter(|held| !held.is_empty()) {
                Some(held) => helds.insert(from.to_owned(), held),
                None => helds.remove(from),
            };
        }
    }
}

#[tonic::async_trait]
impl nodes_server::Nodes for Nodes {
    async fn propose(
        &self,
        request: Request<ProposeRequest>,
    ) -> Result<Response<ProposeAnswer>, Status> {
        let request = request.into_inner();
        let change = request
            .change
            .ok_or_else(|| Status::invalid_argument("a proposal carries a change"))?;
        fits(&change).map_err(|refused| {
            tracing::warn!(%refused, from = request.from, "a change too large for the cluster is refused");
            refused.status()
        })?;
        let raft = self
            .proposer
            .raft
            .as_ref()
            .ok_or_else(|| NotProposed::NoLeader.status())?;
        if !raft.is_leader() {
            return Err(NotProposed::NoLeader.status());
        }
        let idle = {
            let metrics = raft.metrics().borrow_watched().clone();
            metrics.last_log_index == metrics.last_applied.map(|applied| applied.index)
        };
        let (agreed, state) = self.repository.agreed();
        keys_fit(&state, &change).map_err(|refused| {
            tracing::warn!(%refused, from = request.from, "a change that makes a key too long for the store is refused");
            refused.status()
        })?;
        if let Some(told) = self.repository.told()
            && let Some(outcome) = told.known(&state, &change)
        {
            tracing::info!(
                from = request.from,
                at = agreed.0,
                "a report applied before is answered with what it came to, and not proposed again"
            );
            let outcome = serde_json::to_vec(&outcome)
                .map_err(|error| Status::internal(error.to_string()))?;
            return Ok(Response::new(ProposeAnswer {
                at: agreed.0,
                outcome,
            }));
        }
        let many = matches!(
            change.change,
            Some(crate::proto::change::Change::ReportedMany(_))
        );
        let (change, refused) = without_taken_of_failed(&state, change);
        if !refused.is_empty() {
            tracing::info!(
                from = request.from,
                refused = refused.len(),
                "a report that a point the cluster has as failed was taken is not proposed"
            );
        }
        let Some(change) = change else {
            let outcome = match many {
                true => with_refused(None, refused),
                false => refused
                    .into_iter()
                    .next()
                    .map(|(_, refusal)| Outcome::Refused(refusal)),
            };
            let outcome = outcome
                .map(|outcome| serde_json::to_vec(&outcome))
                .transpose()
                .map_err(|error| Status::internal(error.to_string()))?
                .unwrap_or_default();
            return Ok(Response::new(ProposeAnswer {
                at: agreed.0,
                outcome,
            }));
        };
        let kind = report_kind(&change);
        let unchanged = (idle && kind.is_some())
            .then(|| changes_nothing(&state, &change))
            .flatten();
        let (at, outcome) = match unchanged {
            Some(outcome) => (agreed, Some(outcome)),
            None => {
                let trace = request
                    .trace
                    .map(|t| virtax_program::TraceContext {
                        traceparent: t.traceparent,
                        tracestate: t.tracestate,
                    })
                    .or_else(crate::traced::current);
                self.proposer
                    .propose_from_traced(&request.from, change, trace)
                    .await
                    .map_err(|error| error.status())?
            }
        };
        if let (Some(kind), Some(Outcome::Refused(refusal))) = (&kind, &outcome) {
            tracing::info!(
                kind,
                from = request.from,
                reason = refusal.reason,
                failure = refusal.detail_type,
                "a report is refused"
            );
        }
        let outcome = match refused.is_empty() {
            true => outcome,
            false => with_refused(outcome, refused),
        };
        let outcome = outcome
            .map(|outcome| serde_json::to_vec(&outcome))
            .transpose()
            .map_err(|error| Status::internal(error.to_string()))?
            .unwrap_or_default();
        Ok(Response::new(ProposeAnswer { at: at.0, outcome }))
    }

    async fn usage(&self, request: Request<UsageRequest>) -> Result<Response<UsageAnswer>, Status> {
        let request = request.into_inner();
        self.saw(&request.from);
        self.told_held(&request.from, request.held.clone());
        self.told_applies(&request.from, request.applies);
        self.record_held(&request.from, request.held.as_ref());
        self.built(&request.from, &request.build);
        self.record_build(&request.from, &request.build, request.applies, None)
            .await;
        let usage = request.usage.unwrap_or_default();
        if let Ok(mut known) = self.usage.lock() {
            known.insert(
                request.from.clone(),
                Usage {
                    load: usage.load,
                    cpu: usage.cpu,
                    memory: usage.memory,
                    cpus: usage.cpus,
                    memory_total: usage.memory_total,
                    memory_in_use: usage.memory_in_use,
                    memory_reclaimable: usage.memory_reclaimable,
                    memory_put_away: usage.memory_put_away,
                    put_away_room: usage.put_away_room,
                    disk: usage.disk,
                    disk_used: usage.disk_used,
                    disk_unpushed: usage.disk_unpushed,
                    disk_cached: usage.disk_cached,
                },
            );
        }
        let leading = self.proposer.raft.as_ref().is_some_and(Raft::is_leader);
        if let Some(raft) = self.proposer.raft.as_ref().filter(|_| leading) {
            let term = raft.metrics().borrow_watched().current_term;
            self.fabric
                .heard(&request.from, term, usage.networks.clone());
        }
        let agreed = self.repository.agreed().1;
        let endpoint = endpoint_told(&agreed, &request.from, &usage).filter(|_| leading);
        let kept = agreed
            .table::<crate::state::Pools>()
            .get(&request.from)
            .map(|pool| pool.pool().clone());
        let sizes: std::collections::HashMap<String, u64> = agreed
            .table::<crate::state::PoolSizes>()
            .in_order()
            .map(|size| (size.volume.clone(), size.size))
            .collect();
        let recorded = agreed
            .table::<crate::state::Members>()
            .get(&request.from)
            .filter(|member| crate::state::is_worker(member))
            .cloned();
        if leading
            && let Some(member) = recorded
            && let Some(capacity) =
                capacity_told(&member, kept.as_ref(), &sizes, &request.from, &usage)
        {
            let change = Change {
                change: Some(crate::proto::change::Change::Capacity(capacity)),
            };
            if let Err(error) = self.proposer.propose(change).await {
                tracing::warn!(%error, node = request.from, "the worker's size is not recorded");
            }
        }
        if let Some(said) = endpoint {
            let change = Change {
                change: Some(crate::proto::change::Change::EndpointSaid(said)),
            };
            if let Err(error) = self.proposer.propose(change).await {
                tracing::warn!(%error, node = request.from, "the worker's endpoint is not recorded");
            }
        }
        Ok(Response::new(UsageAnswer {}))
    }

    async fn raise_due(
        &self,
        _request: Request<crate::proto::RaiseDueRequest>,
    ) -> Result<Response<crate::proto::RaiseDueAnswer>, Status> {
        let due = match self.raise_answer.get() {
            Some(answering) => answering(),
            None => *self
                .raise_due
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        };
        Ok(Response::new(crate::proto::RaiseDueAnswer {
            to: due.map(|(to, _)| to),
            due_ns: due.and_then(|(_, at)| {
                at.duration_since(std::time::UNIX_EPOCH)
                    .ok()
                    .and_then(|since| u64::try_from(since.as_nanos()).ok())
            }),
        }))
    }

    async fn seen(
        &self,
        _request: Request<crate::proto::SeenRequest>,
    ) -> Result<Response<crate::proto::SeenAnswer>, Status> {
        let Some(raft) = self.proposer.raft.as_ref().filter(|raft| raft.is_leader()) else {
            return Err(Status::unavailable("the control node asked does not lead"));
        };
        let term = raft.metrics().borrow_watched().current_term;
        let agreed = self.repository.agreed().1;
        Ok(Response::new(crate::fabric::answer(&self.fabric.figures(
            term,
            std::time::SystemTime::now(),
            |worker| crate::fabric::alive_worker(&agreed, worker),
        ))))
    }

    async fn usage_reports(
        &self,
        _request: Request<crate::proto::UsageReportsRequest>,
    ) -> Result<Response<crate::proto::UsageReportsAnswer>, Status> {
        let leading = self.proposer.raft.as_ref().is_some_and(Raft::is_leader);
        let reporting = self
            .reports_answer
            .get()
            .filter(|_| leading)
            .map(|answering| answering());
        Ok(Response::new(crate::proto::UsageReportsAnswer {
            reporting,
        }))
    }

    async fn compact(
        &self,
        _request: Request<crate::proto::CompactRequest>,
    ) -> Result<Response<crate::proto::CompactAnswer>, Status> {
        let raft = self.proposer.raft.as_ref().ok_or_else(|| {
            Status::unimplemented("this node keeps no copy of the cluster's state")
        })?;
        let applied = raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|log| log.index)
            .ok_or_else(|| Status::failed_precondition("nothing is applied yet"))?;
        let fatal = |error: openraft::errors::Fatal<crate::raft::Types>| {
            Status::internal(error.to_string())
        };
        raft.trigger().snapshot().await.map_err(fatal)?;
        let patience = Some(std::time::Duration::from_secs(60));
        raft.wait(patience)
            .metrics(
                |metrics| {
                    metrics
                        .snapshot
                        .is_some_and(|snapshot| snapshot.index >= applied)
                },
                "the snapshot reaches what is applied",
            )
            .await
            .map_err(|error| Status::deadline_exceeded(error.to_string()))?;
        raft.trigger().purge_log(applied).await.map_err(fatal)?;
        let purged = raft
            .wait(patience)
            .metrics(
                |metrics| metrics.purged.is_some_and(|purged| purged.index >= applied),
                "the log is purged up to the snapshot",
            )
            .await
            .map_err(|error| Status::deadline_exceeded(error.to_string()))?;
        tracing::info!(applied, "the log is purged up to a snapshot of the state");
        Ok(Response::new(crate::proto::CompactAnswer {
            snapshot: purged.snapshot.map_or(0, |log| log.index),
            purged: purged.purged.map_or(0, |log| log.index),
        }))
    }

    async fn keys(
        &self,
        request: Request<crate::proto::KeysRequest>,
    ) -> Result<Response<crate::proto::KeysAnswer>, Status> {
        let of = request.into_inner().of;
        let (_, state) = self.repository.agreed();
        let keys = state
            .in_taken_order::<crate::state::Keys>(
                state.table::<crate::state::Keys>().of_person(&of),
            )
            .into_iter()
            .filter_map(|kept| kept.key.clone())
            .collect();
        Ok(Response::new(crate::proto::KeysAnswer { keys }))
    }

    async fn volumes(
        &self,
        request: Request<crate::proto::VolumesRequest>,
    ) -> Result<Response<crate::proto::VolumesAnswer>, Status> {
        let of = request.into_inner().of;
        let volumes = crate::apply::volumes_looked(&self.repository.agreed().1, of.as_ref());
        Ok(Response::new(crate::proto::VolumesAnswer { volumes }))
    }

    async fn here(&self, request: Request<HereRequest>) -> Result<Response<HereAnswer>, Status> {
        let request = request.into_inner();
        self.saw(&request.from);
        self.told_held(&request.from, request.held.clone());
        self.told_applies(&request.from, request.applies);
        self.record_held(&request.from, request.held.as_ref());
        self.built(&request.from, &request.build);
        self.record_build(&request.from, &request.build, request.applies, request.size)
            .await;
        let leading = self.proposer.raft.as_ref().is_some_and(Raft::is_leader);
        let config = request.config.unwrap_or_default();
        let held = self.not_held_by_others(&request.from, self.held(&config.addresses));
        let listens = self
            .repository
            .agreed()
            .1
            .table::<crate::state::Listeners>()
            .get(&request.from)
            .and_then(|listener| listener.dns.clone());
        if leading && (held != self.holds(&request.from) || config.dns != listens) {
            let change = Change {
                change: Some(crate::proto::change::Change::HoldAddresses(
                    crate::proto::HoldAddresses {
                        node: request.from.clone(),
                        held,
                        dns: config.dns,
                    },
                )),
            };
            if let Err(error) = self.proposer.propose(change).await {
                tracing::warn!(%error, node = request.from, "what the node holds is not recorded");
            }
        }
        Ok(Response::new(HereAnswer {}))
    }
}

/// The Nodes service of `cluster`: it shares what the cluster's node keeps.
pub(crate) fn nodes(cluster: &crate::Cluster) -> Nodes {
    Nodes {
        proposer: Arc::clone(&cluster.proposer),
        usage: Arc::clone(&cluster.usage),
        seen: Arc::clone(&cluster.seen),
        helds: Arc::clone(&cluster.helds),
        said: Arc::clone(&cluster.said),
        ranges: cluster.common.ranges.clone(),
        repository: Arc::clone(&cluster.repository),
        builds: Mutex::default(),
        raise_due: Arc::clone(&cluster.raise_due),
        raise_answer: Arc::clone(&cluster.raise_answer),
        reports_answer: Arc::clone(&cluster.reports_answer),
        fabric: Arc::clone(&cluster.fabric),
    }
}

#[cfg(test)]
#[path = "proposer_tests.rs"]
mod tests;

#[cfg(test)]
mod raise_due_tests;
