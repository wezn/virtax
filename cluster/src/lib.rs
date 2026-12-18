pub const BUILD: &str = env!("VIRTAX_CLUSTER_BUILD");

/// The rules this build can apply changes by, oldest to newest.
pub const APPLIES: proto::Applies = proto::Applies { from: 5, to: 7 };

/// The rules `state` names; a state from before there were numbered rules
/// names none, and is at the first.
pub fn rules_of(state: &state::State) -> u32 {
    state.rules().max(1)
}

pub mod agreed;
pub mod apply;
pub mod configuration;
pub mod fabric;
pub mod figures;
pub mod heard;
pub mod image_says;
pub mod kek;
pub mod lineage;
pub mod node;
pub mod proof;
pub mod proposer;
mod quiet;
pub mod raft;
pub mod replica;
pub mod repository;
pub mod rules;
mod sizes;
pub mod state;
pub mod told;
mod traced;

#[cfg(test)]
mod build_id_tests;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

pub use configuration::{Common, Configuration, IngressConfig, Overcommit, Own, WorkerConfig};
pub use node::{Control, Ingress, Learner, Member, Node, NodeAddress, NodeName, Worker};
use openraft::BasicNode;
use openraft::async_runtime::watch::WatchReceiver;
pub use proposer::{Helds, NotProposed, Proposer, Said, Seen, Usage, Usages, never_proposed};
pub use repository::{Held, Moves, Repository};
pub use sizes::{LARGEST_CHANGE, LARGEST_MESSAGE};

use crate::proof::NodeProof;
use crate::raft::Raft;

pub use virtax_cluster_proto as proto;

pub mod ports {
    pub const NODES: u16 = 7401;
    pub const REPLICA: u16 = 7402;
    pub const WORKERS: u16 = 7403;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position(pub u64);

#[derive(Debug, Clone, PartialEq)]
pub struct Agreed {
    pub change: proto::Change,
    pub at: Position,
    pub trace: Option<virtax_program::TraceContext>,
}

#[derive(Debug, thiserror::Error)]
pub enum Unstarted {
    #[error(transparent)]
    Channel(#[from] virtax_program::Error),
    #[error(transparent)]
    Raft(#[from] raft::Unstarted),
    #[error("this control node takes no part in the cluster: {0}")]
    Held(String),
}

/// How long a stopping node waits for its state to be kept.
const STOPPING: std::time::Duration = std::time::Duration::from_secs(5);

/// When this control node, while it leads, raises the rules, and to which:
/// its own watch as it says it to the other control nodes. Nothing while it
/// does not lead or watches nothing.
pub type RaiseDue = Arc<std::sync::Mutex<Option<(u32, std::time::SystemTime)>>>;

/// How this control node, when it leads, answers when the raise is due, as
/// the control program gives it: so that another control node's question
/// starts its watch as a caller's does. Unset, the stored [`RaiseDue`] is
/// answered.
pub type RaiseAnswer = Arc<std::sync::OnceLock<RaiseAnswering>>;

/// See [`RaiseAnswer`].
pub type RaiseAnswering = Box<dyn Fn() -> Option<(u32, std::time::SystemTime)> + Send + Sync>;

/// How this control node, when it leads, answers another control node that
/// asks how the cluster sends its usage reports: the control API's
/// Reporting, encoded, as the control program gives it.
pub type ReportsAnswer = Arc<std::sync::OnceLock<ReportsAnswering>>;

/// See [`ReportsAnswer`].
pub type ReportsAnswering = Box<dyn Fn() -> Vec<u8> + Send + Sync>;

pub struct Cluster {
    node: Node,
    common: Common,
    proof: NodeProof,
    raft: Option<Raft>,
    repository: Arc<Repository>,
    proposer: Arc<Proposer>,
    usage: Usages,
    seen: Seen,
    helds: Helds,
    said: Said,
    fabric: Arc<fabric::Fabric>,
    heard: Arc<heard::Heard>,
    /// Where a state sent to this node row by row is written; none on a node
    /// that keeps no copy.
    receiving: Option<std::path::PathBuf>,
    /// The control node this node takes to lead, followed once for every
    /// caller of [`Cluster::leading`]; none on a node that keeps no copy.
    leader: Option<tokio::sync::watch::Receiver<Option<u64>>>,
    raise_due: RaiseDue,
    raise_answer: RaiseAnswer,
    reports_answer: ReportsAnswer,
    _raft_metrics: Option<raft::metrics::MetricsGuard>,
}

/// Follows the control node `me` takes to lead, by `raft`'s metrics and what
/// it has `heard`, in one task for as long as the node runs or anyone
/// follows it.
fn follow_leader(
    raft: &Raft,
    me: u64,
    heard: Arc<heard::Heard>,
) -> tokio::sync::watch::Receiver<Option<u64>> {
    let mut metrics = raft.metrics();
    let (send, receive) = tokio::sync::watch::channel(heard::effective(
        metrics.borrow_watched().current_leader,
        me,
        &heard,
    ));
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(heard::LEADER_LOST_AFTER / 8);
        loop {
            tokio::select! {
                changed = metrics.changed() => if changed.is_err() { break },
                _ = tick.tick() => {}
                () = send.closed() => break,
            }
            let leader = heard::effective(metrics.borrow_watched().current_leader, me, &heard);
            send.send_if_modified(|known| {
                let changed = *known != leader;
                *known = leader;
                changed
            });
        }
    });
    receive
}

impl Cluster {
    /// Stops this node's part in the cluster: its state is kept on disk as it
    /// is applied, so that the node starts again from there.
    pub async fn stop(&self) {
        let Some(raft) = &self.raft else {
            return;
        };
        if let Err(error) = raft.shutdown().await {
            tracing::warn!(%error, "the node's part in the cluster did not stop cleanly");
        }
        if !self.repository.stopped(STOPPING).await {
            tracing::warn!(
                "the node's state was not kept as it stopped: it starts again from its log"
            );
        }
    }

    pub fn new(node: Node, common: Common) -> Result<Self, virtax_program::Error> {
        let proof = NodeProof::new(common.node_key.as_ref());
        let heard = Arc::<heard::Heard>::default();
        let proposer = Proposer::new(
            node.name().clone(),
            &common,
            &proof,
            None,
            None,
            Arc::clone(&heard),
        )?;
        let repository = Arc::new(Repository::new(None, node.name().as_str()));
        Ok(Self {
            node,
            common,
            proof,
            raft: None,
            repository,
            proposer: Arc::new(proposer),
            usage: Usages::default(),
            seen: Seen::default(),
            helds: Helds::default(),
            said: Said::default(),
            fabric: Arc::default(),
            heard,
            receiving: None,
            leader: None,
            raise_due: RaiseDue::default(),
            raise_answer: RaiseAnswer::default(),
            reports_answer: ReportsAnswer::default(),
            _raft_metrics: None,
        })
    }

    pub async fn start(node: Node, common: Common, keep: &Path) -> Result<Self, Unstarted> {
        let proof = NodeProof::new(common.node_key.as_ref());
        let (raft, shared) =
            raft::start(node.name(), keep, raft::Network::new(proof.clone())).await?;
        if let Node::Control(_) = node
            && let Some(why) = shared.held()
        {
            let _ = raft.shutdown().await;
            return Err(Unstarted::Held(why));
        }
        if let Node::Control(_) = node {
            let voters: BTreeMap<u64, BasicNode> = common
                .controls
                .iter()
                .map(|control| (raft::id(&control.name), BasicNode::new(control.at.as_str())))
                .collect();
            if let Err(error) = raft.initialize(voters).await {
                tracing::debug!(%error, "the cluster was started before");
            }
        }
        let heard = Arc::<heard::Heard>::default();
        let proposer = Proposer::new(
            node.name().clone(),
            &common,
            &proof,
            Some(raft.clone()),
            Some(Arc::clone(&shared)),
            Arc::clone(&heard),
        )?;
        let repository = Arc::new(Repository::new(Some(shared), node.name().as_str()));
        let raft_metrics = raft::metrics::observe(&raft, &common.controls, Arc::clone(&repository));
        let leader = follow_leader(&raft, raft::id(node.name()), Arc::clone(&heard));
        Ok(Self {
            node,
            common,
            proof,
            raft: Some(raft),
            repository,
            proposer: Arc::new(proposer),
            usage: Usages::default(),
            seen: Seen::default(),
            helds: Helds::default(),
            said: Said::default(),
            fabric: Arc::default(),
            heard,
            receiving: Some(raft::receiving_place(keep)),
            leader: Some(leader),
            raise_due: RaiseDue::default(),
            raise_answer: RaiseAnswer::default(),
            reports_answer: ReportsAnswer::default(),
            _raft_metrics: Some(raft_metrics),
        })
    }

    pub fn node(&self) -> &Node {
        &self.node
    }

    /// Says when this control node, as the leader, raises the rules to which:
    /// what it answers another control node that asks.
    pub fn say_raise_due(&self, due: Option<(u32, std::time::SystemTime)>) {
        *self
            .raise_due
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = due;
    }

    /// Has this control node, when it leads, answer another control node's
    /// question when the raise is due with `answering`; given once.
    pub fn answer_raise_due_with(&self, answering: RaiseAnswering) {
        let _ = self.raise_answer.set(answering);
    }

    /// Has this control node, when it leads, answer another control node's
    /// question how the cluster sends its usage reports with `answering`;
    /// given once.
    pub fn answer_usage_reports_with(&self, answering: ReportsAnswering) {
        let _ = self.reports_answer.set(answering);
    }

    /// How the cluster sends its usage reports, asked of the leader: the
    /// control API's Reporting, encoded; an error when no leader can be
    /// asked or it does not answer.
    pub async fn leader_usage_reports(&self) -> Result<Vec<u8>, tonic::Status> {
        let leader = self
            .leader()
            .ok_or_else(|| tonic::Status::unavailable("no control node leads"))?;
        let channel = virtax_program::tcp_channel(leader.at.as_str(), ports::NODES)
            .map_err(|error| tonic::Status::unavailable(format!("{error:#}")))?;
        let mut nodes =
            proto::nodes_client::NodesClient::with_interceptor(channel, self.proof.carry());
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            nodes.usage_reports(proto::UsageReportsRequest {}),
        )
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("the leader does not answer"))??
        .into_inner()
        .reporting
        .ok_or_else(|| tonic::Status::unavailable("the control node asked does not lead"))
    }

    /// When the leader raises the rules, asked of the leader: (to, due) as it
    /// watches, None when it watches nothing; an error when no leader can be
    /// asked. This node answers itself when it leads.
    pub async fn leader_raise_due(
        &self,
    ) -> Result<Option<(u32, std::time::SystemTime)>, tonic::Status> {
        if self.is_leader() {
            return Ok(*self
                .raise_due
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner));
        }
        let leader = self
            .leader()
            .ok_or_else(|| tonic::Status::unavailable("no control node leads"))?;
        let channel = virtax_program::tcp_channel(leader.at.as_str(), ports::NODES)
            .map_err(|error| tonic::Status::unavailable(format!("{error:#}")))?;
        let mut nodes =
            proto::nodes_client::NodesClient::with_interceptor(channel, self.proof.carry());
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            nodes.raise_due(proto::RaiseDueRequest {}),
        )
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("the leader does not answer"))??
        .into_inner();
        Ok(answer.to.zip(answer.due_ns).map(|(to, ns)| {
            (
                to,
                std::time::UNIX_EPOCH + std::time::Duration::from_nanos(ns),
            )
        }))
    }

    pub fn common(&self) -> &Common {
        &self.common
    }

    pub fn controls(&self) -> &[Control] {
        &self.common.controls
    }

    pub fn repository(&self) -> &Arc<Repository> {
        &self.repository
    }

    pub fn proposer(&self) -> &Arc<Proposer> {
        &self.proposer
    }

    pub fn usage(&self) -> &Usages {
        &self.usage
    }

    /// What the workers last said of each connected network, as the leader
    /// heard it since it began to lead: this node's own when it leads, else
    /// the leader's, asked now; what the leader last told when it cannot be
    /// asked, however old. Never agreed.
    pub async fn fabric_seen(&self) -> std::collections::BTreeMap<String, fabric::Figures> {
        if let Some(raft) = self.raft.as_ref().filter(|raft| raft.is_leader()) {
            let term = raft.metrics().borrow_watched().current_term;
            let agreed = self.repository.agreed().1;
            return self
                .fabric
                .figures(term, std::time::SystemTime::now(), |worker| {
                    fabric::alive_worker(&agreed, worker)
                });
        }
        match self.leader_seen().await {
            Ok(figures) => {
                self.fabric.told(figures.clone());
                figures
            }
            Err(error) => {
                tracing::debug!(%error, "the leader is not asked what the fabric's networks learned");
                self.fabric.last_told()
            }
        }
    }

    async fn leader_seen(
        &self,
    ) -> Result<std::collections::BTreeMap<String, fabric::Figures>, tonic::Status> {
        let leader = self
            .leader()
            .ok_or_else(|| tonic::Status::unavailable("no control node leads"))?;
        let channel = virtax_program::tcp_channel(leader.at.as_str(), ports::NODES)
            .map_err(|error| tonic::Status::unavailable(format!("{error:#}")))?;
        let mut nodes =
            proto::nodes_client::NodesClient::with_interceptor(channel, self.proof.carry());
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            nodes.seen(proto::SeenRequest {}),
        )
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("the leader does not answer"))??
        .into_inner();
        Ok(fabric::read(answer))
    }

    /// What `node`'s build applies, as it last said to this control node,
    /// whether it is a member yet or not.
    pub fn applies_said(&self, node: &str) -> Option<proto::Applies> {
        self.said.lock().ok()?.get(node).copied()
    }

    /// What holds `node` up, as it last said; none while nothing does.
    pub fn held_by(&self, node: &str) -> Option<String> {
        self.helds.lock().ok()?.get(node).cloned()
    }

    pub fn seen(&self) -> &Seen {
        &self.seen
    }

    pub fn leader(&self) -> Option<&Control> {
        let raft = self.raft.as_ref()?;
        let leader = heard::effective(
            raft.metrics().borrow_watched().current_leader,
            raft::id(self.node.name()),
            &self.heard,
        )?;
        self.common
            .controls
            .iter()
            .find(|control| raft::id(&control.name) == leader)
    }

    /// Follows the control node this node takes to lead: every caller shares
    /// one watch, so that a follower costs nothing when Raft's metrics move.
    pub fn leading(&self) -> tokio::sync::watch::Receiver<Option<u64>> {
        match &self.leader {
            Some(leader) => leader.clone(),
            None => tokio::sync::watch::channel(None).1,
        }
    }

    pub fn control_of(&self, id: u64) -> Option<&Control> {
        self.common
            .controls
            .iter()
            .find(|control| raft::id(&control.name) == id)
    }

    pub fn is_leader(&self) -> bool {
        self.raft.as_ref().is_some_and(Raft::is_leader)
    }

    pub async fn learns(&self, learner: &Learner) -> Result<(), anyhow::Error> {
        let raft = self
            .raft
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("not a control node"))?;
        let (name, at) = match learner {
            Learner::Ingress(Ingress { name, at }) | Learner::Worker(Worker { name, at }) => {
                (name, at)
            }
        };
        raft.add_learner(raft::id(name), BasicNode::new(at.as_str()), false)
            .await?;
        Ok(())
    }

    pub async fn forgets(&self, name: &NodeName) -> Result<(), anyhow::Error> {
        let raft = self
            .raft
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("not a control node"))?;
        raft.change_membership(
            openraft::ChangeMembers::RemoveNodes([raft::id(name)].into()),
            false,
        )
        .await?;
        Ok(())
    }

    pub fn replica(
        &self,
    ) -> tonic::service::interceptor::InterceptedService<
        proto::replica_server::ReplicaServer<replica::Replica>,
        proof::Check,
    > {
        let check = match self.raft {
            Some(_) => self.proof.check(),
            None => NodeProof::default().check(),
        };
        tonic::service::interceptor::InterceptedService::new(
            proto::replica_server::ReplicaServer::new(replica::Replica::new(
                self.raft.clone(),
                Arc::clone(&self.heard),
                self.receiving.clone().map(replica::Receiving::at),
            ))
            .max_decoding_message_size(LARGEST_MESSAGE)
            .max_encoding_message_size(LARGEST_MESSAGE),
            check,
        )
    }

    pub fn nodes(
        &self,
    ) -> tonic::service::interceptor::InterceptedService<
        proto::nodes_server::NodesServer<proposer::Nodes>,
        proof::Check,
    > {
        tonic::service::interceptor::InterceptedService::new(
            proto::nodes_server::NodesServer::new(proposer::nodes(self))
                .max_decoding_message_size(LARGEST_MESSAGE)
                .max_encoding_message_size(LARGEST_MESSAGE),
            self.proof.check(),
        )
    }
}

/// How large this node's host is, as a control node and an ingress node say
/// it from the sixth rules: its processors, and the memory /proc/meminfo
/// says it has; none when that cannot be read.
pub fn host_size() -> Option<proto::Sized> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kib: u64 = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    Some(proto::Sized {
        cpus: u32::try_from(cpus).unwrap_or(u32::MAX),
        memory_total: kib.saturating_mul(1024),
    })
}
