use std::sync::Arc;
use std::time::SystemTime;

use prost::Message;
use tonic::Status;
use virtax_cluster::Cluster;
use virtax_cluster::apply::Outcome;
use virtax_cluster::proto::{Change, change};

use crate::failure;

#[derive(Clone)]
pub struct Api {
    pub cluster: Arc<Cluster>,
    pub signing: crate::signing::Signing,
    pub events: Arc<crate::events::Log>,
    pub workers: crate::channels::Channels,
    pub stop: tokio_util::sync::CancellationToken,
    pub raise: Arc<crate::build::Watch>,
    pub reports: Arc<crate::reports::Reports>,
}

impl Api {
    pub fn new(cluster: Arc<Cluster>) -> Self {
        Self {
            cluster,
            signing: crate::signing::Signing::default(),
            events: Arc::default(),
            workers: crate::channels::Channels::default(),
            stop: tokio_util::sync::CancellationToken::new(),
            raise: Arc::default(),
            reports: Arc::default(),
        }
    }

    /// A stream that ends the moment this node is told to stop, so that a
    /// follower does not hold the node's stop for its grace period; it asks
    /// again, with `after` for events.
    pub fn ending<S>(&self, stream: S) -> Ending<S>
    where
        S: tokio_stream::Stream + Send + 'static,
    {
        Ending {
            stream: Box::pin(stream),
            stop: Box::pin(self.stop.clone().cancelled_owned()),
        }
    }

    pub fn state(&self) -> Arc<virtax_cluster::state::State> {
        self.cluster.repository().merged()
    }

    pub async fn propose<A: Message + Default>(&self, change: change::Change) -> Result<A, Status> {
        self.propose_at(change).await.map(|(_, answer)| answer)
    }

    /// As [`Api::propose`], with where the change was agreed.
    pub async fn propose_at<A: Message + Default>(
        &self,
        change: change::Change,
    ) -> Result<(virtax_cluster::Position, A), Status> {
        let (at, outcome) = self
            .cluster
            .proposer()
            .propose(Change {
                change: Some(change),
            })
            .await
            .map_err(|error| failure::not_proposed(&error))?;
        self.cluster
            .repository()
            .reached(at)
            .await
            .map_err(|held| Status::unavailable(held.to_string()))?;
        match outcome {
            Some(Outcome::Done(answer)) => answer
                .decode::<A>()
                .map(|answer| (at, answer))
                .map_err(|error| Status::internal(error.to_string())),
            Some(Outcome::Refused(refusal)) => Err(failure::of_refusal(refusal)),
            None => Err(Status::internal("the change was agreed without an answer")),
        }
    }
}

/// What a handler answers from: this node's copy of the cluster's state,
/// which on a follower may be behind the leader's, and the cluster's
/// agreement, which decides.
pub trait Agrees: Sync {
    fn state(&self) -> Arc<virtax_cluster::state::State>;

    /// Proposes `change`; once answered, [`Agrees::state`] has reached it.
    fn propose<A: Message + Default + Send>(
        &self,
        change: change::Change,
    ) -> impl Future<Output = Result<A, Status>> + Send;
}

impl Agrees for Api {
    fn state(&self) -> Arc<virtax_cluster::state::State> {
        Api::state(self)
    }

    fn propose<A: Message + Default + Send>(
        &self,
        change: change::Change,
    ) -> impl Future<Output = Result<A, Status>> + Send {
        Api::propose(self, change)
    }
}

pub fn now() -> prost_types::Timestamp {
    prost_types::Timestamp::from(SystemTime::now())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Network,
    Disk,
    Machine,
    Point,
    Port,
    Host,
    Gateway,
    SshKey,
    Certificate,
    Zone,
    Store,
    Key,
    Layer,
    Attempt,
    Nonce,
    Pairing,
    Credential,
}

impl Kind {
    const fn starts(self) -> &'static str {
        match self {
            Self::Network => "net",
            Self::Disk => "dsk",
            Self::Machine => "mch",
            Self::Point => "pnt",
            Self::Port => "prt",
            Self::Host => "hst",
            Self::Gateway => "gtw",
            Self::SshKey => "shk",
            Self::Certificate => "crt",
            Self::Zone => "zon",
            Self::Store => "sto",
            Self::Key => "key",
            Self::Credential => "rgc",
            Self::Layer => "lyr",
            Self::Attempt => "att",
            Self::Nonce => "non",
            Self::Pairing => "par",
        }
    }
}

/// `bytes` random bytes from the system, written in hex. A node never makes
/// an id, a token or a secret from anything else: when the system cannot
/// give them in full, the call that needed them fails.
pub fn random_hex(bytes: usize) -> Result<String, Status> {
    random_hex_with(bytes, getrandom::fill)
}

fn random_hex_with(
    bytes: usize,
    fill: impl FnOnce(&mut [u8]) -> Result<(), getrandom::Error>,
) -> Result<String, Status> {
    let mut random = vec![0u8; bytes];
    fill(&mut random).map_err(|error| {
        Status::unavailable(format!(
            "this node cannot get random bytes from the system: {error}"
        ))
    })?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

pub fn new_id(kind: Kind) -> Result<String, Status> {
    Ok(format!("{}_{}", kind.starts(), random_hex(10)?))
}

impl Api {
    pub fn open(&self, sealed: &[u8]) -> Result<Vec<u8>, Status> {
        let key = self.cluster.common().kek.as_ref().ok_or_else(|| {
            Status::failed_precondition("the configuration has no kek to keep secrets with")
        })?;
        virtax_cluster::kek::open(key, sealed).map_err(|error| Status::internal(error.to_string()))
    }

    pub fn seal(&self, plain: &[u8]) -> Result<Vec<u8>, Status> {
        let key = self.cluster.common().kek.as_ref().ok_or_else(|| {
            Status::failed_precondition("the configuration has no kek to keep secrets with")
        })?;
        virtax_cluster::kek::seal(key, plain).map_err(|error| Status::internal(error.to_string()))
    }
}

#[cfg(test)]
mod ending_tests;
#[cfg(test)]
pub mod lagging;
#[cfg(test)]
mod lagging_tests;

/// A stream that ends once its node is told to stop; see [`Api::ending`].
pub struct Ending<S> {
    stream: std::pin::Pin<Box<S>>,
    stop: std::pin::Pin<Box<tokio_util::sync::WaitForCancellationFutureOwned>>,
}

impl<S: tokio_stream::Stream> tokio_stream::Stream for Ending<S> {
    type Item = S::Item;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if std::future::Future::poll(self.stop.as_mut(), context).is_ready() {
            return std::task::Poll::Ready(None);
        }
        self.stream.as_mut().poll_next(context)
    }
}

impl Api {
    /// The answer to an operation whose change only the rules `needs` know,
    /// while the cluster applies older ones: the nodes that hold the raise
    /// back.
    pub fn rules_not_agreed(&self, state: &virtax_cluster::state::State, needs: u32) -> Status {
        rules_not_agreed(state, &self.control_names(), needs)
    }

    /// The control nodes the configuration names, by name.
    pub fn control_names(&self) -> Vec<String> {
        self.cluster
            .controls()
            .iter()
            .map(|control| control.name.to_string())
            .collect()
    }
}

/// [`Api::rules_not_agreed`], `controls` being the control nodes the
/// configuration names.
pub fn rules_not_agreed(
    state: &virtax_cluster::state::State,
    controls: &[String],
    needs: u32,
) -> Status {
    crate::failure::failure(
        tonic::Code::Unavailable,
        "the cluster's nodes do not all run a build that can do this yet",
        "virtax.control.machine.RulesNotAgreed",
        &not_agreed(state, controls, needs),
    )
}

/// What a refusal for rules not agreed says, `controls` being the control
/// nodes the configuration names: the nodes that hold the raise back, in
/// the order [`virtax_cluster::rules::raise`] gives them, whatever order
/// the state's rows were written in.
fn not_agreed(
    state: &virtax_cluster::state::State,
    controls: &[String],
    needs: u32,
) -> virtax_control_api::machine::RulesNotAgreed {
    let waits_for = virtax_cluster::rules::raise(state, controls)
        .map(|raise| raise.waits_for.into_iter().map(|one| one.node).collect())
        .unwrap_or_default();
    virtax_control_api::machine::RulesNotAgreed {
        needs,
        agreed: virtax_cluster::rules_of(state),
        waits_for,
    }
}

#[cfg(test)]
mod not_agreed_tests;

#[cfg(test)]
mod randomness_tests;
