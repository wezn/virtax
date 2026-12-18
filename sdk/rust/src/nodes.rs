//! The cluster's nodes: its control nodes, and the members that learn from them, workers and ingress nodes.

use std::pin::Pin;

use tokio_stream::{Stream, StreamExt};
use virtax_client::api::cluster as api;
use virtax_client::api::cluster::event::What;
use virtax_cluster_proto as cluster;

use crate::Error;
use crate::client::Client;
use crate::cluster::{Applies, applies};
use crate::ids::NodeName;
use crate::units::Bytes;
use crate::wire;
use crate::words::words;

words! {
    /// Whether a worker serves, is draining or is drained.
    Membership, "membership" {
        /// It takes machines.
        Serving => "serving",
        /// It takes no new machines and is moving the ones it has to other workers.
        Draining => "draining",
        /// It has no machines left and may leave.
        Drained => "drained",
    }
}

words! {
    /// Whether new machines may be placed on a worker; an excluded worker keeps the machines it has.
    Placement, "placement" {
        /// New machines may be placed on it.
        Included => "included",
        /// No new machine is placed on it.
        Excluded => "excluded",
    }
}

words! {
    /// What the health checks last found of a node: dead once it has sent nothing for longer than the cluster
    /// allows, alive again as soon as it sends. Nothing is moved off a node because it is dead.
    Health, "health" {
        /// It sends.
        Alive => "alive",
        /// It has sent nothing for too long.
        Dead => "dead",
    }
}

/// The most a worker's machines may be given, as a multiple of its memory.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub enum Overcommit {
    /// This many times its memory.
    Times(f64),
    /// No more than its memory.
    Disabled,
}

/// A control node: it votes on changes and is the only kind that writes them; the leader is always one of these.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Control {
    /// Its name.
    pub name: NodeName,
    /// Its address.
    pub at: String,
    /// The build it runs, once it has said.
    pub build: Option<String>,
    /// The rules its build can apply, once it has said.
    pub applies: Option<Applies>,
    /// How many processors its host has, once it has said.
    pub cpus: Option<u32>,
    /// How much memory its host has, once it has said.
    pub memory_total: Option<Bytes>,
}

impl Control {
    fn from_wire(control: cluster::Control) -> Self {
        Self {
            name: control.name.into(),
            at: control.at,
            build: control.build,
            applies: control.applies.map(applies),
            cpus: control.cpus,
            memory_total: control.memory_total.map(Bytes::new),
        }
    }
}

/// A worker, which runs the machines, as a member of the cluster.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Worker {
    /// Its name.
    pub name: NodeName,
    /// Its address.
    pub at: String,
    /// Whether it serves, is draining or is drained.
    pub membership: Membership,
    /// Whether new machines may be placed on it.
    pub placement: Placement,
    /// What the health checks last found.
    pub health: Health,
    /// The build it runs, as it last said.
    pub build: Option<String>,
    /// The rules its build can apply, as it last said.
    pub applies: Option<Applies>,
    /// What holds it up while it is alive, in plain words, as it says itself.
    pub held: Option<String>,
    /// How many processors it has, once it has said.
    pub cpus: Option<u32>,
    /// How much memory it has, once it has said.
    pub memory_total: Option<Bytes>,
    /// How much of its memory is in use now, as it last said.
    pub memory_in_use: Option<Bytes>,
    /// How much of its memory its kernel holds only until something needs it, as it last said.
    pub memory_reclaimable: Option<Bytes>,
    /// The memory of the machines placed on it, added up.
    pub memory_given: Option<Bytes>,
    /// How much of the pool it has been handed to keep disks and memory in.
    pub pool: Option<Bytes>,
    /// How much of that no layer holds.
    pub pool_free: Option<Bytes>,
    /// How large its own disk for local data is.
    pub disk: Option<Bytes>,
    /// How much of that disk is in use, as it last said.
    pub disk_used: Option<Bytes>,
    /// How much of what is on it is not in the pool yet.
    pub disk_unpushed: Option<Bytes>,
    /// How much of what is on it is in the pool as well, kept only so that it is read fast.
    pub disk_cached: Option<Bytes>,
    /// How much of its machines' memory it has put away on its own disk, as it last said.
    pub memory_put_away: Option<Bytes>,
    /// How much room it has left to put memory away, as it last said.
    pub put_away_room: Option<Bytes>,
    /// The most its machines may be given, as a multiple of its memory; 2 until it has said.
    pub overcommit: Option<Overcommit>,
    /// Its host's endpoint in a fabric, as it last said; `None` on a worker whose host has none.
    pub endpoint: Option<EndpointSeen>,
}

/// A host's endpoint in a fabric as the cluster knows it: [`Worker::endpoint`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct EndpointSeen {
    /// The host's number in the fabric, such as 4200001021.
    pub r#as: u32,
    /// The host's own address in the fabric.
    pub endpoint: String,
    /// The host's cards cabled to the fabric, each with whether its session is up.
    pub links: Vec<LinkSeen>,
}

/// One of a host's cards cabled to a fabric, with its session: [`EndpointSeen::links`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LinkSeen {
    /// The card, as the host names it, such as `ens6f1np1`.
    pub link: String,
    /// Whether the session on it is up, as the worker last said.
    pub up: bool,
}

/// An ingress node, where the outside reaches virtax, as a member of the cluster: it serves for as long as it is a
/// member, since only a worker drains.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Ingress {
    /// Its name.
    pub name: NodeName,
    /// Its address.
    pub at: String,
    /// What the health checks last found.
    pub health: Health,
    /// The build it runs, as it last said.
    pub build: Option<String>,
    /// The rules its build can apply, as it last said.
    pub applies: Option<Applies>,
    /// What holds it up while it is alive, in plain words, as it says itself.
    pub held: Option<String>,
    /// How many processors its host has, once it has said.
    pub cpus: Option<u32>,
    /// How much memory its host has, once it has said.
    pub memory_total: Option<Bytes>,
}

/// A member of the cluster: a node that learns every change and never votes.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Member {
    /// A worker.
    Worker(Box<Worker>),
    /// An ingress node.
    Ingress(Ingress),
}

impl Member {
    fn from_wire(member: cluster::Member) -> Result<Self, Error> {
        let health = match member.health() {
            cluster::Health::Alive => Health::Alive,
            cluster::Health::Dead => Health::Dead,
        };
        let bytes = |value: Option<u64>| value.map(Bytes::new);
        let membership = match member.membership() {
            cluster::Membership::Serving => Membership::Serving,
            cluster::Membership::Draining => Membership::Draining,
            cluster::Membership::Drained => Membership::Drained,
        };
        let placement = match member.placement() {
            cluster::Placement::Included => Placement::Included,
            cluster::Placement::Excluded => Placement::Excluded,
        };
        let learner = member.node.and_then(|node| node.kind);
        let applies = member.applies.map(applies);
        Ok(match learner {
            Some(cluster::learner::Kind::Ingress(ingress)) => Self::Ingress(Ingress {
                name: ingress.name.into(),
                at: ingress.at,
                health,
                build: member.build,
                applies,
                held: member.held,
                cpus: member.cpus,
                memory_total: bytes(member.memory_total),
            }),
            Some(cluster::learner::Kind::Worker(worker)) => Self::Worker(Box::new(Worker {
                name: worker.name.into(),
                at: worker.at,
                membership,
                placement,
                health,
                build: member.build,
                applies,
                held: member.held,
                cpus: member.cpus,
                memory_total: bytes(member.memory_total),
                memory_in_use: bytes(member.memory_in_use),
                memory_reclaimable: bytes(member.memory_reclaimable),
                memory_given: bytes(member.memory_given),
                pool: bytes(member.pool),
                pool_free: bytes(member.pool_free),
                disk: bytes(member.disk),
                disk_used: bytes(member.disk_used),
                disk_unpushed: bytes(member.disk_unpushed),
                disk_cached: bytes(member.disk_cached),
                memory_put_away: bytes(member.memory_put_away),
                put_away_room: bytes(member.put_away_room),
                overcommit: member.overcommit.and_then(|most| {
                    Some(match most.most? {
                        cluster::overcommit::Most::Times(times) => Overcommit::Times(times),
                        cluster::overcommit::Most::Disabled(_) => Overcommit::Disabled,
                    })
                }),
                endpoint: member.endpoint.map(|endpoint| EndpointSeen {
                    r#as: endpoint.r#as,
                    endpoint: endpoint.endpoint,
                    links: endpoint
                        .links
                        .into_iter()
                        .map(|link| LinkSeen {
                            link: link.link,
                            up: link.up,
                        })
                        .collect(),
                }),
            })),
            None => return Err(wire::left_out("node")),
        })
    }

    /// Its name.
    #[must_use]
    pub fn name(&self) -> &NodeName {
        match self {
            Self::Worker(worker) => &worker.name,
            Self::Ingress(ingress) => &ingress.name,
        }
    }
}

/// One node of the cluster: a control node, or a member, a worker or an ingress node.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Node {
    /// A control node.
    Control(Control),
    /// A member.
    Member(Member),
}

/// A node that asks to become a member that learns: a worker or an ingress node, by its name and address.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Learner {
    /// A worker.
    Worker {
        /// Its name.
        name: NodeName,
        /// Its address.
        at: String,
    },
    /// An ingress node.
    Ingress {
        /// Its name.
        name: NodeName,
        /// Its address.
        at: String,
    },
}

impl Learner {
    fn wire(self) -> cluster::Learner {
        cluster::Learner {
            kind: Some(match self {
                Self::Worker { name, at } => cluster::learner::Kind::Worker(cluster::Worker {
                    name: name.into(),
                    at,
                }),
                Self::Ingress { name, at } => cluster::learner::Kind::Ingress(cluster::Ingress {
                    name: name.into(),
                    at,
                }),
            }),
        }
    }
}

/// The control nodes and every member, and which control node leads now: [`Client::nodes`].
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Nodes {
    /// The control nodes.
    pub controls: Vec<Control>,
    /// Every member.
    pub members: Vec<Member>,
    /// The control node that leads now, when one does.
    pub leader: Option<NodeName>,
}

impl Client {
    /// The control nodes and every member, and which control node leads now.
    ///
    /// # Errors
    ///
    /// When the control API cannot answer.
    pub async fn nodes(&self) -> Result<Nodes, Error> {
        let nodes = self
            .services
            .cluster
            .clone()
            .nodes(api::NodesRequest {})
            .await?
            .into_inner();
        Ok(Nodes {
            controls: nodes.controls.into_iter().map(Control::from_wire).collect(),
            members: nodes
                .members
                .into_iter()
                .map(Member::from_wire)
                .collect::<Result<_, _>>()?,
            leader: nodes.leader.map(NodeName::from),
        })
    }

    /// One node, by its name.
    #[must_use]
    pub fn node(&self, name: impl Into<NodeName>) -> NodeHandle {
        NodeHandle {
            client: self.clone(),
            name: name.into(),
        }
    }

    /// Makes a worker or an ingress node a member that learns: from then on the leader sends it every change. With
    /// `applies`, the rules its build can apply; without, what the node itself has said, and the first rules only
    /// when it has said nothing.
    ///
    /// # Errors
    ///
    /// [`Conflict::CannotFollow`](crate::Conflict::CannotFollow) when its build cannot apply the rules the cluster
    /// has agreed to.
    pub async fn join(&self, node: Learner, applies: Option<Applies>) -> Result<Member, Error> {
        let request = api::JoinRequest {
            node: Some(node.wire()),
            applies: applies.map(Applies::wire),
        };
        let member = self.services.cluster.clone().join(request).await?;
        Member::from_wire(member.into_inner())
    }

    /// The control node that leads now, then each new leader as it is elected.
    ///
    /// # Errors
    ///
    /// When the control API cannot answer.
    pub async fn leadership(
        &self,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<Control, Error>> + Send>>, Error> {
        let leaders = self
            .services
            .cluster
            .clone()
            .leadership(api::LeadershipRequest {})
            .await?
            .into_inner();
        Ok(Box::pin(leaders.filter_map(|answer| match answer {
            Ok(answer) => answer.leader.map(|leader| Ok(Control::from_wire(leader))),
            Err(status) => Some(Err(Error::from(status))),
        })))
    }
}

/// One node: [`Client::node`].
#[derive(Clone, Debug)]
pub struct NodeHandle {
    client: Client,
    name: NodeName,
}

impl NodeHandle {
    /// Its name.
    #[must_use]
    pub fn name(&self) -> &NodeName {
        &self.name
    }

    /// The node, a control node or a member.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchNode`](crate::Missing::NoSuchNode) when there is none of this name.
    pub async fn get(&self) -> Result<Node, Error> {
        let request = api::NodeRequest {
            node: self.name.clone().into(),
        };
        let answer = self.client.services.cluster.clone().node(request).await?;
        Ok(match answer.into_inner().node {
            Some(api::node_answer::Node::Control(control)) => {
                Node::Control(Control::from_wire(control))
            }
            Some(api::node_answer::Node::Member(member)) => {
                Node::Member(Member::from_wire(member)?)
            }
            None => return Err(wire::left_out("node")),
        })
    }

    /// Drains the worker: it takes no new machines, and every machine on it is moved to another worker, a few at a
    /// time. It is drained when no machine is on it any more: [`Drain::wait`] waits for that.
    pub fn drain(&self) -> Drain {
        Drain {
            client: self.client.clone(),
            name: self.name.clone(),
        }
    }

    /// The worker serves again and takes new machines; the machines that moved off it stay where they are.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchNode`](crate::Missing::NoSuchNode), and [`Invalid::NotWorker`](crate::Invalid::NotWorker)
    /// for a node that is not a worker.
    pub async fn undrain(&self) -> Result<Member, Error> {
        let request = api::UndrainRequest {
            node: self.name.clone().into(),
        };
        let member = self
            .client
            .services
            .cluster
            .clone()
            .undrain(request)
            .await?;
        Member::from_wire(member.into_inner())
    }

    /// No new machine is placed on the worker, whether new, waking or moving; the machines it has stay on it.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchNode`](crate::Missing::NoSuchNode), and [`Invalid::NotWorker`](crate::Invalid::NotWorker)
    /// for a node that is not a worker.
    pub async fn exclude(&self) -> Result<Member, Error> {
        let request = api::ExcludeRequest {
            node: self.name.clone().into(),
        };
        let member = self
            .client
            .services
            .cluster
            .clone()
            .exclude(request)
            .await?;
        Member::from_wire(member.into_inner())
    }

    /// New machines may be placed on the worker again.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchNode`](crate::Missing::NoSuchNode), and [`Invalid::NotWorker`](crate::Invalid::NotWorker)
    /// for a node that is not a worker.
    pub async fn include(&self) -> Result<Member, Error> {
        let request = api::IncludeRequest {
            node: self.name.clone().into(),
        };
        let member = self
            .client
            .services
            .cluster
            .clone()
            .include(request)
            .await?;
        Member::from_wire(member.into_inner())
    }

    /// A drained worker, or an ingress node as it is, is no longer a member. Answers the node that left.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchNode`](crate::Missing::NoSuchNode), and [`Conflict::NotDrained`](crate::Conflict::NotDrained)
    /// for a worker that still has machines.
    pub async fn leave(&self) -> Result<NodeName, Error> {
        let request = api::LeaveRequest {
            node: self.name.clone().into(),
        };
        let left = self.client.services.cluster.clone().leave(request).await?;
        Ok(left.into_inner().left.into())
    }
}

/// Drains a worker: [`NodeHandle::drain`]. Awaited, it answers the worker as it is once draining.
#[derive(Clone, Debug)]
#[must_use = "nothing is drained until this is awaited"]
pub struct Drain {
    client: Client,
    name: NodeName,
}

impl Drain {
    async fn ask(&self) -> Result<Member, Error> {
        let request = api::DrainRequest {
            node: self.name.clone().into(),
        };
        let member = self.client.services.cluster.clone().drain(request).await?;
        Member::from_wire(member.into_inner())
    }

    /// Drains the worker and waits until it is drained, with the worker as it is then. It follows the cluster's
    /// events about the node from before it asks and reads the node; the wait also ends, with the worker as it is,
    /// when someone has meanwhile asked it to serve again. It has no time limit of its own, and dropping it gives up
    /// the wait, never the drain.
    ///
    /// # Errors
    ///
    /// What the drain is refused with, and [`Missing::NoSuchNode`](crate::Missing::NoSuchNode) when the worker
    /// leaves meanwhile.
    pub async fn wait(self) -> Result<Member, Error> {
        let mut events = self.follow(None).await?;
        let mut last = None;
        let mut now = self.ask().await?;
        loop {
            match &now {
                Member::Worker(worker)
                    if matches!(worker.membership, Membership::Drained | Membership::Serving) =>
                {
                    return Ok(now);
                }
                Member::Ingress(_) => return Ok(now),
                Member::Worker(_) => {}
            }
            loop {
                match events.next().await {
                    Some(Ok(event)) => {
                        last = Some(event.at);
                        if matches!(
                            event.what,
                            Some(What::NodeMembership(_) | What::NodeLeft(_))
                        ) {
                            break;
                        }
                    }
                    Some(Err(_)) | None => {
                        events = self.follow(last).await?;
                        break;
                    }
                }
            }
            now = match self.client.node(self.name.clone()).get().await? {
                Node::Member(member) => member,
                Node::Control(_) => {
                    return Err(Error::Invalid(crate::Invalid::NotWorker {
                        node: self.name.clone(),
                    }));
                }
            };
        }
    }

    async fn follow(&self, after: Option<u64>) -> Result<tonic::Streaming<api::Event>, Error> {
        let request = api::EventsRequest {
            after,
            follow: Some(true),
            machine: None,
            node: Some(self.name.clone().into()),
        };
        Ok(self
            .client
            .services
            .cluster
            .clone()
            .events(request)
            .await?
            .into_inner())
    }
}

impl std::future::IntoFuture for Drain {
    type Output = Result<Member, Error>;
    type IntoFuture = Pin<Box<dyn std::future::Future<Output = Self::Output> + Send + 'static>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { self.ask().await })
    }
}
