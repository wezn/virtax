use std::future::Future;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status};
use virtax_cluster::apply::Named;
use virtax_cluster::proto::{
    Health, Ingress, Learner, Member, Membership, Placement, Worker, learner,
};
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::cluster::{
    DrainRequest, JoinRequest, LeaveRequest, NodesAnswer, NodesRequest, UndrainRequest,
    VersionRequest,
};
use virtax_control_api::license::license_client::LicenseClient;
use virtax_control_api::license::{InstallRequest, LicenseSeen, license_seen};
use virtax_control_api::machine::ListRequest;
use virtax_control_api::machine::machine_client::MachineClient;

use crate::failure::Failure;
use crate::spec::ControlNode;
use crate::ssh::Tunnel;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberKind {
    Worker,
    Ingress,
}

pub fn member_name_and_kind(member: &Member) -> Option<(&str, MemberKind)> {
    match member.node.as_ref()?.kind.as_ref()? {
        learner::Kind::Worker(worker) => Some((worker.name.as_str(), MemberKind::Worker)),
        learner::Kind::Ingress(ingress) => Some((ingress.name.as_str(), MemberKind::Ingress)),
    }
}

/// Mirrors `virtax_cluster::apply::place::takes_machines` for workers.
pub fn is_worker_available_for_placement(member: &Member) -> bool {
    matches!(member_name_and_kind(member), Some((_, MemberKind::Worker)))
        && member.membership() == Membership::Serving
        && member.health() == Health::Alive
        && member
            .placement
            .is_none_or(|placement| placement == Placement::Included as i32)
}

/// Why a worker is drained: to update it in place, or to take it out of the
/// cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainFor {
    Update,
    Removal,
}

/// Verifies that draining `name` can make progress before initiating `Cluster/Drain`.
pub fn check_can_drain_worker(
    name: &str,
    why: DrainFor,
    members: &[Member],
    machines_on_worker: &[String],
) -> Result<()> {
    if machines_on_worker.is_empty() {
        return Ok(());
    }
    let listed = format_machine_list(machines_on_worker);
    if let Some(target) = members
        .iter()
        .find(|member| member_name_and_kind(member) == Some((name, MemberKind::Worker)))
        && target.health() == Health::Dead
    {
        bail!(
            "cannot drain dead worker '{name}': {} machine(s) ({listed}) are still placed on it; bring the worker back online or stop/remove those machines first",
            machines_on_worker.len()
        );
    }

    let other_available = members.iter().any(|member| {
        member_name_and_kind(member).is_some_and(|(other, kind)| {
            kind == MemberKind::Worker && other != name && is_worker_available_for_placement(member)
        })
    });
    if !other_available {
        let (done, instead) = match why {
            DrainFor::Update => (
                "updated",
                "Stop or hibernate those machines first (vx machine stop, vx machine hibernate), run virtax-install up again, and start or wake them once it is done; or add a worker to cluster.toml for them to move to",
            ),
            DrainFor::Removal => (
                "removed",
                "Stop or hibernate those machines first (vx machine stop, vx machine hibernate) and run virtax-install up again, or keep the worker in cluster.toml",
            ),
        };
        bail!(
            "worker '{name}' cannot be {done}: it has {} machine(s) on it ({listed}), and no other worker is serving, alive and taking machines, so its drain could never finish. {instead}.",
            machines_on_worker.len()
        );
    }
    Ok(())
}

/// The refusal of a run that would change the cluster's only worker while it runs machines: `name` has to be
/// drained (`changes`), holds `machines`, and no other member is a worker serving, alive and taking machines. A run
/// that changes nothing of the worker is never refused, whatever runs there.
pub fn nowhere_to_move(
    name: &str,
    changes: bool,
    members: &[Member],
    machines: &[String],
) -> Option<crate::failure::Failure> {
    let elsewhere = members.iter().any(|member| {
        member_name_and_kind(member).is_some_and(|(other, _)| other != name)
            && is_worker_available_for_placement(member)
    });
    match changes && !machines.is_empty() && !elsewhere {
        true => Some(crate::failure::Failure::NowhereToMove {
            worker: name.to_owned(),
            machines: machines.len(),
        }),
        false => None,
    }
}

fn format_machine_list(ids: &[String]) -> String {
    const LIMIT: usize = 5;
    if ids.len() <= LIMIT {
        ids.join(", ")
    } else {
        format!("{}, +{} more", ids[..LIMIT].join(", "), ids.len() - LIMIT)
    }
}

/// How long a join refused because the node has not yet said which rules
/// its build applies is asked again, and how often.
#[derive(Debug, Clone, Copy)]
pub struct Asking {
    pub every: Duration,
    pub at_most: Duration,
}

const APPLIES_SAID: Asking = Asking {
    every: Duration::from_millis(1500),
    at_most: Duration::from_secs(60),
};

/// Asks `ask` to join `name` until it is let in. A refusal because the
/// cluster cannot yet tell that the node's build applies its rules is asked
/// again, as `asking` says: a node that has just started says which rules it
/// applies a moment after its port opens. Any other refusal ends it at once.
pub async fn joined_once_rules_said<Ask, Asked>(
    name: &str,
    kind: MemberKind,
    asking: Asking,
    mut ask: Ask,
) -> Result<bool>
where
    Ask: FnMut() -> Asked,
    Asked: Future<Output = Result<Result<(), Status>>>,
{
    let (kind, unit) = match kind {
        MemberKind::Worker => ("worker", "virtax-worker.service"),
        MemberKind::Ingress => ("ingress", "virtax-ingress.service"),
    };
    let began = Instant::now();
    let mut said = false;
    loop {
        match ask().await? {
            Ok(()) => return Ok(true),
            Err(status) if status.code() == Code::AlreadyExists => return Ok(false),
            Err(status) if cannot_follow(&status) && began.elapsed() < asking.at_most => {
                if !said {
                    println!("  waiting for {kind} '{name}' to say which rules its build applies");
                    said = true;
                }
                tokio::time::sleep(asking.every).await;
            }
            Err(status) if cannot_follow(&status) => bail!(
                "Cluster/Join failed for '{name}': {status}. It was asked again for {}s and the {kind} never said which rules its build applies. Run virtax-install up again; if it is refused again, check that {unit} runs on {kind} '{name}' (journalctl -u {unit})",
                asking.at_most.as_secs()
            ),
            Err(status) => bail!("Cluster/Join failed for '{name}': {status}"),
        }
    }
}

/// Whether `status` is the cluster's refusal of a node whose build it cannot
/// tell applies the rules it has agreed to.
pub fn cannot_follow(status: &Status) -> bool {
    status.code() == Code::FailedPrecondition
        && detail_name(status).as_deref() == Some(virtax_cluster::proto::CannotFollow::NAME)
}

#[derive(Clone, PartialEq, prost::Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(message, repeated, tag = "3")]
    details: Vec<Any>,
}

fn detail_name(status: &Status) -> Option<String> {
    let decoded = <RpcStatus as prost::Message>::decode(status.details()).ok()?;
    decoded
        .details
        .into_iter()
        .next()?
        .type_url
        .strip_prefix("type.googleapis.com/")
        .map(str::to_owned)
}

pub struct ControlSession {
    leader_name: String,
    tunnel: Tunnel,
    api_key: String,
    /// The rules the release's build applies, as its manifest says them:
    /// what a node joins as applying, so that the cluster need not wait to
    /// hear it from the node.
    applies: Option<crate::failure::Applies>,
}

impl ControlSession {
    pub async fn connect_leader(controls: &[ControlNode], api_key: &str) -> Result<Self> {
        let first = controls
            .first()
            .context("cluster has no control nodes to connect to")?;
        let tunnel = Tunnel::open(&first.ssh, &first.at, virtax_control_api::PORT).await?;

        let leader_name = wait_for_leader(tunnel.local_port(), api_key).await?;
        if leader_name == first.name {
            return Ok(Self {
                leader_name,
                tunnel,
                api_key: api_key.to_owned(),
                applies: None,
            });
        }

        tunnel.close().await;
        let leader = controls
            .iter()
            .find(|node| node.name == leader_name)
            .with_context(|| {
                format!("cluster reported leader '{leader_name}', which is not in cluster.toml")
            })?;
        let leader_tunnel = Tunnel::open(&leader.ssh, &leader.at, virtax_control_api::PORT).await?;
        Ok(Self {
            leader_name,
            tunnel: leader_tunnel,
            api_key: api_key.to_owned(),
            applies: None,
        })
    }

    /// This session, joining nodes as applying `applies`, the release's.
    pub fn applying(mut self, applies: Option<crate::failure::Applies>) -> Self {
        self.applies = applies;
        self
    }

    pub fn leader_name(&self) -> &str {
        &self.leader_name
    }

    pub async fn nodes(&self) -> Result<NodesAnswer> {
        nodes_on_port(self.tunnel.local_port(), &self.api_key).await
    }

    pub async fn join_worker(&self, name: &str, at: &str, claims: bool) -> Result<bool> {
        self.join(
            name,
            MemberKind::Worker,
            claims,
            Learner {
                kind: Some(learner::Kind::Worker(Worker {
                    name: name.to_owned(),
                    at: at.to_owned(),
                })),
            },
        )
        .await
    }

    pub async fn join_ingress(&self, name: &str, at: &str, claims: bool) -> Result<bool> {
        self.join(
            name,
            MemberKind::Ingress,
            claims,
            Learner {
                kind: Some(learner::Kind::Ingress(Ingress {
                    name: name.to_owned(),
                    at: at.to_owned(),
                })),
            },
        )
        .await
    }

    /// Joins `name`; it claims the release's rules for the node only when
    /// `claims`, the release its host runs read as the manifest's, and
    /// otherwise lets the node say them, asked again while it has not.
    async fn join(
        &self,
        name: &str,
        kind: MemberKind,
        claims: bool,
        learner: Learner,
    ) -> Result<bool> {
        let current = self.nodes().await?;
        let already_joined = current.members.iter().any(|member| {
            member_name_and_kind(member).is_some_and(|(existing, _)| existing == name)
        });
        if already_joined {
            return Ok(false);
        }

        let port = self.tunnel.local_port();
        let api_key = self.api_key.as_str();
        let applies =
            self.applies
                .filter(|_| claims)
                .map(|applies| virtax_cluster::proto::Applies {
                    from: applies.from,
                    to: applies.to,
                });
        joined_once_rules_said(name, kind, APPLIES_SAID, || {
            let learner = learner.clone();
            async move {
                let mut client = cluster_client_on_port(port).await?;
                let request = authorized_request(
                    JoinRequest {
                        node: Some(learner),
                        applies,
                    },
                    api_key,
                )?;
                Ok(client.join(request).await.map(drop))
            }
        })
        .await
    }

    pub async fn drain_worker(&self, name: &str) -> Result<Member> {
        let mut client = cluster_client_on_port(self.tunnel.local_port()).await?;
        let request = authorized_request(
            DrainRequest {
                node: name.to_owned(),
            },
            &self.api_key,
        )?;
        let response = client
            .drain(request)
            .await
            .with_context(|| format!("Cluster/Drain failed for worker '{name}'"))?;
        Ok(response.into_inner())
    }

    pub async fn undrain_worker(&self, name: &str) -> Result<Member> {
        let mut client = cluster_client_on_port(self.tunnel.local_port()).await?;
        let request = authorized_request(
            UndrainRequest {
                node: name.to_owned(),
            },
            &self.api_key,
        )?;
        let response = client
            .undrain(request)
            .await
            .with_context(|| format!("Cluster/Undrain failed for worker '{name}'"))?;
        Ok(response.into_inner())
    }

    pub async fn leave(&self, name: &str) -> Result<bool> {
        let mut client = cluster_client_on_port(self.tunnel.local_port()).await?;
        let request = authorized_request(
            LeaveRequest {
                node: name.to_owned(),
            },
            &self.api_key,
        )?;
        match client.leave(request).await {
            Ok(_) => Ok(true),
            Err(status) if status.code() == Code::NotFound => Ok(false),
            Err(status) => bail!("Cluster/Leave failed for '{name}': {status}"),
        }
    }

    pub async fn machines_on(&self, worker: &str) -> Result<Vec<String>> {
        let mut client = machine_client_on_port(self.tunnel.local_port()).await?;
        let request = authorized_request(
            ListRequest {
                on: Some(worker.to_owned()),
                ..Default::default()
            },
            &self.api_key,
        )?;
        let answer = client
            .list(request)
            .await
            .with_context(|| format!("Machine/List failed for worker '{worker}'"))?
            .into_inner();
        let mut ids: Vec<String> = answer
            .machines
            .into_iter()
            .map(|placed| placed.id)
            .collect();
        ids.sort();
        Ok(ids)
    }

    /// Initiates drain (if not already draining/drained) and waits until `Membership::Drained`.
    pub async fn drain_and_wait(&self, name: &str, why: DrainFor, timeout: Duration) -> Result<()> {
        let nodes = self.nodes().await?;
        let member = nodes
            .members
            .iter()
            .find(|m| member_name_and_kind(m) == Some((name, MemberKind::Worker)))
            .with_context(|| format!("worker '{name}' is not a cluster member"))?;

        if member.membership() == Membership::Drained {
            return Ok(());
        }

        let machines = self.machines_on(name).await?;
        check_can_drain_worker(name, why, &nodes.members, &machines)?;

        if member.membership() != Membership::Draining {
            if machines.is_empty() {
                println!("  draining worker '{name}'...");
            } else {
                println!(
                    "  draining worker '{name}' ({} machine(s): {})...",
                    machines.len(),
                    format_machine_list(&machines)
                );
            }
            let updated = self.drain_worker(name).await?;
            if updated.membership() == Membership::Drained {
                println!("  worker '{name}' is drained");
                return Ok(());
            }
        } else {
            println!("  waiting for worker '{name}' to finish draining...");
        }

        let deadline = Instant::now() + timeout;
        let mut last_reported: Option<usize> = Some(machines.len());
        let mut last_log = Instant::now();

        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;

            let current = self.nodes().await?;
            let Some(member) = current
                .members
                .iter()
                .find(|m| member_name_and_kind(m) == Some((name, MemberKind::Worker)))
            else {
                bail!("worker '{name}' disappeared from cluster while draining");
            };

            if member.membership() == Membership::Drained {
                println!("  worker '{name}' is drained");
                return Ok(());
            }

            let remaining = self.machines_on(name).await?;
            if member.health() == Health::Dead && !remaining.is_empty() {
                bail!(
                    "worker '{name}' became dead while draining with {} machine(s) remaining ({})",
                    remaining.len(),
                    format_machine_list(&remaining)
                );
            }

            if last_reported != Some(remaining.len())
                || last_log.elapsed() >= Duration::from_secs(30)
            {
                if remaining.is_empty() {
                    println!("  waiting for worker '{name}' drain state to settle...");
                } else {
                    println!(
                        "  draining worker '{name}': {} machine(s) remaining ({})",
                        remaining.len(),
                        format_machine_list(&remaining)
                    );
                }
                last_reported = Some(remaining.len());
                last_log = Instant::now();
            }

            if Instant::now() >= deadline {
                bail!(
                    "timed out after {}s waiting for worker '{name}' to drain ({} machine(s) remaining: {}); worker remains in draining state (run 'vx node undrain {name}' to restore placement)",
                    timeout.as_secs(),
                    remaining.len(),
                    format_machine_list(&remaining)
                );
            }
        }
    }

    /// Waits until `name` is registered, `Health::Alive`, and has reported capacity (`cpus`).
    pub async fn wait_for_worker_ready(&self, name: &str, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let current = self.nodes().await?;
            if let Some(member) = current
                .members
                .iter()
                .find(|m| member_name_and_kind(m) == Some((name, MemberKind::Worker)))
                && member.health() == Health::Alive
                && member.cpus.is_some()
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!(
                    "timed out waiting for worker '{name}' to report healthy capacity to cluster"
                );
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Installs the license `text` in place of the cluster's: whose it is and
    /// how it stands, or the failure the cluster answered when it does not or
    /// cannot take it. The text is in no error.
    pub async fn install_license(&self, text: &str) -> Result<Result<Installed, Failure>> {
        let channel = channel_on_port(self.tunnel.local_port()).await?;
        let mut client = LicenseClient::new(channel);
        let request = authorized_request(
            InstallRequest {
                text: text.to_owned(),
            },
            &self.api_key,
        )?;
        match client.install(request).await {
            Ok(seen) => installed(&seen.into_inner()).map(Ok),
            Err(status) => match refusal(&status) {
                Some(failure) => Ok(Err(failure)),
                None => bail!(
                    "License/Install failed: {} ({:?})",
                    status.message(),
                    status.code()
                ),
            },
        }
    }

    pub async fn close(self) {
        self.tunnel.close().await;
    }
}

/// How long a control node is given to answer which rules the cluster has
/// agreed.
const RULES_PATIENCE: Duration = Duration::from_secs(15);

/// The rules the cluster has agreed, as the control node `node` answers its
/// version call; an error when it cannot be asked. Any control node will
/// do: the rules are never lowered, so a node behind the others answers
/// older rules, never newer ones.
pub async fn agreed_rules(node: &ControlNode, api_key: &str) -> Result<u32> {
    let tunnel = Tunnel::open(&node.ssh, &node.at, virtax_control_api::PORT).await?;
    let asked = async {
        let mut client = cluster_client_on_port(tunnel.local_port()).await?;
        let request = authorized_request(VersionRequest {}, api_key)?;
        let answer = tokio::time::timeout(RULES_PATIENCE, client.version(request))
            .await
            .context("no answer in time")?
            .context("Cluster/Version RPC failed")?;
        Ok::<u32, anyhow::Error>(answer.into_inner().rules)
    }
    .await;
    tunnel.close().await;
    asked
}

async fn wait_for_leader(local_port: u16, api_key: &str) -> Result<String> {
    for _ in 0..60 {
        if let Ok(answer) = nodes_on_port(local_port, api_key).await
            && let Some(leader) = answer.leader
            && !leader.is_empty()
        {
            return Ok(leader);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    bail!("timed out waiting for control plane leader election")
}

async fn nodes_on_port(local_port: u16, api_key: &str) -> Result<NodesAnswer> {
    let mut client = cluster_client_on_port(local_port).await?;
    let request = authorized_request(NodesRequest {}, api_key)?;
    let response = client
        .nodes(request)
        .await
        .context("Cluster/Nodes RPC failed")?;
    Ok(response.into_inner())
}

async fn channel_on_port(local_port: u16) -> Result<Channel> {
    let uri = format!("http://127.0.0.1:{local_port}");
    Endpoint::from_shared(uri)?
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(30))
        .connect()
        .await
        .with_context(|| {
            format!("failed to connect to tunneled control API on 127.0.0.1:{local_port}")
        })
}

async fn cluster_client_on_port(local_port: u16) -> Result<ClusterClient<Channel>> {
    Ok(ClusterClient::new(channel_on_port(local_port).await?))
}

async fn machine_client_on_port(local_port: u16) -> Result<MachineClient<Channel>> {
    Ok(MachineClient::new(channel_on_port(local_port).await?))
}

fn authorized_request<T>(message: T, api_key: &str) -> Result<Request<T>> {
    let mut request = Request::new(message);
    let value: MetadataValue<_> = format!("Bearer {api_key}")
        .parse()
        .context("invalid authorization header value for API key")?;
    request.metadata_mut().insert("authorization", value);
    Ok(request)
}

/// A license the cluster took: whom it was given to, and how it stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Installed {
    pub licensee: String,
    pub state: &'static str,
}

pub fn installed(seen: &LicenseSeen) -> Result<Installed> {
    use license_seen::State;
    let (held, state) = match seen.state.as_ref() {
        Some(State::Valid(held)) => (held, "valid"),
        Some(State::ExpiringSoon(held)) => (held, "expiring-soon"),
        Some(State::Grace(held)) => (held, "grace"),
        Some(State::Expired(held)) => (held, "expired"),
        Some(State::None(_) | State::Rejected(_)) | None => {
            bail!("the cluster answered the license it took with none that stands")
        }
    };
    let licensee = held
        .license
        .as_ref()
        .map(|license| license.licensee.clone())
        .unwrap_or_default();
    Ok(Installed { licensee, state })
}

/// The failure a refusal of a license names, read from its detail: the
/// text not taken, or rules not agreed.
pub fn refusal(status: &tonic::Status) -> Option<Failure> {
    use prost::Message;
    #[derive(Clone, PartialEq, Message)]
    struct Any {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<Any>,
    }
    let detail = RpcStatus::decode(status.details())
        .ok()?
        .details
        .into_iter()
        .next()?;
    let name = detail.type_url.rsplit('/').next()?;
    match name {
        "virtax.control.license.NotTaken" => {
            let not_taken =
                virtax_control_api::license::NotTaken::decode(detail.value.as_slice()).ok()?;
            Some(Failure::NotTaken {
                why: rejection(not_taken.why()),
            })
        }
        "virtax.control.machine.RulesNotAgreed" => {
            let not_agreed =
                virtax_control_api::machine::RulesNotAgreed::decode(detail.value.as_slice())
                    .ok()?;
            Some(Failure::RulesNotAgreed {
                needs: not_agreed.needs,
                agreed: not_agreed.agreed,
                waits_for: not_agreed.waits_for,
            })
        }
        _ => None,
    }
}

const fn rejection(why: virtax_control_api::license::Rejection) -> virtax_license::Rejection {
    use virtax_control_api::license::Rejection as Wire;
    use virtax_license::Rejection;
    match why {
        Wire::NotALicense => Rejection::NotALicense,
        Wire::NewerFormat => Rejection::NewerFormat,
        Wire::UnknownKey => Rejection::UnknownKey,
        Wire::BadSignature => Rejection::BadSignature,
        Wire::OtherCluster => Rejection::OtherCluster,
        Wire::UnboundEvaluation => Rejection::UnboundEvaluation,
        Wire::BadDates => Rejection::BadDates,
    }
}
