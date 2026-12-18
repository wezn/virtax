use clap::{Args, Subcommand, ValueEnum};
use virtax_cluster_proto::{self as model, Health, Membership, Placement, learner, overcommit};
use virtax_control_api::cluster::{self as api, event::What};
use virtax_machine::proto::Phase;

use crate::Ran;
use crate::completion::{self, Thing};
use crate::cx::Cx;
use crate::json;
use crate::out::{Item, Shown, Table, View};
use crate::shown;

pub const INTERRUPTED: u8 = 130;

/// How long `vx cluster events`, `vx cluster leader` and `vx machine logs --follow` wait before they follow again,
/// when the stream breaks or a control node ends it.
pub const FOLLOW_AGAIN_AFTER: std::time::Duration = std::time::Duration::from_millis(200);

pub async fn interruptible<T>(work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        done = work => Some(done),
        _ = tokio::signal::ctrl_c() => None,
    }
}

pub fn moment(at: Option<&prost_types::Timestamp>) -> Option<jiff::Timestamp> {
    let at = at?;
    jiff::Timestamp::new(at.seconds, at.nanos).ok()
}

pub fn timestamp(at: jiff::Timestamp) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: at.as_second(),
        nanos: at.subsec_nanosecond(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Control,
    Ingress,
    Worker,
}

impl Kind {
    fn word(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Ingress => "ingress",
            Self::Worker => "worker",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Joins {
    #[value(help = "runs the machines")]
    Worker,
    #[value(help = "where the outside reaches virtax")]
    Ingress,
}

struct Row {
    name: String,
    kind: Kind,
    at: String,
    membership: Option<&'static str>,
    placement: Option<&'static str>,
    health: Option<&'static str>,
    build: Option<String>,
    applies: Option<model::Applies>,
    cpus: Option<u32>,
    memory: Option<u64>,
    memory_in_use: Option<u64>,
    memory_reclaimable: Option<u64>,
    memory_given: Option<u64>,
    pool: Option<u64>,
    pool_free: Option<u64>,
    disk: Option<u64>,
    disk_used: Option<u64>,
    disk_unpushed: Option<u64>,
    disk_cached: Option<u64>,
    held: Option<String>,
    memory_put_away: Option<u64>,
    put_away_room: Option<u64>,
    overcommit: Option<String>,
    endpoint: Option<model::EndpointSeen>,
}

fn membership(member: &model::Member) -> Option<&'static str> {
    match Membership::try_from(member.membership).ok()? {
        Membership::Serving => Some("serving"),
        Membership::Draining => Some("draining"),
        Membership::Drained => Some("drained"),
    }
}

fn placement(member: &model::Member) -> Option<&'static str> {
    match Placement::try_from(member.placement?).ok()? {
        Placement::Included => Some("included"),
        Placement::Excluded => Some("excluded"),
    }
}

fn health(member: &model::Member) -> Option<&'static str> {
    match Health::try_from(member.health).ok()? {
        Health::Alive => Some("alive"),
        Health::Dead => Some("dead"),
    }
}

fn control_row(control: &model::Control) -> Row {
    Row {
        name: control.name.clone(),
        kind: Kind::Control,
        at: control.at.clone(),
        membership: None,
        placement: None,
        health: None,
        build: control.build.clone(),
        applies: control.applies,
        cpus: control.cpus,
        memory: control.memory_total,
        memory_in_use: None,
        memory_reclaimable: None,
        memory_given: None,
        pool: None,
        pool_free: None,
        disk: None,
        disk_used: None,
        disk_unpushed: None,
        disk_cached: None,
        held: None,
        memory_put_away: None,
        put_away_room: None,
        overcommit: None,
        endpoint: None,
    }
}

fn member_row(member: &model::Member) -> Row {
    let (kind, name, at) = match member.node.as_ref().and_then(|node| node.kind.as_ref()) {
        Some(learner::Kind::Worker(worker)) => {
            (Kind::Worker, worker.name.clone(), worker.at.clone())
        }
        Some(learner::Kind::Ingress(ingress)) => {
            (Kind::Ingress, ingress.name.clone(), ingress.at.clone())
        }
        None => (Kind::Worker, String::new(), String::new()),
    };
    Row {
        name,
        kind,
        at,
        membership: membership(member),
        placement: placement(member),
        health: health(member),
        build: member.build.clone(),
        applies: member.applies,
        cpus: member.cpus,
        memory: member.memory_total,
        memory_in_use: member.memory_in_use.filter(|_| kind == Kind::Worker),
        memory_reclaimable: member.memory_reclaimable.filter(|_| kind == Kind::Worker),
        memory_given: member.memory_given.filter(|_| kind == Kind::Worker),
        pool: member.pool.filter(|_| kind == Kind::Worker),
        pool_free: member.pool_free.filter(|_| kind == Kind::Worker),
        disk: member.disk.filter(|_| kind == Kind::Worker),
        disk_used: member.disk_used.filter(|_| kind == Kind::Worker),
        disk_unpushed: member.disk_unpushed.filter(|_| kind == Kind::Worker),
        disk_cached: member.disk_cached.filter(|_| kind == Kind::Worker),
        held: member.held.clone(),
        memory_put_away: member.memory_put_away.filter(|_| kind == Kind::Worker),
        put_away_room: member.put_away_room.filter(|_| kind == Kind::Worker),
        overcommit: overcommit(member).filter(|_| kind == Kind::Worker),
        endpoint: member.endpoint.clone().filter(|_| kind == Kind::Worker),
    }
}

/// Each link of a worker's endpoint with whether its session is up, as in
/// ens6f0np0 up, ens6f1np1 down.
fn links(endpoint: &model::EndpointSeen) -> String {
    endpoint
        .links
        .iter()
        .map(|one| format!("{} {}", one.link, if one.up { "up" } else { "down" }))
        .collect::<Vec<_>>()
        .join(", ")
}

fn overcommit(member: &model::Member) -> Option<String> {
    match member.overcommit.as_ref()?.most.as_ref()? {
        overcommit::Most::Times(times) => Some(times.to_string()),
        overcommit::Most::Disabled(true) => Some("disabled".to_owned()),
        overcommit::Most::Disabled(false) => None,
    }
}

fn rows(nodes: &api::NodesAnswer) -> Vec<Row> {
    let mut controls: Vec<Row> = nodes.controls.iter().map(control_row).collect();
    let mut members: Vec<Row> = nodes.members.iter().map(member_row).collect();
    controls.sort_by(|one, other| one.name.cmp(&other.name));
    members.sort_by(|one, other| one.name.cmp(&other.name));
    controls.extend(members);
    controls
}

fn shown(word: Option<&'static str>) -> Shown {
    word.map_or(Shown::None, Shown::from)
}

fn build(node: &Row) -> Shown {
    node.build.as_deref().map_or(Shown::None, Shown::from)
}

/// Nothing when the node has not said what it applies; the one number when
/// it applies the same rules as oldest and newest; otherwise the oldest, a
/// dash and the newest, as in 3-4.
fn rules(applies: Option<model::Applies>) -> Shown {
    match applies {
        None => Shown::None,
        Some(applies) if applies.from == applies.to => applies.to.to_string().into(),
        Some(applies) => format!("{}-{}", applies.from, applies.to).into(),
    }
}

fn node_table(nodes: &[Row]) -> View {
    View::Table(Table {
        headings: vec![
            "NAME",
            "KIND",
            "ADDRESS",
            "MEMBERSHIP",
            "PLACEMENT",
            "HEALTH",
            "BUILD",
            "RULES",
        ],
        rows: nodes
            .iter()
            .map(|node| {
                vec![
                    node.name.as_str().into(),
                    node.kind.word().into(),
                    node.at.as_str().into(),
                    shown(node.membership),
                    shown(node.placement),
                    shown(node.health),
                    build(node),
                    rules(node.applies),
                ]
            })
            .collect(),
        empty: "No nodes.",
    })
}

fn node_item(node: &Row) -> View {
    View::Item(Item {
        fields: vec![
            ("Name", node.name.as_str().into()),
            ("Kind", node.kind.word().into()),
            ("Address", node.at.as_str().into()),
            ("Membership", shown(node.membership)),
            ("Placement", shown(node.placement)),
            ("Health", shown(node.health)),
            ("Held up by", node.held.clone().into()),
            ("Processors", node.cpus.map(|cpus| cpus.to_string()).into()),
            ("Memory", node.memory.map(shown::bytes).into()),
            ("Memory in use", node.memory_in_use.map(shown::bytes).into()),
            (
                "Memory reclaimable",
                node.memory_reclaimable.map(shown::bytes).into(),
            ),
            ("Memory given", node.memory_given.map(shown::bytes).into()),
            ("Pool", node.pool.map(shown::bytes).into()),
            ("Pool free", node.pool_free.map(shown::bytes).into()),
            ("Disk", node.disk.map(shown::bytes).into()),
            ("Disk used", node.disk_used.map(shown::bytes).into()),
            (
                "Not in the pool yet",
                node.disk_unpushed.map(shown::bytes).into(),
            ),
            (
                "Cached from the pool",
                node.disk_cached.map(shown::bytes).into(),
            ),
            (
                "Memory put away",
                node.memory_put_away.map(shown::bytes).into(),
            ),
            (
                "Room to put away",
                node.put_away_room.map(shown::bytes).into(),
            ),
            ("Overcommit", node.overcommit.clone().into()),
            (
                "Fabric endpoint",
                node.endpoint
                    .as_ref()
                    .map(|endpoint| endpoint.endpoint.clone())
                    .into(),
            ),
            (
                "AS number",
                node.endpoint
                    .as_ref()
                    .map(|endpoint| endpoint.r#as.to_string())
                    .into(),
            ),
            ("Fabric links", node.endpoint.as_ref().map(links).into()),
            ("Build", build(node)),
            ("Applies rules", rules(node.applies)),
        ],
    })
}

fn joined(member: &Row) -> View {
    let what = match member.kind {
        Kind::Worker => "Worker",
        Kind::Ingress | Kind::Control => "Ingress node",
    };
    View::Text(format!("{what} {} joined the cluster.", member.name))
}

#[derive(Args)]
pub struct NodeList {}

#[derive(Args)]
pub struct NodeJoin {
    #[arg(help = "the node's name, as its configuration has it")]
    name: String,
    #[arg(value_enum, help = "worker or ingress")]
    kind: Joins,
    #[arg(help = "where the control nodes reach it: a host name or an IP address, with no port")]
    at: String,
}

#[derive(Args)]
pub struct NodeName {
    #[arg(help = "the node", add = completion::thing(Thing::Node))]
    name: String,
}

#[derive(Args)]
pub struct WorkerName {
    #[arg(help = "the worker", add = completion::thing(Thing::Node))]
    name: String,
}

#[derive(Subcommand)]
pub enum Node {
    #[command(about = "List the cluster's nodes")]
    List(NodeList),
    #[command(about = "Make a worker or an ingress node a member of the cluster")]
    Join(NodeJoin),
    #[command(about = "Show one node")]
    Get(NodeName),
    #[command(about = "Have a draining or drained worker serve again")]
    Undrain(WorkerName),
    #[command(about = "Move every machine off a worker and give it no new ones")]
    Drain(WorkerName),
    #[command(about = "Stop placing machines on a worker; those it has stay")]
    Exclude(WorkerName),
    #[command(about = "Place machines on a worker again")]
    Include(WorkerName),
    #[command(about = "Take a drained worker or an ingress node out of the cluster")]
    Leave(NodeName),
}

const MEMBER: &str = "virtax.cluster.Member";

impl Node {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let out = cx.out;
        let control = &mut cx.control().await?.cluster;
        let (member, says): (model::Member, fn(&Row) -> String) = match self {
            Self::List(_) => {
                let nodes = control.nodes(api::NodesRequest {}).await?.into_inner();
                out.answer(
                    json::of(&nodes, "virtax.control.cluster.NodesAnswer"),
                    node_table(&rows(&nodes)),
                );
                return Ok(0);
            }
            Self::Get(command) => {
                let request = api::NodeRequest { node: command.name };
                let answer = control.node(request).await?.into_inner();
                let row = match &answer.node {
                    Some(api::node_answer::Node::Control(node)) => control_row(node),
                    Some(api::node_answer::Node::Member(node)) => member_row(node),
                    None => {
                        return Err(crate::failure::Failure::unavailable(
                            "the API answered no node",
                        ));
                    }
                };
                out.answer(
                    json::of(&answer, "virtax.control.cluster.NodeAnswer"),
                    node_item(&row),
                );
                return Ok(0);
            }
            Self::Leave(command) => {
                let request = api::LeaveRequest { node: command.name };
                let answer = control.leave(request).await?.into_inner();
                out.answer(
                    json::of(&answer, "virtax.control.cluster.LeaveAnswer"),
                    View::Text(format!("Node {} left the cluster.", answer.left)),
                );
                return Ok(0);
            }
            Self::Join(command) => {
                let kind = match command.kind {
                    Joins::Worker => learner::Kind::Worker(model::Worker {
                        name: command.name,
                        at: command.at,
                    }),
                    Joins::Ingress => learner::Kind::Ingress(model::Ingress {
                        name: command.name,
                        at: command.at,
                    }),
                };
                let request = api::JoinRequest {
                    node: Some(model::Learner { kind: Some(kind) }),
                    applies: None,
                };
                let member = control.join(request).await?.into_inner();
                let row = member_row(&member);
                out.answer(json::of(&member, MEMBER), joined(&row));
                return Ok(0);
            }
            Self::Undrain(command) => {
                let request = api::UndrainRequest { node: command.name };
                let says = |row: &Row| format!("Worker {} serves again.", row.name);
                (control.undrain(request).await?.into_inner(), says)
            }
            Self::Drain(command) => {
                let request = api::DrainRequest { node: command.name };
                let says = |row: &Row| format!("Worker {} is draining.", row.name);
                (control.drain(request).await?.into_inner(), says)
            }
            Self::Exclude(command) => {
                let request = api::ExcludeRequest { node: command.name };
                let says = |row: &Row| format!("No new machine goes on worker {}.", row.name);
                (control.exclude(request).await?.into_inner(), says)
            }
            Self::Include(command) => {
                let request = api::IncludeRequest { node: command.name };
                let says = |row: &Row| format!("Worker {} takes machines again.", row.name);
                (control.include(request).await?.into_inner(), says)
            }
        };
        out.answer(
            json::of(&member, MEMBER),
            View::Text(says(&member_row(&member))),
        );
        Ok(0)
    }
}

fn phase(phase: i32) -> &'static str {
    match Phase::try_from(phase) {
        Ok(Phase::Stopped) => "stopped",
        Ok(Phase::Running) => "running",
        Ok(Phase::Paused) => "paused",
        Ok(Phase::Hibernated) => "hibernated",
        Err(_) => "",
    }
}

fn what(event: &What) -> &'static str {
    match event {
        What::MachineCreated(_) => "machine-created",
        What::MachineRemoved(_) => "machine-removed",
        What::MachinePhase(_) => "machine-phase",
        What::MachineMoved(_) => "machine-moved",
        What::DiskCreated(_) => "disk-created",
        What::DiskReady(_) => "disk-ready",
        What::DiskRemoved(_) => "disk-removed",
        What::PointCaptured(_) => "point-captured",
        What::PointReady(_) => "point-ready",
        What::PointFailed(_) => "point-failed",
        What::PointRemoved(_) => "point-removed",
        What::NetworkCreated(_) => "network-created",
        What::NetworkRemoved(_) => "network-removed",
        What::NodeJoined(_) => "node-joined",
        What::NodeLeft(_) => "node-left",
        What::NodeMembership(_) => "node-membership",
        What::NodeHealth(_) => "node-health",
        What::NodePlacement(_) => "node-placement",
        What::LeaderElected(_) => "leader-elected",
        What::Changed(_) => "changed",
        What::MachineCalledOff(_) => "machine-called-off",
    }
}

fn told(event: &What) -> String {
    let about = match event {
        What::MachinePhase(moved) => {
            return format!(
                "{} {} → {}",
                moved.machine,
                phase(moved.from),
                phase(moved.to)
            );
        }
        What::MachineMoved(moved) => {
            return format!("{} {} → {}", moved.machine, moved.from, moved.to);
        }
        What::MachineCalledOff(off) => {
            let doing = match off.doing() {
                api::machine_called_off::Doing::Move => "move",
                api::machine_called_off::Doing::Hibernation => "hibernation",
                api::machine_called_off::Doing::Start => "start",
            };
            return format!("{} {doing} called off: {}", off.machine, off.why);
        }
        What::PointFailed(failed) => {
            return format!(
                "{} of {} could not be kept: {}",
                failed.point, failed.of, failed.why
            );
        }
        What::MachineCreated(event) => &event.machine,
        What::MachineRemoved(event) => &event.machine,
        What::DiskCreated(event) => &event.disk,
        What::DiskReady(event) => &event.disk,
        What::DiskRemoved(event) => &event.disk,
        What::PointCaptured(event) => &event.point,
        What::PointReady(event) => &event.point,
        What::PointRemoved(event) => &event.point,
        What::NetworkCreated(event) => &event.network,
        What::NetworkRemoved(event) => &event.network,
        What::NodeJoined(event) => &event.node,
        What::NodeLeft(event) => &event.node,
        What::NodeMembership(event) => &event.node,
        What::NodeHealth(event) => &event.node,
        What::NodePlacement(event) => &event.node,
        What::LeaderElected(event) => &event.node,
        What::Changed(event) => &event.id,
    };
    about.clone()
}

fn event_row(event: &api::Event) -> View {
    let time = moment(event.time.as_ref())
        .map(shown::when)
        .unwrap_or_default();
    let (what, told) = event
        .what
        .as_ref()
        .map(|event| (what(event), told(event)))
        .unwrap_or_default();
    View::Row(vec![time, event.at.to_string(), what.to_owned(), told])
}

#[derive(Args)]
pub struct ClusterLeader {}

#[derive(Args)]
pub struct ClusterEvents {
    #[arg(
        long,
        help = "start after this place in the cluster's history, to see what happened since; from now on, unless given"
    )]
    after: Option<u64>,
    #[arg(
        long,
        help = "only what is about this machine",
        add = completion::thing(Thing::Machine)
    )]
    machine: Option<String>,
    #[arg(
        long,
        help = "only what is about this node",
        add = completion::thing(Thing::Node)
    )]
    node: Option<String>,
}

#[derive(Args)]
pub struct ClusterVersion {}

#[derive(Args)]
pub struct ClusterPool {}

#[derive(Args)]
pub struct ClusterTotals {}

fn totals(all: &api::Totals) -> View {
    View::Item(Item {
        fields: vec![
            ("Workers", all.workers.to_string().into()),
            ("Machines", all.machines.to_string().into()),
            ("Processors", all.cpus.to_string().into()),
            (
                "Memory",
                format!(
                    "{} of {} in use",
                    shown::bytes(all.memory_used),
                    shown::bytes(all.memory)
                )
                .into(),
            ),
            (
                "Pool",
                format!(
                    "{} of {} in use",
                    shown::bytes(all.pool_used),
                    shown::bytes(all.pool)
                )
                .into(),
            ),
        ],
    })
}

fn pool(answer: &api::PoolAnswer) -> View {
    let table = View::Table(Table {
        headings: vec!["VOLUME", "SIZE", "USED", "HANDED", "FREE", "WORKERS"],
        rows: answer
            .volumes
            .iter()
            .map(|volume| {
                let workers = volume
                    .by
                    .iter()
                    .map(|one| {
                        format!(
                            "{} {} of {}",
                            one.node,
                            shown::bytes(one.used),
                            shown::bytes(one.handed)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                vec![
                    volume.volume.as_str().into(),
                    shown::bytes(volume.size).into(),
                    shown::bytes(volume.used).into(),
                    shown::bytes(volume.handed).into(),
                    shown::bytes(volume.size.saturating_sub(volume.used)).into(),
                    workers.into(),
                ]
            })
            .collect(),
        empty: "The pool has no volumes.",
    });
    View::Column(vec![
        table,
        View::Text(format!(
            "Kept for new disks, points and memory: {}.",
            shown::bytes(answer.reserve)
        )),
    ])
}

fn version(answer: &api::VersionAnswer) -> View {
    let mut lines = vec![View::Text(format!(
        "The cluster runs build {}.",
        answer.build
    ))];
    if !answer.differing.is_empty() {
        lines.push(View::Text(format!(
            "These nodes run another build: {}.",
            answer.differing.join(", ")
        )));
    }
    lines.push(View::Text(format!(
        "It applies changes by rules {}.",
        answer.rules.max(1)
    )));
    if let Some(raise) = &answer.raise
        && let Some(due) = &raise.due
    {
        let due = jiff::Timestamp::new(due.seconds, due.nanos.max(0))
            .map(shown::when)
            .unwrap_or_default();
        lines.push(View::Text(format!(
            "Every node can apply rules {}. They are raised at {due}, and from then on no node can be given a build that applies only rules {}.",
            raise.to,
            answer.rules.max(1)
        )));
    }
    if let Some(raise) = &answer.raise
        && raise.due.is_none()
        && raise.waits_for.is_empty()
    {
        lines.push(View::Text(format!(
            "Every node can apply rules {}. They are raised once the leader's wait is over; the leader could not be asked.",
            raise.to
        )));
    }
    if let Some(raise) = answer
        .raise
        .as_ref()
        .filter(|raise| !raise.waits_for.is_empty())
    {
        let waiting: Vec<String> = raise
            .waits_for
            .iter()
            .map(|one| match one.applies {
                Some(applies) => format!("{}, which applies up to {}", one.node, applies.to),
                None => format!("{}, which has not said what it applies", one.node),
            })
            .collect();
        lines.push(View::Text(format!(
            "A raise to rules {} waits for: {}.",
            raise.to,
            waiting.join("; ")
        )));
    }
    View::Column(lines)
}

#[derive(Subcommand)]
pub enum Cluster {
    #[command(about = "Show which build of virtax the cluster runs")]
    Version(ClusterVersion),
    #[command(about = "Show what the cluster as a whole has and uses")]
    Totals(ClusterTotals),
    #[command(
        about = "Show the storage pool: each volume, how much of it is used and handed to which worker"
    )]
    Pool(ClusterPool),
    #[command(about = "Show which control node leads, and each new leader as it is elected")]
    Leader(ClusterLeader),
    #[command(about = "Show what happens in the cluster, as it happens")]
    Events(ClusterEvents),
}

impl Cluster {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let out = cx.out;
        let control = &mut cx.control().await?.cluster;
        let streamed = async {
            match self {
                Self::Version(_) => {
                    let answer = control.version(api::VersionRequest {}).await?.into_inner();
                    out.item(
                        json::of(&answer, "virtax.control.cluster.VersionAnswer"),
                        version(&answer),
                    );
                }
                Self::Totals(_) => {
                    let answer = control.totals(api::TotalsRequest {}).await?.into_inner();
                    out.item(
                        json::of(&answer, "virtax.control.cluster.Totals"),
                        totals(&answer),
                    );
                }
                Self::Pool(_) => {
                    let answer = control.pool(api::PoolRequest {}).await?.into_inner();
                    out.item(
                        json::of(&answer, "virtax.control.cluster.PoolAnswer"),
                        pool(&answer),
                    );
                }
                Self::Leader(_) => loop {
                    let mut leaders = control
                        .leadership(api::LeadershipRequest {})
                        .await?
                        .into_inner();
                    while let Ok(Some(now)) = leaders.message().await {
                        let leader = now.leader.clone().unwrap_or_default();
                        out.item(
                            json::of(&now, "virtax.control.cluster.LeadershipAnswer"),
                            View::Text(format!("{} ({}) leads.", leader.name, leader.at)),
                        );
                    }
                    tokio::time::sleep(FOLLOW_AGAIN_AFTER).await;
                },
                Self::Events(command) => {
                    let mut after = command.after;
                    loop {
                        let request = api::EventsRequest {
                            after,
                            follow: None,
                            machine: command.machine.clone(),
                            node: command.node.clone(),
                        };
                        let mut events = control.events(request).await?.into_inner();
                        while let Ok(Some(event)) = events.message().await {
                            after = Some(event.at);
                            out.item(
                                json::of(&event, "virtax.control.cluster.Event"),
                                event_row(&event),
                            );
                        }
                        tokio::time::sleep(FOLLOW_AGAIN_AFTER).await;
                    }
                }
            }
            Ok::<u8, crate::failure::Failure>(0)
        };
        interruptible(streamed).await.unwrap_or(Ok(INTERRUPTED))
    }
}

#[cfg(test)]
mod rules_shown_tests {
    use super::*;

    #[test]
    fn rules_show_nothing_unsaid_one_number_or_oldest_dash_newest() {
        let shown = |applies| match rules(applies) {
            Shown::One(one) => one,
            other => format!("{other:?}"),
        };
        assert_eq!(shown(None), "None");
        assert_eq!(shown(Some(model::Applies { from: 3, to: 3 })), "3");
        assert_eq!(shown(Some(model::Applies { from: 3, to: 4 })), "3-4");
    }
}
