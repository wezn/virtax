#![allow(deprecated, reason = "tests build and read agreed states whole")]
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use virtax_cluster::proto::{self as cluster, change::Change, segment, stored_layer_name};
use virtax_cluster::{Common, Learner, Node, NodeAddress, NodeName, ports};

use super::{Fitted, Queue, Queued, Real};

const PATIENCE: Duration = Duration::from_secs(30);
const REPORTS: usize = 40;

/// This test process's own addresses on loopback, one prefix for all of them.
static PREFIX: std::sync::LazyLock<Ipv4Addr> =
    std::sync::LazyLock::new(virtax_program::testing::loopback);

fn at(d: u8) -> Ipv4Addr {
    let [_, b, c, _] = PREFIX.octets();
    Ipv4Addr::new(127, b, c, d)
}

/// How a forwarder passes what goes through it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Pass,
    /// Each answer held back this long.
    Slow(Duration),
    /// Nothing taken and nothing passed on, every connection held open, as a
    /// host that stops answering; it passes on again once it is told to.
    Held,
}

async fn unheld(mode: &mut watch::Receiver<Mode>) {
    drop(mode.wait_for(|mode| *mode != Mode::Held).await);
}

/// Copies connections from `from` to `to` as `mode` says.
async fn forward(from: SocketAddr, to: SocketAddr, mode: watch::Receiver<Mode>) {
    let listener = TcpListener::bind(from)
        .await
        .expect("the forwarder listens");
    loop {
        unheld(&mut mode.clone()).await;
        let mut held = mode.clone();
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((inbound, _)) = accepted else { continue };
                tokio::spawn(pipe(inbound, to, mode.clone()));
            }
            () = async { drop(held.wait_for(|mode| *mode == Mode::Held).await) } => {}
        }
    }
}

async fn pipe(inbound: TcpStream, to: SocketAddr, mode: watch::Receiver<Mode>) {
    let Ok(outbound) = TcpStream::connect(to).await else {
        return;
    };
    let (inbound_read, inbound_write) = inbound.into_split();
    let (outbound_read, outbound_write) = outbound.into_split();
    tokio::join!(
        copy(inbound_read, outbound_write, mode.clone(), false),
        copy(outbound_read, inbound_write, mode, true),
    );
}

async fn copy(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut mode: watch::Receiver<Mode>,
    answers: bool,
) {
    let mut buffer = vec![0; 64 << 10];
    loop {
        unheld(&mut mode).await;
        let read = tokio::select! {
            read = from.read(&mut buffer) => read,
            () = async { drop(mode.wait_for(|mode| *mode == Mode::Held).await) } => continue,
        };
        let Ok(read) = read.and_then(|read| match read {
            0 => Err(std::io::Error::other("closed")),
            read => Ok(read),
        }) else {
            return;
        };
        let slow = *mode.borrow();
        if let (true, Mode::Slow(held)) = (answers, slow) {
            tokio::time::sleep(held).await;
        }
        unheld(&mut mode).await;
        if to.write_all(&buffer[..read]).await.is_err() {
            return;
        }
    }
}

/// A place in the pool, `at` mebibytes in.
fn place(at: u64) -> cluster::Segment {
    cluster::Segment {
        on: String::from("pool-0"),
        at: at << 20,
        r#use: None,
    }
}

fn layer(name: &str) -> cluster::StoredLayerName {
    cluster::StoredLayerName {
        name: Some(stored_layer_name::Name::Memory(name.to_owned())),
    }
}

/// A control node, known to the cluster at its forwarders and served behind
/// them, which can be started again.
struct Up {
    cluster: Arc<virtax_cluster::Cluster>,
    serving: CancellationToken,
    replica: watch::Sender<Mode>,
    nodes: watch::Sender<Mode>,
    agreed: Arc<Mutex<Vec<(Instant, cluster::Change)>>>,
}

struct Bench {
    keep: tempfile::TempDir,
    common: Common,
    controls: Vec<Up>,
    real: Arc<Real>,
    /// The forwarder in front of the worker's replica: what reaches the
    /// worker of the cluster.
    hearing: watch::Sender<Mode>,
    stop: CancellationToken,
}

/// Where control node `n` of a bench at `first` is known, and where it is
/// served.
fn known(first: u8, n: u8) -> Ipv4Addr {
    at(first + n)
}

fn served(first: u8, n: u8) -> Ipv4Addr {
    at(first + 4 + n)
}

fn worker_at(first: u8) -> Ipv4Addr {
    at(first + 8)
}

fn worker_served(first: u8) -> Ipv4Addr {
    at(first + 9)
}

fn worker(first: u8) -> Learner {
    Learner::Worker(virtax_cluster::Worker {
        name: NodeName::from("worker-0".to_owned()),
        at: NodeAddress::from(worker_at(first).to_string()),
    })
}

async fn started(
    common: &Common,
    n: u8,
    first: u8,
    keep: &Path,
) -> (
    Arc<virtax_cluster::Cluster>,
    CancellationToken,
    Arc<Mutex<Vec<(Instant, cluster::Change)>>>,
) {
    let control = common.controls[usize::from(n)].clone();
    let cluster = Arc::new(
        virtax_cluster::Cluster::start(
            Node::Control(control.clone()),
            common.clone(),
            &keep.join(control.name.as_str()),
        )
        .await
        .expect("the control node starts"),
    );
    let serving = CancellationToken::new();
    let address = IpAddr::V4(served(first, n));
    tokio::spawn(virtax_program::serve_tcp(
        tonic::transport::Server::builder().add_service(cluster.replica()),
        SocketAddr::new(address, ports::REPLICA),
        serving.clone(),
    ));
    tokio::spawn(virtax_program::serve_tcp(
        tonic::transport::Server::builder().add_service(cluster.nodes()),
        SocketAddr::new(address, ports::NODES),
        serving.clone(),
    ));
    let agreed = Arc::new(Mutex::new(Vec::new()));
    let mut heard = cluster
        .repository()
        .subscribe()
        .expect("a copy of the state");
    let keeping = Arc::clone(&agreed);
    tokio::spawn(async move {
        while let Ok(change) = heard.recv().await {
            keeping
                .lock()
                .expect("the agreed changes are not poisoned")
                .push((Instant::now(), change.change));
        }
    });
    (cluster, serving, agreed)
}

impl Bench {
    /// `count` control nodes at `first` and the addresses after it, and a
    /// worker that learns from them.
    async fn up(first: u8, count: u8) -> Self {
        let keep = tempfile::tempdir().unwrap();
        let controls = (0..count)
            .map(|n| format!("{{ name = \"ctl-{n}\", at = \"{}\" }}", known(first, n)))
            .collect::<Vec<_>>()
            .join(", ");
        let common: Common = toml::from_str(&format!(
            "controls = [{controls}]\nkek = \"kek\"\nnode_key = \"node key\""
        ))
        .expect("the configuration reads");
        let stop = CancellationToken::new();
        let mut ups = Vec::new();
        for n in 0..count {
            let (replica, replicating) = watch::channel(Mode::Pass);
            let (nodes, proposing) = watch::channel(Mode::Pass);
            for (port, mode) in [(ports::REPLICA, replicating), (ports::NODES, proposing)] {
                tokio::spawn(forward(
                    SocketAddr::new(known(first, n).into(), port),
                    SocketAddr::new(served(first, n).into(), port),
                    mode,
                ));
            }
            let (cluster, serving, agreed) = started(&common, n, first, keep.path()).await;
            ups.push(Up {
                cluster,
                serving,
                replica,
                nodes,
                agreed,
            });
        }
        let real = Real::start(
            Node::Learner(worker(first)),
            common.clone(),
            &keep.path().join("worker-0"),
            Vec::new(),
            Fitted {
                kernel: "/kernel".into(),
                command_line: String::new(),
                firmware: None,
                inside: None,
                kek: None,
            },
        )
        .await
        .unwrap();
        let (hearing, heard) = watch::channel(Mode::Pass);
        tokio::spawn(forward(
            SocketAddr::new(worker_at(first).into(), ports::REPLICA),
            SocketAddr::new(worker_served(first).into(), ports::REPLICA),
            heard,
        ));
        tokio::spawn(virtax_program::serve_tcp(
            tonic::transport::Server::builder().add_service(real.cluster().replica()),
            SocketAddr::new(worker_served(first).into(), ports::REPLICA),
            stop.clone(),
        ));
        let bench = Self {
            keep,
            common,
            controls: ups,
            real,
            hearing,
            stop,
        };
        tokio::time::timeout(PATIENCE, async {
            loop {
                if let Some(leader) = bench.leader()
                    && leader.cluster.learns(&worker(first)).await.is_ok()
                    && bench.real.cluster().leader().is_some()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the worker learns from a leader");
        for name in ["worker-0", "worker-1"] {
            bench
                .propose(Change::Join(cluster::JoinNode {
                    name: name.to_owned(),
                    at: worker_at(first).to_string(),
                    kind: cluster::NodeKind::Worker as i32,
                    applies: Some(virtax_cluster::APPLIES),
                }))
                .await;
        }
        bench
    }

    /// Has the cluster agree `change`, as a control node proposes it.
    async fn propose(&self, change: Change) {
        let leader = &self.leader().expect("a control node leads").cluster;
        let (at, outcome) = leader
            .proposer()
            .propose(cluster::Change {
                change: Some(change),
            })
            .await
            .expect("the change is agreed");
        assert!(
            matches!(outcome, Some(virtax_cluster::apply::Outcome::Done(_))),
            "{outcome:?}"
        );
        self.real
            .cluster()
            .repository()
            .reached(at)
            .await
            .expect("the worker's view has it");
    }

    fn leader(&self) -> Option<&Up> {
        self.controls.iter().find(|up| up.cluster.is_leader())
    }

    async fn leading(&self, among: &[usize]) -> usize {
        tokio::time::timeout(PATIENCE, async {
            loop {
                if let Some(n) = among
                    .iter()
                    .copied()
                    .find(|n| self.controls[*n].cluster.is_leader())
                {
                    return n;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a control node leads")
    }

    /// Control node `n` stops, keeping its state as it does, and starts again.
    async fn start_again(&mut self, n: usize, first: u8) {
        let up = &mut self.controls[n];
        up.serving.cancel();
        up.cluster.stop().await;
        let (cluster, serving, agreed) =
            started(&self.common, n as u8, first, self.keep.path()).await;
        (up.cluster, up.serving, up.agreed) = (cluster, serving, agreed);
    }

    /// Holds `at` (mebibytes in) for another worker's layer, as the cluster
    /// agreed it.
    async fn held_by_another(&self, at: u64) {
        self.propose(Change::Reported(cluster::Reported {
            reported: Some(cluster::reported::Reported::Granted(
                cluster::reported::Granted {
                    runs: Vec::new(),
                    granted: Some(place(at)),
                    to: Some(layer("lyr_other")),
                    by: String::from("worker-1"),
                    also: Vec::new(),
                },
            )),
            ..Default::default()
        }))
        .await;
    }

    /// Has the worker report a set of grants of `places` (mebibytes in) to
    /// one layer, as its grants are reported.
    fn grants(&self, places: &[u64]) {
        let one = |at: u64| cluster::reported::Granted {
            runs: Vec::new(),
            granted: Some(place(at)),
            to: Some(layer("lyr_a")),
            by: String::from("worker-0"),
            also: Vec::new(),
        };
        let registered = places
            .iter()
            .map(|at| cluster::Change {
                change: Some(Change::Reported(cluster::Reported {
                    reported: Some(cluster::reported::Reported::Granted(one(*at))),
                    ..Default::default()
                })),
            })
            .collect();
        let set = cluster::reported::Granted {
            also: places[1..].iter().map(|at| place(*at)).collect(),
            ..one(places[0])
        };
        let queued = Queued {
            reported: cluster::Reported {
                reported: Some(cluster::reported::Reported::Granted(set)),
                ..Default::default()
            },
            registered,
            done: None,
            trace: None,
        };
        assert!(
            self.real
                .reports
                .send(Queue::Report(Box::new(queued)))
                .is_ok()
        );
    }

    async fn stop(self) {
        self.stop.cancel();
        for up in &self.controls {
            up.serving.cancel();
            up.cluster.stop().await;
        }
    }
}

/// Who holds `at` (mebibytes in), for which layer, as `cluster` has agreed.
fn holder(cluster: &virtax_cluster::Cluster, at: u64) -> Option<(String, String)> {
    let state = cluster.repository().agreed().1;
    state
        .segments()
        .iter()
        .find(|segment| segment.on == "pool-0" && segment.at == at << 20)
        .and_then(|segment| match &segment.r#use {
            Some(segment::Use::Held(held)) => Some((
                held.by.clone(),
                match held.layer.as_ref().and_then(|layer| layer.name.as_ref()) {
                    Some(stored_layer_name::Name::Memory(name)) => name.clone(),
                    _ => String::new(),
                },
            )),
            _ => None,
        })
}

async fn held_by_worker(cluster: &virtax_cluster::Cluster, at: u64) {
    tokio::time::timeout(PATIENCE, async {
        while holder(cluster, at) != Some((String::from("worker-0"), String::from("lyr_a"))) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the place the refused set asked for is agreed for the worker once the set is split");
}

/// The grants of `worker-0` in `agreed`, in their order, each as the places
/// it names.
fn grants_of_the_worker(agreed: &[(Instant, cluster::Change)]) -> Vec<(Instant, Vec<u64>)> {
    agreed
        .iter()
        .flat_map(|(when, change)| {
            let reports: Vec<&cluster::Reported> = match &change.change {
                Some(Change::Reported(one)) => vec![one],
                Some(Change::ReportedMany(many)) => many.reports.iter().collect(),
                _ => Vec::new(),
            };
            reports.into_iter().filter_map(move |reported| {
                let Some(cluster::reported::Reported::Granted(granted)) = &reported.reported else {
                    return None;
                };
                (granted.by == "worker-0").then(|| {
                    (
                        *when,
                        granted
                            .granted
                            .iter()
                            .chain(&granted.also)
                            .map(|place| place.at >> 20)
                            .chain(granted.runs.iter().flat_map(|run| {
                                (0..run.length).map(move |n| {
                                    (run.at + n * virtax_cluster::state::runs::PLACE) >> 20
                                })
                            }))
                            .collect(),
                    )
                })
            })
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_set_of_grants_whose_answer_is_lost_while_the_leader_is_alive_and_unheard_is_split()
 {
    let bench = Bench::up(40, 3).await;
    bench.held_by_another(128).await;
    let leader = bench.leader().expect("a control node leads");
    leader
        .nodes
        .send_replace(Mode::Slow(Duration::from_secs(5)));
    bench.hearing.send_replace(Mode::Held);
    bench.grants(&[64, 128]);
    tokio::time::sleep(Duration::from_secs(3)).await;
    bench.hearing.send_replace(Mode::Pass);
    leader.nodes.send_replace(Mode::Pass);

    held_by_worker(&leader.cluster, 64).await;
    assert_eq!(
        holder(&leader.cluster, 128),
        Some((String::from("worker-1"), String::from("lyr_other")))
    );
    let grants = grants_of_the_worker(&leader.agreed.lock().expect("not poisoned"));
    let sets = grants.iter().filter(|(_, places)| places.len() > 1).count();
    assert_eq!(
        sets, 1,
        "the set asked again is answered without writing it again: {grants:?}"
    );
    bench.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_set_of_grants_whose_answer_is_lost_with_its_leader_is_split_through_the_new_one()
{
    let bench = Bench::up(52, 3).await;
    bench.held_by_another(128).await;
    let gone = bench
        .controls
        .iter()
        .position(|up| up.cluster.is_leader())
        .expect("a control node leads");
    bench.controls[gone]
        .nodes
        .send_replace(Mode::Slow(Duration::from_secs(30)));
    bench.grants(&[64, 128]);
    tokio::time::sleep(Duration::from_millis(500)).await;
    bench.controls[gone].nodes.send_replace(Mode::Held);
    bench.controls[gone].replica.send_replace(Mode::Held);
    bench.controls[gone].cluster.stop().await;
    let left: Vec<usize> = (0..3).filter(|n| *n != gone).collect();
    let leader = bench.leading(&left).await;

    held_by_worker(&bench.controls[leader].cluster, 64).await;
    bench.stop().await;
}

/// Whether `agreed` has a report of `worker-0` that a machine waits.
fn waited(agreed: &[(Instant, cluster::Change)]) -> bool {
    agreed.iter().any(|(_, change)| {
        let reports: Vec<&cluster::Reported> = match &change.change {
            Some(Change::Reported(one)) => vec![one],
            Some(Change::ReportedMany(many)) => many.reports.iter().collect(),
            _ => Vec::new(),
        };
        reports.into_iter().any(|reported| {
            matches!(
                &reported.reported,
                Some(cluster::reported::Reported::Waiting(_))
            )
        })
    })
}

/// A set of grants of 64 and 128, refused when another worker holds 128,
/// whose answer is lost as the only control node starts again: the node that
/// answers the set asked again no longer knows what it came to. The worker's
/// view is behind while the answer comes, and catches up after.
async fn answered_by_a_control_node_started_again(first: u8, refused: bool) {
    let mut bench = Bench::up(first, 1).await;
    if refused {
        bench.held_by_another(128).await;
    }
    bench.controls[0]
        .nodes
        .send_replace(Mode::Slow(Duration::from_secs(30)));
    bench.hearing.send_replace(Mode::Held);
    bench.grants(&[64, 128]);
    tokio::time::sleep(Duration::from_millis(500)).await;
    bench.real.propose(cluster::Reported {
        reported: Some(cluster::reported::Reported::Waiting(
            cluster::reported::Waiting {
                machine: String::from("mch_after"),
                why: Some(String::from("waits")),
            },
        )),
        ..Default::default()
    });
    let set_agreed = grants_of_the_worker(&bench.controls[0].agreed.lock().expect("not poisoned"));
    assert_eq!(
        set_agreed.len(),
        1,
        "the set was agreed before its answer is lost"
    );
    bench.start_again(0, first).await;
    bench.controls[0].nodes.send_replace(Mode::Pass);
    bench.leading(&[0]).await;

    tokio::time::sleep(Duration::from_secs(6)).await;
    let behind = bench.controls[0]
        .agreed
        .lock()
        .expect("not poisoned")
        .clone();
    assert_eq!(
        grants_of_the_worker(&behind),
        Vec::new(),
        "while its view is behind the worker decides nothing of the set"
    );
    assert!(!waited(&behind), "and sends nothing after it");
    bench.hearing.send_replace(Mode::Pass);

    let cluster = Arc::clone(&bench.controls[0].cluster);
    if refused {
        held_by_worker(&cluster, 64).await;
    } else {
        tokio::time::sleep(Duration::from_secs(3)).await;
        let after = grants_of_the_worker(&bench.controls[0].agreed.lock().expect("not poisoned"));
        assert_eq!(
            after,
            Vec::new(),
            "a set that was agreed is not split: {after:?}"
        );
        for at in [64, 128] {
            assert_eq!(
                holder(&cluster, at),
                Some((String::from("worker-0"), String::from("lyr_a")))
            );
        }
    }
    tokio::time::timeout(PATIENCE, async {
        loop {
            if waited(&bench.controls[0].agreed.lock().expect("not poisoned")) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the report after the set is sent once the set is decided");
    bench.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_set_answered_as_repeated_is_judged_refused_once_the_view_has_it_and_split() {
    answered_by_a_control_node_started_again(64, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agreed_set_answered_as_repeated_is_judged_agreed_once_the_view_has_it() {
    answered_by_a_control_node_started_again(76, false).await;
}

fn waiting(n: usize) -> cluster::Reported {
    cluster::Reported {
        reported: Some(cluster::reported::Reported::Waiting(
            cluster::reported::Waiting {
                machine: format!("mch_{n:02}"),
                why: Some("waits for the test".to_owned()),
            },
        )),
        ..Default::default()
    }
}

/// The worker's reports as `agreed` holds them, in their order: when each
/// was heard, its machine and its stamp.
fn reports(agreed: &[(Instant, cluster::Change)]) -> Vec<(Instant, String, (u64, u64))> {
    agreed
        .iter()
        .flat_map(|(when, change)| {
            let reports: Vec<&cluster::Reported> = match &change.change {
                Some(Change::Reported(one)) => vec![one],
                Some(Change::ReportedMany(many)) => many.reports.iter().collect(),
                _ => Vec::new(),
            };
            reports.into_iter().filter_map(move |reported| {
                let Some(cluster::reported::Reported::Waiting(waiting)) = &reported.reported else {
                    return None;
                };
                (reported.by == "worker-0").then(|| {
                    (
                        *when,
                        waiting.machine.clone(),
                        (reported.incarnation, reported.sequence),
                    )
                })
            })
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_s_reports_reach_the_new_leader_in_order_and_once_when_the_leader_goes_silent() {
    let bench = Bench::up(88, 3).await;
    let mut queued = BTreeMap::new();
    let mut silenced = None;
    for n in 0..REPORTS {
        if n == REPORTS / 3 {
            let leader = bench
                .controls
                .iter()
                .position(|up| up.cluster.is_leader())
                .expect("a control node leads");
            bench.controls[leader].nodes.send_replace(Mode::Held);
            bench.controls[leader].replica.send_replace(Mode::Held);
            bench.controls[leader].cluster.stop().await;
            silenced = Some((leader, Instant::now()));
        }
        queued.insert(format!("mch_{n:02}"), Instant::now());
        bench.real.propose(waiting(n));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (gone, silent_since) = silenced.expect("the leader went silent");
    let left: Vec<usize> = (0..3).filter(|n| *n != gone).collect();
    let leader = bench.leading(&left).await;
    let elected = Instant::now();
    let heard = tokio::time::timeout(PATIENCE, async {
        loop {
            let heard = reports(&bench.controls[leader].agreed.lock().expect("not poisoned"));
            let machines: BTreeSet<&String> = heard.iter().map(|(_, machine, _)| machine).collect();
            if machines.len() == REPORTS {
                return heard;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("every report reaches the new leader");

    let mut stamps: BTreeMap<&str, BTreeSet<(u64, u64)>> = BTreeMap::new();
    for (_, machine, stamp) in &heard {
        stamps.entry(machine).or_default().insert(*stamp);
    }
    assert!(
        stamps.values().all(|stamps| stamps.len() == 1),
        "a report is never stamped again, so it is applied once: {stamps:?}"
    );
    let mut newest = (0, 0);
    let mut first: Vec<&str> = Vec::new();
    for (_, machine, stamp) in &heard {
        if *stamp > newest {
            newest = *stamp;
            first.push(machine);
        } else {
            assert!(
                first.contains(&machine.as_str()),
                "a report the cluster ignores as not newer is one it applied before: {machine}"
            );
        }
    }
    let expected: Vec<String> = (0..REPORTS).map(|n| format!("mch_{n:02}")).collect();
    assert_eq!(
        first, expected,
        "the reports are applied in the order they were made"
    );
    for (when, machine, _) in &heard {
        let since = queued[machine].max(elected);
        if *when > since {
            assert!(
                *when - since < Duration::from_secs(5),
                "{machine} reached the new leader {:?} after it was made and a leader was elected \
                 (silent at {silent_since:?})",
                *when - since,
            );
        }
    }
    bench.stop().await;
}

/// The reply routes the worker lays come from the ports and ranges of the
/// state it holds, kinds held as tables: a port that sends to a machine
/// answers back through the ingress node that holds its address.
#[tokio::test(flavor = "multi_thread")]
async fn a_public_port_of_the_state_held_gives_the_worker_its_reply_route() {
    use crate::cluster::Cluster as _;
    let bench = Bench::up(100, 1).await;
    let changes = [
        Change::Join(cluster::JoinNode {
            name: "ingress-0".to_owned(),
            at: "10.9.0.9".to_owned(),
            kind: cluster::NodeKind::Ingress as i32,
            applies: Some(virtax_cluster::APPLIES),
        }),
        Change::CreateNetwork(cluster::CreateNetwork {
            extern_: None,
            own: None,
            id: "n1".to_owned(),
            made: None,
            described: None,
            range: None,
        }),
        Change::CreateDisk(cluster::CreateDisk {
            id: "d1".to_owned(),
            made: None,
            size: 1 << 30,
            described: None,
            live: "l1".to_owned(),
            base: "base".to_owned(),
        }),
        Change::Reported(cluster::Reported {
            reported: Some(cluster::reported::Reported::Ready(cluster::ReadyDisk {
                disk: "d1".to_owned(),
                size: 0,
                says: None,
            })),
            ..Default::default()
        }),
        Change::CreateMachine(cluster::CreateMachine {
            id: "m1".to_owned(),
            made: None,
            start: Some(virtax_machine::proto::Start {
                from: Some(virtax_machine::proto::start::From::Efi(
                    virtax_machine::proto::FromEfi {
                        disk: "d1".to_owned(),
                        size: Some(virtax_machine::proto::Size {
                            cpus: 1,
                            memory: 1 << 30,
                            most: None,
                        }),
                    },
                )),
            }),
            described: None,
            devices: vec![cluster::NewDevice {
                kind: Some(cluster::new_device::Kind::Net(cluster::NewNet {
                    name: "eth0".to_owned(),
                    network: "n1".to_owned(),
                    address: "10.1.0.2".to_owned(),
                    egress: None,
                    names: Vec::new(),
                    pick_from: String::new(),
                    kept: Vec::new(),
                })),
            }],
            on: "worker-0".to_owned(),
        }),
        Change::HoldAddresses(cluster::HoldAddresses {
            node: "ingress-0".to_owned(),
            held: vec![cluster::RangeHeld {
                range: "edge".to_owned(),
                address: "203.0.113.7".to_owned(),
                r#use: cluster::RangeUse::Ports as i32,
                blocks: vec!["203.0.113.7/32".to_owned()],
                only: Vec::new(),
            }],
            dns: None,
        }),
        Change::AllocatePort(cluster::AllocatePort {
            id: "prt_1".to_owned(),
            ask: Some(cluster::Allocation {
                range: Some(cluster::RangeConfig {
                    name: "edge".to_owned(),
                    r#use: cluster::RangeUse::Ports as i32,
                    blocks: vec!["203.0.113.7/32".to_owned()],
                    only: Vec::new(),
                }),
                protocol: cluster::Protocol::Tcp as i32,
                address: None,
                port: None,
                seed: 1,
            }),
            to: Some(cluster::Target {
                machine: "m1".to_owned(),
                net: "eth0".to_owned(),
                port: 8443,
            }),
            ..Default::default()
        }),
    ];
    for change in changes {
        bench.propose(change).await;
    }
    let routes = bench
        .real
        .routes(&|_, _| "tap".to_owned())
        .expect("the worker lays routes");
    assert_eq!(
        routes.replies,
        vec![virtax_network::ReplyRoute {
            address: Ipv4Addr::new(10, 1, 0, 2),
            protocol: virtax_network::Transport::Tcp,
            port: 8443,
            ingress: Ipv4Addr::new(10, 9, 0, 9),
        }]
    );
    bench.stop().await;
}

/// Machines the cluster agreed with their ids out of the order they were
/// made in, read by the worker's own calls from its view's tables.
#[tokio::test(flavor = "multi_thread")]
async fn the_worker_reads_its_machines_through_its_calls_in_the_order_they_were_made() {
    use crate::cluster::Cluster as _;
    use virtax_machine::proto as model;
    let bench = Bench::up(112, 1).await;
    bench
        .propose(Change::CreateNetwork(cluster::CreateNetwork {
            id: "net_a".to_owned(),
            ..Default::default()
        }))
        .await;
    for (id, address) in [("mch_z", "10.64.0.9"), ("mch_a", "10.64.0.5")] {
        let disk = format!("dsk_{id}");
        bench
            .propose(Change::CreateDisk(cluster::CreateDisk {
                id: disk.clone(),
                size: 1 << 30,
                live: format!("{disk}-live"),
                base: format!("{disk}-base"),
                ..Default::default()
            }))
            .await;
        bench
            .propose(Change::Reported(cluster::Reported {
                reported: Some(cluster::reported::Reported::Ready(cluster::ReadyDisk {
                    disk: disk.clone(),
                    size: 0,
                    says: None,
                })),
                ..Default::default()
            }))
            .await;
        bench
            .propose(Change::CreateMachine(cluster::CreateMachine {
                id: id.to_owned(),
                start: Some(model::Start {
                    from: Some(model::start::From::Efi(model::FromEfi {
                        disk,
                        size: Some(model::Size {
                            cpus: 1,
                            memory: 1 << 28,
                            most: None,
                        }),
                    })),
                }),
                devices: vec![cluster::NewDevice {
                    kind: Some(cluster::new_device::Kind::Net(cluster::NewNet {
                        name: "eth0".to_owned(),
                        network: "net_a".to_owned(),
                        address: address.to_owned(),
                        names: vec!["web".to_owned()],
                        ..Default::default()
                    })),
                }],
                on: "worker-0".to_owned(),
                ..Default::default()
            }))
            .await;
        bench
            .propose(Change::Reported(cluster::Reported {
                reported: Some(cluster::reported::Reported::Transition(
                    cluster::Transition {
                        machine: id.to_owned(),
                        to: model::Phase::Running as i32,
                        on: "worker-0".to_owned(),
                    },
                )),
                ..Default::default()
            }))
            .await;
    }
    assert_eq!(
        bench.real.placed_at("10.64.0.5").map(|placed| placed.id),
        Some("mch_a".to_owned()),
        "the machine at an address here"
    );
    let routes = bench
        .real
        .routes(&|_, _| "tap0".to_owned())
        .expect("routes");
    assert_eq!(
        routes
            .nets
            .iter()
            .map(|net| net.owner.as_str())
            .collect::<Vec<_>>(),
        ["mch_z", "mch_a"],
        "the nets, as their machines were made"
    );
    assert_eq!(
        bench
            .real
            .directory()
            .addresses_of(Ipv4Addr::new(10, 64, 0, 9), "web"),
        Some(vec![
            Ipv4Addr::new(10, 64, 0, 9),
            Ipv4Addr::new(10, 64, 0, 5)
        ]),
        "a name's addresses, as their machines were made"
    );
    bench.stop.cancel();
}
