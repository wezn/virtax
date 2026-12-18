use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use virtax_cluster::proto::{Change, CreateNetwork, change};
use virtax_cluster::{Cluster, Common, Learner, Node, NodeAddress, NodeName, ports};

const PATIENCE: Duration = Duration::from_secs(20);

/// This test process's own addresses on loopback, one prefix for all of them.
static PREFIX: std::sync::LazyLock<Ipv4Addr> =
    std::sync::LazyLock::new(virtax_program::testing::loopback);

fn at(d: u8) -> Ipv4Addr {
    let [_, b, c, _] = PREFIX.octets();
    Ipv4Addr::new(127, b, c, d)
}

/// Three control nodes known at `first` and the two addresses after it.
fn common(first: u8) -> Common {
    let controls = (0..3)
        .map(|n| format!("{{ name = \"ctl-{n}\", at = \"{}\" }}", at(first + n)))
        .collect::<Vec<_>>()
        .join(", ");
    toml::from_str(&format!(
        "controls = [{controls}]\nkek = \"kek\"\nnode_key = \"node key\""
    ))
    .expect("the configuration reads")
}

/// Control node `n`, its replica served where the cluster knows it and its
/// nodes service at `nodes`.
async fn up(
    common: &Common,
    n: usize,
    nodes: IpAddr,
    keep: &Path,
    stop: &CancellationToken,
) -> Arc<Cluster> {
    let control = common.controls[n].clone();
    let address: IpAddr = control.at.as_str().parse().expect("an IP address");
    let cluster = Arc::new(
        Cluster::start(
            Node::Control(control.clone()),
            common.clone(),
            &keep.join(control.name.as_str()),
        )
        .await
        .expect("the control node starts"),
    );
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(address, ports::REPLICA),
        stop.clone(),
    ));
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.nodes()),
        SocketAddr::new(nodes, ports::NODES),
        stop.clone(),
    ));
    cluster
}

async fn learner(
    common: &Common,
    address: Ipv4Addr,
    keep: &Path,
    stop: &CancellationToken,
) -> Arc<Cluster> {
    let cluster = Arc::new(
        Cluster::start(
            Node::Learner(worker_at(address)),
            common.clone(),
            &keep.join("worker-0"),
        )
        .await
        .expect("the learner starts"),
    );
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(address.into(), ports::REPLICA),
        stop.clone(),
    ));
    cluster
}

fn worker_at(address: Ipv4Addr) -> Learner {
    Learner::Worker(virtax_cluster::Worker {
        name: NodeName::from("worker-0".to_owned()),
        at: NodeAddress::from(address.to_string()),
    })
}

fn network(id: &str) -> Change {
    Change {
        change: Some(change::Change::CreateNetwork(CreateNetwork {
            extern_: None,
            own: None,
            id: id.to_owned(),
            made: None,
            described: None,
            range: None,
        })),
    }
}

async fn leading(controls: &[&Arc<Cluster>]) -> Arc<Cluster> {
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(leader) = controls.iter().find(|cluster| cluster.is_leader()) {
                return Arc::clone(leader);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a control node leads")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_control_node_that_takes_no_connection_holds_no_proposal_up() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = common(10);
    let stop = CancellationToken::new();
    let full = tokio::net::TcpSocket::new_v4().expect("a socket");
    full.bind(SocketAddr::new(at(10).into(), ports::NODES))
        .expect("the full control node binds");
    let full = full.listen(0).expect("the full control node listens");
    let mut filling = Vec::new();
    for _ in 0..4 {
        let connecting = TcpStream::connect(SocketAddr::new(at(10).into(), ports::NODES));
        if let Ok(Ok(stream)) = tokio::time::timeout(Duration::from_millis(200), connecting).await {
            filling.push(stream);
        }
    }
    let second = up(&common, 1, at(11).into(), keep.path(), &stop).await;
    let third = up(&common, 2, at(12).into(), keep.path(), &stop).await;
    leading(&[&second, &third]).await;
    let worker = learner(&common, at(13), keep.path(), &stop).await;
    assert!(
        worker.leader().is_none(),
        "the learner knows no leader: the full control node comes first"
    );

    let proposing = Instant::now();
    let proposed = tokio::time::timeout(PATIENCE, worker.proposer().propose(network("net-0")))
        .await
        .expect("the proposal is answered");
    assert!(
        proposed.is_ok(),
        "the leader takes the change: {proposed:?}"
    );
    assert!(
        proposing.elapsed() < Duration::from_secs(5),
        "a control node whose connection is never taken held the proposal up for {:?}",
        proposing.elapsed()
    );

    stop.cancel();
    drop((full, filling));
    for cluster in [&second, &third, &worker] {
        cluster.stop().await;
    }
}

/// Passes connections from `from` to `to`, holding back each answer for as
/// long as `slow` says.
async fn slowed(from: SocketAddr, to: SocketAddr, slow: watch::Receiver<Duration>) {
    let listener = TcpListener::bind(from)
        .await
        .expect("the slowing forwarder listens");
    while let Ok((inbound, _)) = listener.accept().await {
        let slow = slow.clone();
        tokio::spawn(async move {
            let Ok(outbound) = TcpStream::connect(to).await else {
                return;
            };
            let (mut inbound_read, mut inbound_write) = inbound.into_split();
            let (mut outbound_read, mut outbound_write) = outbound.into_split();
            let asked = tokio::io::copy(&mut inbound_read, &mut outbound_write);
            let answered = async {
                let mut buffer = vec![0; 64 << 10];
                while let Ok(read) = outbound_read.read(&mut buffer).await
                    && read > 0
                {
                    let held = *slow.borrow();
                    tokio::time::sleep(held).await;
                    if inbound_write.write_all(&buffer[..read]).await.is_err() {
                        return;
                    }
                }
            };
            let _ = tokio::join!(asked, answered);
        });
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leader_that_answers_slowly_but_is_heard_is_waited_for() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = common(20);
    let stop = CancellationToken::new();
    let mut controls = Vec::new();
    let mut slows = Vec::new();
    for n in 0..3u8 {
        let (slow, slowing) = watch::channel(Duration::ZERO);
        tokio::spawn(slowed(
            SocketAddr::new(at(20 + n).into(), ports::NODES),
            SocketAddr::new(at(24 + n).into(), ports::NODES),
            slowing,
        ));
        slows.push(slow);
        controls.push(
            up(
                &common,
                usize::from(n),
                at(24 + n).into(),
                keep.path(),
                &stop,
            )
            .await,
        );
    }
    let leader = leading(&controls.iter().collect::<Vec<_>>()).await;
    let worker = learner(&common, at(28), keep.path(), &stop).await;
    tokio::time::timeout(PATIENCE, async {
        while leader.learns(&worker_at(at(28))).await.is_err() || worker.leader().is_none() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the learner learns from the leader");
    let mut heard = leader
        .repository()
        .subscribe()
        .expect("a copy of the state");

    let led = controls
        .iter()
        .position(|cluster| Arc::ptr_eq(cluster, &leader))
        .expect("the leader is one of them");
    slows[led]
        .send(Duration::from_secs(3))
        .expect("the forwarder listens");
    let proposing = Instant::now();
    let proposed = tokio::time::timeout(PATIENCE, worker.proposer().propose(network("net-slow")))
        .await
        .expect("the proposal is answered");
    assert!(
        proposed.is_ok(),
        "a leader that is heard is waited for, however slowly it answers: {proposed:?}"
    );
    assert!(proposing.elapsed() >= Duration::from_secs(3));

    let mut taken = 0;
    while let Ok(Ok(agreed)) = tokio::time::timeout(Duration::from_secs(1), heard.recv()).await {
        if agreed.change == network("net-slow") {
            taken += 1;
        }
    }
    assert_eq!(taken, 1, "the change is agreed once");

    stop.cancel();
    for cluster in controls.iter().chain([&worker]) {
        cluster.stop().await;
    }
}

/// A report of `worker-0`, stamped `sequence`, of a machine the cluster does
/// not have: the cluster refuses it.
fn unknown_machine_waits(sequence: u64) -> Change {
    Change {
        change: Some(change::Change::Reported(virtax_cluster::proto::Reported {
            reported: Some(virtax_cluster::proto::reported::Reported::Waiting(
                virtax_cluster::proto::reported::Waiting {
                    machine: String::from("mch_nowhere"),
                    why: Some(String::from("waits")),
                },
            )),
            by: String::from("worker-0"),
            incarnation: 1,
            sequence,
            made_of: None,
        })),
    }
}

fn one_control(d: u8) -> Common {
    toml::from_str(&format!(
        "controls = [{{ name = \"ctl-0\", at = \"{}\" }}]\nkek = \"kek\"\nnode_key = \"node key\"",
        at(d)
    ))
    .expect("the configuration reads")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_report_sent_again_is_answered_with_what_it_came_to_and_never_written_twice() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = one_control(30);
    let stop = CancellationToken::new();
    let control = up(&common, 0, at(30).into(), keep.path(), &stop).await;
    leading(&[&control]).await;
    let worker = learner(&common, at(31), keep.path(), &stop).await;
    let mut heard = control
        .repository()
        .subscribe()
        .expect("a copy of the state");

    let report = unknown_machine_waits(1);
    let (at_first, first) = worker
        .proposer()
        .propose(report.clone())
        .await
        .expect("answered");
    assert!(
        matches!(&first, Some(virtax_cluster::apply::Outcome::Refused(refusal)) if refusal.detail_type == "virtax.machine.NoSuchMachine"),
        "{first:?}"
    );
    let (at_again, again) = worker
        .proposer()
        .propose(report.clone())
        .await
        .expect("answered");
    assert_eq!(
        again, first,
        "the repeat says it was refused, not a bare note"
    );
    assert!(
        at_again >= at_first,
        "answered at a position that has the report"
    );

    let mut written = 0;
    while let Ok(Ok(agreed)) = tokio::time::timeout(Duration::from_millis(500), heard.recv()).await
    {
        if agreed.change == report {
            written += 1;
        }
    }
    assert_eq!(
        written, 1,
        "the repeat is answered without writing it again"
    );

    stop.cancel();
    worker.stop().await;
    control.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_control_node_started_again_answers_a_repeat_as_repeated_which_an_older_worker_takes_as_done()
 {
    let keep = tempfile::tempdir().expect("a directory");
    let common = one_control(34);
    let stop = CancellationToken::new();
    let control = up(&common, 0, at(34).into(), keep.path(), &stop).await;
    leading(&[&control]).await;
    let worker = learner(&common, at(35), keep.path(), &stop).await;
    let report = unknown_machine_waits(1);
    let (at_first, first) = worker
        .proposer()
        .propose(report.clone())
        .await
        .expect("answered");
    assert!(matches!(
        first,
        Some(virtax_cluster::apply::Outcome::Refused(_))
    ));

    stop.cancel();
    control.stop().await;
    drop(control);
    let again_stop = CancellationToken::new();
    let control = up(&common, 0, at(34).into(), keep.path(), &again_stop).await;
    leading(&[&control]).await;

    let (at_again, again) = tokio::time::timeout(PATIENCE, async {
        loop {
            match worker.proposer().propose(report.clone()).await {
                Ok(answered) => return answered,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("answered");
    let again = again.expect("an outcome");
    assert!(
        virtax_cluster::told::is_repeated(&again),
        "a control node that no longer knows what the report came to says so: {again:?}"
    );
    assert!(
        matches!(again, virtax_cluster::apply::Outcome::Done(_)),
        "an older worker, which knows no such answer, takes it as done, as it took a note before"
    );
    assert!(at_again >= at_first, "the position has the report applied");

    again_stop.cancel();
    worker.stop().await;
    control.stop().await;
}
