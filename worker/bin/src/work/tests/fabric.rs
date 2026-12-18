//! The order of a connected machine's announcements around its start and
//! its move, as the host's speaker sees them.

use std::net::Ipv4Addr;

use tokio::sync::watch;

use super::*;
use crate::speaker::{Evpn, Network, Step, Told};

const VNI: u32 = 4001;
const ADDRESS: &str = "172.16.0.3";
const HOLD: &str = "hold routed 172.16.0.3";
const RELEASE: &str = "release routed 172.16.0.3";

/// The cluster of one worker, with one network connected to a routed
/// network and the routes the cluster's state gives, which [`Local`] has
/// not.
struct Fabricked {
    local: Arc<Local>,
    /// Whether this worker's view follows the cluster yet.
    follows: Arc<std::sync::atomic::AtomicBool>,
}

fn connected() -> Told {
    Told::from([(
        String::from("routed"),
        Network {
            evpn: Evpn {
                vni: VNI,
                import: vec![String::from("65000:1")],
                export: vec![String::from("65000:1")],
            },
            range: String::from("172.16.0.0/24"),
            nets: BTreeSet::new(),
        },
    )])
}

impl Cluster for Fabricked {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn state(&self) -> Arc<State> {
        self.local.state()
    }

    fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.local.changes()
    }

    fn position(&self) -> u64 {
        self.local.position()
    }

    fn register(&self, change: Change) {
        self.local.register(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.local.decide(change).await
    }

    async fn grant(
        &self,
        layer: &crate::state::AnyLayer,
    ) -> Result<crate::state::Placed, crate::state::Refused> {
        self.local.grant(layer).await
    }

    async fn usage(&self, usage: virtax_cluster::Usage) {
        self.local.usage(usage).await;
    }

    fn routes(&self, tap: &dyn Fn(&str, &str) -> String) -> Option<virtax_network::Routes> {
        use virtax_network::{Egress, NetRoute, NetworkId, Place, Position, Routes, Scope, Vni};
        let state = self.local.state();
        let node = self.local.node();
        let nets = state
            .machines
            .iter()
            .flat_map(|(id, machine)| {
                machine.shape.nets.iter().filter_map(move |net| {
                    let scope = Scope::Evpn(Vni::new(net.scope?).ok()?);
                    let place = match machine.on.as_ref() == Some(node) {
                        true => Place::Here {
                            tap: tap(&id.0, &net.name.0).parse().ok()?,
                        },
                        false => Place::On {
                            worker: Ipv4Addr::new(192, 168, 0, 2),
                        },
                    };
                    Some(NetRoute {
                        scope,
                        address: net.address.parse().ok()?,
                        network: NetworkId::new("routed"),
                        place,
                        egress: Egress::Everything,
                        at: Position(0),
                        owner: id.0.clone(),
                        name: net.name.0.clone(),
                    })
                })
            })
            .collect();
        Some(Routes {
            nets,
            ..Routes::default()
        })
    }

    fn connected(&self) -> Told {
        connected()
    }

    fn follows_now(&self) -> bool {
        self.follows.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// What was so when the speaker was told a step: how many machines had run
/// and where the state had `m`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Then {
    ran: usize,
    on: Option<NodeName>,
}

/// A speaker that writes down each step it is told, in order, with what was
/// so then, and answers for what it is told after `delay`, or never.
#[derive(Clone)]
struct FakeSpeaker {
    heard: Arc<Mutex<Vec<(String, Then)>>>,
    /// Every whole telling, in order.
    tellings: Arc<Mutex<Vec<Told>>>,
}

impl FakeSpeaker {
    /// A speaker that holds `held` already, as one does when the worker
    /// beside it starts again.
    fn start(
        answers: Option<Duration>,
        held: Told,
        then: impl Fn() -> Then + Send + 'static,
    ) -> (Self, watch::Sender<Option<Told>>, watch::Receiver<Told>) {
        let (told, mut telling) = watch::channel(None::<Told>);
        let (answered, announced) = watch::channel(held.clone());
        let speaker = Self {
            heard: Arc::default(),
            tellings: Arc::default(),
        };
        let (heard, tellings) = (Arc::clone(&speaker.heard), Arc::clone(&speaker.tellings));
        tokio::spawn(async move {
            let mut before = held;
            loop {
                let Some(now) = telling.borrow_and_update().clone() else {
                    if telling.changed().await.is_err() {
                        return;
                    }
                    continue;
                };
                tellings.lock().unwrap().push(now.clone());
                for step in crate::speaker::steps(&before, &now) {
                    let said = match step {
                        Step::Connect(id, _) => format!("connect {id}"),
                        Step::Hold(id, address) => format!("hold {id} {address}"),
                        Step::Release(id, address) => format!("release {id} {address}"),
                        Step::Disconnect(id) => format!("disconnect {id}"),
                    };
                    heard.lock().unwrap().push((said, then()));
                }
                before = now.clone();
                if let Some(delay) = answers {
                    let answered = answered.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(delay).await;
                        answered.send_replace(now);
                    });
                }
                if telling.changed().await.is_err() {
                    return;
                }
            }
        });
        (speaker, told, announced)
    }

    /// What this speaker holds now, as a speaker keeps it through its
    /// worker's restart.
    fn held(&self) -> Told {
        self.tellings().last().cloned().unwrap_or_default()
    }

    fn tellings(&self) -> Vec<Told> {
        self.tellings.lock().unwrap().clone()
    }

    fn heard(&self) -> Vec<String> {
        self.heard
            .lock()
            .unwrap()
            .iter()
            .map(|(said, _)| said.clone())
            .collect()
    }

    fn then(&self, said: &str) -> Option<Then> {
        self.heard
            .lock()
            .unwrap()
            .iter()
            .find(|(heard, _)| heard == said)
            .map(|(_, then)| then.clone())
    }

    async fn until(&self, said: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !self.heard().iter().any(|heard| heard == said) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the speaker never heard {said:?}: {:?}", self.heard()));
    }
}

fn routed_net() -> Vec<Net> {
    vec![Net {
        name: NetName::from("eth0"),
        address: String::from(ADDRESS),
        scope: Some(VNI),
    }]
}

struct Bed {
    prefix: &'static str,
    directory: tempfile::TempDir,
    local: Arc<Local>,
    processes: Arc<FakeProcesses>,
    follows: Arc<std::sync::atomic::AtomicBool>,
    stop: CancellationToken,
    serving: tokio::task::JoinHandle<Result<(), virtax_program::Error>>,
}

impl Bed {
    /// A cluster of `node` with machine `m` on `on`, its one net on the
    /// connected network.
    async fn new(node: &str, on: &str, wanted: Phase) -> Self {
        Self::taps("fx", node, on, wanted).await
    }

    /// [`Bed::new`] whose taps are named with `prefix`, apart from every
    /// other test's.
    async fn taps(prefix: &'static str, node: &str, on: &str, wanted: Phase) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(
            Local::open(node.into(), directory.path().join("record.json"), || {
                State::new(64 * MIB, Vec::new())
            })
            .unwrap(),
        );
        let stop = CancellationToken::new();
        let serving = {
            let (at, stop, storage) = (
                directory.path().join("link.sock"),
                stop.clone(),
                FakeStorage {
                    cluster: local.clone(),
                    kept: Arc::default(),
                    here: Arc::default(),
                    lives: Arc::default(),
                },
            );
            tokio::spawn(async move {
                virtax_program::serve_unix(
                    tonic::transport::Server::builder()
                        .add_service(StorageLinkServer::new(storage)),
                    &at,
                    stop,
                )
                .await
            })
        };
        want(
            &local,
            Want::Volume {
                volume: "m.root".into(),
                size: 64 * MIB,
                over: Vec::new(),
            },
        )
        .await;
        want(
            &local,
            Want::Create {
                machine: "m".into(),
                shape: Shape {
                    cpus: 1,
                    memory: 64 * MIB,
                    boot: "root".into(),
                    nets: routed_net(),
                },
                boot: Boot::Kernel {
                    kernel: "/kernel".into(),
                    command_line: String::new(),
                    assets: None,
                },
                disks: vec![Disk {
                    name: "root".into(),
                    volume: "m.root".into(),
                }],
            },
        )
        .await;
        let on = NodeName::from(on);
        local
            .change(|state| {
                if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                    m.on = Some(on.clone());
                    m.wanted = wanted;
                }
            })
            .unwrap();
        Self {
            prefix,
            directory,
            local,
            processes: Arc::new(FakeProcesses::default()),
            follows: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            stop,
            serving,
        }
    }

    fn tap(&self) -> String {
        crate::vmm::tap_name(self.prefix, "m", "eth0")
    }

    fn move_to(&self, to: &str) {
        let to = NodeName::from(to);
        self.local
            .change(|state| {
                if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                    m.moving = Some(to.clone());
                }
            })
            .unwrap();
    }

    fn switch_to(&self, to: &str) {
        let to = NodeName::from(to);
        self.local
            .change(|state| {
                if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                    m.on = Some(to.clone());
                    m.moving = None;
                }
            })
            .unwrap();
    }

    /// A worker of this cluster whose host has an endpoint, telling the
    /// speaker `answers` after that delay, or never.
    fn worker(
        &self,
        answers: Option<Duration>,
        held: Told,
        stop: &CancellationToken,
    ) -> (
        FakeSpeaker,
        crate::peers::Peers,
        tokio::task::JoinHandle<anyhow::Result<()>>,
    ) {
        let (processes, local) = (self.processes.clone(), self.local.clone());
        let (speaker, told, announced) = FakeSpeaker::start(answers, held, move || Then {
            ran: processes.ran(),
            on: local
                .state()
                .machines
                .get(&MachineId::from("m"))
                .and_then(|m| m.on.clone()),
        });
        let (peers, asked) = crate::peers::peers();
        let worker = Worker::new(Parts {
            cluster: Arc::new(Fabricked {
                local: self.local.clone(),
                follows: self.follows.clone(),
            }),
            link: Link::open(self.directory.path().join("link.sock"), self.local.clone()),
            memory: Arc::new(FakeMemory::default()),
            processes: self.processes.clone(),
            paths: Paths {
                vmm: "virtax-vmm".into(),
                vmms: self.directory.path().join("vmm"),
                blocks: self.directory.path().join("blocks.sock"),
                held: self.directory.path().join("held.json"),
                taps: self.prefix.into(),
            },
            spare: 1,
            sockets: Sockets::default(),
            maker: None,
            network: None,
            nets: nets(),
        })
        .unwrap()
        .with_speaker(told, announced)
        .announcing_at_most(Duration::from_millis(500))
        .answering(asked);
        let working = tokio::spawn(worker.work(stop.clone()));
        (speaker, peers, working)
    }

    async fn end(self) {
        self.stop.cancel();
        let _ = self.serving.await;
    }
}

fn expect() -> tonic::Request<crate::proto::ExpectRequest> {
    tonic::Request::new(crate::proto::ExpectRequest {
        assets: false,
        attempt: String::new(),
        machine: "m".into(),
        from: "worker-0".into(),
        built: None,
    })
}

#[tokio::test]
async fn the_target_of_a_move_announces_before_it_says_ready_and_withdraws_at_once_when_it_is_called_off()
 {
    use crate::proto::workers_server::Workers;
    let bed = Bed::new("worker-1", "worker-0", Phase::Running).await;
    bed.move_to("worker-1");
    let stop = CancellationToken::new();
    let (speaker, peers, working) =
        bed.worker(Some(Duration::from_millis(300)), Told::new(), &stop);
    speaker.until("connect routed").await;
    assert!(
        !speaker.heard().iter().any(|heard| heard == HOLD),
        "a machine still on another worker is not announced here before it is expected"
    );

    let asked = Instant::now();
    peers
        .expect(expect())
        .await
        .expect("a machine moving here is expected");
    assert!(
        asked.elapsed() >= Duration::from_millis(300),
        "the target says it is ready only once the speaker answered for the machine's net"
    );
    assert!(speaker.heard().iter().any(|heard| heard == HOLD));

    peers
        .forget(tonic::Request::new(crate::proto::ForgetRequest {
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
        }))
        .await
        .expect("a move called off is forgotten");
    tokio::time::timeout(Duration::from_secs(1), speaker.until(RELEASE))
        .await
        .expect("withdrawn at once, not at the loop's next tick");

    stop.cancel();
    working.await.unwrap().unwrap();
    bed.end().await;
}

#[tokio::test]
async fn a_target_whose_speaker_does_not_answer_is_not_ready_and_leaves_nothing_announced() {
    use crate::proto::workers_server::Workers;
    let bed = Bed::new("worker-1", "worker-0", Phase::Running).await;
    bed.move_to("worker-1");
    let stop = CancellationToken::new();
    let (speaker, peers, working) = bed.worker(None, Told::new(), &stop);
    let refused = peers.expect(expect()).await;
    assert!(
        refused.is_err(),
        "not ready while the speaker has not answered"
    );
    let heard = speaker.heard();
    let held = heard.iter().position(|said| said == HOLD);
    let released = heard.iter().rposition(|said| said == RELEASE);
    assert!(
        matches!((held, released), (Some(held), Some(released)) if held < released),
        "what was told is withdrawn: {heard:?}"
    );
    assert!(
        !bed.processes.taps.lock().unwrap().contains(&bed.tap()),
        "and the taps made for it are given up"
    );
    peers
        .expect(expect())
        .await
        .expect_err("expected anew from the start, and refused again for the same reason");

    stop.cancel();
    working.await.unwrap().unwrap();
    bed.end().await;
}

#[tokio::test]
async fn a_target_that_dies_before_the_switch_withdraws_what_it_announced_once_it_is_back() {
    use crate::proto::workers_server::Workers;
    let bed = Bed::new("worker-1", "worker-0", Phase::Running).await;
    bed.move_to("worker-1");
    let first = CancellationToken::new();
    let (speaker, peers, working) = bed.worker(Some(Duration::ZERO), Told::new(), &first);
    peers.expect(expect()).await.expect("expected");
    speaker.until(HOLD).await;
    first.cancel();
    working.await.unwrap().unwrap();
    bed.move_to("worker-2");

    let again = CancellationToken::new();
    let (speaker, _peers, working) = bed.worker(Some(Duration::ZERO), speaker.held(), &again);
    speaker.until(RELEASE).await;
    assert!(
        !speaker
            .heard()
            .iter()
            .any(|heard| heard == "disconnect routed"),
        "the worker started again withdraws the machine that never came, and nothing else: {:?}",
        speaker.heard()
    );

    again.cancel();
    working.await.unwrap().unwrap();
    bed.end().await;
}

#[tokio::test]
async fn a_machine_is_announced_before_it_runs_and_its_source_releases_it_only_after_the_switch() {
    let bed = Bed::new("worker-0", "worker-0", Phase::Running).await;
    let stop = CancellationToken::new();
    let (speaker, _peers, working) =
        bed.worker(Some(Duration::from_millis(100)), Told::new(), &stop);
    want(&bed.local, phase_of("m", Phase::Running)).await;
    assert_eq!(
        speaker.then(HOLD).map(|then| then.ran),
        Some(0),
        "its net is announced before its vmm runs it: {:?}",
        speaker.heard()
    );

    bed.move_to("worker-1");
    speaker.until(RELEASE).await;
    assert_eq!(
        speaker.then(RELEASE).and_then(|then| then.on),
        Some(NodeName::from("worker-1")),
        "released only once the state has it on the worker it moved to"
    );

    stop.cancel();
    working.await.unwrap().unwrap();
    bed.end().await;
}

#[tokio::test]
async fn a_source_that_dies_after_the_switch_does_not_announce_the_machine_once_it_is_back() {
    let bed = Bed::new("worker-0", "worker-0", Phase::Running).await;
    let first = CancellationToken::new();
    let (speaker, _peers, working) = bed.worker(Some(Duration::ZERO), Told::new(), &first);
    want(&bed.local, phase_of("m", Phase::Running)).await;
    speaker.until(HOLD).await;
    first.cancel();
    working.await.unwrap().unwrap();
    bed.switch_to("worker-1");

    let again = CancellationToken::new();
    let (speaker, _peers, working) = bed.worker(Some(Duration::ZERO), speaker.held(), &again);
    speaker.until(RELEASE).await;
    assert!(
        !speaker
            .heard()
            .iter()
            .any(|heard| heard == "disconnect routed"),
        "a machine that runs on another worker now is withdrawn here, and nothing else: {:?}",
        speaker.heard()
    );

    again.cancel();
    working.await.unwrap().unwrap();
    bed.end().await;
}

#[tokio::test]
async fn a_worker_started_again_never_tells_its_speaker_less_than_the_state_has() {
    let bed = Bed::new("worker-0", "worker-0", Phase::Running).await;
    let first = CancellationToken::new();
    let (speaker, _peers, working) = bed.worker(Some(Duration::ZERO), Told::new(), &first);
    want(&bed.local, phase_of("m", Phase::Running)).await;
    speaker.until(HOLD).await;
    first.cancel();
    working.await.unwrap().unwrap();
    let held = speaker.held();

    let again = CancellationToken::new();
    let (speaker, _peers, working) = bed.worker(Some(Duration::ZERO), held.clone(), &again);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let tellings = speaker.tellings();
    assert!(
        !tellings.is_empty(),
        "the worker started again tells the speaker"
    );
    for telling in &tellings {
        assert_eq!(
            telling, &held,
            "every telling has every network and every net the state has: {tellings:?}"
        );
    }
    assert!(
        speaker.heard().is_empty(),
        "nothing is withdrawn and told again: {:?}",
        speaker.heard()
    );

    again.cancel();
    working.await.unwrap().unwrap();
    bed.end().await;
}

#[tokio::test]
async fn an_expect_that_fails_before_its_announce_leaves_nothing_announced() {
    use crate::proto::workers_server::Workers;
    let bed = Bed::taps("rx", "worker-1", "worker-0", Phase::Running).await;
    HOLD_REFUSED.lock().unwrap().insert(bed.tap());
    bed.move_to("worker-1");
    let stop = CancellationToken::new();
    let (speaker, peers, working) = bed.worker(Some(Duration::ZERO), Told::new(), &stop);
    speaker.until("connect routed").await;
    peers
        .expect(expect())
        .await
        .expect_err("a vmm that does not hold the taps fails the expect");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !speaker.heard().iter().any(|heard| heard == HOLD),
        "nothing is announced for a machine whose getting ready failed: {:?}",
        speaker.heard()
    );
    HOLD_REFUSED.lock().unwrap().remove(&bed.tap());

    stop.cancel();
    working.await.unwrap().unwrap();
    bed.end().await;
}

#[tokio::test]
async fn a_forget_after_the_switch_withdraws_the_machine_with_its_taps() {
    use crate::proto::workers_server::Workers;
    let bed = Bed::new("worker-1", "worker-0", Phase::Stopped).await;
    bed.move_to("worker-1");
    let stop = CancellationToken::new();
    let (speaker, peers, working) = bed.worker(Some(Duration::ZERO), Told::new(), &stop);
    peers.expect(expect()).await.expect("expected");
    speaker.until(HOLD).await;
    bed.switch_to("worker-1");
    peers
        .forget(tonic::Request::new(crate::proto::ForgetRequest {
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
        }))
        .await
        .expect("a late forget is taken");
    speaker.until(RELEASE).await;
    assert!(
        !bed.processes.taps.lock().unwrap().contains(&bed.tap()),
        "the announcement goes with the taps, whose packets go back to the worker it came from"
    );

    stop.cancel();
    working.await.unwrap().unwrap();
    bed.end().await;
}

#[tokio::test]
async fn a_worker_whose_view_does_not_follow_the_cluster_yet_tells_its_speaker_nothing_until_it_does()
 {
    use std::sync::atomic::Ordering;
    let bed = Bed::new("worker-0", "worker-0", Phase::Running).await;
    let first = CancellationToken::new();
    let (speaker, _peers, working) = bed.worker(Some(Duration::ZERO), Told::new(), &first);
    want(&bed.local, phase_of("m", Phase::Running)).await;
    speaker.until(HOLD).await;
    first.cancel();
    working.await.unwrap().unwrap();
    let held = speaker.held();

    bed.follows.store(false, Ordering::SeqCst);
    let again = CancellationToken::new();
    let (speaker, _peers, working) = bed.worker(Some(Duration::ZERO), held.clone(), &again);
    tokio::time::sleep(Duration::from_millis(500)).await;
    bed.local.change(|_| {}).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        speaker.tellings().is_empty(),
        "nothing is told while the view may lack what the cluster agreed: {:?}",
        speaker.tellings()
    );

    bed.follows.store(true, Ordering::SeqCst);
    bed.local.change(|_| {}).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while speaker.tellings().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("told once the view follows");
    assert_eq!(
        speaker.tellings()[0],
        held,
        "and the first telling is the whole of what the state has"
    );

    again.cancel();
    working.await.unwrap().unwrap();
    bed.end().await;
}
