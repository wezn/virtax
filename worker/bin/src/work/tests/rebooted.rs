//! A host that started again: its machines come back from their disks, each
//! with its taps made and set up as on a first start, though the worker's
//! record of what it holds still lists them.

use super::*;

const ADDRESS: &str = "10.64.0.3";

/// One host's worker, started and started again over the same files,
/// cluster, storage server, vmms and memory.
struct Host {
    directory: tempfile::TempDir,
    local: Arc<Local>,
    processes: Arc<FakeProcesses>,
    memory: FakeMemory,
    serving: CancellationToken,
}

/// The host's cluster, with the routes its state gives each net of the
/// cluster's own: a worker that routes applies, as on a real cluster.
struct Routed {
    local: Arc<Local>,
}

impl Cluster for Routed {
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
        use virtax_network::{Egress, NetRoute, NetworkId, Place, Position, Routes, Scope};
        let state = self.local.state();
        let node = self.local.node();
        let nets = state
            .machines
            .iter()
            .filter(|(_, machine)| machine.on.as_ref() == Some(node))
            .flat_map(|(id, machine)| {
                machine.shape.nets.iter().filter_map(move |net| {
                    Some(NetRoute {
                        scope: Scope::Cluster,
                        address: net.address.parse().ok()?,
                        network: NetworkId::new("own"),
                        place: Place::Here {
                            tap: tap(&id.0, &net.name.0).parse().ok()?,
                        },
                        egress: Egress::Everything,
                        at: Position(self.local.position()),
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

    fn connected(&self) -> crate::speaker::Told {
        self.local.connected()
    }

    fn follows_now(&self) -> bool {
        self.local.follows_now()
    }
}

struct Working {
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
}

impl Working {
    async fn end(self) {
        self.stop.cancel();
        self.working.await.unwrap().unwrap();
    }
}

impl Host {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(
            Local::open(
                "worker-0".into(),
                directory.path().join("record.json"),
                || State::new(64 * MIB, Vec::new()),
            )
            .unwrap(),
        );
        let serving = CancellationToken::new();
        let storage = FakeStorage {
            cluster: local.clone(),
            kept: Arc::default(),
            here: Arc::default(),
            lives: Arc::default(),
        };
        let (at, stop) = (directory.path().join("link.sock"), serving.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        });
        Self {
            directory,
            local,
            processes: Arc::new(FakeProcesses::default()),
            memory: FakeMemory::default(),
            serving,
        }
    }

    fn work(&self, network: Option<Arc<Mutex<virtax_network::Network>>>) -> Working {
        self.work_with(self.local.clone(), network)
    }

    /// A worker whose cluster gives the routes of its state, so that its
    /// passes apply.
    fn work_routed(&self, network: Arc<Mutex<virtax_network::Network>>) -> Working {
        self.work_with(
            Arc::new(Routed {
                local: self.local.clone(),
            }),
            Some(network),
        )
    }

    fn work_with<C: Cluster + 'static>(
        &self,
        cluster: Arc<C>,
        network: Option<Arc<Mutex<virtax_network::Network>>>,
    ) -> Working {
        let path = self.directory.path();
        let worker = Worker::new(Parts {
            cluster,
            link: Link::open(path.join("link.sock"), self.local.clone()),
            memory: Arc::new(self.memory.clone()),
            processes: self.processes.clone(),
            paths: Paths {
                vmm: "virtax-vmm".into(),
                vmms: path.join("vmm"),
                blocks: path.join("blocks.sock"),
                held: path.join("held.json"),
                taps: "vx".into(),
            },
            spare: 0,
            sockets: Sockets::default(),
            maker: None,
            network,
            nets: nets(),
        })
        .unwrap();
        let stop = CancellationToken::new();
        let working = tokio::spawn(worker.work(stop.clone()));
        Working { stop, working }
    }

    async fn create(&self) {
        want(
            &self.local,
            Want::Volume {
                volume: "m.root".into(),
                size: 64 * MIB,
                over: Vec::new(),
            },
        )
        .await;
        want(
            &self.local,
            Want::Create {
                machine: "m".into(),
                shape: Shape {
                    cpus: 1,
                    memory: 64 * MIB,
                    boot: "root".into(),
                    nets: eth0(ADDRESS),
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
        want(&self.local, phase_of("m", Phase::Running)).await;
    }

    /// Waits until a vmm here runs the machine.
    async fn runs(&self) {
        tokio::time::timeout(Duration::from_secs(20), async {
            while self.processes.ran() == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a vmm here runs the machine");
    }

    /// What a host's restart leaves: no vmm, no tap and no region of
    /// memory, the worker's files as they were.
    fn restart(&self) {
        let ended: Vec<_> = std::mem::take(&mut *self.processes.running.lock().unwrap())
            .into_values()
            .collect();
        for (stop, _) in ended {
            stop.cancel();
        }
        for socket in std::fs::read_dir(self.directory.path().join("vmm"))
            .unwrap()
            .filter_map(Result::ok)
        {
            let _ = std::fs::remove_file(socket.path());
        }
        self.processes.taps.lock().unwrap().clear();
        self.memory.0.lock().unwrap().regions.clear();
    }

    fn end(&self) {
        self.serving.cancel();
    }
}

fn tap() -> String {
    crate::vmm::tap_name("vx", "m", "eth0")
}

/// After the host started again, the worker's record still lists the tap of
/// a machine it starts again from its disks: the tap is made again all the
/// same, as on its first start.
#[tokio::test]
async fn a_machine_started_again_after_its_host_restarted_has_its_tap_made_again() {
    let host = Host::new().await;
    let working = host.work(None);
    host.create().await;
    host.runs().await;
    assert!(host.processes.taps.lock().unwrap().contains(&tap()));
    working.end().await;

    host.restart();
    let working = host.work(None);
    host.runs().await;
    assert!(
        host.processes.taps.lock().unwrap().contains(&tap()),
        "the tap is made again"
    );
    working.end().await;
    host.end();
}

/// The regions held for the machine, as held.json records them.
fn regions_recorded(host: &Host) -> Vec<String> {
    let record: serde_json::Value = serde_json::from_slice(
        &std::fs::read(host.directory.path().join("held.json")).expect("held.json"),
    )
    .expect("held.json reads");
    record["m"]["regions"]
        .as_array()
        .expect("the machine's regions")
        .iter()
        .map(|region| region["name"].as_str().expect("a name").to_owned())
        .collect()
}

/// After the host started again, the machine started again from its disks
/// holds its new region alone: the one gone with the host is dropped from
/// the record, so that no later move reads its layers.
#[tokio::test]
async fn a_machine_started_again_after_its_host_restarted_holds_its_new_region_alone() {
    let host = Host::new().await;
    let working = host.work(None);
    host.create().await;
    host.runs().await;
    let before = regions_recorded(&host);
    assert_eq!(before.len(), 1, "one region on the first start");
    working.end().await;

    host.restart();
    let working = host.work(None);
    host.runs().await;
    working.end().await;
    let after = regions_recorded(&host);
    assert_eq!(after.len(), 1, "one region after the restart: {after:?}");
    assert_ne!(after, before, "the region is the new one");
    let listed: Vec<String> = host
        .memory
        .0
        .lock()
        .unwrap()
        .regions
        .keys()
        .map(ToString::to_string)
        .collect();
    assert_eq!(after, listed, "the region the host module has");
    host.end();
}

/// A worker that started again on a host that stayed up starts nothing for a
/// machine whose vmm runs on, and asks for no tap.
#[tokio::test]
async fn a_worker_started_again_on_a_host_that_stayed_up_makes_no_tap() {
    let host = Host::new().await;
    let working = host.work(None);
    host.create().await;
    host.runs().await;
    working.end().await;
    let made = host
        .processes
        .taps_made
        .load(std::sync::atomic::Ordering::Relaxed);

    let working = host.work(None);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(host.processes.count(), 1, "the machine's vmm alone");
    assert_eq!(
        host.processes
            .taps_made
            .load(std::sync::atomic::Ordering::Relaxed),
        made,
        "no tap is made"
    );
    working.end().await;
    host.end();
}

fn run(command: &str, arguments: &[&str]) {
    let status = std::process::Command::new(command)
        .args(arguments)
        .status()
        .expect("the command runs");
    assert!(status.success(), "{command} {arguments:?}");
}

/// A network namespace of this thread's own made fit for a network: lo up,
/// the device the network makes (or a veth in its place where dummies are
/// not made), and the bpf file system.
fn prepare_the_namespace() {
    run("ip", &["link", "set", "lo", "up"]);
    let dummies = std::process::Command::new("ip")
        .args(["link", "add", "vx-probe", "type", "dummy"])
        .status()
        .is_ok_and(|status| status.success());
    match dummies {
        true => run("ip", &["link", "del", "vx-probe"]),
        false => {
            run(
                "ip",
                &[
                    "link",
                    "add",
                    "virtax-net0",
                    "type",
                    "veth",
                    "peer",
                    "name",
                    "virtax-net0p",
                ],
            );
            run("ip", &["link", "set", "virtax-net0", "arp", "off"]);
            // Up at its far end too, so that the device has a carrier and
            // takes the routes to the nets, as a dummy one does.
            run("ip", &["link", "set", "virtax-net0p", "up"]);
        }
    }
    let bpf = std::fs::read_to_string("/proc/mounts")
        .unwrap()
        .lines()
        .any(|line| {
            line.split_whitespace().nth(1) == Some("/sys/fs/bpf") && line.contains(" bpf ")
        });
    if !bpf {
        run("mount", &["-t", "bpf", "bpf", "/sys/fs/bpf"]);
    }
}

fn open_network(pins: &std::path::Path) -> Arc<Mutex<virtax_network::Network>> {
    let network = virtax_network::Network::open(virtax_network::Settings {
        addresses: "10.64.0.0/16".parse().expect("a block"),
        gateway: std::net::Ipv4Addr::new(10, 64, 0, 1),
        this: std::net::Ipv4Addr::new(10, 50, 0, 1),
        mtu: 1450,
        name_servers: vec![std::net::Ipv4Addr::new(1, 1, 1, 1)],
        underlay: std::net::Ipv4Addr::new(10, 50, 0, 1),
        pins: pins.to_owned(),
        outside: None,
        edges: Vec::new(),
        answered_from: Vec::new(),
        largest_segments: Vec::new(),
        endpoint: None,
        single_node: None,
    })
    .expect("the network opens");
    Arc::new(Mutex::new(network))
}

/// Whether device `name` is there and up, in this thread's namespace (which
/// /sys does not follow).
fn up(name: &str) -> bool {
    std::process::Command::new("ip")
        .args(["-o", "link", "show", "dev", name])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .and_then(|line| {
            let flags = line.split_once('<')?.1.split_once('>')?.0.to_owned();
            Some(flags.split(',').any(|flag| flag == "UP"))
        })
        .unwrap_or(false)
}

/// On a real network, in a namespace of its own: a machine started again
/// from its disks after its host restarted, its tap gone with the host and
/// still listed in the worker's record, has its tap made, up and carrying
/// its net, as on its first start; a vmm opening it by name would otherwise
/// make a bare one, down.
#[test]
#[ignore = "needs root: ./check runs it with sudo"]
fn as_root_a_machine_started_again_after_its_host_restarted_has_its_tap_up_on_a_real_network() {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                // SAFETY: unshare touches no memory; CLONE_NEWNET moves only this thread, and the threads it starts, to a network namespace of their own.
                let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
                assert_eq!(unshared, 0, "unshare: {}", std::io::Error::last_os_error());
                prepare_the_namespace();
                let pins = |boot: u32| {
                    std::path::PathBuf::from(format!(
                        "/sys/fs/bpf/virtax-worker-test-{}-{boot}",
                        std::process::id(),
                    ))
                };
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(async {
                    let host = Host::new().await;
                    let network = open_network(&pins(1));
                    let working = host.work(Some(Arc::clone(&network)));
                    host.create().await;
                    host.runs().await;
                    assert!(up(&tap()), "the tap is up on the first start");
                    working.end().await;
                    drop(network);

                    host.restart();
                    run("ip", &["link", "del", &tap()]);
                    drop(std::fs::remove_dir_all(pins(1)));
                    let network = open_network(&pins(2));
                    let working = host.work(Some(Arc::clone(&network)));
                    host.runs().await;
                    assert!(up(&tap()), "the tap is there and up after the restart");
                    assert!(
                        pins(2).join("taps").join(tap()).exists(),
                        "the network set the tap up again: its program's link is pinned under the new pins"
                    );
                    working.end().await;
                    host.end();
                });
                drop(runtime);
                drop(std::fs::remove_dir_all(pins(2)));
            })
            .join()
            .expect("the test's thread");
    });
}

/// Whether the network's device has a route to `address`.
fn routed(address: &str) -> bool {
    std::process::Command::new("ip")
        .args(["route", "show", "dev", "virtax-net0"])
        .output()
        .ok()
        .is_some_and(|shown| String::from_utf8_lossy(&shown.stdout).contains(address))
}

/// On a real network, with no change of the cluster: the route to a running
/// machine's net on the network's device, deleted by something else on the
/// host, is back within one look (at most every 30 s, on the 5 s tick), as
/// an apply on every agreed change put it back before passes applied only
/// what changed.
#[test]
#[ignore = "needs root: ./check runs it with sudo"]
fn as_root_a_route_deleted_behind_the_worker_is_back_within_a_look() {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                // SAFETY: unshare touches no memory; CLONE_NEWNET moves only this thread, and the threads it starts, to a network namespace of their own.
                let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
                assert_eq!(unshared, 0, "unshare: {}", std::io::Error::last_os_error());
                prepare_the_namespace();
                // The worker's own address, which its routes to the nets name
                // as their source, as a host has it.
                run("ip", &["address", "add", "10.50.0.1/32", "dev", "lo"]);
                let pins = std::path::PathBuf::from(format!(
                    "/sys/fs/bpf/virtax-worker-look-{}",
                    std::process::id()
                ));
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(async {
                    let host = Host::new().await;
                    let network = open_network(&pins);
                    let working = host.work_routed(Arc::clone(&network));
                    host.create().await;
                    host.runs().await;
                    let started = std::time::Instant::now();
                    while !routed(ADDRESS) && started.elapsed() < Duration::from_secs(10) {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    assert!(routed(ADDRESS), "the machine's net is routed");
                    run("ip", &["route", "del", ADDRESS, "dev", "virtax-net0"]);
                    assert!(!routed(ADDRESS), "the route is gone");
                    let deleted = std::time::Instant::now();
                    while !routed(ADDRESS) && deleted.elapsed() < Duration::from_secs(45) {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    assert!(
                        routed(ADDRESS),
                        "the route is back within a look, with no change of the cluster"
                    );
                    eprintln!("the route came back after {:?}", deleted.elapsed());
                    working.end().await;
                    host.end();
                });
                drop(runtime);
                drop(std::fs::remove_dir_all(pins));
            })
            .join()
            .expect("the test's thread");
    });
}
