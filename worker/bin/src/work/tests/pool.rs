//! One pool for the whole cluster, on the real parts: a control node and two
//! workers as learners of the cluster, in-process on loopback, each with its
//! real view of the cluster, its room in the pool kept by `room::tend` and its
//! usage told to control as its program tells it. worker-0 also runs its work
//! loop and its storage server, and makes a disk into the pool. The pool is
//! two sparse files; control applies every ask for room and every piece given
//! back as it does on a cluster.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};

use virtax_cluster::proto as cluster;
use virtax_cluster::{Cluster as Nodes, Common, Learner, Node, NodeAddress, NodeName, ports};
use virtax_storage::engine::{
    self as engine, AnyLayer as EngineLayer, Asking, MemoryLayerName as EngineMemory, NoSuchLayer,
    NoSuchPoint, NoSuchVolume, PointId as EnginePoint, PoolFull, Segment, Told, Volume,
    VolumeName as EngineVolume,
};

use super::*;
use crate::real::{Fitted, Real};
use virtax_cluster::state::{PoolSizes, Pools};

/// The size the agreed state says the pool volume `volume` has.
fn size_of(agreed: &virtax_cluster::state::State, volume: &str) -> Option<u64> {
    agreed
        .table::<PoolSizes>()
        .get(&String::from(volume))
        .map(|row| row.size)
}
use crate::state::{AnyLayer, PIECE, Stretch};

mod answered;
mod caught_up;
mod held_back;
mod pile;
mod questions;
mod switch_barrier;
mod unnamed;

const PATIENCE: Duration = Duration::from_secs(120);
const P0: u64 = 4 * PIECE;
const P1: u64 = PIECE;
const DISK: usize = 32 << 20;
/// How long the writer takes for each segment of 64 MiB it fills: 12.8 GB/s,
/// faster than a machine writes to a worker's disk.
const WRITING: Duration = Duration::from_millis(5);

fn serve_cluster(cluster: &Nodes, at: Ipv4Addr, control: bool, stop: &CancellationToken) {
    tokio::spawn(virtax_program::serve_tcp(
        tonic::transport::Server::builder().add_service(cluster.replica()),
        SocketAddr::new(IpAddr::V4(at), ports::REPLICA),
        stop.clone(),
    ));
    if control {
        tokio::spawn(virtax_program::serve_tcp(
            tonic::transport::Server::builder().add_service(cluster.nodes()),
            SocketAddr::new(IpAddr::V4(at), ports::NODES),
            stop.clone(),
        ));
    }
}

struct NoMemory;

impl virtax_storage::memory::Module for NoMemory {
    fn outgoing(
        &self,
        _: &virtax_host_module::MemoryLayerName,
    ) -> std::io::Result<Box<dyn engine::PageSource>> {
        Err(std::io::Error::other("no memory here"))
    }

    fn incoming(
        &self,
        _: &virtax_host_module::MemoryLayerName,
    ) -> std::io::Result<Box<dyn engine::PageSink>> {
        Err(std::io::Error::other("no memory here"))
    }
}

/// The bytes of the disk, the same on every call.
fn content() -> Vec<u8> {
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    (0..DISK)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect()
}

/// Serves `body` to every request, on a port of loopback.
fn serve_file(body: Vec<u8>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let body = body.clone();
            std::thread::spawn(move || {
                let mut stream = stream;
                let mut asked = [0u8; 4096];
                let _ = stream.read(&mut asked);
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(&body);
            });
        }
    });
    format!("http://{at}/disk.raw")
}

/// Reads a volume from the pool files as the cluster has agreed it, with an
/// engine of its own.
struct Reader(Arc<Real>);

impl engine::Cluster for Reader {
    fn volume(
        &self,
        volume: &EngineVolume,
    ) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        let state = self.0.agreed();
        let (volume, segments) = state
            .volume(&VolumeName::from(volume.as_str()))
            .map_err(|refused| Asking::Unanswered(refused.to_string()))?;
        let to = virtax_storage::answered::To::Volume(virtax_storage::VolumeAnswer {
            volume: Some(volume),
            segments,
        });
        match virtax_storage::volume_answer(to) {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(missing)) => Err(Asking::No(missing)),
            Err(unreadable) => Err(Asking::Unanswered(unreadable.0.to_owned())),
        }
    }

    fn segment(&self, _: EngineLayer) -> Result<Segment, Asking<PoolFull>> {
        Err(Asking::Unanswered("the reader writes nothing".into()))
    }

    fn layer(&self, _: &EngineMemory) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        Err(Asking::Unanswered("the reader reads no memory".into()))
    }

    fn state(&self, _: &EnginePoint) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        Err(Asking::Unanswered("the reader reads no point".into()))
    }

    fn tell(&self, _: Told) {}
}

struct Running {
    stop: CancellationToken,
    runtime: tokio::runtime::Runtime,
}

struct Pool {
    directory: tempfile::TempDir,
    control: Arc<Nodes>,
    workers: Vec<Arc<Real>>,
    tending: Vec<CancellationToken>,
    running: Option<Running>,
    stop: CancellationToken,
}

fn storage_config(directory: &Path, node: &str) -> PathBuf {
    let path = directory.join(format!("{node}.toml"));
    std::fs::create_dir_all(directory.join(node).join("local")).unwrap();
    std::fs::write(
        &path,
        format!(
            "node = \"{node}\"\nlocal = \"{}\"\nqueues = 2\npush_before_stop_seconds = 1\n\n[pools.p0]\nfile = \"{}\"\nsize = {P0}\n\n[pools.p1]\nfile = \"{}\"\nsize = {P1}\n",
            directory.join(node).join("local").display(),
            directory.join("p0").display(),
            directory.join("p1").display(),
        ),
    )
    .unwrap();
    path
}

impl Pool {
    /// worker-0 starts with all of p0, as staging's workers do; worker-1 with
    /// nothing. `place` picks this test's own addresses on loopback.
    async fn up(place: u8) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let [_, b, c, _] = virtax_program::testing::loopback().octets();
        let control_at = Ipv4Addr::new(127, b, c, 150 + 3 * place);
        let common: Common = toml::from_str(&format!(
            "controls = [{{ name = \"ctl-0\", at = \"{control_at}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
        ))
        .unwrap();
        let stop = CancellationToken::new();
        let control = Arc::new(
            Nodes::start(
                Node::Control(common.controls[0].clone()),
                common.clone(),
                &directory.path().join("ctl-0"),
            )
            .await
            .unwrap(),
        );
        serve_cluster(&control, control_at, true, &stop);
        tokio::time::timeout(PATIENCE, async {
            while control.leader().is_none() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the control node leads");

        let mut workers = Vec::new();
        for (index, stretches) in [
            vec![Stretch {
                on: "p0".into(),
                from: 0,
                to: P0,
            }],
            Vec::new(),
        ]
        .into_iter()
        .enumerate()
        {
            let name = format!("worker-{index}");
            let at = Ipv4Addr::new(127, b, c, 151 + 3 * place + index as u8);
            let worker = Learner::Worker(virtax_cluster::Worker {
                name: NodeName::from(name.clone()),
                at: NodeAddress::from(at.to_string()),
            });
            let real = Real::start(
                Node::Learner(worker.clone()),
                common.clone(),
                &directory.path().join(&name).join("worker"),
                stretches,
                Fitted {
                    kernel: directory.path().join("no-kernel"),
                    command_line: String::new(),
                    firmware: None,
                    inside: None,
                    kek: None,
                },
            )
            .await
            .unwrap();
            serve_cluster(real.cluster(), at, false, &stop);
            super::hibernation::learns(&control, &worker).await;
            workers.push(real);
        }
        let mut pool = Self {
            directory,
            control,
            workers,
            tending: Vec::new(),
            running: None,
            stop,
        };
        pool.bring_up(0, Ipv4Addr::new(127, b, c, 151 + 3 * place))
            .await;
        pool.start_worker_0();
        pool.until(
            "the cluster records worker-0's stretch and the pool's sizes before worker-1 comes",
            |pool| {
                let agreed = pool.agreed();
                agreed
                    .table::<Pools>()
                    .get(&String::from("worker-0"))
                    .is_some()
                    && size_of(&agreed, "p0") == Some(P0)
                    && size_of(&agreed, "p1") == Some(P1)
            },
        )
        .await;
        pool.bring_up(1, Ipv4Addr::new(127, b, c, 152 + 3 * place))
            .await;
        pool
    }

    /// Joins worker `index` to the cluster, and starts its room in the pool
    /// and its usage reports, as its program does.
    async fn bring_up(&mut self, index: usize, at: Ipv4Addr) {
        let real = Arc::clone(&self.workers[index]);
        self.propose(cluster::change::Change::Join(cluster::JoinNode {
            name: format!("worker-{index}"),
            at: at.to_string(),
            kind: cluster::NodeKind::Worker as i32,
            applies: Some(virtax_cluster::APPLIES),
        }))
        .await;
        let tending = self.stop.child_token();
        tokio::spawn(crate::room::tend(Arc::clone(&real), tending.clone()));
        self.tending.push(tending);
        tokio::spawn({
            let stop = self.stop.clone();
            async move {
                while !stop.is_cancelled() {
                    real.usage(virtax_cluster::Usage {
                        load: 0.0,
                        cpu: 0.0,
                        memory: 0.0,
                        cpus: 8,
                        memory_total: 32 << 30,
                        memory_in_use: None,
                        memory_reclaimable: None,
                        memory_put_away: None,
                        put_away_room: None,
                        disk: None,
                        disk_used: None,
                        disk_unpushed: None,
                        disk_cached: None,
                    })
                    .await;
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        });
    }

    /// worker-0's storage server and work loop, which make disks.
    fn start_worker_0(&mut self) {
        let directory = self.directory.path().to_owned();
        let config = storage_config(&directory, "worker-0");
        let real = Arc::clone(&self.workers[0]);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let stop = CancellationToken::new();
        let sockets = virtax_storage::Sockets {
            blocks: directory.join("worker-0").join("blocks.sock"),
            link: directory.join("worker-0").join("link.sock"),
        };
        runtime.spawn({
            let (config, sockets, stop) = (
                virtax_storage::Config::load(&config).unwrap(),
                virtax_storage::Sockets {
                    blocks: sockets.blocks.clone(),
                    link: sockets.link.clone(),
                },
                stop.clone(),
            );
            async move { virtax_storage::serve(config, Arc::new(NoMemory), &sockets, stop).await }
        });
        runtime.spawn({
            let stop = stop.clone();
            let link = sockets.link.clone();
            async move {
                let pools = virtax_storage::Config::load(&config)?.pools;
                let worker = Worker::new(Parts {
                    cluster: Arc::clone(&real),
                    link: Link::open(link, real),
                    memory: Arc::new(FakeMemory::default()),
                    processes: Arc::new(FakeProcesses::default()),
                    paths: Paths {
                        vmm: "virtax-vmm".into(),
                        vmms: directory.join("worker-0").join("vmm"),
                        blocks: sockets.blocks.clone(),
                        held: directory.join("worker-0").join("held.json"),
                        taps: "vx".into(),
                    },
                    spare: 0,
                    sockets: Sockets::default(),
                    maker: Some(Arc::new(crate::maker::Images {
                        node: "worker-0".into(),
                        pools: virtax_images::open_pools(&pools)?,
                        scratch: directory.join("worker-0").join("scratch"),
                        reach: Arc::new(|| {
                            virtax_images::Public::default()
                                .treating_as_public(std::net::Ipv4Addr::LOCALHOST.into())
                        }),
                    })),
                    network: None,
                    nets: nets(),
                })?;
                worker.work(stop).await
            }
        });
        self.running = Some(Running { stop, runtime });
    }

    async fn propose(&self, proposed: cluster::change::Change) {
        let proposed = cluster::Change {
            change: Some(proposed),
        };
        tokio::time::timeout(PATIENCE, async {
            loop {
                match self.control.proposer().propose(proposed.clone()).await {
                    Ok((at, Some(virtax_cluster::apply::Outcome::Done(_)))) => {
                        self.control
                            .repository()
                            .reached(at)
                            .await
                            .expect("control is not held up");
                        return;
                    }
                    Ok((_, other)) => panic!("{proposed:?} was not taken: {other:?}"),
                    Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        })
        .await
        .expect("the change is agreed in time")
    }

    fn agreed(&self) -> virtax_cluster::state::State {
        virtax_cluster::state::State::clone(&self.control.repository().agreed().1)
    }

    /// The pieces each worker holds, as control has agreed them; checks that
    /// no place is held by two workers.
    fn pieces(&self) -> BTreeMap<String, Vec<cluster::PoolStretch>> {
        let agreed = self.agreed();
        let held: Vec<(&String, &cluster::PoolStretch)> = agreed
            .table::<Pools>()
            .in_order()
            .flat_map(|row| {
                row.pool()
                    .stretches
                    .iter()
                    .map(move |stretch| (&row.node, stretch))
            })
            .collect();
        for (index, (node, one)) in held.iter().enumerate() {
            for (other_node, other) in &held[index + 1..] {
                assert!(
                    one.pool != other.pool || one.to <= other.from || other.to <= one.from,
                    "{node} holds {one:?} and {other_node} holds {other:?}: the same place twice"
                );
            }
        }
        agreed
            .table::<Pools>()
            .in_order()
            .map(|row| (row.node.clone(), row.pool().stretches.clone()))
            .collect()
    }

    fn held(&self, node: &str) -> u64 {
        self.pieces().get(node).map_or(0, |pieces| {
            pieces.iter().map(|piece| piece.to - piece.from).sum()
        })
    }

    /// Whether worker `index` sees, in its own view, the room the cluster
    /// handed it: its view is its own copy of the state, and may be a moment
    /// behind the control node's.
    fn sees_its_room(&self, index: usize) -> bool {
        let node = crate::names::NodeName::from(format!("worker-{index}").as_str());
        !self.workers[index].state().pieces_of(&node).is_empty()
    }

    async fn until(&self, what: &str, mut done: impl FnMut(&Self) -> bool) {
        let met = tokio::time::timeout(PATIENCE, async {
            while !done(self) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(met.is_ok(), "{what}; pieces: {:?}", self.pieces());
    }

    async fn down(mut self) {
        self.stop.cancel();
        if let Some(running) = self.running.take() {
            running.stop.cancel();
            running.runtime.shutdown_background();
        }
    }
}

fn within(placed: &cluster::Segment, pieces: &[cluster::PoolStretch]) -> bool {
    pieces
        .iter()
        .any(|piece| piece.pool == placed.on && piece.from <= placed.at && placed.at < piece.to)
}

#[tokio::test(flavor = "multi_thread")]
async fn two_workers_share_one_pool_through_the_real_control_and_never_hold_the_same_place() {
    let pool = Pool::up(0).await;

    pool.until(
        "control learns the pool's sizes and worker-0's whole volume",
        |pool| {
            let agreed = pool.agreed();
            size_of(&agreed, "p0") == Some(P0)
                && size_of(&agreed, "p1") == Some(P1)
                && pool.held("worker-0") > 0
        },
    )
    .await;
    pool.until(
        "worker-1, started with nothing, is handed a piece",
        |pool| pool.held("worker-1") == PIECE && pool.sees_its_room(1),
    )
    .await;

    let body = content();
    let url = serve_file(body.clone());
    pool.propose(cluster::change::Change::DiskFromUrl(cluster::DiskFromUrl {
        id: "dsk-a".into(),
        made: None,
        url,
        described: None,
        live: "dsk-a-live".into(),
        base: "dsk-a-base".into(),
    }))
    .await;
    pool.until(
        "worker-0 makes the disk into its room of the pool",
        |pool| {
            let agreed = pool.agreed();
            agreed
                .table::<virtax_cluster::state::Makings>()
                .get(&String::from("dsk-a"))
                .is_none()
                && agreed
                    .table::<virtax_cluster::state::Volumes>()
                    .get(&String::from("dsk-a"))
                    .is_some()
        },
    )
    .await;
    pool.until(
        "worker-0 gives back all of its whole volume but one or two pieces",
        |pool| (PIECE..=2 * PIECE).contains(&pool.held("worker-0")),
    )
    .await;
    let kept = pool.held("worker-0");
    let agreed = pool.agreed();
    let worker_0 = pool.pieces()["worker-0"].clone();
    let disk_segments: Vec<&cluster::Segment> = agreed
        .segments()
        .iter()
        .filter(|segment| {
            matches!(
                &segment.r#use,
                Some(cluster::segment::Use::Sealed(_) | cluster::segment::Use::Held(_))
            )
        })
        .collect();
    assert!(!disk_segments.is_empty(), "the disk is in the pool");
    assert!(
        disk_segments
            .iter()
            .all(|segment| within(segment, &worker_0)),
        "worker-0 keeps every piece its segments are in: {disk_segments:?} in {worker_0:?}"
    );

    pool.propose(cluster::change::Change::CreateDisk(cluster::CreateDisk {
        id: "dsk-b".into(),
        made: None,
        size: 8 << 30,
        described: None,
        live: "dsk-b-live".into(),
        base: "dsk-b-base".into(),
    }))
    .await;
    pool.until("the writer's disk is made", |pool| {
        let agreed = pool.agreed();
        agreed
            .table::<virtax_cluster::state::Makings>()
            .get(&String::from("dsk-b"))
            .is_none()
            && agreed
                .table::<virtax_cluster::state::Volumes>()
                .get(&String::from("dsk-b"))
                .is_some()
    })
    .await;
    let writer = Arc::clone(&pool.workers[1]);
    let layer = AnyLayer::Disk(LayerName::from("dsk-b-live"));
    let mut granted = 0u64;
    while pool.held("worker-1") < 3 * PIECE {
        let placed = match writer.grant(&layer).await {
            Ok(placed) => placed,
            Err(why) => panic!(
                "the writer is handed room before it runs dry: {why} after {granted} segments; pieces {:?}",
                pool.pieces()
            ),
        };
        granted += 1;
        assert!(
            granted <= 3 * PIECE / virtax_storage::engine::SEGMENT,
            "the writer ran dry"
        );
        tokio::time::sleep(WRITING).await;
        if granted.is_multiple_of(64) {
            let pieces = pool.pieces();
            assert!(
                pieces["worker-1"]
                    .iter()
                    .any(|piece| piece.pool == placed.on.0
                        && piece.from <= placed.at
                        && placed.at < piece.to),
                "a segment is granted only in the writer's own pieces"
            );
        }
    }
    assert!(
        granted < 2 * PIECE / virtax_storage::engine::SEGMENT,
        "the second and the third piece came while the first two still had room: {granted} segments"
    );

    pool.tending[1].cancel();
    let refused = loop {
        match writer.room().await {
            Ok(()) => assert!(pool.held("worker-1") <= P0 + P1, "more than the pool"),
            Err(why) => break why,
        }
    };
    assert!(refused.contains("no room left"), "PoolFull: {refused}");
    assert_eq!(
        pool.held("worker-0") + pool.held("worker-1"),
        P0 + P1,
        "the whole pool is handed out, every place once"
    );
    let live = AnyLayer::Disk(LayerName::from("dsk-a-live"));
    let waits = loop {
        if let Err(why) = pool.workers[0].grant(&live).await {
            break why;
        }
    };
    assert!(
        matches!(waits, crate::state::Refused::Reserved { .. }),
        "with nothing left to hand out the disk's writes wait: {waits}"
    );

    pool.propose(cluster::change::Change::Drain(cluster::DrainNode {
        node: "worker-1".into(),
    }))
    .await;
    pool.until("worker-1 is drained", |pool| {
        pool.agreed()
            .table::<virtax_cluster::state::Members>()
            .in_order()
            .any(|member| {
                member.node.as_ref().and_then(|node| node.kind.as_ref()).is_some_and(|kind| {
                matches!(kind, cluster::learner::Kind::Worker(worker) if worker.name == "worker-1")
            }) && member.membership() == cluster::Membership::Drained
            })
    })
    .await;
    pool.propose(cluster::change::Change::Leave(cluster::LeaveNode {
        node: "worker-1".into(),
    }))
    .await;
    assert_eq!(
        pool.held("worker-1"),
        0,
        "a worker that leaves has its pieces taken back"
    );
    pool.workers[0]
        .room()
        .await
        .expect("what it had is handed out again");
    assert_eq!(pool.held("worker-0"), kept + PIECE);
    pool.workers[0]
        .grant(&live)
        .await
        .expect("and the disk's writes go on");

    let reader = engine::Engine::new(engine::EngineConfig {
        node: engine::NodeName::from("reader"),
        local: pool.directory.path().join("reader"),
        pools: std::collections::HashMap::from([
            (
                engine::PoolName::from("p0"),
                Arc::new(
                    engine::FilePool::create(&pool.directory.path().join("p0"), P0, 512).unwrap(),
                ) as Arc<dyn engine::PoolIo>,
            ),
            (
                engine::PoolName::from("p1"),
                Arc::new(
                    engine::FilePool::create(&pool.directory.path().join("p1"), P1, 512).unwrap(),
                ) as Arc<dyn engine::PoolIo>,
            ),
        ]),
        chunk: engine::CHUNK,
        segment: engine::SEGMENT,
        cluster: Arc::new(Reader(Arc::clone(&pool.workers[0]))),
        pieces: engine::PIECES,
    })
    .unwrap();
    let disk = tokio::task::spawn_blocking(move || {
        let disk = reader.warm(&EngineVolume::from("dsk-a")).unwrap();
        let mut read = vec![0u8; DISK];
        disk.read(0, &mut read).unwrap();
        reader.stop();
        read
    })
    .await
    .unwrap();
    assert!(
        disk == body,
        "the disk reads back whole after the pieces moved"
    );

    pool.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_whose_segments_come_and_go_grants_again_where_they_were_given_back() {
    let pool = Pool::up(1).await;
    pool.until(
        "worker-1, started with nothing, is handed a piece",
        |pool| pool.held("worker-1") == PIECE && pool.sees_its_room(1),
    )
    .await;
    pool.propose(cluster::change::Change::CreateDisk(cluster::CreateDisk {
        id: "dsk-c".into(),
        made: None,
        size: 8 << 30,
        described: None,
        live: "dsk-c-live".into(),
        base: "dsk-c-base".into(),
    }))
    .await;
    pool.until("the disk is made", |pool| {
        let agreed = pool.agreed();
        agreed
            .table::<virtax_cluster::state::Makings>()
            .get(&String::from("dsk-c"))
            .is_none()
            && agreed
                .table::<virtax_cluster::state::Volumes>()
                .get(&String::from("dsk-c"))
                .is_some()
    })
    .await;
    let writer = Arc::clone(&pool.workers[1]);
    let live = LayerName::from("dsk-c-live");
    let layer = AnyLayer::Disk(live.clone());
    let per_round = 400usize;
    let mut granted = 0usize;
    let mut given_back: Vec<(crate::names::PoolVolumeName, u64)> = Vec::new();
    for _ in 0..4 {
        let mut placed = Vec::new();
        for _ in 0..per_round {
            let segment = writer
                .grant(&layer)
                .await
                .expect("a place given back is granted again");
            placed.push((segment.on, segment.at));
            granted += 1;
        }
        if !given_back.is_empty() {
            assert!(
                placed.iter().any(|place| given_back.contains(place)),
                "a place given back is granted again in the same place"
            );
        }
        given_back.clone_from(&placed);
        writer
            .decide(crate::state::Change::GivenBack {
                layer: crate::state::AnyLayer::Disk(live.clone()),
                segments: placed,
                by: crate::names::NodeName::from("worker-1"),
            })
            .await
            .expect("the cluster takes what is given back");
    }
    assert!(
        granted as u64 > PIECE / virtax_storage::engine::SEGMENT,
        "more grants than the piece has segments: {granted}"
    );
    assert_eq!(
        pool.held("worker-1"),
        PIECE,
        "the worker needed no more room than one piece"
    );
    pool.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn grants_from_many_tasks_while_their_reports_are_agreed_never_give_one_place_twice() {
    let pool = Pool::up(2).await;
    pool.until(
        "worker-1, started with nothing, is handed a piece",
        |pool| pool.held("worker-1") == PIECE && pool.sees_its_room(1),
    )
    .await;
    let writer = Arc::clone(&pool.workers[1]);
    let tasks: Vec<_> = (0..8)
        .map(|task| {
            let writer = Arc::clone(&writer);
            tokio::spawn(async move {
                let layer = AnyLayer::Memory(MemoryLayerName::from(format!("mch_many.{task}")));
                let mut placed = Vec::new();
                for _ in 0..96 {
                    match writer.grant(&layer).await {
                        Ok(segment) => placed.push((segment.on, segment.at)),
                        Err(why) => panic!("a grant failed: {why}"),
                    }
                    tokio::task::yield_now().await;
                }
                placed
            })
        })
        .collect();
    let mut seen = BTreeMap::new();
    for (task, running) in tasks.into_iter().enumerate() {
        for place in running.await.expect("the task ends") {
            if let Some(other) = seen.insert(place.clone(), task) {
                panic!("{place:?} was granted to task {other} and to task {task}");
            }
        }
    }
    assert_eq!(seen.len(), 8 * 96);
    pool.down().await;
}
