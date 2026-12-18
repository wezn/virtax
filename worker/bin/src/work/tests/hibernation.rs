//! Hibernations and wakes on the real parts: a control node and this worker as
//! a learner of the cluster, in-process on loopback, with the worker's real
//! view of the cluster (its own reports on top of an agreed state that lags);
//! the worker's work loop; the link to the storage server over its socket;
//! and the storage server with its engine on a file pool. What stands in, the
//! vmm and the memory module, checks strictly: a vmm takes a machine from a
//! state only when it is the last one saved of that machine, and every layer
//! of memory brought back is compared, page by page, with what was saved.
//! The test proposes on the control node what control's program would.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use tokio_stream::StreamExt;
use virtax_cluster::proto as cluster;
use virtax_cluster::state::{Points, Taken as PointsTaken};
use virtax_cluster::{Cluster as Nodes, Common, Learner, Node, NodeAddress, NodeName, ports};
use virtax_host_module::Pages;
use virtax_machine::Bytes;
use virtax_machine::proto as model;
use virtax_storage::engine::{PageSink, PageSource};
use virtax_storage::storage_link_client::StorageLinkClient;

use super::*;

mod order;
mod store;
use crate::real::{Fitted, Real};

const PATIENCE: Duration = Duration::from_secs(60);
const PAGE: usize = 4096;
const POOL: u64 = 16 << 30;
const SMALL: u64 = 64 << 20;

fn seed(layer: &str) -> u64 {
    layer.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// The page `index` of the layer of memory with `seed`: known bytes that
/// differ from page to page and from layer to layer.
fn page(seed: u64, index: u64) -> [u8; PAGE] {
    let mut word = seed ^ index.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    word ^= word >> 31;
    word = word.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let mut page = [0u8; PAGE];
    for (n, chunk) in page.as_chunks_mut::<8>().0.iter_mut().enumerate() {
        *chunk = (word ^ n as u64).to_le_bytes();
    }
    page
}

/// What `layer` holds from `from` on, for `into.len()` bytes.
fn content(seed: u64, from: u64, into: &mut [u8]) {
    let mut at = from;
    let mut done = 0;
    while done < into.len() {
        let index = at / PAGE as u64;
        let within = usize::try_from(at % PAGE as u64).expect("a page offset");
        let page = page(seed, index);
        let take = (PAGE - within).min(into.len() - done);
        into[done..done + take].copy_from_slice(&page[within..within + take]);
        done += take;
        at += take as u64;
    }
}

/// The runs of pages a layer of `size` bytes with `seed` holds: runs of many
/// lengths, most of them no multiple of anything the storage server cuts
/// memory into, with gaps between them.
fn runs(seed: u64, size: u64) -> Vec<(u64, u64)> {
    let pages = size / PAGE as u64;
    let mut random = seed | 1;
    let mut next = |most: u64| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        1 + random % most
    };
    let mut runs = Vec::new();
    let mut at = next(64) - 1;
    while at < pages {
        let length = next(2600).min(pages - at);
        runs.push((at * PAGE as u64, length * PAGE as u64));
        at += length + next(300);
    }
    runs
}

struct Bringing {
    size: u64,
    pages: Vec<bool>,
}

#[derive(Default)]
struct Kept {
    counter: u64,
    regions: BTreeMap<RegionName, (Vec<MemoryLayerName>, MemoryLayerName, u64)>,
    here: BTreeMap<MemoryLayerName, u64>,
    bringing: BTreeMap<MemoryLayerName, Bringing>,
    brought: Vec<MemoryLayerName>,
    saved: Vec<MemoryLayerName>,
    wrong: Vec<String>,
    merged: usize,
}

/// The host's memory module, as the worker and the storage server see it: a
/// frozen layer holds known pages, a save reads them, and a bring is checked
/// against them as it is written and once it is finished.
#[derive(Clone, Default)]
struct Memories {
    kept: Arc<Mutex<Kept>>,
    holding_saves: Arc<AtomicBool>,
    saves_begun: Arc<AtomicUsize>,
    holding_brings: Arc<AtomicBool>,
    brings_begun: Arc<AtomicUsize>,
}

impl Memories {
    fn wrong(&self) -> Vec<String> {
        self.kept.lock().unwrap().wrong.clone()
    }

    fn brought(&self) -> Vec<MemoryLayerName> {
        self.kept.lock().unwrap().brought.clone()
    }
}

impl Memory for Memories {
    fn create(
        &self,
        size: u64,
        over: &[MemoryLayerName],
        own: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        let mut kept = self.kept.lock().unwrap();
        if let Some(missing) = over.iter().find(|layer| !kept.here.contains_key(*layer)) {
            bail!("the layer {missing} is not here");
        }
        kept.counter += 1;
        let name = RegionName::from(format!("region-{}", kept.counter));
        kept.regions
            .insert(name.clone(), (over.to_vec(), own.clone(), size));
        Ok(Made {
            name,
            under: over.to_vec(),
            own: own.clone(),
        })
    }

    fn map(&self, region: &RegionName, _: &str, _: u64) -> anyhow::Result<()> {
        let known = self.kept.lock().unwrap().regions.contains_key(region);
        match known {
            true => Ok(()),
            false => bail!("no such region {region}"),
        }
    }

    fn freeze(&self, region: &RegionName, own: &MemoryLayerName) -> anyhow::Result<Made> {
        let mut kept = self.kept.lock().unwrap();
        let (mut under, old, size) = kept
            .regions
            .remove(region)
            .ok_or_else(|| anyhow!("no such region {region}"))?;
        kept.here.insert(old.clone(), size);
        under.push(old);
        kept.regions
            .insert(region.clone(), (under.clone(), own.clone(), size));
        Ok(Made {
            name: region.clone(),
            under,
            own: own.clone(),
        })
    }

    fn merge(
        &self,
        region: &RegionName,
        layers: &[MemoryLayerName],
        as_: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        let mut kept = self.kept.lock().unwrap();
        let (under, own, size) = kept
            .regions
            .get(region)
            .cloned()
            .ok_or_else(|| anyhow!("no such region {region}"))?;
        let at = under
            .windows(layers.len())
            .position(|window| window == layers)
            .ok_or_else(|| anyhow!("the layers do not lie one on the other in {region}"))?;
        let mut merged = under[..at].to_vec();
        merged.push(as_.clone());
        merged.extend_from_slice(&under[at + layers.len()..]);
        kept.here.insert(as_.clone(), size);
        kept.merged += 1;
        kept.regions
            .insert(region.clone(), (merged.clone(), own.clone(), size));
        Ok(Made {
            name: region.clone(),
            under: merged,
            own,
        })
    }

    fn write(&self, _: &str, _: u64, _: &[u8]) -> anyhow::Result<()> {
        bail!("pages are not written here")
    }

    fn zero(&self, _: &str, _: u64, _: u64) -> anyhow::Result<()> {
        bail!("pages are not written here")
    }

    fn unmap(&self, _: &str) {}

    fn receive(&self, layer: &MemoryLayerName, size: u64) -> anyhow::Result<Received> {
        let mut kept = self.kept.lock().unwrap();
        let pages = usize::try_from(size.div_ceil(PAGE as u64))?;
        let was = kept.here.remove(layer).is_some();
        kept.bringing.insert(
            layer.clone(),
            Bringing {
                size,
                pages: vec![false; pages],
            },
        );
        Ok(match was {
            true => Received::HeldAlready,
            false => Received::Made,
        })
    }

    fn remove(&self, region: &RegionName) -> anyhow::Result<Outcome> {
        let removed = self.kept.lock().unwrap().regions.remove(region);
        Ok(match removed {
            Some(_) => Outcome::Done,
            None => Outcome::Missing,
        })
    }

    fn forget(&self, layer: &MemoryLayerName) -> anyhow::Result<Outcome> {
        let mut kept = self.kept.lock().unwrap();
        if kept
            .regions
            .values()
            .any(|(under, own, _)| own == layer || under.contains(layer))
        {
            return Ok(Outcome::InUse);
        }
        Ok(match kept.here.remove(layer) {
            Some(_) => Outcome::Done,
            None => Outcome::Missing,
        })
    }

    fn held(&self, layer: &MemoryLayerName) -> anyhow::Result<u64> {
        Ok(self
            .kept
            .lock()
            .unwrap()
            .here
            .get(layer)
            .copied()
            .unwrap_or(0))
    }
}

struct Outgoing {
    seed: u64,
    size: u64,
    holding: Arc<AtomicBool>,
}

impl PageSource for Outgoing {
    fn pages(&self) -> Vec<Pages> {
        runs(self.seed, self.size)
            .into_iter()
            .map(|(from, size)| Pages {
                from: Bytes(from),
                size: Bytes(size),
            })
            .collect()
    }

    fn read(&self, from: u64, into: &mut [u8]) -> std::io::Result<()> {
        while self.holding.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(20));
        }
        content(self.seed, from, into);
        Ok(())
    }
}

struct Incoming {
    memories: Memories,
    layer: MemoryLayerName,
}

impl PageSink for Incoming {
    fn write(&self, from: u64, data: &[u8]) -> std::io::Result<()> {
        while self.memories.holding_brings.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(20));
        }
        let mut wanted = vec![0u8; data.len()];
        content(seed(&self.layer.0), from, &mut wanted);
        let mut kept = self.memories.kept.lock().unwrap();
        if wanted != data {
            let wrong = format!(
                "the layer {} was brought with other bytes at {from}..{} than were saved",
                self.layer,
                from + data.len() as u64
            );
            kept.wrong.push(wrong);
        }
        let Some(bringing) = kept.bringing.get_mut(&self.layer) else {
            let wrong = format!(
                "the layer {} was brought without being received",
                self.layer
            );
            kept.wrong.push(wrong);
            return Ok(());
        };
        let first = from / PAGE as u64;
        let last = (from + data.len() as u64).div_ceil(PAGE as u64);
        for index in first..last {
            if let Some(page) = bringing
                .pages
                .get_mut(usize::try_from(index).unwrap_or(usize::MAX))
            {
                *page = true;
            }
        }
        Ok(())
    }

    fn finish(&self) -> std::io::Result<()> {
        let mut kept = self.memories.kept.lock().unwrap();
        let Some(bringing) = kept.bringing.remove(&self.layer) else {
            let wrong = format!(
                "the layer {} was finished without being received",
                self.layer
            );
            kept.wrong.push(wrong);
            return Ok(());
        };
        let mut held = vec![false; bringing.pages.len()];
        for (from, size) in runs(seed(&self.layer.0), bringing.size) {
            for page in from / PAGE as u64..(from + size) / PAGE as u64 {
                held[usize::try_from(page).unwrap_or(usize::MAX)] = true;
            }
        }
        let missing = held
            .iter()
            .zip(&bringing.pages)
            .filter(|(held, brought)| **held && !**brought)
            .count();
        let outside = held
            .iter()
            .zip(&bringing.pages)
            .filter(|(held, brought)| !**held && **brought)
            .count();
        if missing > 0 || outside > 0 {
            let wrong = format!(
                "the layer {} was finished with {missing} of its pages not brought and {outside} pages it does not hold written",
                self.layer
            );
            kept.wrong.push(wrong);
        }
        kept.here.insert(self.layer.clone(), bringing.size);
        kept.brought.push(self.layer.clone());
        Ok(())
    }
}

impl virtax_storage::memory::Module for Memories {
    fn outgoing(
        &self,
        layer: &virtax_host_module::MemoryLayerName,
    ) -> std::io::Result<Box<dyn PageSource>> {
        let name = MemoryLayerName::from(layer.as_str());
        let mut kept = self.kept.lock().unwrap();
        let size = *kept.here.get(&name).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("no frozen layer {name} is here"),
            )
        })?;
        kept.saved.push(name.clone());
        self.saves_begun.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(Outgoing {
            seed: seed(&name.0),
            size,
            holding: Arc::clone(&self.holding_saves),
        }))
    }

    fn incoming(
        &self,
        layer: &virtax_host_module::MemoryLayerName,
    ) -> std::io::Result<Box<dyn PageSink>> {
        self.brings_begun.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(Incoming {
            memories: self.clone(),
            layer: MemoryLayerName::from(layer.as_str()),
        }))
    }
}

/// The link between the worker and the storage server, passed through: it
/// can refuse the next Keep as the storage server would, or have the storage
/// server keep other bytes than the worker sent.
#[derive(Clone)]
struct Between {
    to: PathBuf,
    refusing: Arc<AtomicUsize>,
    tampering: Arc<AtomicUsize>,
    /// For the next link opened: the storage server's word that a volume is
    /// warm, and what it writes, reaches the worker only `warm_late_ms` (2 s
    /// when 0) late.
    warm_late: Arc<AtomicUsize>,
    warm_late_ms: Arc<std::sync::atomic::AtomicU64>,
    /// While set, the worker's KnownStore, and all it says after it, waits
    /// here: the window in which the worker's KnownStore is on its way.
    known_held: Arc<std::sync::atomic::AtomicBool>,
}

fn take_one(count: &AtomicUsize) -> bool {
    count
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
            left.checked_sub(1)
        })
        .is_ok()
}

#[tonic::async_trait]
impl StorageLink for Between {
    async fn talk(
        &self,
        request: Request<Streaming<wire::TalkRequest>>,
    ) -> Result<Response<tonic::codegen::BoxStream<wire::TalkAnswer>>, Status> {
        let mut from_worker = request.into_inner();
        let (to_server, for_server) = mpsc::channel::<wire::TalkRequest>(256);
        let (to_worker, for_worker) = mpsc::channel::<Result<wire::TalkAnswer, Status>>(256);
        let mut server = StorageLinkClient::new(virtax_program::unix_channel(&self.to))
            .talk(ReceiverStream::new(for_server))
            .await?
            .into_inner();
        let (refusing, tampering) = (Arc::clone(&self.refusing), Arc::clone(&self.tampering));
        let known_held = Arc::clone(&self.known_held);
        let refused = to_worker.clone();
        // The conversation ends with the storage server's side of it, as a
        // storage server that stops ends it, and the worker talks again.
        let ended = CancellationToken::new();
        let ending = ended.clone();
        tokio::spawn(async move {
            use wire::ordered::Order as O;
            loop {
                let mut said = tokio::select! {
                    () = ended.cancelled() => return,
                    said = from_worker.message() => match said {
                        Ok(Some(said)) => said,
                        _ => return,
                    },
                };
                if let Some(wire::talk_request::FromWorker::Ordered(wire::Ordered {
                    order: Some(O::Keep(keep)),
                    ..
                })) = &mut said.from_worker
                {
                    if take_one(&refusing) {
                        let failed = wire::TalkAnswer {
                            said: Some(wire::talk_answer::Said::Told(wire::Told {
                                told: Some(wire::told::Told::Failed(wire::TellFailed {
                                    order: Some(wire::Ordered {
                                        order: Some(O::Keep(keep.clone())),
                                        trace: None,
                                    }),
                                    why: format!("no such point {}", keep.point),
                                    ..Default::default()
                                })),
                            })),
                        };
                        let _ = refused.send(Ok(failed)).await;
                        continue;
                    }
                    if take_one(&tampering) {
                        keep.state = b"other bytes than the vmm saved".to_vec();
                    }
                }
                if matches!(
                    &said.from_worker,
                    Some(wire::talk_request::FromWorker::Ordered(wire::Ordered {
                        order: Some(O::KnownStore(_)),
                        ..
                    }))
                ) {
                    while known_held.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
                if to_server.send(said).await.is_err() {
                    return;
                }
            }
        });
        let late_ms = match self.warm_late_ms.load(Ordering::SeqCst) {
            0 => 2000,
            ms => ms,
        };
        let late = take_one(&self.warm_late)
            .then(|| tokio::time::Instant::now() + Duration::from_millis(late_ms));
        tokio::spawn(async move {
            let _ending = ending.drop_guard();
            while let Some(answer) = server.next().await {
                let warm = matches!(
                    &answer,
                    Ok(wire::TalkAnswer {
                        said: Some(wire::talk_answer::Said::Told(wire::Told {
                            told: Some(wire::told::Told::Warm(_))
                        }))
                    })
                );
                if let Some(until) = late
                    && warm
                    && tokio::time::Instant::now() < until
                {
                    let to_worker = to_worker.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep_until(until).await;
                        let _ = to_worker.send(answer).await;
                    });
                    continue;
                }
                if to_worker.send(answer).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(for_worker))))
    }
}

/// The worker's program: its work loop and the link, in a runtime of their
/// own, so that stopping it ends every task it had, as the end of its process
/// does. The vmms and the storage server are not in it.
struct Running {
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
    runtime: tokio::runtime::Runtime,
}

/// A cluster of one control node and this worker, with the storage server.
struct Staged {
    directory: tempfile::TempDir,
    control: Arc<Nodes>,
    real: Arc<Real>,
    memories: Memories,
    states: Arc<States>,
    processes: Arc<FakeProcesses>,
    between: Between,
    stop: CancellationToken,
    worker: Option<Running>,
    storage: Option<Serving>,
    silences: crate::work::Silences,
    after_waking: Duration,
    _logs: tracing::dispatcher::DefaultGuard,
}

/// The storage server, as its own program: stopped and started again apart
/// from the worker.
struct Serving {
    stop: CancellationToken,
    served: tokio::task::JoinHandle<Result<(), virtax_storage::Error>>,
}

/// Serves the storage server of `directory`'s storage.toml, until `stop` or
/// its own stop.
fn serve_storage(directory: &Path, memories: &Memories, stop: &CancellationToken) -> Serving {
    std::fs::create_dir_all(directory.join("local")).unwrap();
    let stop = stop.child_token();
    let (config, module, sockets) = (
        virtax_storage::Config::load(&directory.join("storage.toml")).unwrap(),
        Arc::new(memories.clone()),
        virtax_storage::Sockets {
            blocks: directory.join("blocks.sock"),
            link: directory.join("link.sock"),
        },
    );
    let served = tokio::spawn({
        let stop = stop.clone();
        async move { virtax_storage::serve(config, module, &sockets, stop).await }
    });
    Serving { stop, served }
}

/// What this file's tests log, to their own output and only while each runs:
/// made once, so that every callsite is registered with it.
fn logs() -> &'static tracing::Dispatch {
    static LOGS: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
    LOGS.get_or_init(|| {
        tracing::Dispatch::new(
            tracing_subscriber::fmt()
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_env("VIRTAX_LOG")
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
                )
                .with_test_writer()
                .finish(),
        )
    })
}

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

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

fn worker_says(machine: &str) -> Option<String> {
    crate::waiting::reason(&MachineId::from(machine), crate::waiting::Source::Worker)
}

fn change(change: cluster::change::Change) -> cluster::Change {
    cluster::Change {
        change: Some(change),
    }
}

impl Staged {
    /// `place` picks this test's own addresses on loopback.
    async fn up(place: u8) -> Self {
        Self::up_with(
            place,
            crate::work::Silences {
                any: Duration::from_secs(30),
                saving: Duration::from_secs(120),
            },
        )
        .await
    }

    async fn up_with(place: u8, silences: crate::work::Silences) -> Self {
        Self::up_lingering(place, silences, Duration::ZERO).await
    }

    /// A machine's task lingers `after_waking` after it woke the work.
    async fn up_lingering(
        place: u8,
        silences: crate::work::Silences,
        after_waking: Duration,
    ) -> Self {
        let logs = tracing::dispatcher::set_default(logs());
        let directory = tempfile::tempdir().unwrap();
        let [_, b, c, _] = virtax_program::testing::loopback().octets();
        let (control_at, worker_at) = (
            Ipv4Addr::new(127, b, c, 100 + 2 * place),
            Ipv4Addr::new(127, b, c, 101 + 2 * place),
        );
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

        let memories = Memories::default();
        let pools = directory.path().join("storage.toml");
        std::fs::write(
            &pools,
            format!(
                "node = \"worker-0\"\nlocal = \"{}\"\nqueues = 2\npush_before_stop_seconds = 1\n\n[pools.p0]\nfile = \"{}\"\nsize = {POOL}\n",
                directory.path().join("local").display(),
                directory.path().join("pool").display(),
            ),
        )
        .unwrap();
        let sockets = virtax_storage::Sockets {
            blocks: directory.path().join("blocks.sock"),
            link: directory.path().join("link.sock"),
        };
        let storage = serve_storage(directory.path(), &memories, &stop);
        let between = Between {
            to: sockets.link.clone(),
            refusing: Arc::default(),
            tampering: Arc::default(),
            warm_late: Arc::default(),
            warm_late_ms: Arc::default(),
            known_held: Arc::default(),
        };
        {
            let (between, at, stop) = (
                between.clone(),
                directory.path().join("between.sock"),
                stop.clone(),
            );
            tokio::spawn(async move {
                virtax_program::serve_unix(
                    tonic::transport::Server::builder()
                        .add_service(StorageLinkServer::new(between)),
                    &at,
                    stop,
                )
                .await
            });
        }

        let real = Real::start(
            Node::Learner(Learner::Worker(virtax_cluster::Worker {
                name: NodeName::from("worker-0".to_owned()),
                at: NodeAddress::from(worker_at.to_string()),
            })),
            common.clone(),
            &directory.path().join("worker"),
            vec![crate::state::Stretch {
                on: "p0".into(),
                from: 0,
                to: POOL,
            }],
            Fitted {
                kernel: directory.path().join("no-kernel"),
                command_line: String::new(),
                firmware: Some(directory.path().join("no-firmware")),
                inside: None,
                kek: None,
            },
        )
        .await
        .unwrap();
        serve_cluster(real.cluster(), worker_at, false, &stop);
        tokio::time::timeout(PATIENCE, async {
            while control.leader().is_none() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the control node leads");
        learns(
            &control,
            &Learner::Worker(virtax_cluster::Worker {
                name: NodeName::from("worker-0".to_owned()),
                at: NodeAddress::from(worker_at.to_string()),
            }),
        )
        .await;
        let states = Arc::new(States::default());
        let processes = Arc::new(FakeProcesses {
            states: Some(Arc::clone(&states)),
            serving: Some(tokio::runtime::Handle::current()),
            ..FakeProcesses::default()
        });
        let mut staged = Self {
            directory,
            control,
            real,
            memories,
            states,
            processes,
            between,
            stop,
            worker: None,
            storage: Some(storage),
            silences,
            after_waking,
            _logs: logs,
        };
        staged
            .propose(cluster::change::Change::Join(cluster::JoinNode {
                name: "worker-0".into(),
                at: worker_at.to_string(),
                kind: cluster::NodeKind::Worker as i32,
                applies: Some(virtax_cluster::APPLIES),
            }))
            .await;
        staged
            .propose(cluster::change::Change::CreateNetwork(
                cluster::CreateNetwork {
                    extern_: None,
                    own: None,
                    id: "net-0".into(),
                    made: None,
                    described: None,
                    range: None,
                },
            ))
            .await;
        staged.start_worker();
        staged
    }

    fn start_worker(&mut self) {
        let directory = self.directory.path().to_owned();
        let (real, memories, processes, silences, after_waking) = (
            Arc::clone(&self.real),
            self.memories.clone(),
            Arc::clone(&self.processes),
            self.silences,
            self.after_waking,
        );
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .on_thread_start(|| std::mem::forget(tracing::dispatcher::set_default(logs())))
            .enable_all()
            .build()
            .unwrap();
        let stop = CancellationToken::new();
        let working = runtime.spawn({
            let stop = stop.clone();
            async move {
                let pools = virtax_storage::Config::load(&directory.join("storage.toml"))?.pools;
                let worker = Worker::new(Parts {
                    cluster: Arc::clone(&real),
                    link: Link::open(directory.join("between.sock"), real),
                    memory: Arc::new(memories),
                    processes,
                    paths: Paths {
                        vmm: "virtax-vmm".into(),
                        vmms: directory.join("vmm"),
                        blocks: directory.join("blocks.sock"),
                        held: directory.join("held.json"),
                        taps: "vx".into(),
                    },
                    spare: 1,
                    sockets: Sockets::default(),
                    maker: Some(Arc::new(crate::maker::Images {
                        node: "worker-0".into(),
                        pools: virtax_images::open_pools(&pools)?,
                        scratch: directory.join("scratch"),
                        reach: Arc::new(virtax_images::Public::default),
                    })),
                    network: None,
                    nets: nets(),
                })?
                .with_silences(silences)
                .with_after_waking(after_waking);
                worker.work(stop).await
            }
        });
        self.worker = Some(Running {
            stop,
            working,
            runtime,
        });
    }

    /// Stops the worker and starts it again, as a restart of its program
    /// does: what it held only in its memory is gone, its vmms and the
    /// storage server go on.
    async fn stop_worker(&mut self) {
        if let Some(running) = self.worker.take() {
            running.stop.cancel();
            running.working.await.unwrap().unwrap();
            running.runtime.shutdown_background();
        }
    }

    async fn restart_worker(&mut self) {
        if let Some(running) = self.worker.take() {
            running.stop.cancel();
            running.working.await.unwrap().unwrap();
            running.runtime.shutdown_background();
        }
        self.start_worker();
    }

    /// Stops the storage server and starts it again over the same pool, with
    /// its local store as it was, or emptied when `emptied`, as a new disk or
    /// an emptied directory leaves it. The worker runs on.
    async fn restart_storage(&mut self, emptied: bool) {
        self.stop_storage().await;
        self.start_storage(emptied);
    }

    /// Stops the storage server; the worker runs on, its link down.
    async fn stop_storage(&mut self) {
        if let Some(serving) = self.storage.take() {
            serving.stop.cancel();
            let _ = serving.served.await;
        }
    }

    /// Starts the storage server again, its local store emptied when
    /// `emptied`.
    fn start_storage(&mut self, emptied: bool) {
        if emptied {
            std::fs::remove_dir_all(self.directory.path().join("local")).unwrap();
        }
        self.storage = Some(serve_storage(
            self.directory.path(),
            &self.memories,
            &self.stop,
        ));
    }

    async fn propose(&self, proposed: cluster::change::Change) -> Vec<u8> {
        let proposed = change(proposed);
        tokio::time::timeout(PATIENCE, async {
            loop {
                match self.control.proposer().propose(proposed.clone()).await {
                    Ok((_, Some(virtax_cluster::apply::Outcome::Done(answer)))) => {
                        return answer.bytes;
                    }
                    Ok((_, Some(virtax_cluster::apply::Outcome::Refused(refusal))))
                        if refusal.detail_type == "virtax.machine.DiskNotLetGo" =>
                    {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    Ok((_, Some(virtax_cluster::apply::Outcome::Refused(refusal)))) => {
                        panic!("the cluster refused {proposed:?}: {}", refusal.reason)
                    }
                    Ok((_, None)) => return Vec::new(),
                    Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        })
        .await
        .expect("a change is agreed in time")
    }

    fn placed(&self, machine: &str) -> Option<cluster::Placed> {
        self.control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Machines>()
            .get(&String::from(machine))
            .cloned()
    }

    async fn until_phase(&self, machine: &str, phase: model::Phase) {
        let reached = tokio::time::timeout(PATIENCE, async {
            loop {
                if self
                    .placed(machine)
                    .is_some_and(|placed| placed.phase() == phase)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if reached.is_err() {
            let placed = self.placed(machine);
            panic!(
                "{machine} is not {phase:?} after {PATIENCE:?}: {:?}, its worker says: {:?}; wrong memory: {:?}",
                placed.as_ref().map(cluster::Placed::phase),
                worker_says(machine),
                self.memories.wrong()
            );
        }
    }

    /// Whether the cluster has the hibernation of `machine` called off: the
    /// machine is wanted running again, and no point of the hibernation is
    /// left.
    fn called_off(&self, machine: &str) -> bool {
        let (_, agreed) = self.control.repository().agreed();
        let wanted = agreed
            .table::<virtax_cluster::state::Machines>()
            .get(&String::from(machine))
            .map(cluster::Placed::wanted);
        wanted == Some(model::Phase::Running)
            && !agreed
                .table::<PointsTaken>()
                .in_order()
                .any(|taken| taken.machine == machine)
    }

    /// What the cluster says of the last move or hibernation of `machine`
    /// that was called off.
    fn said_called_off(&self, machine: &str) -> Option<cluster::CalledOff> {
        self.control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::CallsOff>()
            .get(&String::from(machine))
            .map(|row| row.off().clone())
    }

    async fn disk(&self, id: &str, size: u64) {
        self.propose(cluster::change::Change::CreateDisk(cluster::CreateDisk {
            id: id.into(),
            made: None,
            size,
            described: None,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
        }))
        .await;
        let made = tokio::time::timeout(PATIENCE, async {
            loop {
                let (_, agreed) = self.control.repository().agreed();
                if agreed
                    .table::<virtax_cluster::state::Makings>()
                    .get(&String::from(id))
                    .is_none()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(made.is_ok(), "the disk {id} is made in time");
    }

    /// Makes a machine of `memory` bytes and waits for it to run.
    async fn machine(&self, id: &str, memory: u64) {
        let disk = format!("dsk-{id}");
        self.disk(&disk, SMALL).await;
        self.propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: id.into(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Efi(model::FromEfi {
                        disk,
                        size: Some(model::Size {
                            cpus: 1,
                            memory,
                            most: None,
                        }),
                    })),
                }),
                described: None,
                devices: Vec::new(),
                on: String::new(),
            },
        ))
        .await;
        self.until_phase(id, model::Phase::Running).await;
    }

    async fn hibernate(&self, id: &str) {
        self.propose(cluster::change::Change::HibernateMachine(
            cluster::HibernateMachine { machine: id.into() },
        ))
        .await;
    }

    async fn wake(&self, id: &str) {
        self.propose(cluster::change::Change::WakeMachine(cluster::WakeMachine {
            machine: id.into(),
            on: String::new(),
        }))
        .await;
    }

    /// Wakes a hibernated machine and checks it came back as it was saved:
    /// the vmm took it from the last state it saved of it, and every layer
    /// of its memory came back with the bytes it was saved with.
    async fn wake_and_compare(&self, id: &str) {
        let restored = self.states.restored_of(id).len();
        let brought = self.memories.brought().len();
        self.wake(id).await;
        self.until_phase(id, model::Phase::Running).await;
        assert_eq!(
            self.memories.wrong(),
            Vec::<String>::new(),
            "{id}'s memory came back as saved"
        );
        let restored_now = self.states.restored_of(id);
        assert_eq!(
            restored_now.len(),
            restored + 1,
            "{id} was taken from a state once"
        );
        assert_eq!(
            restored_now.last(),
            self.states.last(id).as_ref(),
            "{id} was taken from the last state saved of it"
        );
        assert!(
            self.memories.brought().len() > brought,
            "{id}'s memory was brought from the pool"
        );
    }

    async fn down(mut self) {
        if let Some(running) = self.worker.take() {
            running.stop.cancel();
            let _ = running.working.await;
            running.runtime.shutdown_background();
        }
        self.stop.cancel();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn one_machine_hibernates_and_wakes_with_its_memory_and_state() {
    let staged = Staged::up(0).await;
    staged.machine("mch-one", SMALL).await;
    staged.hibernate("mch-one").await;
    staged
        .until_phase("mch-one", model::Phase::Hibernated)
        .await;
    staged.wake_and_compare("mch-one").await;
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn three_machines_hibernated_at_once_wake_with_their_memory_and_state() {
    let staged = Staged::up(1).await;
    let machines = ["mch-a", "mch-b", "mch-c"];
    for machine in machines {
        staged.machine(machine, SMALL).await;
    }
    for machine in machines {
        staged.hibernate(machine).await;
    }
    for machine in machines {
        staged.until_phase(machine, model::Phase::Hibernated).await;
    }
    for machine in machines {
        staged.wake_and_compare(machine).await;
    }
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn six_machines_hibernated_one_after_another_without_pause_wake_with_their_memory_and_state()
{
    let staged = Staged::up(2).await;
    let machines: Vec<String> = (1..=6).map(|n| format!("mch-{n}")).collect();
    for machine in &machines {
        staged.machine(machine, SMALL).await;
    }
    for machine in &machines {
        staged.hibernate(machine).await;
        staged.until_phase(machine, model::Phase::Hibernated).await;
    }
    for machine in &machines {
        staged.wake_and_compare(machine).await;
    }
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_whose_first_keep_is_refused_keeps_the_state_after_all() {
    let staged = Staged::up(3).await;
    staged.machine("mch-refused", SMALL).await;
    staged.between.refusing.store(1, Ordering::SeqCst);
    staged.hibernate("mch-refused").await;
    staged
        .until_phase("mch-refused", model::Phase::Hibernated)
        .await;
    assert_eq!(
        staged.between.refusing.load(Ordering::SeqCst),
        0,
        "the first keep was refused"
    );
    staged.wake_and_compare("mch-refused").await;
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_restarted_in_the_middle_of_a_hibernation_completes_it() {
    let mut staged = Staged::up(4).await;
    staged.machine("mch-restart", SMALL).await;
    staged.memories.holding_saves.store(true, Ordering::SeqCst);
    staged.hibernate("mch-restart").await;
    tokio::time::timeout(PATIENCE, async {
        while staged.memories.saves_begun.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine's memory is being saved");
    staged.restart_worker().await;
    staged.memories.holding_saves.store(false, Ordering::SeqCst);
    staged
        .until_phase("mch-restart", model::Phase::Hibernated)
        .await;
    staged.wake_and_compare("mch-restart").await;
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_machine_of_a_gibibyte_hibernates_and_wakes_through_the_pieces_many_times_over() {
    let staged = Staged::up(5).await;
    staged.machine("mch-large", 1 << 30).await;
    staged.hibernate("mch-large").await;
    staged
        .until_phase("mch-large", model::Phase::Hibernated)
        .await;
    staged.wake_and_compare("mch-large").await;
    staged.hibernate("mch-large").await;
    staged
        .until_phase("mch-large", model::Phase::Hibernated)
        .await;
    staged.wake_and_compare("mch-large").await;
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_called_off_leaves_the_machine_running_and_a_later_one_goes_through() {
    let mut staged = Staged::up(6).await;
    staged.machine("mch-off", SMALL).await;
    staged.between.refusing.store(usize::MAX, Ordering::SeqCst);
    staged.hibernate("mch-off").await;
    let id = MachineId::from("mch-off");
    tokio::time::timeout(PATIENCE, async {
        while !worker_says("mch-off").is_some_and(|why| why.contains("no such point")) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the storage server refuses to keep the state");
    staged.states.saves_left("mch-off", 0);
    staged.restart_worker().await;
    tokio::time::timeout(PATIENCE, async {
        while !staged.called_off("mch-off") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the hibernation is called off: after the restart the state cannot be had again");
    assert_eq!(
        staged
            .said_called_off("mch-off")
            .map(|off| cluster::CalledOff { at: None, ..off }),
        Some(cluster::CalledOff {
            doing: cluster::Doing::Hibernation.into(),
            why: String::from(
                "its state could not be saved: its vmm did not give it: the vmm cannot save the machine now"
            ),
            times: 1,
            at: None,
        }),
        "the cluster says the hibernation was called off, and why"
    );
    tokio::time::timeout(PATIENCE, async {
        while staged
            .control
            .repository()
            .agreed()
            .1
            .table::<PointsTaken>()
            .in_order()
            .any(|taken| taken.machine == "mch-off")
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the cluster drops the called-off hibernation's point");
    assert_eq!(
        staged.placed("mch-off").map(|placed| placed.phase()),
        Some(model::Phase::Running)
    );
    assert!(
        staged
            .processes
            .running
            .lock()
            .unwrap()
            .values()
            .any(|(_, vmm)| vmm
                .0
                .lock()
                .unwrap()
                .holding
                .as_ref()
                .is_some_and(|(held, phase)| held.id == "mch-off"
                    && *phase == i32::from(machine::Phase::Running))),
        "the machine runs again"
    );
    assert_eq!(
        staged.placed("mch-off").map(|placed| placed.wanted()),
        Some(model::Phase::Running),
        "the wish goes back to what the machine does"
    );
    staged.between.refusing.store(0, Ordering::SeqCst);
    staged.states.saves_left("mch-off", usize::MAX);
    tokio::time::timeout(PATIENCE, async {
        while crate::waiting::holds(&id, crate::waiting::Source::Worker) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine is as wanted again: its worker no longer says why it waits");
    staged.hibernate("mch-off").await;
    staged
        .until_phase("mch-off", model::Phase::Hibernated)
        .await;
    staged.wake_and_compare("mch-off").await;
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_called_off_after_its_state_was_kept_leaves_no_point_and_a_later_one_goes_through()
 {
    let mut staged = Staged::up(8).await;
    staged.machine("mch-kept-off", SMALL).await;
    staged.memories.holding_saves.store(true, Ordering::SeqCst);
    staged.hibernate("mch-kept-off").await;
    tokio::time::timeout(PATIENCE, async {
        while !staged
            .control
            .repository()
            .agreed()
            .1
            .table::<PointsTaken>()
            .in_order()
            .any(|taken| taken.machine == "mch-kept-off" && taken.kept)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the hibernation's state is kept while its memory is being saved");
    staged.states.saves_left("mch-kept-off", 0);
    staged.restart_worker().await;
    staged.memories.holding_saves.store(false, Ordering::SeqCst);
    tokio::time::timeout(PATIENCE, async {
        while !staged.called_off("mch-kept-off") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the hibernation is called off: after the restart the state cannot be had again");
    assert_eq!(
        staged
            .said_called_off("mch-kept-off")
            .map(|off| cluster::CalledOff { at: None, ..off }),
        Some(cluster::CalledOff {
            doing: cluster::Doing::Hibernation.into(),
            why: String::from(
                "its state could not be saved: its vmm did not give it: the vmm cannot save the machine now"
            ),
            times: 1,
            at: None,
        }),
        "the cluster says the hibernation was called off, and why"
    );
    tokio::time::timeout(PATIENCE, async {
        while staged
            .control
            .repository()
            .agreed()
            .1
            .table::<PointsTaken>()
            .in_order()
            .any(|taken| taken.machine == "mch-kept-off")
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the cluster drops the called-off hibernation's point, kept as it was");
    assert_eq!(
        staged.placed("mch-kept-off").map(|placed| placed.wanted()),
        Some(model::Phase::Running),
        "the wish goes back to what the machine does"
    );
    staged.states.saves_left("mch-kept-off", usize::MAX);
    let id = MachineId::from("mch-kept-off");
    tokio::time::timeout(PATIENCE, async {
        while crate::waiting::holds(&id, crate::waiting::Source::Worker) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine is as wanted again: its worker no longer says why it waits");
    staged.hibernate("mch-kept-off").await;
    staged
        .until_phase("mch-kept-off", model::Phase::Hibernated)
        .await;
    staged.wake_and_compare("mch-kept-off").await;
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bring_that_says_nothing_for_long_is_waited_for_and_never_ordered_twice() {
    let staged = Staged::up_with(
        7,
        crate::work::Silences {
            any: Duration::from_millis(300),
            saving: Duration::from_millis(900),
        },
    )
    .await;
    staged.machine("mch-bring", SMALL).await;
    staged.hibernate("mch-bring").await;
    staged
        .until_phase("mch-bring", model::Phase::Hibernated)
        .await;
    let restored = staged.states.restored_of("mch-bring").len();
    staged.memories.holding_brings.store(true, Ordering::SeqCst);
    staged.wake("mch-bring").await;
    tokio::time::timeout(PATIENCE, async {
        while staged.memories.brings_begun.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine's memory is being brought");
    tokio::time::sleep(Duration::from_secs(4)).await;
    staged
        .memories
        .holding_brings
        .store(false, Ordering::SeqCst);
    staged.until_phase("mch-bring", model::Phase::Running).await;
    assert_eq!(
        staged.memories.brings_begun.load(Ordering::SeqCst),
        1,
        "the layer is brought once, though the bring said nothing for longer than the short silence and the start was tried again"
    );
    assert_eq!(staged.memories.wrong(), Vec::<String>::new());
    let restored_now = staged.states.restored_of("mch-bring");
    assert_eq!(restored_now.len(), restored + 1);
    assert_eq!(
        restored_now.last(),
        staged.states.last("mch-bring").as_ref()
    );
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_asked_for_the_instant_one_is_called_off_goes_through_every_time() {
    let staged = Staged::up(9).await;
    staged.machine("mch-race", SMALL).await;
    for round in 1..=20 {
        let mut agreed = staged
            .control
            .repository()
            .subscribe()
            .expect("a control node tells what it agrees");
        staged.between.tampering.store(1, Ordering::SeqCst);
        staged.hibernate("mch-race").await;
        tokio::time::timeout(PATIENCE, async {
            loop {
                let change = match agreed.recv().await {
                    Ok(agreed) => agreed.change,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        panic!("the control node stopped")
                    }
                };
                let reports = match change.change {
                    Some(cluster::change::Change::Reported(reported)) => vec![reported],
                    Some(cluster::change::Change::ReportedMany(many)) => many.reports,
                    _ => Vec::new(),
                };
                if reports.iter().any(|reported| {
                    matches!(
                        &reported.reported,
                        Some(cluster::reported::Reported::Stayed(stayed)) if stayed.machine == "mch-race"
                    )
                }) {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("round {round}: the hibernation is called off"));
        staged.hibernate("mch-race").await;
        staged
            .until_phase("mch-race", model::Phase::Hibernated)
            .await;
        staged.wake_and_compare("mch-race").await;
    }
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_asked_for_the_instant_a_machine_runs_begins_without_waiting_for_a_tick() {
    let staged = Staged::up(10).await;
    staged.machine("mch-at-once", SMALL).await;
    for round in 1..=5 {
        let saves = staged.memories.saves_begun.load(Ordering::SeqCst);
        let asked = std::time::Instant::now();
        staged.hibernate("mch-at-once").await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while staged.memories.saves_begun.load(Ordering::SeqCst) == saves {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "round {round}: the hibernation has not begun {:?} after it was asked for",
                asked.elapsed()
            )
        });
        staged
            .until_phase("mch-at-once", model::Phase::Hibernated)
            .await;
        staged.wake_and_compare("mch-at-once").await;
    }
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_asked_as_the_machine_s_last_work_ends_begins_without_waiting_for_a_tick() {
    let staged = Staged::up_lingering(
        33,
        crate::work::Silences {
            any: Duration::from_secs(30),
            saving: Duration::from_secs(120),
        },
        Duration::from_millis(300),
    )
    .await;
    staged.machine("mch-ending", SMALL).await;
    for round in 1..=5 {
        let saves = staged.memories.saves_begun.load(Ordering::SeqCst);
        let asked = std::time::Instant::now();
        staged.hibernate("mch-ending").await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while staged.memories.saves_begun.load(Ordering::SeqCst) == saves {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "round {round}: the hibernation has not begun {:?} after it was asked for",
                asked.elapsed()
            )
        });
        staged
            .until_phase("mch-ending", model::Phase::Hibernated)
            .await;
        staged.wake_and_compare("mch-ending").await;
    }
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_point_captured_while_its_machine_was_hibernated_starts_a_machine_with_its_memory_and_state_after_the_wake_and_the_removal()
 {
    let staged = Staged::up(24).await;
    staged.machine("mch-carry-src", SMALL).await;
    staged.hibernate("mch-carry-src").await;
    staged
        .until_phase("mch-carry-src", model::Phase::Hibernated)
        .await;
    let saved = staged
        .states
        .last("mch-carry-src")
        .expect("the hibernation saved a state");
    staged
        .propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: "mch-carry-src".into(),
                point: "pnt-carry".into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: "boot".into(),
                    disk: "dsk-carry-copy".into(),
                    live: "lyr-carry-copy".into(),
                }],
            },
        ))
        .await;
    staged.wake_and_compare("mch-carry-src").await;
    staged
        .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: "mch-carry-src".into(),
            force: true,
            grace: 0,
        }))
        .await;
    staged
        .until_phase("mch-carry-src", model::Phase::Stopped)
        .await;
    staged
        .propose(cluster::change::Change::RemoveMachine(
            cluster::RemoveMachine {
                machine: "mch-carry-src".into(),
            },
        ))
        .await;
    staged.disk("dsk-carry-new", SMALL).await;
    staged
        .propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: "mch-carry-new".into(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Point(model::FromPoint {
                        point: "pnt-carry".into(),
                        disk: "dsk-carry-new".into(),
                    })),
                }),
                described: None,
                devices: Vec::new(),
                on: String::new(),
            },
        ))
        .await;
    staged
        .until_phase("mch-carry-new", model::Phase::Running)
        .await;
    assert_eq!(
        staged.memories.wrong(),
        Vec::<String>::new(),
        "the new machine's memory is the source's as it was hibernated"
    );
    assert_eq!(
        staged.states.restored_of("mch-carry-new"),
        vec![saved],
        "the new machine was taken from the state its source hibernated with"
    );
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_machine_hibernated_and_woken_more_times_than_a_region_may_have_layers_keeps_its_memory_short()
 {
    let staged = Staged::up(25).await;
    staged.machine("mch-short", SMALL).await;
    let mut deepest = 0;
    for _ in 0..66 {
        staged.hibernate("mch-short").await;
        staged
            .until_phase("mch-short", model::Phase::Hibernated)
            .await;
        staged.wake_and_compare("mch-short").await;
        let depth = staged
            .memories
            .kept
            .lock()
            .unwrap()
            .regions
            .values()
            .map(|(under, _, _)| under.len() + 1)
            .max()
            .unwrap_or(0);
        deepest = deepest.max(depth);
    }
    assert!(
        staged.memories.kept.lock().unwrap().merged > 0,
        "the machine's layers were merged"
    );
    assert!(
        deepest <= 64,
        "a region never had more layers than the host module allows: {deepest}"
    );
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_cut_short_by_a_restart_is_finished_and_leaves_nothing_in_the_pool() {
    let mut staged = Staged::up(26).await;
    staged.machine("mch-cut", SMALL).await;
    for _ in 0..7 {
        staged.hibernate("mch-cut").await;
        staged
            .until_phase("mch-cut", model::Phase::Hibernated)
            .await;
        staged.wake_and_compare("mch-cut").await;
    }
    staged.hibernate("mch-cut").await;
    staged
        .until_phase("mch-cut", model::Phase::Hibernated)
        .await;
    staged.memories.holding_saves.store(true, Ordering::SeqCst);
    staged.wake_and_compare("mch-cut").await;
    tokio::time::timeout(PATIENCE, async {
        while staged.memories.kept.lock().unwrap().merged == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine's layers are merged in the host module");
    staged.restart_worker().await;
    staged.memories.holding_saves.store(false, Ordering::SeqCst);
    let chain = |staged: &Staged| -> Vec<String> {
        let kept = staged.memories.kept.lock().unwrap();
        let (under, own, _) = kept.regions.values().next().cloned().expect("a region");
        under
            .iter()
            .chain(std::iter::once(&own))
            .map(|layer| layer.0.clone())
            .collect()
    };
    let agreed_regions = |staged: &Staged| -> Vec<String> {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Regions>()
            .of_machine("mch-cut")
            .flat_map(|region| region.layers.clone())
            .collect()
    };
    tokio::time::timeout(PATIENCE, async {
        while agreed_regions(&staged) != chain(&staged) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the cluster's regions come to the chain the host module has");
    let named: BTreeSet<String> = chain(&staged).into_iter().collect();
    let left: Vec<String> = staged
        .control
        .repository()
        .agreed()
        .1
        .table::<virtax_cluster::state::Layers>()
        .in_order()
        .filter_map(|stored| match &stored.layer.as_ref()?.name {
            Some(cluster::stored_layer_name::Name::Memory(layer))
                if layer.starts_with("mch-cut") && !named.contains(layer) =>
            {
                Some(layer.clone())
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        left,
        Vec::<String>::new(),
        "no layer of the machine that the chain no longer has is left in the pool"
    );
    staged.hibernate("mch-cut").await;
    staged
        .until_phase("mch-cut", model::Phase::Hibernated)
        .await;
    staged.wake_and_compare("mch-cut").await;
    staged.down().await;
}

impl Staged {
    /// Captures `machine` as `point`, with a frozen copy of its boot disk.
    async fn capture(&self, machine: &str, point: &str) {
        self.propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: machine.into(),
                point: point.into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: "boot".into(),
                    disk: format!("dsk-{point}"),
                    live: format!("lyr-{point}"),
                }],
            },
        ))
        .await;
        let ready = tokio::time::timeout(PATIENCE, async {
            while !self
                .control
                .repository()
                .agreed()
                .1
                .table::<Points>()
                .in_order()
                .any(|found| found.id == point && found.ready)
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(ready.is_ok(), "the point {point} is ready in time");
    }

    async fn stop_and_remove(&self, machine: &str) {
        self.propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: machine.into(),
            force: true,
            grace: 0,
        }))
        .await;
        self.until_phase(machine, model::Phase::Stopped).await;
        self.propose(cluster::change::Change::RemoveMachine(
            cluster::RemoveMachine {
                machine: machine.into(),
            },
        ))
        .await;
    }

    /// Makes `machine` from `point` on a copy of the point's own disk, and
    /// checks it came back as the point was taken: its memory page by page,
    /// the state it was taken from, and a disk over the point's frozen one.
    async fn start_from(&self, machine: &str, point: &str, state: &[u8]) {
        let copy = format!("dsk-{machine}");
        self.propose(cluster::change::Change::CopyDisk(cluster::CopyDisk {
            id: copy.clone(),
            made: None,
            disk: format!("dsk-{point}"),
            described: None,
            live: format!("lyr-{machine}"),
            source_live: String::new(),
        }))
        .await;
        self.propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: machine.into(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Point(model::FromPoint {
                        point: point.into(),
                        disk: copy.clone(),
                    })),
                }),
                described: None,
                devices: Vec::new(),
                on: String::new(),
            },
        ))
        .await;
        self.until_phase(machine, model::Phase::Running).await;
        assert_eq!(
            self.memories.wrong(),
            Vec::<String>::new(),
            "{machine}'s memory is the point's, page by page"
        );
        assert_eq!(
            self.states.restored_of(machine),
            vec![state.to_vec()],
            "{machine} was taken from the state the point was taken with"
        );
        let (_, agreed) = self.control.repository().agreed();
        let chain = |volume: &str| -> Vec<String> {
            agreed
                .table::<virtax_cluster::state::Volumes>()
                .get(&String::from(volume))
                .map(|found| {
                    found
                        .chain
                        .iter()
                        .map(|layer| layer.layer.clone())
                        .collect()
                })
                .unwrap_or_default()
        };
        let frozen = chain(&format!("dsk-{point}"));
        assert!(!frozen.is_empty(), "the point's disk is kept");
        assert_eq!(
            chain(&copy)[..frozen.len()],
            frozen[..],
            "{machine}'s disk lies over the point's frozen disk"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_point_captured_while_its_machine_was_hibernated_outlives_a_later_hibernation_and_the_removal()
 {
    let staged = Staged::up(30).await;
    staged.machine("mch-again-src", SMALL).await;
    staged.hibernate("mch-again-src").await;
    staged
        .until_phase("mch-again-src", model::Phase::Hibernated)
        .await;
    let saved = staged.states.last("mch-again-src").expect("a state");
    staged.capture("mch-again-src", "pnt-again").await;
    staged.wake_and_compare("mch-again-src").await;
    staged.hibernate("mch-again-src").await;
    staged
        .until_phase("mch-again-src", model::Phase::Hibernated)
        .await;
    staged.wake_and_compare("mch-again-src").await;
    staged.stop_and_remove("mch-again-src").await;
    staged
        .start_from("mch-again-new", "pnt-again", &saved)
        .await;
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn points_captured_while_hibernated_and_after_the_wake_both_start_machines_as_they_were_taken()
 {
    let staged = Staged::up(31).await;
    staged.machine("mch-twice-src", SMALL).await;
    staged.hibernate("mch-twice-src").await;
    staged
        .until_phase("mch-twice-src", model::Phase::Hibernated)
        .await;
    let hibernated = staged.states.last("mch-twice-src").expect("a state");
    staged.capture("mch-twice-src", "pnt-twice-1").await;
    staged.wake_and_compare("mch-twice-src").await;
    staged.capture("mch-twice-src", "pnt-twice-2").await;
    let running = staged.states.last("mch-twice-src").expect("a state");
    staged.hibernate("mch-twice-src").await;
    staged
        .until_phase("mch-twice-src", model::Phase::Hibernated)
        .await;
    staged.wake_and_compare("mch-twice-src").await;
    staged.stop_and_remove("mch-twice-src").await;
    staged
        .start_from("mch-twice-one", "pnt-twice-1", &hibernated)
        .await;
    staged
        .start_from("mch-twice-two", "pnt-twice-2", &running)
        .await;
    staged.down().await;
}

/// Two copies of a running machine's disk made while its worker's program
/// was stopped leave the state two layers past the one the storage server
/// writes: the worker started again freezes them one at a time, both copies
/// become ready, and the machine, stopped, starts again with its disk whole,
/// with no layer recorded empty by hand.
#[tokio::test(flavor = "multi_thread")]
async fn copies_made_while_the_worker_was_stopped_are_both_ready_and_the_disk_still_starts() {
    let mut staged = Staged::up(33).await;
    staged.machine("mch-ahead", SMALL).await;
    staged.stop_worker().await;
    for copy in ["dsk-ahead-1", "dsk-ahead-2"] {
        staged
            .propose(cluster::change::Change::CopyDisk(cluster::CopyDisk {
                id: copy.into(),
                made: None,
                disk: "dsk-mch-ahead".into(),
                described: None,
                live: format!("{copy}-live"),
                source_live: format!("{copy}-source-live"),
            }))
            .await;
    }
    staged.start_worker();
    let ready = tokio::time::timeout(PATIENCE, async {
        loop {
            let (_, agreed) = staged.control.repository().agreed();
            let ready = |id: &str| {
                agreed
                    .table::<virtax_cluster::state::Disks>()
                    .get(&String::from(id))
                    .is_some_and(|disk| disk.ready)
            };
            if ready("dsk-ahead-1") && ready("dsk-ahead-2") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(ready.is_ok(), "both copies are ready");
    staged
        .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: "mch-ahead".into(),
            force: true,
            grace: 0,
        }))
        .await;
    staged.until_phase("mch-ahead", model::Phase::Stopped).await;
    staged
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: "mch-ahead".into(),
                on: String::new(),
            },
        ))
        .await;
    staged.until_phase("mch-ahead", model::Phase::Running).await;
    staged.down().await;
}

/// A point of a running machine asked for while its worker's program was
/// stopped and two copies left the state two layers past the one the
/// storage server writes: the worker started again captures it, stepping
/// through both layers before its own, so the point and both copies are
/// ready and the machine, stopped, starts again with its disk whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_point_asked_for_while_the_worker_is_two_layers_behind_is_taken_and_every_layer_is_whole()
{
    let mut staged = Staged::up(34).await;
    staged.machine("mch-behind", SMALL).await;
    staged.stop_worker().await;
    for copy in ["dsk-behind-1", "dsk-behind-2"] {
        staged
            .propose(cluster::change::Change::CopyDisk(cluster::CopyDisk {
                id: copy.into(),
                made: None,
                disk: "dsk-mch-behind".into(),
                described: None,
                live: format!("{copy}-live"),
                source_live: format!("{copy}-source-live"),
            }))
            .await;
    }
    staged
        .propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: "mch-behind".into(),
                point: "pnt-behind".into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: "boot".into(),
                    disk: "dsk-pnt-behind".into(),
                    live: "lyr-pnt-behind".into(),
                }],
            },
        ))
        .await;
    staged.start_worker();
    let ready = tokio::time::timeout(PATIENCE, async {
        loop {
            let (_, agreed) = staged.control.repository().agreed();
            let disk = |id: &str| {
                agreed
                    .table::<virtax_cluster::state::Disks>()
                    .get(&String::from(id))
                    .is_some_and(|disk| disk.ready)
            };
            let point = agreed
                .table::<Points>()
                .in_order()
                .any(|point| point.id == "pnt-behind" && point.ready);
            if point && disk("dsk-behind-1") && disk("dsk-behind-2") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(ready.is_ok(), "the point and both copies are ready");
    staged
        .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: "mch-behind".into(),
            force: true,
            grace: 0,
        }))
        .await;
    staged
        .until_phase("mch-behind", model::Phase::Stopped)
        .await;
    staged
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: "mch-behind".into(),
                on: String::new(),
            },
        ))
        .await;
    staged
        .until_phase("mch-behind", model::Phase::Running)
        .await;
    staged.down().await;
}

/// A hibernation asked for while the worker's program was stopped and two
/// copies left the state two layers past the one the storage server writes:
/// the worker started again hibernates the machine, stepping through both
/// layers before its own freeze, so both copies are ready and the machine
/// wakes with its disk whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_asked_for_while_the_worker_is_two_layers_behind_leaves_every_layer_whole() {
    let mut staged = Staged::up(35).await;
    staged.machine("mch-sleepy", SMALL).await;
    staged.stop_worker().await;
    for copy in ["dsk-sleepy-1", "dsk-sleepy-2"] {
        staged
            .propose(cluster::change::Change::CopyDisk(cluster::CopyDisk {
                id: copy.into(),
                made: None,
                disk: "dsk-mch-sleepy".into(),
                described: None,
                live: format!("{copy}-live"),
                source_live: format!("{copy}-source-live"),
            }))
            .await;
    }
    staged.hibernate("mch-sleepy").await;
    staged.start_worker();
    staged
        .until_phase("mch-sleepy", model::Phase::Hibernated)
        .await;
    let ready = tokio::time::timeout(PATIENCE, async {
        loop {
            let (_, agreed) = staged.control.repository().agreed();
            let disk = |id: &str| {
                agreed
                    .table::<virtax_cluster::state::Disks>()
                    .get(&String::from(id))
                    .is_some_and(|disk| disk.ready)
            };
            if disk("dsk-sleepy-1") && disk("dsk-sleepy-2") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(ready.is_ok(), "both copies are ready");
    staged.wake_and_compare("mch-sleepy").await;
    staged.down().await;
}

/// The same, with the storage server's word of what it writes to reaching
/// the worker started again only after the hibernation is under way: the
/// hibernation waits for it, and still steps through both layers.
#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_asked_for_while_two_layers_behind_waits_to_hear_what_its_storage_server_writes()
 {
    let mut staged = Staged::up(37).await;
    staged.machine("mch-told-late", SMALL).await;
    staged.stop_worker().await;
    for copy in ["dsk-told-late-1", "dsk-told-late-2"] {
        staged
            .propose(cluster::change::Change::CopyDisk(cluster::CopyDisk {
                id: copy.into(),
                made: None,
                disk: "dsk-mch-told-late".into(),
                described: None,
                live: format!("{copy}-live"),
                source_live: format!("{copy}-source-live"),
            }))
            .await;
    }
    staged.hibernate("mch-told-late").await;
    staged.between.warm_late.store(1, Ordering::SeqCst);
    staged.start_worker();
    staged
        .until_phase("mch-told-late", model::Phase::Hibernated)
        .await;
    let ready = tokio::time::timeout(PATIENCE, async {
        loop {
            let (_, agreed) = staged.control.repository().agreed();
            let disk = |id: &str| {
                agreed
                    .table::<virtax_cluster::state::Disks>()
                    .get(&String::from(id))
                    .is_some_and(|disk| disk.ready)
            };
            if disk("dsk-told-late-1") && disk("dsk-told-late-2") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(ready.is_ok(), "both copies are ready");
    staged.wake_and_compare("mch-told-late").await;
    staged.down().await;
}

/// A storage server that does not say what it writes the machine's disk to
/// in time, after the worker started again: the hibernation is refused before
/// anything is held, the machine runs on untouched, and once the storage
/// server says it, the hibernation goes through with every layer whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_whose_storage_server_says_too_late_what_it_writes_holds_nothing_until_it_does()
 {
    let mut staged = Staged::up(38).await;
    staged.machine("mch-unsaid", SMALL).await;
    staged.stop_worker().await;
    for copy in ["dsk-unsaid-1", "dsk-unsaid-2"] {
        staged
            .propose(cluster::change::Change::CopyDisk(cluster::CopyDisk {
                id: copy.into(),
                made: None,
                disk: "dsk-mch-unsaid".into(),
                described: None,
                live: format!("{copy}-live"),
                source_live: format!("{copy}-source-live"),
            }))
            .await;
    }
    staged.hibernate("mch-unsaid").await;
    let late = crate::work::TOLD_WARM + Duration::from_secs(4);
    staged
        .between
        .warm_late_ms
        .store(u64::try_from(late.as_millis()).unwrap(), Ordering::SeqCst);
    staged.between.warm_late.store(1, Ordering::SeqCst);
    staged.start_worker();
    let started = Instant::now();
    let mut seen = BTreeSet::new();
    while started.elapsed() < late - Duration::from_secs(1) {
        for (_, vmm) in staged.processes.running.lock().unwrap().values() {
            if let Some((_, phase)) = vmm.0.lock().unwrap().holding.as_ref() {
                seen.insert(*phase);
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        seen,
        BTreeSet::from([i32::from(machine::Phase::Running)]),
        "the machine runs on, never held, while its storage server has not said what it writes"
    );
    staged
        .until_phase("mch-unsaid", model::Phase::Hibernated)
        .await;
    let ready = tokio::time::timeout(PATIENCE, async {
        loop {
            let (_, agreed) = staged.control.repository().agreed();
            let disk = |id: &str| {
                agreed
                    .table::<virtax_cluster::state::Disks>()
                    .get(&String::from(id))
                    .is_some_and(|disk| disk.ready)
            };
            if disk("dsk-unsaid-1") && disk("dsk-unsaid-2") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(ready.is_ok(), "both copies are ready");
    staged.wake_and_compare("mch-unsaid").await;
    staged.down().await;
}

/// A capture whose attempt does not go through on the worker (here, its
/// storage server not saying in time what it writes the disk to) says so on
/// the machine, the point named, while it waits; the word is gone once the
/// capture goes through.
#[tokio::test(flavor = "multi_thread")]
async fn a_capture_not_gone_through_yet_says_so_on_the_machine_until_it_does() {
    let mut staged = Staged::up(39).await;
    staged.machine("mch-cap-says", SMALL).await;
    staged.stop_worker().await;
    let late = crate::work::TOLD_WARM + Duration::from_secs(4);
    staged
        .between
        .warm_late_ms
        .store(u64::try_from(late.as_millis()).unwrap(), Ordering::SeqCst);
    staged.between.warm_late.store(1, Ordering::SeqCst);
    staged.start_worker();
    let started = Instant::now();
    let id = MachineId::from("mch-cap-says");
    let says = || crate::waiting::reason(&id, crate::waiting::Source::Capture);
    let capturing = staged.capture("mch-cap-says", "pnt-cap-says");
    let watching = async {
        let mut said = None;
        while started.elapsed() < late {
            if let Some(why) = says() {
                said = Some(why);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        said
    };
    let ((), said) = tokio::join!(capturing, watching);
    let said = said.expect("the machine says its capture waits");
    assert!(
        said.contains("its capture as point pnt-cap-says has not gone through yet")
            && said.contains("has not said what it writes"),
        "it says which capture waits and why: {said}"
    );
    assert_eq!(
        says(),
        None,
        "the word is gone once the capture went through"
    );
    staged.down().await;
}

/// A point asked of a running machine that stops before its worker took the
/// capture is failed by the cluster; once the worker's own view has it failed
/// (a view still behind it would rightly try the capture), the machine is
/// started again here, and the failed point is never taken: nothing is held
/// still or reported taken for it, and nothing about it is said on the
/// machine.
#[tokio::test(flavor = "multi_thread")]
async fn a_point_failed_by_its_machines_stop_is_never_taken_when_the_machine_runs_again() {
    a_failed_point_and_the_machine_started_again("mch-failed-point", "pnt-failed", false).await;
}

/// As above, with the restarted worker letting the stopped machine's disk go
/// before the machine is started again: the cluster's record froze its live
/// layer for the point, so the storage server makes that layer whole, empty as
/// it is, before it lets the disk go, and the disk opens again from the record.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_disk_was_let_go_after_its_point_failed_runs_again() {
    a_failed_point_and_the_machine_started_again("mch-failed-let-go", "pnt-failed-let-go", true)
        .await;
}

async fn a_failed_point_and_the_machine_started_again(
    machine: &str,
    point: &str,
    let_go_first: bool,
) {
    let point_name = point;
    let mut staged = Staged::up(40).await;
    staged.machine(machine, SMALL).await;
    staged.stop_worker().await;
    staged
        .propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: machine.into(),
                point: point.into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: "boot".into(),
                    disk: format!("dsk-{point}"),
                    live: format!("lyr-{point}"),
                }],
            },
        ))
        .await;
    staged
        .propose(cluster::change::Change::Reported(cluster::Reported {
            by: String::new(),
            reported: Some(cluster::reported::Reported::Transition(
                cluster::Transition {
                    machine: machine.into(),
                    to: model::Phase::Stopped as i32,
                    on: "worker-0".into(),
                },
            )),
            ..Default::default()
        }))
        .await;
    let failed = |staged: &Staged| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<Points>()
            .in_order()
            .find(|point| point.id == point_name)
            .and_then(|point| point.failed.clone())
    };
    assert!(
        failed(&staged).is_some_and(|why| why.contains("stopped")),
        "the cluster failed the point: {:?}",
        failed(&staged)
    );
    let known = crate::names::PointId::from(point);
    tokio::time::timeout(PATIENCE, async {
        while !staged
            .real
            .state()
            .points
            .get(&known)
            .is_some_and(|known| known.failed)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker's view has the point failed");
    staged.start_worker();
    staged.until_phase(machine, model::Phase::Stopped).await;
    if let_go_first {
        tokio::time::timeout(PATIENCE, async {
            while staged
                .processes
                .running
                .lock()
                .unwrap()
                .values()
                .any(|(_, vmm)| {
                    vmm.0
                        .lock()
                        .unwrap()
                        .holding
                        .as_ref()
                        .is_some_and(|(held, _)| held.id == machine)
                })
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the restarted worker lets the stopped machine go, and its disk with it");
    }
    staged
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: machine.into(),
                on: "worker-0".into(),
            },
        ))
        .await;
    staged.until_phase(machine, model::Phase::Running).await;
    let started = Instant::now();
    let mut seen = BTreeSet::new();
    while started.elapsed() < Duration::from_secs(4) {
        for (_, vmm) in staged.processes.running.lock().unwrap().values() {
            if let Some((_, phase)) = vmm.0.lock().unwrap().holding.as_ref() {
                seen.insert(*phase);
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let saved: Vec<usize> = staged
        .processes
        .running
        .lock()
        .unwrap()
        .values()
        .filter_map(|(_, vmm)| {
            let held = vmm.0.lock().unwrap();
            held.holding
                .as_ref()
                .filter(|(held, _)| held.id == machine)
                .map(|_| held.saves)
        })
        .collect();
    assert_eq!(
        saved,
        vec![0],
        "no capture is tried: the vmm that runs the machine again saved nothing of it"
    );
    assert_eq!(
        seen,
        BTreeSet::from([i32::from(machine::Phase::Running)]),
        "the machine is never held still for the failed point"
    );
    let (_, agreed) = staged.control.repository().agreed();
    assert!(
        !agreed
            .table::<PointsTaken>()
            .in_order()
            .any(|taken| taken.point == point_name),
        "nothing is reported taken for it"
    );
    assert!(
        !agreed
            .table::<Points>()
            .in_order()
            .any(|point| point.id == point_name && point.ready),
        "it never becomes ready"
    );
    assert_eq!(
        crate::waiting::reason(&MachineId::from(machine), crate::waiting::Source::Capture),
        None,
        "nothing about it is said on the machine"
    );
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_point_captured_while_its_machine_was_hibernated_outlives_the_machine_stopped() {
    let staged = Staged::up(32).await;
    staged.machine("mch-stopped-src", SMALL).await;
    staged.hibernate("mch-stopped-src").await;
    staged
        .until_phase("mch-stopped-src", model::Phase::Hibernated)
        .await;
    let saved = staged.states.last("mch-stopped-src").expect("a state");
    staged.capture("mch-stopped-src", "pnt-stopped").await;
    staged.stop_and_remove("mch-stopped-src").await;
    staged
        .start_from("mch-stopped-new", "pnt-stopped", &saved)
        .await;
    staged.down().await;
}

/// Has the control node take `learner` in, asking again while the leader
/// has not yet committed its first entry of its term: a membership change
/// waits for that, and a test's control node has only just been elected.
pub(super) async fn learns(control: &Nodes, learner: &Learner) {
    tokio::time::timeout(PATIENCE, async {
        loop {
            match control.learns(learner).await {
                Ok(()) => return,
                Err(error) => {
                    tracing::info!("the control node does not take the worker in yet: {error:#}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    })
    .await
    .expect("the control node takes the worker in");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn how_soon_a_started_worker_is_caught_up() {
    let staged = Staged::up(36).await;
    let started = std::time::Instant::now();
    let before = staged.real.agreed_reports();
    staged.real.caught_up().await;
    println!(
        "caught up {:?} after start_worker; agreed reports of this node before: {before:?}, after: {:?}",
        started.elapsed(),
        staged.real.agreed_reports()
    );
    staged.down().await;
}

/// The cluster's last report of worker-0: its incarnation and sequence.
fn reports_of_worker(staged: &Staged) -> Option<(u64, u64)> {
    staged
        .control
        .repository()
        .agreed()
        .1
        .table::<virtax_cluster::state::ReportedUpTo>()
        .told("worker-0")
}

fn local_report(incarnation: u64) -> cluster::change::Change {
    cluster::change::Change::Reported(cluster::Reported {
        by: String::from("worker-0"),
        incarnation,
        sequence: 1,
        made_of: None,
        reported: Some(cluster::reported::Reported::Local(
            cluster::reported::Local {
                layers: Vec::new(),
                incarnation: 0,
                sequence: 0,
                ..Default::default()
            },
        )),
    })
}

/// A program of worker-0 whose clock stands behind the last start of it the
/// cluster applied takes the incarnation after that start, and its first
/// report is applied, where one stamped from its clock alone is dropped as
/// older. The program that ran until then is outrun: it says so, is held up
/// and reports nothing more, rather than having its reports dropped unseen.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_with_its_clock_behind_the_last_one_has_its_first_report_applied_and_the_older_program_stops()
 {
    let staged = Staged::up(41).await;
    let last = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some((incarnation, _)) = reports_of_worker(&staged) {
                return incarnation;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the cluster has agreed a report of the worker");
    let behind = last - 3_600_000_000_000;
    staged.propose(local_report(behind)).await;
    assert_eq!(
        reports_of_worker(&staged).map(|(incarnation, _)| incarnation),
        Some(last),
        "a report stamped from a clock behind the last start is dropped as older"
    );
    let chosen = crate::real::incarnation_after(behind, Some(last));
    assert_eq!(chosen, last + 1);
    staged.propose(local_report(chosen)).await;
    assert_eq!(
        reports_of_worker(&staged),
        Some((chosen, 1)),
        "the first report of a program past the last start is applied"
    );
    let held = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(why) = staged.real.held() {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the program outrun by a later start of its worker is held up");
    assert!(held.contains("later start of this worker"), "{held}");
    let decided = tokio::time::timeout(
        Duration::from_secs(2),
        staged.real.decide(crate::state::Change::Local {
            kept: Vec::new(),
            agreed: (0, 0),
        }),
    )
    .await;
    assert!(
        decided.is_err(),
        "the outrun program sends no report, so none is taken as decided though the leader would drop it: {decided:?}"
    );
    assert_eq!(reports_of_worker(&staged), Some((chosen, 1)));
    staged.down().await;
}

/// The worker's own view (its `state` and `agreed`) holds the disks being
/// made and the images' layers of the cluster's agreed state, which keeps
/// them as tables: made out of key order, one disk unresolved, one making an
/// image's layer and one waiting for it, and that layer among the images.
#[tokio::test(flavor = "multi_thread")]
async fn the_worker_s_view_holds_the_disks_being_made_and_the_images_layers_of_the_agreed_state() {
    let staged = Staged::up(7).await;
    for disk in ["dsk_z", "dsk_m", "dsk_a"] {
        staged
            .propose(cluster::change::Change::DiskFromImage(
                cluster::DiskFromImage {
                    id: disk.to_owned(),
                    image: "alpine:3.20".to_owned(),
                    live: format!("{disk}-live"),
                    ..Default::default()
                },
            ))
            .await;
    }
    let digest = format!("sha256:{}", "a3".repeat(32));
    for disk in ["dsk_z", "dsk_a"] {
        staged
            .propose(cluster::change::Change::Reported(cluster::Reported {
                reported: Some(cluster::reported::Reported::Resolved(
                    cluster::reported::Resolved {
                        disk: disk.to_owned(),
                        digest: digest.clone(),
                    },
                )),
                ..Default::default()
            }))
            .await;
    }
    let layer = LayerName::from(format!("image-{}-n1", "a3".repeat(12)).as_str());
    let seen = |state: &crate::state::State| {
        let step = |disk: &str| {
            state
                .making
                .get(&VolumeName::from(disk))
                .map(|making| making.step.clone())
        };
        (
            matches!(step("dsk_z"), Some(Step::Make { layer: made, .. }) if made == layer),
            matches!(step("dsk_a"), Some(Step::Wait)),
            matches!(step("dsk_m"), Some(Step::Resolve(_))),
            state.images.contains(&layer),
        )
    };
    tokio::time::timeout(PATIENCE, async {
        while seen(&staged.real.agreed()) != (true, true, true, true) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker's agreed view holds the makings and the image's layer");
    assert_eq!(
        seen(&staged.real.state()),
        (true, true, true, true),
        "and so does its view with its own changes"
    );
    staged.down().await;
}

/// A hibernation called off whose machine its vmm cannot resume: the cluster
/// shows it paused, as its vmm holds it, never running, the hibernation is
/// still said called off, and the machine runs again once it can.
#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_called_off_whose_machine_cannot_resume_is_shown_paused_not_running() {
    let mut staged = Staged::up(11).await;
    staged.machine("mch-stuck", SMALL).await;
    staged.between.refusing.store(usize::MAX, Ordering::SeqCst);
    staged.hibernate("mch-stuck").await;
    tokio::time::timeout(PATIENCE, async {
        while !worker_says("mch-stuck").is_some_and(|why| why.contains("no such point")) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the storage server refuses to keep the state");
    staged.states.saves_left("mch-stuck", 0);
    staged
        .processes
        .starts
        .refusing_resume
        .store(true, Ordering::SeqCst);
    staged.restart_worker().await;
    tokio::time::timeout(PATIENCE, async {
        while !staged.called_off("mch-stuck") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the hibernation is called off though the machine cannot resume");
    tokio::time::timeout(PATIENCE, async {
        while staged.placed("mch-stuck").map(|placed| placed.phase()) != Some(model::Phase::Paused)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine its vmm holds paused is shown paused, not running");
    let why = worker_says("mch-stuck").expect("the machine says why it does not run");
    assert!(why.contains("block boot cannot be had back"), "{why}");
    staged
        .processes
        .starts
        .refusing_resume
        .store(false, Ordering::SeqCst);
    tokio::time::timeout(PATIENCE, async {
        while staged.placed("mch-stuck").map(|placed| placed.phase()) != Some(model::Phase::Running)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine runs again once it can be resumed");
    staged.between.refusing.store(0, Ordering::SeqCst);
    staged.states.saves_left("mch-stuck", usize::MAX);
    staged.down().await;
}

/// A capture held still whose machine its vmm cannot resume after the hold:
/// the cluster shows it paused, as its vmm holds it, never running, it says
/// why, and it runs again once it can be resumed.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_its_vmm_cannot_resume_after_a_hold_is_shown_paused_not_running() {
    let staged = Staged::up(12).await;
    staged.machine("mch-held", SMALL).await;
    staged.until_phase("mch-held", model::Phase::Running).await;
    staged
        .processes
        .starts
        .refusing_resume
        .store(true, Ordering::SeqCst);
    staged
        .propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: "mch-held".into(),
                point: "pnt-held".into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: "boot".into(),
                    disk: "dsk-pnt-held".into(),
                    live: "lyr-pnt-held".into(),
                }],
            },
        ))
        .await;
    tokio::time::timeout(PATIENCE, async {
        while staged.placed("mch-held").map(|placed| placed.phase()) != Some(model::Phase::Paused) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine its vmm holds paused after the hold is shown paused, not running");
    let why = worker_says("mch-held").expect("the machine says why it does not run");
    assert!(
        why.contains("block boot cannot be had back"),
        "the machine says its vmm does not resume it: {why}"
    );
    staged
        .processes
        .starts
        .refusing_resume
        .store(false, Ordering::SeqCst);
    tokio::time::timeout(PATIENCE, async {
        while staged.placed("mch-held").map(|placed| placed.phase()) != Some(model::Phase::Running)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine runs again once it can be resumed");
    staged.down().await;
}
