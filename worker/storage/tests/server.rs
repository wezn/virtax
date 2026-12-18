use std::collections::VecDeque;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::Streaming;
use tonic::transport::Channel;
use virtax_host_module::{MemoryLayerName, Pages};
use virtax_machine::Bytes;
use virtax_storage::engine::{PageSink, PageSource};
use virtax_storage::memory::Module;
use virtax_storage::storage_client::StorageClient;
use virtax_storage::storage_link_client::StorageLinkClient;
use virtax_storage::{
    AnyLayer, AskVolume, Asked, AttachRequest, Config, DetachRequest, Layer, LayerAnswer, Ordered,
    Segment, SegmentAnswer, Sockets, TalkAnswer, TalkRequest, Volume, VolumeAnswer, answered,
    any_layer, asked, layer, ordered, segment, talk_answer, talk_request, told,
};

const PATIENCE: Duration = Duration::from_secs(10);
const POOL: u64 = 4 << 30;

struct Record {
    pool: String,
    next: u64,
    until: u64,
    held: Vec<Segment>,
}

impl Default for Record {
    fn default() -> Self {
        Self {
            pool: "scratch".to_owned(),
            next: 0,
            until: POOL,
            held: Vec::new(),
        }
    }
}

#[path = "server/attach_again.rs"]
mod attach_again;
#[path = "server/known_store.rs"]
mod known_store;
#[path = "server/stop_stall.rs"]
mod stop_stall;

#[derive(Clone, Default)]
struct FakeCluster(Arc<Mutex<Record>>);

impl FakeCluster {
    fn within(pool: &str, from: u64, until: u64) -> Self {
        Self(Arc::new(Mutex::new(Record {
            pool: pool.to_owned(),
            next: from,
            until,
            held: Vec::new(),
        })))
    }

    fn segment(&self, layer: AnyLayer) -> Option<Segment> {
        let mut record = self.0.lock().expect("the record is there");
        let at = record.next;
        if at + virtax_storage::engine::SEGMENT > record.until {
            return None;
        }
        let segment = Segment {
            on: record.pool.clone(),
            at,
            r#use: Some(segment::Use::Held(virtax_storage::Held {
                by: "worker-test".to_owned(),
                layer: Some(layer),
            })),
        };
        record.next += virtax_storage::engine::SEGMENT;
        record.held.push(segment.clone());
        Some(segment)
    }

    fn heard(&self, told: &told::Told) {
        let whole = match told {
            told::Told::Whole(virtax_storage::TellWhole {
                layer: Some(whole), ..
            }) => whole.clone(),
            told::Told::Kept(virtax_storage::TellKept { point, .. }) => state(point),
            _ => return,
        };
        let whole = &whole;
        for segment in &mut self.0.lock().expect("the record is there").held {
            if let Some(segment::Use::Held(held)) = &segment.r#use
                && held.layer.as_ref() == Some(whole)
            {
                segment.r#use = Some(segment::Use::Sealed(virtax_storage::Sealed {
                    layer: Some(whole.clone()),
                }));
            }
        }
    }

    fn holding(&self, layer: &AnyLayer) -> Vec<Segment> {
        self.0
            .lock()
            .expect("the record is there")
            .held
            .iter()
            .filter(|segment| match &segment.r#use {
                Some(segment::Use::Held(virtax_storage::Held { layer: held, .. }))
                | Some(segment::Use::Sealed(virtax_storage::Sealed { layer: held })) => {
                    held.as_ref() == Some(layer)
                }
                _ => false,
            })
            .cloned()
            .collect()
    }

    fn volume(&self, volume: &str, size: u64) -> answered::To {
        let live = format!("{volume}-live");
        answered::To::Volume(VolumeAnswer {
            volume: Some(Volume {
                name: volume.to_owned(),
                size,
                chain: vec![Layer {
                    layer: live.clone(),
                    is: layer::Is::Live.into(),
                }],
                open: Some("worker-test".to_owned()),
                left: None,
            }),
            segments: self.holding(&AnyLayer {
                kind: Some(any_layer::Kind::Disk(live)),
            }),
        })
    }

    fn answer(&self, ask: asked::Ask, size: u64) -> answered::To {
        match ask {
            asked::Ask::Volume(AskVolume { volume }) => self.volume(&volume, size),
            asked::Ask::Segment(virtax_storage::AskSegment { layer, .. }) => {
                match self.segment(layer.expect("a segment is asked for a layer")) {
                    Some(segment) => answered::To::Segment(SegmentAnswer {
                        segment: Some(segment),
                    }),
                    None => answered::To::None(virtax_storage::PoolFull {}),
                }
            }
            asked::Ask::Layer(virtax_storage::AskLayer { layer, .. }) => {
                let segments = self.holding(&memory(&layer));
                answered::To::Layer(LayerAnswer { layer, segments })
            }
            asked::Ask::State(virtax_storage::AskState { point, .. }) => {
                let segments = self.holding(&state(&point));
                answered::To::State(virtax_storage::StateAnswer { point, segments })
            }
            // As a worker of a build before answers what it does not know.
            asked::Ask::Room(_) => answered::To::None(virtax_storage::PoolFull {}),
        }
    }
}

#[derive(Default)]
struct Kept {
    pages: Vec<u8>,
    brought: Vec<u8>,
    finished: bool,
}

#[derive(Clone, Default)]
struct FakeModule(Arc<Mutex<Kept>>);

struct Source(Vec<u8>);

impl PageSource for Source {
    fn pages(&self) -> Vec<Pages> {
        vec![Pages {
            from: Bytes(0),
            size: Bytes(self.0.len() as u64),
        }]
    }

    fn read(&self, from: u64, into: &mut [u8]) -> io::Result<()> {
        let from = usize::try_from(from).map_err(io::Error::other)?;
        into.copy_from_slice(&self.0[from..from + into.len()]);
        Ok(())
    }
}

struct Sink(FakeModule);

impl PageSink for Sink {
    fn write(&self, from: u64, data: &[u8]) -> io::Result<()> {
        let mut kept = self.0.0.lock().expect("the fixture works");
        let from = usize::try_from(from).map_err(io::Error::other)?;
        if kept.brought.len() < from + data.len() {
            kept.brought.resize(from + data.len(), 0);
        }
        kept.brought[from..from + data.len()].copy_from_slice(data);
        Ok(())
    }

    fn finish(&self) -> io::Result<()> {
        self.0.0.lock().expect("the fixture works").finished = true;
        Ok(())
    }
}

impl Module for FakeModule {
    fn outgoing(&self, _: &MemoryLayerName) -> io::Result<Box<dyn PageSource>> {
        Ok(Box::new(Source(
            self.0.lock().expect("the fixture works").pages.clone(),
        )))
    }

    fn incoming(&self, _: &MemoryLayerName) -> io::Result<Box<dyn PageSink>> {
        Ok(Box::new(Sink(self.clone())))
    }
}

struct Server {
    directory: tempfile::TempDir,
    stop: CancellationToken,
    served: tokio::task::JoinHandle<Result<(), virtax_storage::Error>>,
    module: FakeModule,
}

impl Server {
    async fn start() -> Self {
        let fake = FakeModule::default();
        Self::start_with(fake.clone(), Arc::new(fake), None).await
    }

    async fn start_with(
        module: FakeModule,
        serving: Arc<dyn Module>,
        pools: Option<String>,
    ) -> Self {
        Self::start_in(module, serving, pools, None).await
    }

    /// A server whose local store is at `local`, as it is there; without it,
    /// at a new place, with a store its worker already knows.
    async fn start_in(
        module: FakeModule,
        serving: Arc<dyn Module>,
        pools: Option<String>,
        local: Option<PathBuf>,
    ) -> Self {
        Self::start_pushing(module, serving, pools, local, 1).await
    }

    /// As [`Self::start_in`], pushing at most `push_before_stop` seconds when
    /// told to stop.
    async fn start_pushing(
        module: FakeModule,
        serving: Arc<dyn Module>,
        pools: Option<String>,
        local: Option<PathBuf>,
        push_before_stop: u64,
    ) -> Self {
        static LOGS: std::sync::Once = std::sync::Once::new();
        LOGS.call_once(virtax_program::logs);
        let directory = tempfile::tempdir().expect("the fixture works");
        let local = match local {
            Some(local) => local,
            None => {
                let local = directory.path().join("local");
                std::fs::create_dir_all(&local).expect("the fixture works");
                std::fs::write(
                    local.join("store"),
                    "id = \"a-store-the-worker-knows\"\nfresh = false\n\n[behind]\n",
                )
                .expect("the fixture works");
                local
            }
        };
        let config = directory.path().join("storage.toml");
        let pools = pools.unwrap_or_else(|| {
            format!(
                "[pools.scratch]\nfile = \"{}\"\nsize = {POOL}\n",
                directory.path().join("pool").display()
            )
        });
        std::fs::write(
            &config,
            format!(
                "node = \"worker-test\"\nlocal = \"{}\"\nqueues = 2\npush_before_stop_seconds = {push_before_stop}\n\n{pools}",
                local.display(),
            ),
        )
        .expect("the fixture works");
        let config = Config::load(&config).expect("the fixture works");
        let sockets = Sockets {
            blocks: directory.path().join("blocks.sock"),
            link: directory.path().join("link.sock"),
        };
        let stop = CancellationToken::new();
        let served = tokio::spawn({
            let stop = stop.clone();
            async move { virtax_storage::serve(config, serving, &sockets, stop).await }
        });
        let server = Self {
            directory,
            stop,
            served,
            module,
        };
        for socket in [server.blocks(), server.link()] {
            let started = tokio::time::Instant::now();
            while !socket.exists() {
                assert!(started.elapsed() < PATIENCE, "the server never listened");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        server
    }

    fn blocks(&self) -> PathBuf {
        self.directory.path().join("blocks.sock")
    }

    fn link(&self) -> PathBuf {
        self.directory.path().join("link.sock")
    }

    fn storage(&self) -> StorageClient<Channel> {
        StorageClient::new(virtax_program::unix_channel(self.blocks()))
    }

    async fn talk(&self) -> FakeWorker {
        FakeWorker::open(&self.link()).await
    }

    async fn stop(self) {
        let (blocks, link) = (self.blocks(), self.link());
        self.stop.cancel();
        self.served
            .await
            .expect("the fixture works")
            .expect("the fixture works");
        assert!(!blocks.exists() && !link.exists());
    }
}

struct FakeWorker {
    send: UnboundedSender<TalkRequest>,
    said: Streaming<TalkAnswer>,
    cluster: FakeCluster,
    locals: VecDeque<Vec<AnyLayer>>,
    waiting: VecDeque<talk_answer::Said>,
    sizes: Vec<virtax_storage::TellSizes>,
}

impl FakeWorker {
    async fn open(link: &Path) -> Self {
        let mut client = StorageLinkClient::new(virtax_program::unix_channel(link));
        let (send, receive) = unbounded_channel();
        let said = client
            .talk(UnboundedReceiverStream::new(receive))
            .await
            .expect("the fixture works")
            .into_inner();
        Self {
            send,
            said,
            cluster: FakeCluster::default(),
            locals: VecDeque::new(),
            waiting: VecDeque::new(),
            sizes: Vec::new(),
        }
    }

    async fn next(&mut self) -> talk_answer::Said {
        loop {
            let said = tokio::time::timeout(PATIENCE, self.said.message())
                .await
                .expect("the server says something in time")
                .expect("the fixture works")
                .expect("the conversation goes on")
                .said
                .expect("the fixture works");
            match said {
                talk_answer::Said::Told(virtax_storage::Told {
                    told: Some(told::Told::Sizes(sizes)),
                }) => self.sizes.push(sizes),
                said => return said,
            }
        }
    }

    async fn hear(&mut self) -> talk_answer::Said {
        if let Some(said) = self.waiting.pop_front() {
            return said;
        }
        loop {
            match self.next().await {
                talk_answer::Said::Told(virtax_storage::Told {
                    told: Some(told::Told::Local(local)),
                }) => self.locals.push_back(local.layers),
                said => return said,
            }
        }
    }

    async fn local(&mut self) -> Vec<AnyLayer> {
        if let Some(layers) = self.locals.pop_front() {
            return layers;
        }
        loop {
            match self.next().await {
                talk_answer::Said::Told(virtax_storage::Told {
                    told: Some(told::Told::Local(local)),
                }) => return local.layers,
                said => self.waiting.push_back(said),
            }
        }
    }

    async fn asked(&mut self) -> Asked {
        match self.hear().await {
            talk_answer::Said::Asked(asked) => asked,
            talk_answer::Said::Told(told) => panic!("expected a question, heard {told:?}"),
        }
    }

    async fn told(&mut self) -> told::Told {
        loop {
            match self.hear().await {
                talk_answer::Said::Told(told) => {
                    let told = told.told.expect("a tell says something");
                    if matches!(told, told::Told::Saving(_)) {
                        continue;
                    }
                    self.cluster.heard(&told);
                    return told;
                }
                talk_answer::Said::Asked(Asked {
                    question,
                    ask: Some(ask),
                }) => {
                    let to = self.cluster.answer(ask, 0);
                    self.answer(question, to);
                }
                talk_answer::Said::Asked(asked) => panic!("a question of nothing: {asked:?}"),
            }
        }
    }

    fn answer(&self, question: u64, to: answered::To) {
        self.send
            .send(TalkRequest {
                from_worker: Some(talk_request::FromWorker::Answered(
                    virtax_storage::Answered {
                        question,
                        to: Some(to),
                    },
                )),
            })
            .expect("the fixture works");
    }

    fn order(&self, order: ordered::Order) {
        self.send
            .send(TalkRequest {
                from_worker: Some(talk_request::FromWorker::Ordered(Ordered {
                    order: Some(order),
                    trace: None,
                })),
            })
            .expect("the fixture works");
    }

    async fn answer_volume(&mut self, volume: &str, size: u64) {
        let asked = self.asked().await;
        assert_eq!(
            asked.ask,
            Some(asked::Ask::Volume(AskVolume {
                volume: volume.to_owned()
            }))
        );
        let to = self.cluster.volume(volume, size);
        self.answer(asked.question, to);
    }
}

fn memory(name: &str) -> AnyLayer {
    AnyLayer {
        kind: Some(any_layer::Kind::Memory(name.to_owned())),
    }
}

fn state(point: &str) -> AnyLayer {
    AnyLayer {
        kind: Some(any_layer::Kind::State(point.to_owned())),
    }
}

fn free_segment() -> Segment {
    Segment {
        on: "scratch".to_owned(),
        at: 0,
        r#use: Some(segment::Use::Free(virtax_storage::Free {})),
    }
}

#[tokio::test]
async fn a_warm_order_asks_for_the_volume_and_a_vmm_then_attaches_without_asking_again() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-a".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-a", 1 << 20).await;
    // Warm before the attach: an attach that meets the volume still warming
    // warms it itself and asks the worker its record again, which this
    // worker answers once only.
    assert!(matches!(worker.told().await, told::Told::Warm(_)));

    let attached = server
        .storage()
        .attach(AttachRequest {
            volume: "disk-a".to_owned(),
            r#as: "data".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(attached.attached, "disk-a");
    let socket = virtax_storage::vhost_socket(&server.blocks(), &"disk-a".into());
    assert!(socket.exists());

    let detached = server
        .storage()
        .detach(DetachRequest {
            volume: "disk-a".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(detached.detached, "disk-a");
    assert!(!socket.exists());
    drop(worker);
    server.stop().await;
}

#[tokio::test]
async fn attaching_a_volume_the_worker_does_not_know_is_no_such_volume() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    let attaching = tokio::spawn({
        let mut storage = server.storage();
        async move {
            storage
                .attach(AttachRequest {
                    volume: "nowhere".to_owned(),
                    r#as: "data".to_owned(),
                })
                .await
        }
    });
    let asked = worker.asked().await;
    worker.answer(
        asked.question,
        answered::To::Missing(virtax_storage::NoSuchVolume {
            volume: "nowhere".to_owned(),
        }),
    );
    let refused = attaching.await.unwrap().unwrap_err();
    assert_eq!(refused.code(), tonic::Code::NotFound);
    let detail: virtax_storage::NoSuchVolume =
        virtax_program::failure_detail(&refused, "virtax.storage.NoSuchVolume").unwrap();
    assert_eq!(detail.volume, "nowhere");

    let refused = server
        .storage()
        .detach(DetachRequest {
            volume: "nowhere".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::NotFound);
    drop(worker);
    server.stop().await;
}

#[tokio::test]
async fn a_question_waits_while_the_link_is_down_and_is_asked_again_when_it_opens() {
    let server = Server::start().await;
    let attaching = tokio::spawn({
        let mut storage = server.storage();
        async move {
            storage
                .attach(AttachRequest {
                    volume: "disk-b".to_owned(),
                    r#as: "data".to_owned(),
                })
                .await
        }
    });
    let mut first = server.talk().await;
    let asked = first.asked().await;
    drop(first);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!attaching.is_finished());

    let mut second = server.talk().await;
    let again = second.asked().await;
    assert_eq!(again, asked);
    let volume = second.cluster.volume("disk-b", 1 << 20);
    second.answer(again.question + 100, volume.clone());
    second.answer(
        again.question,
        answered::To::Segment(SegmentAnswer {
            segment: Some(free_segment()),
        }),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!attaching.is_finished());
    second.answer(again.question, volume);
    let attached = attaching.await.unwrap().unwrap().into_inner();
    assert_eq!(attached.attached, "disk-b");
    drop(second);
    server.stop().await;
}

#[tokio::test]
async fn a_freeze_is_told_frozen_and_what_was_told_is_told_again_on_a_new_link() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-c".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-c", 1 << 20).await;
    let warm = |live: &str| {
        told::Told::Warm(virtax_storage::TellWarm {
            volume: "disk-c".to_owned(),
            live: live.to_owned(),
            held: false,
        })
    };
    assert_eq!(
        worker.told().await,
        warm("disk-c-live"),
        "warm, with the layer its writes go to"
    );
    worker.order(ordered::Order::Freeze(virtax_storage::OrderFreeze {
        volume: "disk-c".to_owned(),
        live: "disk-c-live-2".to_owned(),
    }));
    let frozen = told::Told::Frozen(virtax_storage::TellFrozen {
        volume: "disk-c".to_owned(),
        live: "disk-c-live-2".to_owned(),
    });
    assert_eq!(worker.told().await, frozen);
    drop(worker);

    let mut again = server.talk().await;
    assert_eq!(
        again.told().await,
        warm("disk-c-live-2"),
        "warm again, with the layer of its last freeze"
    );
    assert_eq!(again.told().await, frozen);
    drop(again);
    server.stop().await;
}

#[tokio::test]
async fn a_saved_layer_of_memory_is_told_whole_and_a_brought_one_is_handed_in_and_told_here() {
    let server = Server::start().await;
    let pages: Vec<u8> = (0..64 * 1024).map(|byte| (byte % 251) as u8).collect();
    server.module.0.lock().unwrap().pages = pages.clone();
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Save(virtax_storage::OrderSave {
        layer: "point-1".to_owned(),
    }));
    let asked = worker.asked().await;
    assert_eq!(
        asked.ask,
        Some(asked::Ask::Layer(virtax_storage::AskLayer {
            layer: "point-1".to_owned(),
            writing: true,
        })),
        "a save first asks whether the pool has the layer already"
    );
    let to = worker.cluster.answer(asked.ask.expect("a question"), 0);
    worker.answer(asked.question, to);
    let asked = worker.asked().await;
    assert_eq!(
        asked.ask,
        Some(asked::Ask::Segment(virtax_storage::AskSegment {
            layer: Some(memory("point-1")),
            lend: 0,
            returns: 0,
        }))
    );
    let to = worker.cluster.answer(asked.ask.expect("a question"), 0);
    worker.answer(asked.question, to);
    assert_eq!(whole_named(worker.told().await), Some(memory("point-1")));

    worker.order(ordered::Order::Bring(virtax_storage::OrderBring {
        layers: vec!["point-1".to_owned()],
    }));
    let asked = worker.asked().await;
    assert_eq!(
        asked.ask,
        Some(asked::Ask::Layer(virtax_storage::AskLayer {
            layer: "point-1".to_owned(),
            writing: false,
        })),
        "a bring reads a layer saved before: its question waits for nothing"
    );
    let to = worker.cluster.answer(asked.ask.expect("a question"), 0);
    worker.answer(asked.question, to);
    assert_eq!(
        worker.told().await,
        told::Told::Here(virtax_storage::TellHere {
            layer: "point-1".to_owned(),
        })
    );
    {
        let kept = server.module.0.lock().unwrap();
        assert!(kept.finished);
        assert!(kept.brought == pages);
    }
    drop(worker);
    server.stop().await;
}

#[tokio::test]
async fn a_kept_state_is_told_kept_and_another_worker_fetches_it_from_the_pool_and_again_after_a_restart()
 {
    let server = Server::start().await;
    let saved: Vec<u8> = (0..50_000).map(|byte| (byte % 253) as u8).collect();
    let mut worker = server.talk().await;
    let assets = "5e".repeat(32);
    let file = server.directory.path().join("seen.assets");
    {
        use std::os::unix::fs::FileExt;
        let seen = std::fs::File::create(&file).expect("a file");
        seen.write_all_at(&[1u8; 4096], 0).expect("written");
        seen.write_all_at(&[2u8; 8192], 2 << 20).expect("written");
        seen.set_len(3 << 20).expect("sized");
    }
    worker.order(ordered::Order::Keep(virtax_storage::OrderKeep {
        point: "p1".to_owned(),
        state: saved.clone(),
        seen: Some(virtax_storage::Seen {
            assets: assets.clone(),
            file: file.display().to_string(),
        }),
    }));
    let told::Told::Kept(kept) = worker.told().await else {
        panic!("the state is kept");
    };
    assert_eq!(kept.point, "p1");
    assert_eq!(
        kept.of.map(|of| of.places.len()),
        Some(1),
        "a state written here from its first names its one place"
    );
    assert_eq!(worker.cluster.holding(&state("p1")).len(), 1);

    let pools = format!(
        "[pools.scratch]\nfile = \"{}\"\nsize = {POOL}\n",
        server.directory.path().join("pool").display()
    );
    let fake = FakeModule::default();
    let other = Server::start_with(fake.clone(), Arc::new(fake), Some(pools)).await;
    let mut elsewhere = other.talk().await;
    elsewhere.cluster = worker.cluster.clone();
    elsewhere.order(ordered::Order::Fetch(virtax_storage::OrderFetch {
        point: "p1".to_owned(),
        seen: false,
    }));
    let fetched = told::Told::Fetched(virtax_storage::TellFetched {
        point: "p1".to_owned(),
        state: saved.clone(),
        seen: None,
    });
    assert_eq!(elsewhere.told().await, fetched);
    elsewhere.order(ordered::Order::Fetch(virtax_storage::OrderFetch {
        point: "p1".to_owned(),
        seen: true,
    }));
    let told::Told::Fetched(with_assets) = elsewhere.told().await else {
        panic!("the state is brought with its assets");
    };
    assert_eq!(with_assets.state, saved);
    let brought = with_assets.seen.clone().expect("the assets came with it");
    assert_eq!(brought.assets, assets);
    assert_ne!(brought.file, file.display().to_string());
    assert_eq!(
        std::fs::read(&brought.file).expect("the assets are a file here"),
        std::fs::read(&file).expect("read")
    );
    let fetched = told::Told::Fetched(with_assets);
    elsewhere.order(ordered::Order::Fetch(virtax_storage::OrderFetch {
        point: "p2".to_owned(),
        seen: false,
    }));
    let told::Told::Failed(failed) = elsewhere.told().await else {
        panic!("a point with no state in the pool is told failed");
    };
    assert!(matches!(
        failed.order.and_then(|order| order.order),
        Some(ordered::Order::Fetch(virtax_storage::OrderFetch { point, .. })) if point == "p2"
    ));
    drop(elsewhere);
    let mut again = other.talk().await;
    again.cluster = worker.cluster.clone();
    while let Ok(replayed) = tokio::time::timeout(Duration::from_millis(300), again.told()).await {
        assert!(
            !matches!(replayed, told::Told::Fetched(_)),
            "a state a worker heard is not told again to the next one"
        );
    }
    again.order(ordered::Order::Fetch(virtax_storage::OrderFetch {
        point: "p1".to_owned(),
        seen: true,
    }));
    let answer = again.told().await;
    let told::Told::Fetched(refetched) = answer else {
        panic!("a worker restarted since fetches the state again: {answer:?}");
    };
    let told::Told::Fetched(fetched) = fetched else {
        unreachable!("fetched above");
    };
    assert_eq!(refetched.state, fetched.state);
    assert_eq!(
        refetched.seen.map(|seen| seen.assets),
        fetched.seen.map(|seen| seen.assets)
    );
    drop(again);
    other.stop().await;
    drop(worker);
    server.stop().await;
}

#[tokio::test]
async fn a_dropped_volume_is_no_longer_served_and_is_told_dropped() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-d".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-d", 1 << 20).await;
    assert!(matches!(worker.told().await, told::Told::Warm(_)));
    server
        .storage()
        .attach(AttachRequest {
            volume: "disk-d".to_owned(),
            r#as: "data".to_owned(),
        })
        .await
        .unwrap();
    let socket = virtax_storage::vhost_socket(&server.blocks(), &"disk-d".into());
    assert!(socket.exists());

    worker.order(ordered::Order::Drop(virtax_storage::OrderDrop {
        volume: "disk-d".to_owned(),
        removed: false,
    }));
    let dropped = told::Told::Dropped(virtax_storage::TellDropped {
        volume: "disk-d".to_owned(),
    });
    assert_eq!(worker.told().await, dropped);
    assert!(!socket.exists());
    let refused = server
        .storage()
        .detach(DetachRequest {
            volume: "disk-d".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::NotFound);
    drop(worker);

    let mut again = server.talk().await;
    again.order(ordered::Order::Drop(virtax_storage::OrderDrop {
        volume: "never-here".to_owned(),
        removed: false,
    }));
    let asked = again.asked().await;
    again.answer(
        asked.question,
        answered::To::Missing(virtax_storage::NoSuchVolume {
            volume: "never-here".to_owned(),
        }),
    );
    assert_eq!(
        again.told().await,
        told::Told::Dropped(virtax_storage::TellDropped {
            volume: "never-here".to_owned(),
        })
    );
    drop(again);
    server.stop().await;
}

fn disk(name: &str) -> AnyLayer {
    AnyLayer {
        kind: Some(any_layer::Kind::Disk(name.to_owned())),
    }
}

#[tokio::test]
async fn the_layers_kept_here_are_told_on_each_link_and_those_not_in_use_are_forgotten() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    assert_eq!(worker.local().await, vec![]);
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-l".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-l", 1 << 20).await;
    assert!(matches!(worker.told().await, told::Told::Warm(_)));
    let local = server.directory.path().join("local");
    std::fs::create_dir_all(local.join("layers/gone-0")).expect("the fixture works");
    std::fs::write(local.join("layers/gone-0/layer"), b"left").expect("the fixture works");
    std::fs::write(local.join("memory/gone-memory"), b"left").expect("the fixture works");
    std::fs::write(local.join("memory/gone-memory.new"), b"left").expect("the fixture works");
    drop(worker);

    let mut worker = server.talk().await;
    let all = vec![disk("disk-l-live"), disk("gone-0"), memory("gone-memory")];
    assert_eq!(worker.local().await, all);
    assert!(matches!(worker.told().await, told::Told::Warm(_)));
    worker.order(ordered::Order::Forget(virtax_storage::OrderForget {
        layers: all.clone(),
    }));
    let told::Told::Failed(failed) = worker.told().await else {
        panic!("a layer still served is refused");
    };
    assert_eq!(
        failed.order.and_then(|order| order.order),
        Some(ordered::Order::Forget(virtax_storage::OrderForget {
            layers: vec![disk("disk-l-live")],
        }))
    );
    assert!(failed.why.contains("served here"), "{}", failed.why);
    worker.order(ordered::Order::Local(virtax_storage::OrderLocal {}));
    assert_eq!(worker.local().await, vec![disk("disk-l-live")]);
    assert!(!local.join("layers/gone-0").exists());
    assert!(!local.join("memory/gone-memory").exists());
    assert!(!local.join("memory/gone-memory.new").exists());

    worker.order(ordered::Order::Forget(virtax_storage::OrderForget {
        layers: vec![state("p1")],
    }));
    worker.order(ordered::Order::Local(virtax_storage::OrderLocal {}));
    assert_eq!(worker.local().await, vec![disk("disk-l-live")]);
    assert!(
        !worker.waiting.iter().any(|said| matches!(
            said,
            talk_answer::Said::Told(virtax_storage::Told {
                told: Some(told::Told::Failed(_))
            })
        )),
        "a point's state is forgotten, though nothing of it is kept here: what was told of it is told no more"
    );
    drop(worker);
    server.stop().await;
}

async fn answer_everything(mut worker: FakeWorker, size: u64) {
    loop {
        let Ok(Some(message)) = worker.said.message().await else {
            return;
        };
        match message.said {
            Some(talk_answer::Said::Asked(Asked {
                question,
                ask: Some(ask),
            })) => {
                let to = worker.cluster.answer(ask, size);
                worker.answer(question, to);
            }
            Some(talk_answer::Said::Told(virtax_storage::Told { told: Some(told) })) => {
                worker.cluster.heard(&told);
            }
            _ => {}
        }
    }
}

const CONNECT: &str = "VIRTAX_TEST_CONNECT";
const ATTACH_BLOCKS: &str = "VIRTAX_TEST_ATTACH_BLOCKS";
const ATTACH_VOLUME: &str = "VIRTAX_TEST_ATTACH_VOLUME";
const ATTACH_EXEC: &str = "VIRTAX_TEST_ATTACH_EXEC";
const CLOSED: i32 = 0;
const OPEN: i32 = 3;

fn helper(name: &str) -> std::process::Command {
    let mut command =
        std::process::Command::new(std::env::current_exe().expect("the test knows itself"));
    command.args([
        "--exact",
        name,
        "--ignored",
        "--quiet",
        "--test-threads",
        "1",
    ]);
    command
}

#[test]
#[ignore = "run by another test as a process of its own"]
fn helper_connect() {
    let Some(path) = std::env::var_os(CONNECT) else {
        return;
    };
    let mut stream = std::os::unix::net::UnixStream::connect(path).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    let mut byte = [0u8; 1];
    let code = match std::io::Read::read(&mut stream, &mut byte) {
        Ok(0) => CLOSED,
        _ => OPEN,
    };
    std::process::exit(code);
}

#[test]
#[ignore = "run by another test as a process of its own"]
fn helper_attach_then_exec() {
    let (Some(blocks), Ok(volume), Ok(exec)) = (
        std::env::var_os(ATTACH_BLOCKS),
        std::env::var(ATTACH_VOLUME),
        std::env::var(ATTACH_EXEC),
    ) else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        StorageClient::new(virtax_program::unix_channel(PathBuf::from(blocks)))
            .attach(AttachRequest {
                volume,
                r#as: "data".to_owned(),
            })
            .await
            .unwrap();
    });
    let mut words = exec.split('\u{1f}');
    let program = words.next().unwrap();
    let error =
        std::os::unix::process::CommandExt::exec(std::process::Command::new(program).args(words));
    panic!("cannot run {program}: {error}");
}

#[tokio::test]
async fn the_volume_is_served_only_to_the_process_that_attached_it() {
    let server = Server::start().await;
    let worker = server.talk().await;
    let answering = tokio::spawn(answer_everything(worker, 1 << 20));
    server
        .storage()
        .attach(AttachRequest {
            volume: "disk-d".to_owned(),
            r#as: "data".to_owned(),
        })
        .await
        .unwrap();
    let socket = virtax_storage::vhost_socket(&server.blocks(), &"disk-d".into());

    let other = tokio::task::spawn_blocking({
        let socket = socket.clone();
        move || {
            helper("helper_connect")
                .env(CONNECT, socket)
                .status()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert_eq!(other.code(), Some(CLOSED), "another process is refused");

    let mut own = std::os::unix::net::UnixStream::connect(&socket).unwrap();
    own.set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let mut byte = [0u8; 1];
    assert!(
        std::io::Read::read(&mut own, &mut byte).is_err(),
        "the process that attached is served"
    );
    drop(own);

    answering.abort();
    server.stop().await;
}

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} names a file the test needs"))
}

async fn boot(server: &Server, volume: &str, stage: &str) -> String {
    let socket = virtax_storage::vhost_socket(&server.blocks(), &volume.into());
    let console = if cfg!(target_arch = "aarch64") {
        "ttyAMA0"
    } else {
        "ttyS0"
    };
    let qemu = [
        format!("qemu-system-{}", std::env::consts::ARCH),
        #[cfg(target_arch = "aarch64")]
        "-machine".to_owned(),
        #[cfg(target_arch = "aarch64")]
        "virt,gic-version=3".to_owned(),
        "-nic".to_owned(),
        "none".to_owned(),
        "-enable-kvm".to_owned(),
        "-cpu".to_owned(),
        "host".to_owned(),
        "-smp".to_owned(),
        "2".to_owned(),
        "-m".to_owned(),
        "512M".to_owned(),
        "-object".to_owned(),
        "memory-backend-memfd,id=memory,size=512M,share=on".to_owned(),
        "-numa".to_owned(),
        "node,memdev=memory".to_owned(),
        "-nographic".to_owned(),
        "-no-reboot".to_owned(),
        "-kernel".to_owned(),
        wanted("VIRTAX_TRY_KERNEL"),
        "-initrd".to_owned(),
        wanted("VIRTAX_TRY_INITRAMFS"),
        "-append".to_owned(),
        format!("console={console} panic=-1 rdinit=/init virtax_stage={stage}"),
        "-chardev".to_owned(),
        format!("socket,id=block,path={}", socket.display()),
        "-device".to_owned(),
        "vhost-user-blk-pci,chardev=block,num-queues=2".to_owned(),
    ];
    let mut child = helper("helper_attach_then_exec")
        .env(ATTACH_BLOCKS, server.blocks())
        .env(ATTACH_VOLUME, volume)
        .env(ATTACH_EXEC, qemu.join("\u{1f}"))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("the helper starts");
    let pid = child.id();
    let output = tokio::task::spawn_blocking(move || {
        let mut output = String::new();
        if let Some(stdout) = child.stdout.as_mut() {
            let _ = std::io::Read::read_to_string(stdout, &mut output);
        }
        let _ = child.wait();
        output
    });
    match tokio::time::timeout(Duration::from_secs(180), output).await {
        Ok(output) => output.expect("the guest's output is read"),
        Err(_) => {
            let _ = std::process::Command::new("kill")
                .arg(pid.to_string())
                .status();
            panic!("the guest did not finish in time");
        }
    }
}

#[tokio::test]
#[ignore = "boots a guest under QEMU: needs KVM, native QEMU and the files VIRTAX_TRY_KERNEL and VIRTAX_TRY_INITRAMFS name"]
async fn a_guest_writes_its_block_through_vhost_user_and_reads_it_back_after_booting_again() {
    let server = Server::start().await;
    let worker = server.talk().await;
    let answering = tokio::spawn(answer_everything(worker, 256 << 20));
    for stage in ["write", "read"] {
        let output = boot(&server, "disk-q", stage).await;
        let line = format!("virtax-check: ok {stage}");
        assert!(
            output.contains(&line),
            "the guest did not say {line:?}:\n{output}"
        );
        let socket = virtax_storage::vhost_socket(&server.blocks(), &"disk-q".into());
        let started = tokio::time::Instant::now();
        while socket.exists() {
            assert!(
                started.elapsed() < PATIENCE,
                "the volume is let go when the vmm is gone"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    answering.abort();
    server.stop().await;
}

struct Mapped {
    address: *mut u8,
    size: usize,
    _memory: virtax_host_module::Memory,
}

impl Mapped {
    fn of(control: &virtax_host_module::Control, region: &virtax_host_module::Region) -> Self {
        let name = virtax_host_module::MemoryName::try_from(format!(
            "virtax-server-{}-{}",
            std::process::id(),
            region.name
        ))
        .expect("a memory name");
        control
            .map(&region.name, &name, Bytes(0))
            .expect("the module maps")
            .expect("the region is there");
        let memory = virtax_host_module::Memory::take(&name)
            .expect("the module takes")
            .expect("the memory is there");
        let size = usize::try_from(memory.size().0).expect("a size");
        // SAFETY: a shared mapping of the memory's descriptor, which Mapped keeps open.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                std::os::fd::AsRawFd::as_raw_fd(memory.file()),
                0,
            )
        };
        assert_ne!(address, libc::MAP_FAILED);
        Self {
            address: address.cast(),
            size,
            _memory: memory,
        }
    }

    fn page(&mut self, index: usize) -> &mut [u8] {
        assert!((index + 1) * 4096 <= self.size);
        // SAFETY: the page lies inside the live, writable mapping.
        unsafe { std::slice::from_raw_parts_mut(self.address.add(index * 4096), 4096) }
    }
}

impl Drop for Mapped {
    fn drop(&mut self) {
        // SAFETY: the address and size are those mmap returned.
        unsafe { libc::munmap(self.address.cast(), self.size) };
    }
}

fn stamp(index: usize) -> u8 {
    (index % 251) as u8 + 1
}

#[tokio::test]
#[ignore = "needs root and the host module loaded"]
async fn a_layer_of_memory_goes_from_the_module_to_the_pool_and_back_into_the_module() {
    const PAGES: usize = 4096;
    let size = Bytes((PAGES * 4096) as u64);
    let control = virtax_host_module::Control::open().unwrap();
    let server = Server::start_with(
        FakeModule::default(),
        virtax_storage::memory::module(),
        None,
    )
    .await;
    let mut worker = server.talk().await;

    let own = |what: &str| {
        MemoryLayerName::try_from(format!("virtax-carried-{}-{what}", std::process::id())).unwrap()
    };
    let region = control.create(size, &[], &own("first")).unwrap().unwrap();
    let mut mapped = Mapped::of(&control, &region);
    for index in (0..PAGES).step_by(3) {
        mapped.page(index).fill(stamp(index));
    }
    let frozen = control.freeze(&region.name, &own("next")).unwrap().unwrap();
    let Some(virtax_host_module::Under::Shared(shared)) = frozen.chain.under.last().cloned() else {
        panic!("a frozen layer is shared");
    };
    worker.order(ordered::Order::Save(virtax_storage::OrderSave {
        layer: shared.as_str().to_owned(),
    }));
    assert_eq!(
        whole_named(worker.told().await),
        Some(memory(shared.as_str()))
    );
    drop(mapped);
    control.remove(&region.name).unwrap().unwrap();
    control.forget(&shared).unwrap().unwrap();

    control.receive(&shared, size).unwrap().unwrap();
    worker.order(ordered::Order::Bring(virtax_storage::OrderBring {
        layers: vec![shared.as_str().to_owned()],
    }));
    assert_eq!(
        worker.told().await,
        told::Told::Here(virtax_storage::TellHere {
            layer: shared.as_str().to_owned(),
        })
    );
    let again = control
        .create(size, std::slice::from_ref(&shared), &own("again"))
        .unwrap()
        .unwrap();
    let mut mapped = Mapped::of(&control, &again);
    for index in 0..PAGES {
        let want = match index % 3 {
            0 => stamp(index),
            _ => 0,
        };
        assert!(
            mapped.page(index).iter().all(|byte| *byte == want),
            "page {index} came back"
        );
    }
    drop(mapped);
    control.remove(&again.name).unwrap().unwrap();
    control.forget(&shared).unwrap().unwrap();
    drop(worker);
    server.stop().await;
}

const LIMIT_BYTES: u64 = 16 << 30;
const LIMIT_TIME: Duration = Duration::from_secs(10);

#[derive(Default)]
struct Patterned {
    size: u64,
    received: std::sync::atomic::AtomicU64,
    wrong: std::sync::atomic::AtomicU64,
    finished: std::sync::atomic::AtomicBool,
}

fn patterned_byte(at: u64) -> u8 {
    ((at / 4096).wrapping_mul(31) ^ (at % 4096)) as u8
}

struct PatternSource(Arc<Patterned>);

impl PageSource for PatternSource {
    fn pages(&self) -> Vec<Pages> {
        vec![Pages {
            from: Bytes(0),
            size: Bytes(self.0.size),
        }]
    }

    fn read(&self, from: u64, into: &mut [u8]) -> io::Result<()> {
        for (offset, byte) in into.iter_mut().enumerate() {
            *byte = patterned_byte(from + offset as u64);
        }
        Ok(())
    }
}

struct PatternSink(Arc<Patterned>);

impl PageSink for PatternSink {
    fn write(&self, from: u64, data: &[u8]) -> io::Result<()> {
        let wrong = data
            .iter()
            .enumerate()
            .filter(|(offset, byte)| **byte != patterned_byte(from + *offset as u64))
            .count();
        self.0
            .wrong
            .fetch_add(wrong as u64, std::sync::atomic::Ordering::Relaxed);
        self.0
            .received
            .fetch_add(data.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    fn finish(&self) -> io::Result<()> {
        self.0
            .finished
            .store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}

struct PatternModule(Arc<Patterned>);

impl Module for PatternModule {
    fn outgoing(&self, _: &MemoryLayerName) -> io::Result<Box<dyn PageSource>> {
        Ok(Box::new(PatternSource(self.0.clone())))
    }

    fn incoming(&self, _: &MemoryLayerName) -> io::Result<Box<dyn PageSink>> {
        Ok(Box::new(PatternSink(self.0.clone())))
    }
}

fn number(name: &str) -> Option<u64> {
    std::env::var(name).ok().map(|value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} is a number"))
    })
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "reaches the pool: run by worker/storage/try/on-pool on a worker"]
async fn a_layer_of_memory_and_a_frozen_layer_of_a_disk_go_into_the_pool_and_memory_comes_back() {
    let over = std::env::var_os("VIRTAX_TRY_OVER_THE_LIMIT").is_some();
    let bytes = number("VIRTAX_TRY_BYTES").unwrap_or(256 << 20);
    assert!(
        over || bytes <= LIMIT_BYTES,
        "{bytes} bytes is over the limit of {LIMIT_BYTES}; refusing without --over-the-limit"
    );
    let from = number("VIRTAX_TRY_POOL_FROM")
        .expect("VIRTAX_TRY_POOL_FROM says where this test may write");
    let until = number("VIRTAX_TRY_POOL_UNTIL")
        .expect("VIRTAX_TRY_POOL_UNTIL says where this test must stop");
    let paths: Vec<String> = wanted("VIRTAX_TRY_PATHS")
        .split(',')
        .map(|path| format!("\"{path}\""))
        .collect();
    let pools = format!(
        "[target]\npaths = [{}]\nsubsystem = \"{}\"\nhost_nqn = \"{}\"\nhost_id = \"{}\"\n\n[pools.pool]\nnguid = \"{}\"\n",
        paths.join(", "),
        wanted("VIRTAX_TRY_SUBSYSTEM"),
        wanted("VIRTAX_TRY_HOST_NQN"),
        wanted("VIRTAX_TRY_HOST_ID"),
        wanted("VIRTAX_TRY_NGUID"),
    );
    let patterned = Arc::new(Patterned {
        size: bytes,
        ..Patterned::default()
    });
    let server = Server::start_with(
        FakeModule::default(),
        Arc::new(PatternModule(patterned.clone())),
        Some(pools),
    )
    .await;
    let mut worker = server.talk().await;
    worker.cluster = FakeCluster::within("pool", from, until);
    let run = format!(
        "{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    );
    let layer = format!("server-try-{run}");
    let volume = format!("server-try-disk-{run}");

    let ran = tokio::time::timeout(
        if over { Duration::MAX } else { LIMIT_TIME },
        async {
            let started = tokio::time::Instant::now();
            worker.order(ordered::Order::Save(virtax_storage::OrderSave {
                layer: layer.clone(),
            }));
            assert_eq!(
                whole_named(worker.told().await),
                Some(memory(&layer))
            );
            let saved = started.elapsed();
            let started = tokio::time::Instant::now();
            worker.order(ordered::Order::Bring(virtax_storage::OrderBring {
                layers: vec![layer.clone()],
            }));
            assert_eq!(
                worker.told().await,
                told::Told::Here(virtax_storage::TellHere {
                    layer: layer.clone(),
                })
            );
            let brought = started.elapsed();
            let rate = |took: Duration| bytes as f64 / took.as_secs_f64() / f64::from(1 << 20);
            eprintln!(
                "virtax-try: {bytes} bytes of memory saved in {saved:?} ({:.0} MiB/s) and brought in {brought:?} ({:.0} MiB/s)",
                rate(saved),
                rate(brought)
            );

            worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
                volume: volume.clone(),
                ..Default::default()
            }));
            worker.answer_volume(&volume, 1 << 30).await;
            worker.order(ordered::Order::Freeze(virtax_storage::OrderFreeze {
                volume: volume.clone(),
                live: format!("{volume}-live-2"),
            }));
            let mut frozen = false;
            let mut whole = false;
            while !(frozen && whole) {
                match worker.told().await {
                    told::Told::Frozen(_) => frozen = true,
                    told::Told::Whole(virtax_storage::TellWhole {
                        layer:
                            Some(AnyLayer {
                                kind: Some(any_layer::Kind::Disk(done)),
                            }),
                        ..
                    }) if done == format!("{volume}-live") => whole = true,
                    _ => {}
                }
            }
            eprintln!("virtax-try: a frozen layer of a disk is whole in the pool");
        },
    )
    .await;
    assert!(
        ran.is_ok(),
        "the run went over {LIMIT_TIME:?}; refusing without --over-the-limit"
    );
    assert!(
        patterned
            .finished
            .load(std::sync::atomic::Ordering::Relaxed)
    );
    assert_eq!(
        patterned
            .received
            .load(std::sync::atomic::Ordering::Relaxed),
        bytes
    );
    assert_eq!(
        patterned.wrong.load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    drop(worker);
    server.stop().await;
}

#[tokio::test]
async fn an_order_that_cannot_be_carried_out_is_told_failed_and_not_again_on_a_new_link() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    let freeze = Ordered {
        order: Some(ordered::Order::Freeze(virtax_storage::OrderFreeze {
            volume: "never-warmed".to_owned(),
            live: "never-live".to_owned(),
        })),
        trace: None,
    };
    worker.order(freeze.order.clone().expect("an order"));
    let told::Told::Failed(failed) = worker.told().await else {
        panic!("the freeze is told failed");
    };
    assert_eq!(failed.order, Some(freeze.clone()));
    assert!(!failed.why.is_empty());

    let unreadable = Ordered {
        order: Some(ordered::Order::Warm(virtax_storage::OrderWarm {
            volume: String::new(),
            ..Default::default()
        })),
        trace: None,
    };
    worker.order(unreadable.order.clone().expect("an order"));
    let told::Told::Failed(failed) = worker.told().await else {
        panic!("an order that cannot be read is told failed");
    };
    assert_eq!(failed.order, Some(unreadable.clone()));
    drop(worker);

    let mut again = server.talk().await;
    while let Ok(next) =
        tokio::time::timeout(std::time::Duration::from_millis(500), again.told()).await
    {
        assert!(
            !matches!(next, told::Told::Failed(_)),
            "a failure a worker heard is not told to the next one: {next:?}"
        );
    }
    drop(again);
    server.stop().await;
}

#[tokio::test]
async fn attaching_a_volume_that_cannot_be_warmed_here_is_cannot_serve() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    let attaching = tokio::spawn({
        let mut storage = server.storage();
        async move {
            storage
                .attach(AttachRequest {
                    volume: "elsewhere".to_owned(),
                    r#as: "data".to_owned(),
                })
                .await
        }
    });
    let asked = worker.asked().await;
    let answered::To::Volume(mut answer) = worker.cluster.volume("elsewhere", 1 << 20) else {
        panic!("a volume answer");
    };
    if let Some(volume) = answer.volume.as_mut() {
        volume.open = Some("another-worker".to_owned());
    }
    worker.answer(asked.question, answered::To::Volume(answer));
    let refused = attaching.await.unwrap().unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    let detail: virtax_storage::CannotServe =
        virtax_program::failure_detail(&refused, "virtax.storage.CannotServe").unwrap();
    assert_eq!(detail.volume, "elsewhere");
    drop(worker);
    server.stop().await;
}

#[tokio::test]
async fn a_volume_of_any_name_is_served_on_a_socket_named_after_a_hash_of_the_name() {
    assert_eq!(
        virtax_storage::vhost_socket_name(&"disk-a".into()),
        "a0583f4d66080363b2ad9b84dece5e0b.sock"
    );
    let server = Server::start().await;
    let worker = server.talk().await;
    let answering = tokio::spawn(answer_everything(worker, 1 << 20));
    let name = format!("machine/7 disk: \u{e9}t\u{e9} {}", "x".repeat(200));
    server
        .storage()
        .attach(AttachRequest {
            volume: name.clone(),
            r#as: "data".to_owned(),
        })
        .await
        .unwrap();
    let socket = virtax_storage::vhost_socket(&server.blocks(), &name.as_str().into());
    assert_eq!(
        socket.parent(),
        Some(server.directory.path().join("vhost").as_path())
    );
    assert!(socket.exists());
    server
        .storage()
        .detach(DetachRequest {
            volume: name,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!socket.exists());
    answering.abort();
    server.stop().await;
}

#[tokio::test]
async fn a_grown_volume_is_served_at_its_new_size_and_never_shrinks() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-g".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-g", 1 << 20).await;
    assert!(matches!(worker.told().await, told::Told::Warm(_)));

    let grow = |size: u64| {
        ordered::Order::Grow(virtax_storage::OrderGrow {
            volume: "disk-g".to_owned(),
            size,
        })
    };
    worker.order(grow(3 << 20));
    worker.order(grow(3 << 20));
    worker.order(grow(2 << 20));
    let told::Told::Failed(failed) = worker.told().await else {
        panic!("a smaller size is told failed");
    };
    assert_eq!(
        failed.order.and_then(|failed| failed.order),
        Some(grow(2 << 20))
    );
    assert!(
        failed.why.contains(&(3u64 << 20).to_string()),
        "{}",
        failed.why
    );
    drop(worker);
    server.stop().await;
}

#[tokio::test]
async fn a_worker_is_told_how_large_each_pool_volume_is_and_told_again_on_a_new_link() {
    let server = Server::start().await;
    for _ in 0..2 {
        let mut worker = server.talk().await;
        worker.order(ordered::Order::Local(virtax_storage::OrderLocal {}));
        worker.local().await;
        let told = worker
            .sizes
            .last()
            .expect("the pool volumes' sizes are told");
        assert!(!told.pools.is_empty(), "{told:?}");
        assert!(told.pools.iter().all(|pool| pool.size > 0), "{told:?}");
        drop(worker);
    }
    server.stop().await;
}

/// Busy threads on every processor but one, while `busy` holds.
fn load(busy: &Arc<std::sync::atomic::AtomicBool>) -> Vec<std::thread::JoinHandle<()>> {
    let cpus = std::thread::available_parallelism().map_or(2, std::num::NonZero::get);
    (1..cpus)
        .map(|_| {
            let busy = Arc::clone(busy);
            std::thread::spawn(move || {
                let mut spin = 0u64;
                while busy.load(std::sync::atomic::Ordering::Relaxed) {
                    spin = std::hint::black_box(spin.wrapping_add(1));
                }
            })
        })
        .collect()
}

fn figures(name: &str, mut took: Vec<Duration>) {
    took.sort();
    let at = |part: f64| took[((took.len() - 1) as f64 * part) as usize];
    eprintln!(
        "{name}: {} rounds, median {:?}, p90 {:?}, p99 {:?}, most {:?}",
        took.len(),
        at(0.5),
        at(0.9),
        at(0.99),
        took[took.len() - 1]
    );
}

/// What a volume held since it was opened costs to take its writes: the
/// round trip of a Resume over the link, from the order to its tell, idle
/// and with every other processor busy. Run with --ignored --nocapture.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn how_long_a_held_volume_takes_to_resume() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    let busy = Arc::new(std::sync::atomic::AtomicBool::new(false));
    for loaded in [false, true] {
        busy.store(loaded, std::sync::atomic::Ordering::Relaxed);
        let spinning = if loaded { load(&busy) } else { Vec::new() };
        let mut took = Vec::new();
        for round in 0..200 {
            let volume = format!("disk-{loaded}-{round}");
            worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
                volume: volume.clone(),
                until_resumed: true,
            }));
            worker.answer_volume(&volume, 1 << 20).await;
            loop {
                if let told::Told::Warm(warm) = worker.told().await
                    && warm.volume == volume
                {
                    assert!(warm.held, "a warm until resumed is held");
                    break;
                }
            }
            let ordered = std::time::Instant::now();
            worker.order(ordered::Order::Resume(virtax_storage::OrderResume {
                volume: volume.clone(),
            }));
            loop {
                if let told::Told::Resumed(resumed) = worker.told().await
                    && resumed.volume == volume
                {
                    break;
                }
            }
            took.push(ordered.elapsed());
        }
        busy.store(false, std::sync::atomic::Ordering::Relaxed);
        for thread in spinning {
            thread.join().expect("a busy thread");
        }
        figures(
            if loaded {
                "resume, loaded"
            } else {
                "resume, idle"
            },
            took,
        );
    }
    server.stop().await;
}

/// A volume warm here already and writable, warmed again for a machine on its
/// way here that has not run here, while no vmm serves it, is held in place:
/// told held, as a volume opened held is.
#[tokio::test]
async fn a_writable_volume_warmed_again_until_resumed_is_held_in_place() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-h".to_owned(),
        until_resumed: false,
    }));
    worker.answer_volume("disk-h", 1 << 20).await;
    loop {
        if let told::Told::Warm(warm) = worker.told().await
            && warm.volume == "disk-h"
        {
            assert!(!warm.held, "a plain warm takes writes");
            break;
        }
    }
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-h".to_owned(),
        until_resumed: true,
    }));
    loop {
        if let told::Told::Warm(warm) = worker.told().await
            && warm.volume == "disk-h"
        {
            assert!(warm.held, "warmed again until resumed, it is held in place");
            break;
        }
    }
    server.stop().await;
}

/// The layer a told whole names, when it names its places: a layer this
/// storage server saved from its first knows them all.
fn whole_named(told: told::Told) -> Option<AnyLayer> {
    match told {
        told::Told::Whole(virtax_storage::TellWhole {
            layer,
            of: Some(of),
        }) if !of.places.is_empty() => layer,
        other => panic!("not a whole naming its places: {other:?}"),
    }
}

/// An open whose question the worker has not answered yet, as a worker just
/// started answers it only once its view has caught up, holds up no forget
/// ordered meanwhile, nor the Local the next link's worker counts on to catch
/// up: the open asks before it takes the engine's opening lock.
#[tokio::test]
async fn an_open_waiting_for_its_answer_holds_up_neither_a_forget_nor_the_next_links_local() {
    let server = Server::start().await;
    let local = server.directory.path().join("local");
    let mut first = server.talk().await;
    assert_eq!(first.local().await, vec![]);
    std::fs::create_dir_all(local.join("layers/gone-0")).expect("the fixture works");
    std::fs::write(local.join("layers/gone-0/layer"), b"left").expect("the fixture works");
    first.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-w".to_owned(),
        ..Default::default()
    }));
    let asked = first.asked().await;
    assert!(matches!(asked.ask, Some(asked::Ask::Volume(_))));
    first.order(ordered::Order::Forget(virtax_storage::OrderForget {
        layers: vec![disk("gone-0")],
    }));
    let forgotten = tokio::time::timeout(PATIENCE, async {
        while local.join("layers/gone-0").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        forgotten.is_ok(),
        "the forget goes on while the open waits for its answer"
    );
    drop(first);

    let mut second = server.talk().await;
    assert_eq!(
        second.local().await,
        vec![],
        "the new link's worker is told what is kept here while the open still waits"
    );
    second.answer_volume("disk-w", 1 << 20).await;
    assert!(matches!(second.told().await, told::Told::Warm(_)));
    drop(second);
    server.stop().await;
}

/// What a worker opening a link hears before the Local the storage server
/// tells of its own as the link opens: what is told again of earlier links.
/// No Local is ordered here, so the next Local the worker hears answers the
/// next one it orders, as long as the link before heard its own Local before
/// it closed.
async fn told_again(server: &Server) -> (FakeWorker, Vec<told::Told>) {
    let mut worker = server.talk().await;
    let _ = worker.local().await;
    let told = worker
        .waiting
        .drain(..)
        .filter_map(|said| match said {
            talk_answer::Said::Told(virtax_storage::Told { told }) => told,
            talk_answer::Said::Asked(_) => None,
        })
        .collect();
    (worker, told)
}

/// A point's state kept here is told kept on every link until the worker
/// orders it forgotten, as it does once the cluster has no record of the
/// point; then it is told no more.
#[tokio::test]
async fn a_kept_state_forgotten_by_order_is_told_kept_no_more() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Keep(virtax_storage::OrderKeep {
        point: "p1".to_owned(),
        state: vec![7; 5000],
        seen: None,
    }));
    assert!(matches!(worker.told().await, told::Told::Kept(_)));
    // The Local the storage server tells as the link opens, heard here: told
    // later, it would reach the next link and be taken for an answer there.
    let _ = worker.local().await;
    drop(worker);
    let kept_p1 = |told: &told::Told| matches!(told, told::Told::Kept(kept) if kept.point == "p1");
    let (worker, told) = told_again(&server).await;
    assert!(told.iter().any(kept_p1), "told kept again: {told:?}");
    worker.order(ordered::Order::Forget(virtax_storage::OrderForget {
        layers: vec![state("p1")],
    }));
    // Carried out in order with the Forget: once it is answered, the Forget is
    // done.
    worker.order(ordered::Order::Local(virtax_storage::OrderLocal {}));
    let mut worker = worker;
    let _ = worker.local().await;
    drop(worker);
    let (worker, told) = told_again(&server).await;
    assert!(
        !told.iter().any(kept_p1),
        "forgotten, it is told kept no more: {told:?}"
    );
    drop(worker);
    server.stop().await;
}

/// A layer whose Forget is refused, as still in use here, is not forgotten:
/// its whole is told again on the next link.
#[tokio::test]
async fn a_layer_whose_forget_is_refused_as_in_use_is_told_whole_again() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Warm(virtax_storage::OrderWarm {
        volume: "disk-u".to_owned(),
        ..Default::default()
    }));
    worker.answer_volume("disk-u", 1 << 20).await;
    assert!(matches!(worker.told().await, told::Told::Warm(_)));
    worker.order(ordered::Order::Freeze(virtax_storage::OrderFreeze {
        volume: "disk-u".to_owned(),
        live: "disk-u-live-2".to_owned(),
    }));
    let frozen = disk("disk-u-live");
    let whole_of = |told: &told::Told| matches!(told, told::Told::Whole(virtax_storage::TellWhole { layer: Some(layer), .. }) if *layer == frozen);
    tokio::time::timeout(PATIENCE, async { while !whole_of(&worker.told().await) {} })
        .await
        .expect("the frozen layer is told whole");
    worker.order(ordered::Order::Forget(virtax_storage::OrderForget {
        layers: vec![frozen.clone()],
    }));
    let told::Told::Failed(failed) = worker.told().await else {
        panic!("a layer of a volume served here is refused");
    };
    assert!(failed.why.contains("served here"), "{}", failed.why);
    let _ = worker.local().await;
    drop(worker);
    let (worker, told) = told_again(&server).await;
    assert!(
        told.iter().any(whole_of),
        "refused, it is told whole again: {told:?}"
    );
    drop(worker);
    server.stop().await;
}
