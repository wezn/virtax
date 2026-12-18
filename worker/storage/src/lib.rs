mod blocks;
pub mod config;
pub mod engine;
pub mod identity;
mod link;
pub mod memory;
mod metered;
mod orders;
mod pools;
/// The vhost-user block server, for the vmm's tests to serve a volume as the
/// storage server does.
#[doc(hidden)]
pub mod vhost;
#[cfg(feature = "testing")]
pub use vhost::reserve_for_tests;
mod wire;

/// Reads what the cluster says of a volume as the engine knows it, for a program
/// that reads a volume from the pool itself.
pub use wire::{Unreadable, volume_answer};

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tower::Layer as _;
use virtax_program::telemetry::grpc::{GrpcServerLayer, GrpcTrust, always_traced, metrics_only};

pub use blocks::socket_name as vhost_socket_name;
pub use config::Config;

tonic::include_proto!("virtax.storage");

pub const METHODS: &[(&str, &[&str])] = include!(concat!(env!("OUT_DIR"), "/methods.rs"));

pub const BLOCKS: &str = "/run/virtax/storage/blocks.sock";
pub const LINK: &str = "/run/virtax/storage/link.sock";

pub struct Sockets {
    pub blocks: PathBuf,
    pub link: PathBuf,
}

pub fn vhost_socket(blocks: &Path, volume: &virtax_machine::VolumeName) -> PathBuf {
    blocks::socket(&vhost_directory(blocks), volume)
}

fn vhost_directory(blocks: &Path) -> PathBuf {
    blocks
        .parent()
        .map_or_else(|| PathBuf::from("vhost"), |parent| parent.join("vhost"))
}

/// Pushes what the pool lacks until `until`, the end of the time the stop
/// gives the push from its signal, or until no worker can be answered.
fn push_before_stopping(
    engine: &engine::Engine,
    link: &link::Link,
    marks: &engine::Marks,
    until: Instant,
) {
    let started = Instant::now();
    while !engine.settle_to(marks, Duration::from_secs(1)) {
        if Instant::now() >= until || link.unanswerable() {
            tracing::warn!(left = ?engine.left_to_push(), "stopping with layers not yet in the pool; they are on this worker's disk and are pushed when their volume is warm here again");
            return;
        }
    }
    tracing::info!(took = ?started.elapsed(), "everything written is in the pool");
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Engine(#[from] engine::EngineError),
    #[error(transparent)]
    Pools(#[from] pools::PoolsError),
    #[error(transparent)]
    Serve(#[from] virtax_program::Error),
    #[error("cannot start looking at the room for writes: {0}")]
    Room(#[source] std::io::Error),
    #[error("cannot read or name the local store: {0}")]
    Store(#[source] std::io::Error),
}

const SIZES: std::time::Duration = std::time::Duration::from_secs(60);

/// Asks every pool volume for its size again every minute, so that a volume
/// made larger is larger here without a restart.
async fn sizes(
    pools: std::collections::HashMap<engine::PoolName, Arc<dyn engine::PoolIo>>,
    link: Arc<link::Link>,
    stop: CancellationToken,
) {
    let mut told = None;
    loop {
        let now: std::collections::BTreeMap<String, u64> = pools
            .iter()
            .map(|(name, pool)| (name.as_str().to_owned(), pool.size()))
            .collect();
        if told.as_ref() != Some(&now) {
            link.sizes(now.clone());
            told = Some(now);
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(SIZES) => {}
        }
        for (name, pool) in &pools {
            let pool = Arc::clone(pool);
            match tokio::task::spawn_blocking(move || pool.refresh()).await {
                Ok(Ok(_)) => {}
                Ok(Err(failure)) => {
                    tracing::warn!(pool = %name, %failure, "cannot read the pool volume's size again")
                }
                Err(_) => return,
            }
        }
    }
}

const DISK_EVERY: std::time::Duration = std::time::Duration::from_secs(10);
const WAITING_EVERY: std::time::Duration = std::time::Duration::from_millis(500);
const WAITING_LONG: std::time::Duration = std::time::Duration::from_secs(1);

async fn tell_waiting(engine: Arc<engine::Engine>, link: Arc<link::Link>, stop: CancellationToken) {
    let mut told: Vec<engine::VolumeName> = Vec::new();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(WAITING_EVERY) => {}
        }
        let looked = engine.clone();
        let Ok(waiting) =
            tokio::task::spawn_blocking(move || looked.waiting_volumes(WAITING_LONG)).await
        else {
            return;
        };
        if waiting != told {
            link.tell(engine::Told::Waiting(waiting.clone()));
            told = waiting;
        }
    }
}

async fn tell_disk(engine: Arc<engine::Engine>, link: Arc<link::Link>, stop: CancellationToken) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(DISK_EVERY) => {}
        }
        let counted = engine.clone();
        match tokio::task::spawn_blocking(move || counted.disk_usage()).await {
            Ok(usage) => link.tell(engine::Told::Disk(usage)),
            Err(_) => return,
        }
    }
}

pub async fn serve(
    config: Config,
    module: Arc<dyn memory::Module>,
    sockets: &Sockets,
    stop: CancellationToken,
) -> Result<(), Error> {
    let link = link::Link::new();
    let (identity, came) = identity::Identity::open(&config.local).map_err(Error::Store)?;
    let identity = Arc::new(identity);
    match came {
        identity::Came::Had => {
            tracing::info!(
                store = identity.id(),
                fresh = identity.fresh(),
                "the local store is the one this server had"
            );
        }
        identity::Came::Adopted => {
            tracing::info!(
                store = identity.id(),
                "the local store a build before kept is named"
            );
        }
        identity::Came::New => tracing::warn!(
            store = identity.id(),
            local = %config.local.display(),
            "the local store is new to this server: a disk the record has open on this worker whose live layer is not in this store is not served, and its machine is stopped. If a disk is to be mounted at this place and is not, stop this server, mount the disk and start the server again: that store serves its disks again. If this worker is new, or its store was emptied on purpose, there is nothing to do"
        ),
    }
    link.keep_identity(identity.clone());
    let pools = pools::open(&config.pools)?;
    tokio::spawn(sizes(pools.clone(), link.clone(), stop.clone()));
    let engine = engine::Engine::new(engine::EngineConfig {
        node: engine::NodeName::from(config.node.as_str()),
        local: config.local.clone(),
        pools,
        chunk: config.chunk,
        segment: engine::SEGMENT,
        cluster: link.clone(),
        pieces: engine::PIECES,
    })?;
    engine.keep_identity(identity);
    let watcher = vhost::Watcher::start(
        Arc::new(vhost::FileSystem(config.local.clone())),
        vhost::BUDGET,
    )
    .map_err(Error::Room)?;
    {
        let engine = Arc::downgrade(&engine);
        watcher.tell_room(move |free, reserve| {
            if let Some(engine) = engine.upgrade() {
                engine.room_seen(free.free, reserve, free.total);
            }
        });
    }
    let blocks = Arc::new(blocks::Blocks::new(
        engine.clone(),
        link.clone(),
        watcher.clone(),
        vhost_directory(&sockets.blocks),
        config.queues.get(),
    ));
    let storage_meter = opentelemetry::global::meter("virtax-storage");
    let _open_volumes = {
        let blocks = blocks.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::VOLUMES_OPEN)
            .with_unit("{volume}")
            .with_callback(move |observer| observer.observe(blocks.open_count(), &[]))
            .build()
    };
    let _unpushed_layers = {
        let engine = engine.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::UNPUSHED_LAYERS)
            .with_unit("{layer}")
            .with_callback(move |observer| {
                observer.observe(engine.left_to_push().len() as u64, &[])
            })
            .build()
    };
    let _local_tight = {
        let engine = engine.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::LOCAL_TIGHT)
            .with_callback(move |observer| observer.observe(u64::from(engine.is_tight()), &[]))
            .build()
    };
    let _writes_waiting = {
        let watcher = watcher.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::WRITES_WAITING)
            .with_unit("{request}")
            .with_callback(move |observer| observer.observe(watcher.stats().writes_waiting, &[]))
            .build()
    };
    let _volumes_waiting = {
        let watcher = watcher.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::VOLUMES_WAITING)
            .with_unit("{volume}")
            .with_callback(move |observer| observer.observe(watcher.stats().volumes_waiting, &[]))
            .build()
    };
    let _local_total = {
        let watcher = watcher.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::LOCAL_TOTAL)
            .with_unit("By")
            .with_callback(move |observer| {
                if let Some(total) = watcher.stats().local_total {
                    observer.observe(total, &[]);
                }
            })
            .build()
    };
    let _local_free = {
        let watcher = watcher.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::LOCAL_FREE)
            .with_unit("By")
            .with_callback(move |observer| {
                if let Some(free) = watcher.stats().local_free {
                    observer.observe(free, &[]);
                }
            })
            .build()
    };
    let orders = orders::Orders::new(engine.clone(), link.clone(), module, blocks.clone());
    tokio::spawn(tell_disk(engine.clone(), link.clone(), stop.clone()));
    tokio::spawn(tell_waiting(engine.clone(), link.clone(), stop.clone()));
    let push_before_stop = config.push_before_stop;
    // When the stop was signalled: both pushes of a stop share its time.
    let signalled = Arc::new(std::sync::OnceLock::<Instant>::new());
    // Where every layer ended when the stop was told: what both pushes
    // push, and no more.
    let marked = Arc::new(std::sync::OnceLock::<engine::Marks>::new());
    let ending = tokio::spawn({
        let link = link.clone();
        let stop = stop.clone();
        let blocks = blocks.clone();
        let engine = engine.clone();
        let signalled = Arc::clone(&signalled);
        let marked = Arc::clone(&marked);
        async move {
            stop.cancelled().await;
            // The push leaves room for the blocks' own stop after it, so
            // that push, blocks and the engine's stop end before the
            // server ends itself, with a margin: see Config::stopping_at_most.
            let until = *signalled.get_or_init(Instant::now)
                + push_before_stop.saturating_sub(blocks::SERVED);
            let _ = marked.set(engine.mark());
            let waiting = link.clone();
            let _ = tokio::task::spawn_blocking(move || {
                // The disks are served while the push runs, so a machine
                // writing on goes on through the stop's push; what it writes
                // meanwhile is pushed with the rest, until the deadline.
                push_before_stopping(&engine, &waiting, marked.get().expect("marked"), until);
                blocks.stop();
                engine.write_out();
            })
            .await;
            link.stop();
        }
    });
    let blocks_layer = GrpcServerLayer::new(GrpcTrust::Internal, METHODS, always_traced);
    let link_layer = GrpcServerLayer::new(GrpcTrust::Internal, METHODS, metrics_only);
    let served = tokio::try_join!(
        virtax_program::serve_unix(
            Server::builder().add_service(
                blocks_layer.layer(storage_server::StorageServer::from_arc(blocks.clone())),
            ),
            &sockets.blocks,
            stop.clone(),
        ),
        virtax_program::serve_unix(
            Server::builder().add_service(link_layer.layer(
                storage_link_server::StorageLinkServer::new(link::LinkService {
                    link: link.clone(),
                    orders,
                }),
            )),
            &sockets.link,
            stop,
        ),
    );
    match &served {
        Ok(_) => {
            let _ = ending.await;
        }
        Err(_) => ending.abort(),
    }
    link.stop();
    let stopping = blocks.clone();
    let left = push_before_stop.saturating_sub(signalled.get_or_init(Instant::now).elapsed());
    let _ = tokio::task::spawn_blocking(move || {
        stopping.stop();
        match marked.get() {
            Some(marks) => engine.push_to_then_stop(marks, left),
            None => engine.push_then_stop(left),
        };
    })
    .await;
    served?;
    Ok(())
}
