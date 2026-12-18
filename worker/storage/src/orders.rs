use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use virtax_host_module::MemoryLayerName;
use virtax_machine::VolumeName;

use crate::blocks::Blocks;
use crate::engine::{
    AnyLayer, DropFor, Engine, EngineError, LayerName, LocalLayer, PointId, PoolName, Refused,
    SeenFile, Tail, Told,
};
use crate::link::Link;
use crate::memory::Module;
use crate::wire::{self, Order};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Subject {
    Volume(VolumeName),
    Memory(MemoryLayerName),
    Point(PointId),
    Local,
}

#[derive(Debug, Clone)]
enum Job {
    Warm {
        volume: VolumeName,
        until_resumed: bool,
    },
    Freeze {
        volume: VolumeName,
        live: LayerName,
    },
    Save(MemoryLayerName),
    Bring(MemoryLayerName),
    Keep {
        point: PointId,
        state: Vec<u8>,
        seen: Option<SeenFile>,
    },
    Fetch {
        point: PointId,
        seen: bool,
    },
    Drop {
        volume: VolumeName,
        removed: bool,
    },
    Grow {
        volume: VolumeName,
        size: u64,
    },
    Forget(Vec<AnyLayer>),
    Local,
    KnownStore {
        store: String,
        volumes: Vec<VolumeName>,
    },
    Release(VolumeName),
    Resume(VolumeName),
    GiveUp(VolumeName),
    Follow {
        volume: VolumeName,
        through: Option<u64>,
        held: Vec<(PoolName, u64)>,
    },
    TakeOver {
        volume: VolumeName,
        tail: Tail,
        until_resumed: bool,
    },
    Unfollow(VolumeName),
    KeepLog {
        volume: VolumeName,
        live: LayerName,
        from: u64,
    },
}

/// The longest a release waits for a volume's live layer to reach the pool
/// before it takes the volume back and fails.
const RELEASING: std::time::Duration = std::time::Duration::from_secs(10);

impl Job {
    fn subject(&self) -> Subject {
        match self {
            Self::Warm { volume, .. }
            | Self::Freeze { volume, .. }
            | Self::Drop { volume, .. }
            | Self::Grow { volume, .. }
            | Self::Release(volume)
            | Self::Resume(volume)
            | Self::GiveUp(volume)
            | Self::Follow { volume, .. }
            | Self::TakeOver { volume, .. }
            | Self::Unfollow(volume)
            | Self::KeepLog { volume, .. } => Subject::Volume(volume.clone()),
            Self::Save(layer) | Self::Bring(layer) => Subject::Memory(layer.clone()),
            Self::Keep { point, .. } | Self::Fetch { point, .. } => Subject::Point(point.clone()),
            Self::Forget(_) | Self::Local | Self::KnownStore { .. } => Subject::Local,
        }
    }

    fn ordered(&self) -> crate::Ordered {
        crate::Ordered {
            order: Some(match self {
                Self::Warm {
                    volume,
                    until_resumed,
                } => crate::ordered::Order::Warm(crate::OrderWarm {
                    volume: volume.as_str().to_owned(),
                    until_resumed: *until_resumed,
                }),
                Self::Freeze { volume, live } => {
                    crate::ordered::Order::Freeze(crate::OrderFreeze {
                        volume: volume.as_str().to_owned(),
                        live: live.as_str().to_owned(),
                    })
                }
                Self::Save(layer) => crate::ordered::Order::Save(crate::OrderSave {
                    layer: layer.as_str().to_owned(),
                }),
                Self::Bring(layer) => crate::ordered::Order::Bring(crate::OrderBring {
                    layers: vec![layer.as_str().to_owned()],
                }),
                Self::Keep { point, state, seen } => {
                    crate::ordered::Order::Keep(crate::OrderKeep {
                        point: point.as_str().to_owned(),
                        state: state.clone(),
                        seen: seen.as_ref().map(wire::seen_out),
                    })
                }
                Self::Fetch { point, seen } => crate::ordered::Order::Fetch(crate::OrderFetch {
                    point: point.as_str().to_owned(),
                    seen: *seen,
                }),
                Self::Drop { volume, removed } => crate::ordered::Order::Drop(crate::OrderDrop {
                    volume: volume.as_str().to_owned(),
                    removed: *removed,
                }),
                Self::Grow { volume, size } => crate::ordered::Order::Grow(crate::OrderGrow {
                    volume: volume.as_str().to_owned(),
                    size: *size,
                }),
                Self::Forget(layers) => crate::ordered::Order::Forget(crate::OrderForget {
                    layers: layers.iter().map(wire::any_layer_out).collect(),
                }),
                Self::Local => crate::ordered::Order::Local(crate::OrderLocal {}),
                Self::KnownStore { store, volumes } => {
                    crate::ordered::Order::KnownStore(crate::OrderKnownStore {
                        store: store.clone(),
                        volumes: volumes
                            .iter()
                            .map(|volume| volume.as_str().to_owned())
                            .collect(),
                    })
                }
                Self::Release(volume) => crate::ordered::Order::Release(crate::OrderRelease {
                    volume: volume.as_str().to_owned(),
                }),
                Self::Resume(volume) => crate::ordered::Order::Resume(crate::OrderResume {
                    volume: volume.as_str().to_owned(),
                }),
                Self::GiveUp(volume) => crate::ordered::Order::GiveUp(crate::OrderGiveUp {
                    volume: volume.as_str().to_owned(),
                }),
                Self::Follow {
                    volume,
                    through: None,
                    ..
                } => crate::ordered::Order::Follow(crate::OrderFollow {
                    volume: volume.as_str().to_owned(),
                }),
                Self::Follow {
                    volume,
                    through: Some(through),
                    held,
                } => crate::ordered::Order::FollowTo(crate::OrderFollowTo {
                    volume: volume.as_str().to_owned(),
                    through: *through,
                    held: held
                        .iter()
                        .map(|(on, at)| crate::Segment {
                            on: on.as_str().to_owned(),
                            at: *at,
                            r#use: None,
                        })
                        .collect(),
                }),
                Self::TakeOver {
                    volume,
                    tail,
                    until_resumed,
                } => crate::ordered::Order::TakeOver(crate::OrderTakeOver {
                    volume: volume.as_str().to_owned(),
                    live: tail.live.as_str().to_owned(),
                    end: tail.end,
                    sequence: tail.seq,
                    newest_slot: tail.newest.map(|newest| u32::from(newest.slot)),
                    newest_at: tail.newest.map(|newest| newest.at),
                    until_resumed: *until_resumed,
                }),
                Self::Unfollow(volume) => crate::ordered::Order::Unfollow(crate::OrderUnfollow {
                    volume: volume.as_str().to_owned(),
                }),
                Self::KeepLog { volume, live, from } => {
                    crate::ordered::Order::KeepLog(crate::OrderKeepLog {
                        volume: volume.as_str().to_owned(),
                        live: live.as_str().to_owned(),
                        from: *from,
                    })
                }
            }),
            trace: None,
        }
    }

    fn kind_name(&self) -> Option<&'static str> {
        match self {
            Self::Warm { .. } => Some("warm"),
            Self::Freeze { .. } => Some("freeze"),
            Self::Save(_) => Some("save"),
            Self::Bring(_) => Some("bring"),
            Self::Keep { .. } => Some("keep"),
            Self::Fetch { .. } => Some("fetch"),
            Self::Drop { .. } => Some("drop"),
            Self::Grow { .. } => Some("grow"),
            Self::Forget(_) => Some("forget"),
            Self::Local | Self::KnownStore { .. } => None,
            Self::Release(_) => Some("release"),
            Self::Resume(_) => Some("resume"),
            Self::GiveUp(_) => Some("give up"),
            Self::Follow { through: None, .. } => Some("follow"),
            Self::Follow {
                through: Some(_), ..
            } => Some("follow to"),
            Self::TakeOver { .. } => Some("take over"),
            Self::Unfollow(_) => Some("unfollow"),
            Self::KeepLog { .. } => Some("keep log"),
        }
    }
}

struct QueuedJob {
    job: Job,
    trace: Option<virtax_program::TraceContext>,
    /// When it was queued behind its subject's other jobs.
    queued: std::time::Instant,
}

#[derive(Debug, thiserror::Error)]
enum Failed {
    #[error(transparent)]
    Engine(#[from] EngineError),
    #[error("the host module's storage device refused")]
    Module(#[source] std::io::Error),
    #[error(
        "volume {volume} still takes requests: {rings} of its queues run, and it is let go only once its vmm has stopped them"
    )]
    Serving { volume: VolumeName, rings: usize },
}

pub struct Orders {
    engine: Arc<Engine>,
    link: Arc<Link>,
    module: Arc<dyn Module>,
    blocks: Arc<Blocks>,
    queues: Mutex<HashMap<Subject, VecDeque<QueuedJob>>>,
    /// The logs a worker asked to keep that are not this server's to keep
    /// (the volume is not open here, or its live layer is another): each said
    /// once, not at every order of a move's rounds.
    keeps_refused: Mutex<std::collections::HashSet<(VolumeName, LayerName)>>,
    /// Where each volume followed here was last read up to, for the bytes a
    /// switch's follow reads.
    followed_at: Mutex<HashMap<VolumeName, u64>>,
}

impl Orders {
    pub fn new(
        engine: Arc<Engine>,
        link: Arc<Link>,
        module: Arc<dyn Module>,
        blocks: Arc<Blocks>,
    ) -> Arc<Self> {
        Arc::new(Self {
            engine,
            link,
            module,
            blocks,
            queues: Mutex::new(HashMap::new()),
            keeps_refused: Mutex::new(std::collections::HashSet::new()),
            followed_at: Mutex::new(HashMap::new()),
        })
    }

    fn queues(&self) -> MutexGuard<'_, HashMap<Subject, VecDeque<QueuedJob>>> {
        self.queues.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn order(self: &Arc<Self>, order: Order) {
        self.order_with_trace(order, None);
    }

    pub fn order_with_trace(
        self: &Arc<Self>,
        order: Order,
        trace: Option<virtax_program::TraceContext>,
    ) {
        tracing::info!(?order, "ordered");
        let jobs = match order {
            Order::Warm {
                volume,
                until_resumed,
            } => vec![Job::Warm {
                volume,
                until_resumed,
            }],
            Order::Freeze { volume, live } => vec![Job::Freeze { volume, live }],
            Order::Save(layer) => vec![Job::Save(layer)],
            Order::Bring(layers) => layers.into_iter().map(Job::Bring).collect(),
            Order::Keep { point, state, seen } => vec![Job::Keep { point, state, seen }],
            Order::Fetch { point, seen } => vec![Job::Fetch { point, seen }],
            Order::Drop { volume, removed } => vec![Job::Drop { volume, removed }],
            Order::Grow { volume, size } => vec![Job::Grow { volume, size }],
            Order::Forget(layers) => vec![Job::Forget(layers)],
            Order::Local => vec![Job::Local],
            Order::KnownStore { store, volumes } => vec![Job::KnownStore { store, volumes }],
            Order::Release(volume) => vec![Job::Release(volume)],
            Order::Resume(volume) => vec![Job::Resume(volume)],
            Order::GiveUp(volume) => vec![Job::GiveUp(volume)],
            Order::Follow(volume) => vec![Job::Follow {
                volume,
                through: None,
                held: Vec::new(),
            }],
            Order::FollowTo {
                volume,
                through,
                held,
            } => vec![Job::Follow {
                volume,
                through: Some(through),
                held,
            }],
            Order::TakeOver {
                volume,
                tail,
                until_resumed,
            } => vec![Job::TakeOver {
                volume,
                tail,
                until_resumed,
            }],
            Order::Unfollow(volume) => vec![Job::Unfollow(volume)],
            Order::KeepLog { volume, live, from } => vec![Job::KeepLog { volume, live, from }],
        };
        for job in jobs {
            self.queue(QueuedJob {
                job,
                trace: trace.clone(),
                queued: std::time::Instant::now(),
            });
        }
    }

    fn queue(self: &Arc<Self>, queued: QueuedJob) {
        let subject = queued.job.subject();
        let mut queues = self.queues();
        if let Some(waiting) = queues.get_mut(&subject) {
            waiting.push_back(queued);
            return;
        }
        queues.insert(subject.clone(), VecDeque::new());
        drop(queues);
        let orders = self.clone();
        let ordered = queued.job.ordered();
        let working = subject.clone();
        let spawned = std::thread::Builder::new()
            .name("virtax-order".into())
            .spawn(move || orders.work(working, queued));
        if let Err(error) = spawned {
            self.queues().remove(&subject);
            self.link.failed(
                ordered,
                format!("cannot start a thread for the order: {error}"),
            );
        }
    }

    fn work(&self, subject: Subject, first: QueuedJob) {
        let mut queued = first;
        loop {
            let span = queued.job.kind_name().map(|kind| {
                let span = tracing::info_span!(
                    parent: None,
                    "virtax.storage.order",
                    otel.name = virtax_program::telemetry::metrics::spans::STORAGE_ORDER,
                    "virtax.storage.order" = kind,
                );
                virtax_program::telemetry::propagate::parent_span(&span, queued.trace.as_ref());
                span
            });
            let _entered = span.as_ref().map(tracing::Span::enter);
            let job = &queued.job;
            let waited = queued.queued.elapsed();
            match std::panic::catch_unwind(AssertUnwindSafe(|| self.carry_out(job, waited))) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => self.link.failed_as(
                    job.ordered(),
                    causes(&error),
                    matches!(error, Failed::Engine(EngineError::TakesWrites(_))),
                ),
                Err(panic) => {
                    let why = panicked(panic.as_ref());
                    tracing::error!(?job, %why, "carrying out an order panicked; it is answered as failed and the next order goes on");
                    self.link.failed(
                        job.ordered(),
                        format!("the storage server failed while carrying it out: {why}"),
                    );
                }
            }
            drop(_entered);
            drop(span);
            let mut queues = self.queues();
            match queues.get_mut(&subject).and_then(VecDeque::pop_front) {
                Some(next) => queued = next,
                None => {
                    queues.remove(&subject);
                    return;
                }
            }
        }
    }

    fn forget_followed(&self, volume: &VolumeName) {
        self.followed_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(volume);
    }

    /// Carries out `job`, which waited `waited` behind its subject's jobs
    /// before it began.
    fn carry_out(&self, job: &Job, waited: std::time::Duration) -> Result<(), Failed> {
        match job {
            Job::Warm {
                volume,
                until_resumed,
            } => {
                let disk = match until_resumed {
                    true => self.engine.warm_until_resumed(volume)?,
                    false => self.engine.warm(volume)?,
                };
                if *until_resumed && !disk.held() {
                    match self.blocks.rings(volume) {
                        0 => disk.hold(),
                        rings => {
                            return Err(Failed::Serving {
                                volume: volume.clone(),
                                rings,
                            });
                        }
                    }
                }
                self.link.tell(Told::Warm {
                    volume: volume.clone(),
                    live: self.engine.live_of(volume),
                    held: disk.held(),
                });
            }
            Job::Keep { point, state, seen } => {
                self.engine.keep_state_seeing(point, state, seen.as_ref())?;
            }
            Job::Fetch { point, seen } => {
                self.engine.fetch_state_seeing(point, *seen)?;
            }
            Job::Drop { volume, removed } => {
                let dropping = match removed {
                    true => DropFor::Removal,
                    false => DropFor::Stop,
                };
                self.blocks.let_go(volume);
                self.engine.drop_volume_for(volume, dropping)?;
            }
            Job::Grow { volume, size } => {
                if self.engine.grow(volume, *size)? {
                    self.blocks.grown(volume);
                }
            }
            Job::Freeze { volume, live } => {
                self.engine.freeze(volume, live.clone())?;
            }
            Job::Release(volume) => {
                let serving = || -> Result<(), Failed> {
                    match self.blocks.rings(volume) {
                        0 => Ok(()),
                        rings => Err(Failed::Serving {
                            volume: volume.clone(),
                            rings,
                        }),
                    }
                };
                serving()?;
                let released = self.engine.release(volume, RELEASING)?;
                if let Err(still) = serving() {
                    self.engine.resume(volume)?;
                    return Err(still);
                }
                self.link.tell(Told::Released(released));
            }
            Job::Resume(volume) => {
                self.engine.resume(volume)?;
                self.link.tell(Told::Resumed(volume.clone()));
            }
            Job::GiveUp(volume) => {
                if let Some(disk) = self.engine.disk(volume) {
                    disk.end_waiting();
                }
                self.blocks.let_go(volume);
                self.engine.give_up_volume(volume)?;
            }
            Job::Follow {
                volume,
                through,
                held,
            } => {
                let began = std::time::Instant::now();
                let followed = self.engine.follow_carrying(volume, *through, held)?;
                let before = self
                    .followed_at
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(volume.clone(), followed.at);
                // A follow given where a switch let the disk go (the places
                // its live layer holds come with it): one a move, said with
                // how long it waited behind the volume's other jobs.
                if let Some(through) = through
                    && !held.is_empty()
                {
                    tracing::info!(
                        %volume,
                        through,
                        at = followed.at,
                        waited_us = waited.as_micros(),
                        took_us = began.elapsed().as_micros(),
                        read_bytes = before.map(|before| followed.at.saturating_sub(before)),
                        "a disk let go for a switch is followed here up to where it was let go"
                    );
                }
                self.link.tell(Told::Followed {
                    volume: volume.clone(),
                    followed,
                });
            }
            Job::TakeOver {
                volume,
                tail,
                until_resumed,
            } => {
                self.forget_followed(volume);
                let disk = self.engine.take_over(volume, tail, *until_resumed)?;
                self.link.tell(Told::Warm {
                    volume: volume.clone(),
                    live: self.engine.live_of(volume),
                    held: disk.held(),
                });
            }
            Job::Unfollow(volume) => {
                self.forget_followed(volume);
                self.engine.unfollow(volume);
                self.link.unfollowed(volume);
            }
            Job::KeepLog { volume, live, from } => {
                let kept = self.engine.keep_log(volume, live, *from);
                let first = !kept
                    && self
                        .keeps_refused
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert((volume.clone(), live.clone()));
                if first {
                    tracing::info!(%volume, %live, "a log a worker asked to keep for a move is not kept: the volume is not open here, or its live layer is another (said once a volume and layer)");
                }
            }
            Job::Save(layer) => {
                let source = self.module.outgoing(layer).map_err(Failed::Module)?;
                self.engine.save_memory(layer, source.as_ref())?;
                tracing::info!(%layer, "saved");
            }
            Job::Local => {
                self.engine
                    .tell_in_hand(|layers| self.link.tell(Told::Local(layers)))?;
            }
            Job::KnownStore { store, volumes } => match self.engine.known_store(store, volumes)? {
                true => {
                    tracing::info!(%store, "the worker knows this store: it is no longer new");
                    self.link.store_known();
                }
                false => {
                    tracing::warn!(%store, "a worker named another store as known: this one stays new")
                }
            },
            Job::Forget(layers) => {
                let local: Vec<LocalLayer> = layers.iter().filter_map(local_layer).collect();
                let refused = match local.is_empty() {
                    true => Vec::new(),
                    false => self.engine.forget(&local)?,
                };
                let kept: Vec<AnyLayer> = refused_layers(&refused)
                    .into_iter()
                    .map(AnyLayer::from)
                    .collect();
                let forgotten: Vec<AnyLayer> = layers
                    .iter()
                    .filter(|layer| !kept.contains(layer))
                    .cloned()
                    .collect();
                self.link.forgot(&forgotten);
                if !refused.is_empty() {
                    self.link
                        .refused(Job::Forget(kept).ordered(), in_use(&refused));
                }
            }
            Job::Bring(layer) => {
                let sink = match self.module.incoming(layer) {
                    Ok(sink) => sink,
                    Err(refused)
                        if refused.raw_os_error() == Some(libc::EPERM)
                            && self.module.outgoing(layer).is_ok() =>
                    {
                        tracing::info!(%layer, "the layer of memory is here and whole already; it is not brought again");
                        self.link.tell(Told::Here(layer.clone()));
                        return Ok(());
                    }
                    Err(refused) => return Err(Failed::Module(refused)),
                };
                self.engine.bring_memory(layer, sink.as_ref())?;
                tracing::info!(%layer, "brought");
                self.link.tell(Told::Here(layer.clone()));
            }
        }
        Ok(())
    }
}

/// The layer kept on this worker's own disk that `layer` is, if it is one: a
/// point's state is kept nowhere here.
fn local_layer(layer: &AnyLayer) -> Option<LocalLayer> {
    match layer {
        AnyLayer::Disk(name) => Some(LocalLayer::Disk(name.clone())),
        AnyLayer::Memory(name) => Some(LocalLayer::Memory(name.clone())),
        AnyLayer::State(_) => None,
    }
}

fn refused_layers(refused: &[Refused]) -> Vec<LocalLayer> {
    refused
        .iter()
        .map(|refused| refused.layer.clone())
        .collect()
}

fn in_use(refused: &[Refused]) -> String {
    let each: Vec<String> = refused
        .iter()
        .map(|Refused { layer, by }| format!("{layer} is {by}"))
        .collect();
    format!("still in use on this worker: {}", each.join(", "))
}

fn panicked(panic: &(dyn Any + Send)) -> String {
    match (panic.downcast_ref::<&str>(), panic.downcast_ref::<String>()) {
        (Some(why), _) => (*why).to_owned(),
        (_, Some(why)) => why.clone(),
        _ => "a panic that says nothing".to_owned(),
    }
}

fn causes(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::engine::{EngineConfig, NodeName, PageSink, PageSource};
    use crate::vhost;

    struct Panicking;

    impl Module for Panicking {
        fn outgoing(&self, layer: &MemoryLayerName) -> std::io::Result<Box<dyn PageSource>> {
            panic!("the module broke on {layer}");
        }

        fn incoming(&self, _: &MemoryLayerName) -> std::io::Result<Box<dyn PageSink>> {
            Err(std::io::Error::other("no memory comes in here"))
        }
    }

    struct Plenty;

    impl vhost::Room for Plenty {
        fn free(&self) -> std::io::Result<vhost::Free> {
            Ok(vhost::Free {
                free: 1 << 40,
                total: 1 << 40,
            })
        }
    }

    #[test]
    fn an_order_whose_carrying_out_panics_is_answered_as_failed_and_the_next_one_goes_on() {
        let directory = tempfile::tempdir().unwrap();
        let link = Link::new();
        let engine = Engine::new(EngineConfig {
            node: NodeName::from("worker-test"),
            local: directory.path().to_path_buf(),
            pools: HashMap::new(),
            chunk: crate::engine::CHUNK,
            segment: crate::engine::SEGMENT,
            cluster: link.clone(),
            pieces: 4,
        })
        .unwrap();
        let blocks = Arc::new(Blocks::new(
            engine.clone(),
            link.clone(),
            vhost::Watcher::start(Arc::new(Plenty), vhost::BUDGET).unwrap(),
            directory.path().join("vhost"),
            1,
        ));
        let orders = Orders::new(engine, link.clone(), Arc::new(Panicking), blocks);
        let layer = MemoryLayerName::try_from("mem_panics".to_owned()).unwrap();
        orders.order(Order::Save(layer.clone()));
        orders.order(Order::Save(layer));
        let started = Instant::now();
        while link.failures().len() < 2 {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "answered: {:?}",
                link.failures()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        for failed in link.failures() {
            assert!(
                failed.why.contains("the module broke on mem_panics"),
                "{}",
                failed.why
            );
            assert!(matches!(
                failed.order.and_then(|order| order.order),
                Some(crate::ordered::Order::Save(_))
            ));
        }
        assert!(orders.queues().is_empty(), "nothing waits behind the panic");
    }

    struct HeldWhole;

    struct NoPages;

    impl PageSource for NoPages {
        fn pages(&self) -> Vec<crate::engine::Pages> {
            Vec::new()
        }

        fn read(&self, _: u64, _: &mut [u8]) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Module for HeldWhole {
        fn outgoing(&self, _: &MemoryLayerName) -> std::io::Result<Box<dyn PageSource>> {
            Ok(Box::new(NoPages))
        }

        fn incoming(&self, _: &MemoryLayerName) -> std::io::Result<Box<dyn PageSink>> {
            Err(std::io::Error::from_raw_os_error(libc::EPERM))
        }
    }

    #[test]
    fn a_bring_of_a_layer_the_module_holds_whole_already_is_answered_here() {
        let directory = tempfile::tempdir().unwrap();
        let link = Link::new();
        let engine = Engine::new(EngineConfig {
            node: NodeName::from("worker-test"),
            local: directory.path().to_path_buf(),
            pools: HashMap::new(),
            chunk: crate::engine::CHUNK,
            segment: crate::engine::SEGMENT,
            cluster: link.clone(),
            pieces: 4,
        })
        .unwrap();
        let blocks = Arc::new(Blocks::new(
            engine.clone(),
            link.clone(),
            vhost::Watcher::start(Arc::new(Plenty), vhost::BUDGET).unwrap(),
            directory.path().join("vhost"),
            1,
        ));
        let orders = Orders::new(engine, link.clone(), Arc::new(HeldWhole), blocks);
        let layer = MemoryLayerName::try_from("mem_here".to_owned()).unwrap();
        orders.order(Order::Bring(vec![layer.clone()]));
        let started = Instant::now();
        while !link.said_here(&layer) {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "failed: {:?}",
                link.failures()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(link.failures().is_empty(), "{:?}", link.failures());
    }
}
