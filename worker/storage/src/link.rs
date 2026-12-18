use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use virtax_host_module::MemoryLayerName;
use virtax_machine::VolumeName;

use crate::engine::{
    AnyLayer, Asking, Cluster, LayerName, NoSuchLayer, NoSuchPoint, NoSuchVolume, PointId,
    PoolFull, PoolName, SeenFile, Segment, Told, Volume,
};
use crate::orders::Orders;
use crate::wire;

struct Waiting {
    ask: crate::asked::Ask,
    answer: SyncSender<crate::answered::To>,
}

/// What the storage server has told the worker that a worker opening the
/// link again must hear again. A volume dropped here is forgotten: nothing of
/// an earlier holding of it is told again, so that a worker restarted after
/// the volume moved away, or moved away and came back, never reports that
/// holding's freezes as the volume's present. A drop told while no worker
/// listened is told once more, to the next worker that opens the link.
#[derive(Default)]
struct Said {
    /// The volumes warm here, each with the layer its writes went to when it
    /// was warmed; a freeze since is in `frozen`.
    warm: BTreeMap<VolumeName, Option<LayerName>>,
    unheard_drops: BTreeSet<VolumeName>,
    kept: BTreeMap<PointId, Option<Vec<(PoolName, u64)>>>,
    fetched: BTreeMap<PointId, (Vec<u8>, Option<SeenFile>)>,
    frozen: BTreeMap<VolumeName, LayerName>,
    pushed: BTreeMap<LayerName, u64>,
    whole: HashMap<AnyLayer, Option<Vec<(PoolName, u64)>>>,
    here: HashSet<MemoryLayerName>,
    saving: HashMap<MemoryLayerName, (u64, u64)>,
    given_back: HashMap<AnyLayer, BTreeSet<(PoolName, u64)>>,
    released: BTreeMap<VolumeName, crate::engine::Released>,
    /// The volumes followed here, each as it was last read: a worker opening
    /// the link again knows what this server follows, and stops following
    /// what no machine coming to it has.
    followed: BTreeMap<VolumeName, crate::engine::Followed>,
    held: BTreeSet<VolumeName>,
    /// The volumes this storage server has told anything of since it
    /// started: warm, dropped, released, resumed or followed. Not frozen: in
    /// a server's own life a freeze follows a warm, and the one an opening
    /// tells again, of a freeze here the cluster never heard, is not a word
    /// that the volume is warm.
    spoken: BTreeSet<VolumeName>,
    /// The volumes not served here, each with its live layer: told on every
    /// link until the volume is dropped.
    behind: BTreeMap<VolumeName, LayerName>,
    failed: Vec<crate::TellFailed>,
    sizes: Option<crate::TellSizes>,
}

impl Said {
    /// Keeps what a worker opening the link again must hear of `told`. Of
    /// what only the cluster is told (how far a layer is pushed, segments
    /// given back), only what no worker `heard` is kept. A point's state
    /// fetched, and a layer of memory brought into the host module, are kept
    /// only while no worker heard them too: a worker restarted since fetches
    /// a state again, and brings again what the module lacks, which the
    /// module and not this record knows. What a worker cannot ask for again
    /// (a point kept, a layer whole) is told again on every link until the
    /// layer is forgotten here: a worker that heard it may have stopped
    /// before the cluster agreed it, and a layer whose whole is never agreed
    /// keeps its places held for good. The places a layer of memory or a
    /// point's state gives back as its writing ends are kept the same way,
    /// heard or not, and told before its whole (or kept), so that the whole
    /// never seals them: a finished layer is granted nothing again, so a
    /// give-back told again frees only what is still held for it. A disk's
    /// live layer is granted places again, so of its give-backs only the
    /// unheard are kept. The worker reports only what the cluster does not
    /// show already.
    fn remember(&mut self, told: &Told, heard: bool) {
        if let Told::Warm { volume, .. }
        | Told::Dropped(volume)
        | Told::Resumed(volume)
        | Told::Followed { volume, .. } = told
        {
            self.spoken.insert(volume.clone());
        }
        if let Told::Released(released) = told {
            self.spoken.insert(released.volume.clone());
        }
        if let Told::Dropped(volume) = told {
            self.behind.remove(volume);
        }
        match told {
            Told::Warm { volume, live, held } => {
                self.followed.remove(volume);
                self.warm.insert(volume.clone(), live.clone());
                self.unheard_drops.remove(volume);
                self.released.remove(volume);
                match held {
                    true => self.held.insert(volume.clone()),
                    false => self.held.remove(volume),
                };
            }
            Told::Dropped(volume) => {
                self.followed.remove(volume);
                self.warm.remove(volume);
                self.frozen.remove(volume);
                self.released.remove(volume);
                self.held.remove(volume);
            }
            Told::Released(released) => {
                self.released
                    .insert(released.volume.clone(), released.clone());
            }
            Told::Resumed(volume) => {
                self.released.remove(volume);
                self.held.remove(volume);
            }
            Told::Followed { volume, followed } => {
                self.followed.insert(volume.clone(), *followed);
            }
            Told::Kept { point, of } => {
                self.kept.insert(point.clone(), of.clone());
            }
            Told::Fetched { point, .. } if heard => {
                self.fetched.remove(point);
            }
            Told::Fetched { point, state, seen } => {
                self.fetched
                    .insert(point.clone(), (state.clone(), seen.clone()));
            }
            Told::Frozen { volume, live } => {
                self.frozen.insert(volume.clone(), live.clone());
            }
            Told::Pushed { layer, .. } if heard => {
                self.pushed.remove(layer);
            }
            Told::Pushed { layer, through, .. } => {
                let kept = self.pushed.entry(layer.clone()).or_insert(*through);
                *kept = (*kept).max(*through);
            }
            Told::Saving { layer, saved, of } => {
                self.saving.insert(layer.clone(), (*saved, *of));
            }
            Told::Whole { layer, of } => {
                if let AnyLayer::Memory(memory) = layer {
                    self.saving.remove(memory);
                }
                self.whole.insert(layer.clone(), of.clone());
            }
            Told::Here(layer) if heard => {
                self.here.remove(layer);
            }
            Told::Here(layer) => {
                self.here.insert(layer.clone());
            }
            Told::GivenBack {
                layer: AnyLayer::Disk(_),
                ..
            } if heard => {}
            Told::GivenBack { layer, segments } => {
                self.given_back
                    .entry(layer.clone())
                    .or_default()
                    .extend(segments.iter().cloned());
            }
            Told::Behind { volume, live } => {
                self.behind.insert(volume.clone(), live.clone());
            }
            Told::Local(_) | Told::Disk(_) | Told::Waiting(_) => {}
        }
    }

    fn all(&self) -> impl Iterator<Item = crate::Told> + '_ {
        let frozen = self.frozen.iter().map(|(volume, live)| Told::Frozen {
            volume: volume.clone(),
            live: live.clone(),
        });
        let pushed = self.pushed.iter().map(|(layer, through)| Told::Pushed {
            layer: layer.clone(),
            through: *through,
            end: *through,
        });
        let released = self.released.values().cloned().map(Told::Released);
        let whole = self.whole.iter().map(|(layer, of)| Told::Whole {
            layer: layer.clone(),
            of: of.clone(),
        });
        let here = self.here.iter().cloned().map(Told::Here);
        let saving = self.saving.iter().map(|(layer, (saved, of))| Told::Saving {
            layer: layer.clone(),
            saved: *saved,
            of: *of,
        });
        let served = self
            .warm
            .iter()
            .map(|(volume, live)| Told::Warm {
                volume: volume.clone(),
                live: self.frozen.get(volume).cloned().or_else(|| live.clone()),
                held: self.held.contains(volume),
            })
            .chain(self.unheard_drops.iter().cloned().map(Told::Dropped))
            .chain(self.behind.iter().map(|(volume, live)| Told::Behind {
                volume: volume.clone(),
                live: live.clone(),
            }));
        let followed = self
            .followed
            .iter()
            .map(|(volume, followed)| Told::Followed {
                volume: volume.clone(),
                followed: *followed,
            });
        let kept = self.kept.iter().map(|(point, of)| Told::Kept {
            point: point.clone(),
            of: of.clone(),
        });
        let fetched = self
            .fetched
            .iter()
            .map(|(point, (state, seen))| Told::Fetched {
                point: point.clone(),
                state: state.clone(),
                seen: seen.clone(),
            });
        let given_back = self
            .given_back
            .iter()
            .map(|(layer, segments)| Told::GivenBack {
                layer: layer.clone(),
                segments: segments.iter().cloned().collect(),
            });
        let failed = self.failed.iter().cloned().map(|failed| crate::Told {
            told: Some(crate::told::Told::Failed(failed)),
        });
        let sizes = self.sizes.iter().cloned().map(|sizes| crate::Told {
            told: Some(crate::told::Told::Sizes(sizes)),
        });
        served
            .chain(followed)
            .chain(frozen)
            .chain(pushed)
            .chain(given_back)
            .chain(whole)
            .chain(here)
            .chain(saving)
            .chain(kept)
            .chain(fetched)
            .chain(released)
            .map(|told| wire::told(&told))
            .chain(failed)
            .chain(sizes)
    }
}

type Outgoing = Result<crate::TalkAnswer, Status>;

struct Talk {
    id: u64,
    out: UnboundedSender<Outgoing>,
}

#[derive(Default)]
struct State {
    next_question: u64,
    next_talk: u64,
    waiting: BTreeMap<u64, Waiting>,
    said: Said,
    talk: Option<Talk>,
    stopped: bool,
    background_asks: usize,
}

/// How many asks for background work may wait for the worker's answer at
/// once: an ask a machine waits on is sent at once, and the worker, which
/// answers in turn, has at most this many asks of background work before it.
pub const BACKGROUND_ASKS: usize = 2;

#[derive(Default)]
pub struct Link {
    state: Mutex<State>,
    freed: std::sync::Condvar,
    /// The local store's identity, said in every Sizes.
    identity: std::sync::OnceLock<Arc<crate::identity::Identity>>,
}

fn asked(question: u64, ask: crate::asked::Ask) -> crate::TalkAnswer {
    crate::TalkAnswer {
        said: Some(crate::talk_answer::Said::Asked(crate::Asked {
            question,
            ask: Some(ask),
        })),
    }
}

fn telling(told: crate::Told) -> crate::TalkAnswer {
    crate::TalkAnswer {
        said: Some(crate::talk_answer::Said::Told(told)),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Remembered {
    Yes,
    No,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the storage server is stopping")]
pub struct Stopped;

impl Link {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open(&self, out: UnboundedSender<Outgoing>) -> u64 {
        let mut state = self.state();
        state.next_talk += 1;
        let id = state.next_talk;
        let repeated = state
            .waiting
            .iter()
            .map(|(question, waiting)| asked(*question, waiting.ask.clone()))
            .chain(state.said.all().map(telling));
        let mut sent = true;
        for message in repeated {
            if out.send(Ok(message)).is_err() {
                sent = false;
                break;
            }
        }
        if sent {
            state.said.unheard_drops.clear();
        }
        if state.talk.replace(Talk { id, out }).is_some() {
            tracing::info!("the worker opened the link again; the earlier conversation is over");
        }
        id
    }

    fn close(&self, id: u64) {
        let mut state = self.state();
        if state.talk.as_ref().is_some_and(|talk| talk.id == id) {
            state.talk = None;
            tracing::info!("the worker closed the link");
        }
    }

    fn answer(&self, answered: crate::Answered) {
        let Some(to) = answered.to else {
            tracing::warn!(question = answered.question, "an answer to nothing");
            return;
        };
        let mut state = self.state();
        let Some(waiting) = state.waiting.get(&answered.question) else {
            tracing::warn!(
                question = answered.question,
                "an answer to a question that is not waiting"
            );
            return;
        };
        if wire::asked_kind(&waiting.ask) != wire::answered_kind(&to) {
            tracing::warn!(
                question = answered.question,
                "an answer of the wrong kind; the question waits for another"
            );
            return;
        }
        if let Some(waiting) = state.waiting.remove(&answered.question) {
            let _ = waiting.answer.send(to);
        }
    }

    pub fn unanswerable(&self) -> bool {
        let state = self.state();
        state.stopped || (state.talk.is_none() && !state.waiting.is_empty())
    }

    pub fn stop(&self) {
        let mut state = self.state();
        state.stopped = true;
        state.waiting.clear();
        state.talk = None;
        self.freed.notify_all();
    }

    fn ask(&self, ask: crate::asked::Ask) -> Result<crate::answered::To, Stopped> {
        let background = virtax_pool::class() == virtax_pool::Class::Background;
        let (answer, answered) = sync_channel(1);
        {
            let mut state = self.state();
            while background && !state.stopped && state.background_asks >= BACKGROUND_ASKS {
                state = self
                    .freed
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            if state.stopped {
                return Err(Stopped);
            }
            if background {
                state.background_asks += 1;
            }
            state.next_question += 1;
            let question = state.next_question;
            if let Some(talk) = &state.talk {
                let _ = talk.out.send(Ok(asked(question, ask.clone())));
            }
            tracing::debug!(question, kind = ?wire::asked_kind(&ask), "asking the worker");
            state.waiting.insert(question, Waiting { ask, answer });
        }
        let got = answered.recv().map_err(|_| Stopped);
        if background {
            let mut state = self.state();
            state.background_asks = state.background_asks.saturating_sub(1);
            self.freed.notify_all();
        }
        got
    }

    fn ask_until_read<T, E>(
        &self,
        ask: crate::asked::Ask,
        read: impl Fn(crate::answered::To) -> Result<Result<T, E>, wire::Unreadable>,
    ) -> Result<T, Asking<E>> {
        loop {
            let to = self
                .ask(ask.clone())
                .map_err(|Stopped| Asking::Unanswered(Stopped.to_string()))?;
            match read(to) {
                Ok(answer) => return answer.map_err(Asking::No),
                Err(error) => tracing::warn!(%error, "asking again"),
            }
        }
    }

    /// Forgets what was told of layers this worker no longer keeps, and of
    /// layers and points' states the cluster has no record of any more, so
    /// that a worker opening the link again is not told of them: that they
    /// are here, whole, kept, or gave places back.
    pub fn forgot(&self, layers: &[AnyLayer]) {
        let mut state = self.state();
        for layer in layers {
            match layer {
                AnyLayer::Memory(memory) => {
                    state.said.here.remove(memory);
                }
                AnyLayer::State(point) => {
                    state.said.kept.remove(point);
                }
                AnyLayer::Disk(_) => {}
            }
            state.said.whole.remove(layer);
            state.said.given_back.remove(layer);
        }
    }

    /// Forgets that `volume` is followed here, so that a worker opening the
    /// link again is not told it is.
    pub fn unfollowed(&self, volume: &VolumeName) {
        self.state().said.followed.remove(volume);
    }

    pub fn tell(&self, told: Told) {
        Self::tell_in(&mut self.state(), told);
    }

    /// Tells that `volume` is warm, its writes going to `live`, unless this
    /// storage server has told anything of it since it started: a vmm that
    /// attaches it then, as one does after this server started again under
    /// its running machine, is the only word of it, and the worker waits for
    /// that word before it holds the machine for a point or a hibernation.
    /// Once something was said, what the worker ordered since is answered by
    /// its own tells.
    pub fn attached_unsaid(&self, volume: &VolumeName, live: Option<LayerName>, held: bool) {
        let mut state = self.state();
        if state.said.spoken.contains(volume) {
            return;
        }
        tracing::info!(%volume, ?live, "a vmm attached a volume nothing was told of since this storage server started: it is told warm");
        Self::tell_in(
            &mut state,
            Told::Warm {
                volume: volume.clone(),
                live,
                held,
            },
        );
    }

    /// The worker ordered `volume` warm, or taken over: the order's own tell
    /// says it is warm, and held as the order asked, so a vmm that attaches
    /// it meanwhile says nothing of it.
    pub fn warm_ordered(&self, volume: &VolumeName) {
        self.state().said.spoken.insert(volume.clone());
    }

    fn tell_in(state: &mut State, told: Told) {
        let heard = state
            .talk
            .as_ref()
            .is_some_and(|talk| talk.out.send(Ok(telling(wire::told(&told)))).is_ok());
        state.said.remember(&told, heard);
        if let (Told::Dropped(volume), false) = (&told, heard) {
            state.said.unheard_drops.insert(volume.clone());
        }
        tracing::debug!(?told, "told the worker");
    }

    /// Tells the worker how large each pool volume is, now and on every
    /// reconnection.
    /// Takes `identity` as the local store's, said in every Sizes, and tells
    /// what of its volumes it refused, as a worker opening the link must hear.
    pub fn keep_identity(&self, identity: Arc<crate::identity::Identity>) {
        for (volume, live) in identity.behind() {
            self.tell(Told::Behind { volume, live });
        }
        let _ = self.identity.set(identity);
    }

    /// The store is no longer new: the Sizes says so, told again at once on
    /// this conversation, and on every new one.
    pub fn store_known(&self) {
        let mut state = self.state();
        let Some(sizes) = state.said.sizes.as_mut() else {
            return;
        };
        sizes.fresh = false;
        let told = sizes.clone();
        if let Some(talk) = &state.talk {
            let _ = talk.out.send(Ok(telling(crate::Told {
                told: Some(crate::told::Told::Sizes(told)),
            })));
        }
    }

    pub fn sizes(&self, sizes: impl IntoIterator<Item = (String, u64)>) {
        let told = crate::TellSizes {
            pools: sizes
                .into_iter()
                .map(|(pool, size)| crate::PoolSize { pool, size })
                .collect(),
            keeps_logs: true,
            store: self
                .identity
                .get()
                .map(|identity| identity.id())
                .unwrap_or_default(),
            fresh: self.identity.get().is_some_and(|identity| identity.fresh()),
            answers_known_store: true,
        };
        let mut state = self.state();
        state.said.sizes = Some(told.clone());
        if let Some(talk) = &state.talk {
            let _ = talk.out.send(Ok(telling(crate::Told {
                told: Some(crate::told::Told::Sizes(told)),
            })));
        }
    }

    pub fn failed(&self, order: crate::Ordered, why: String) {
        self.fail(order, why, false, Remembered::Yes);
    }

    /// As [`Self::failed`], saying whether it failed because the volume's
    /// live layer takes writes here.
    pub fn failed_as(&self, order: crate::Ordered, why: String, takes_writes: bool) {
        self.fail(order, why, takes_writes, Remembered::Yes);
    }

    #[cfg(test)]
    pub fn failures(&self) -> Vec<crate::TellFailed> {
        self.state().said.failed.clone()
    }

    #[cfg(test)]
    pub fn said_here(&self, layer: &MemoryLayerName) -> bool {
        self.state().said.here.contains(layer)
    }

    pub fn refused(&self, order: crate::Ordered, why: String) {
        self.fail(order, why, false, Remembered::No);
    }

    fn fail(&self, order: crate::Ordered, why: String, takes_writes: bool, remembered: Remembered) {
        tracing::warn!(?order, %why, takes_writes, "an order failed");
        let failed = crate::TellFailed {
            order: Some(order),
            why,
            takes_writes,
        };
        let mut state = self.state();
        let heard = state.talk.as_ref().is_some_and(|talk| {
            talk.out
                .send(Ok(telling(crate::Told {
                    told: Some(crate::told::Told::Failed(failed.clone())),
                })))
                .is_ok()
        });
        if remembered == Remembered::Yes && !heard {
            state.said.failed.push(failed);
        }
    }
}

impl Cluster for Link {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.ask_until_read(
            crate::asked::Ask::Volume(crate::AskVolume {
                volume: volume.as_str().to_owned(),
            }),
            wire::volume_answer,
        )
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.ask_until_read(
            crate::asked::Ask::Segment(crate::AskSegment {
                layer: Some(wire::any_layer_out(&layer)),
                lend: 0,
                returns: 0,
            }),
            wire::segment_answer,
        )
    }

    fn room(&self) -> Option<(u64, u64)> {
        self.ask_until_read(
            crate::asked::Ask::Room(crate::AskRoom {}),
            wire::room_answer,
        )
        .ok()
        .flatten()
    }

    fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        self.ask_until_read(
            crate::asked::Ask::Segment(crate::AskSegment {
                layer: Some(wire::any_layer_out(&layer)),
                lend: count,
                returns,
            }),
            wire::lent_answer,
        )
        .unwrap_or_default()
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.ask_until_read(
            crate::asked::Ask::Layer(crate::AskLayer {
                layer: layer.as_str().to_owned(),
                writing: false,
            }),
            wire::layer_answer,
        )
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.ask_until_read(
            crate::asked::Ask::State(crate::AskState {
                point: point.as_str().to_owned(),
                writing: false,
            }),
            wire::state_answer,
        )
    }

    fn layer_to_write(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.ask_until_read(
            crate::asked::Ask::Layer(crate::AskLayer {
                layer: layer.as_str().to_owned(),
                writing: true,
            }),
            wire::layer_answer,
        )
    }

    fn state_to_write(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.ask_until_read(
            crate::asked::Ask::State(crate::AskState {
                point: point.as_str().to_owned(),
                writing: true,
            }),
            wire::state_answer,
        )
    }

    fn tell(&self, told: Told) {
        Link::tell(self, told);
    }
}

pub struct LinkService {
    pub link: Arc<Link>,
    pub orders: Arc<Orders>,
}

#[tonic::async_trait]
impl crate::storage_link_server::StorageLink for LinkService {
    async fn talk(
        &self,
        request: Request<Streaming<crate::TalkRequest>>,
    ) -> Result<Response<tonic::codegen::BoxStream<crate::TalkAnswer>>, Status> {
        let mut from_worker = request.into_inner();
        let (out, said) = unbounded_channel();
        let id = self.link.open(out);
        tracing::info!("the worker opened the link");
        self.orders.order(wire::Order::Local);
        let link = self.link.clone();
        let orders = self.orders.clone();
        tokio::spawn(async move {
            loop {
                match from_worker.message().await {
                    Ok(Some(message)) => match message.from_worker {
                        Some(crate::talk_request::FromWorker::Answered(answered)) => {
                            link.answer(answered);
                        }
                        Some(crate::talk_request::FromWorker::Ordered(ordered)) => {
                            let trace =
                                ordered
                                    .trace
                                    .as_ref()
                                    .map(|t| virtax_program::TraceContext {
                                        traceparent: t.traceparent.clone(),
                                        tracestate: t.tracestate.clone(),
                                    });
                            match wire::order(ordered.clone()) {
                                Ok(order) => {
                                    if let wire::Order::Warm { volume, .. }
                                    | wire::Order::TakeOver { volume, .. } = &order
                                    {
                                        link.warm_ordered(volume);
                                    }
                                    orders.order_with_trace(order, trace)
                                }
                                Err(error) => link.failed(ordered, error.to_string()),
                            }
                        }
                        None => tracing::warn!("the worker said nothing in a message"),
                    },
                    Ok(None) => break,
                    Err(status) => {
                        tracing::info!(%status, "the link broke");
                        break;
                    }
                }
            }
            link.close(id);
        });
        Ok(Response::new(Box::pin(UnboundedReceiverStream::new(said))))
    }
}

#[cfg(test)]
#[path = "link_tests.rs"]
mod tests;
