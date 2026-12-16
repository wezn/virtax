use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use tokio::sync::broadcast::error::RecvError;
use tokio_stream::Stream;
use tokio_util::sync::ReusableBoxFuture;

use crate::proto::Change;
use crate::raft::Shared;
use crate::state::State;
use crate::{Agreed, Position, apply};

/// This node is held up: its build cannot apply what the cluster agreed, so
/// its copy of the state goes no further.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("this node is held up: {0}")]
pub struct Held(pub String);

pub struct Repository {
    shared: Option<Arc<Shared>>,
    /// This node's name, which its own changes are agreed under.
    node: String,
    overrides: Mutex<Overrides>,
    merged: Mutex<Option<Merged>>,
    light: Mutex<Option<Merged>>,
    /// How many of this node's own changes making its views has looked at.
    #[cfg(test)]
    looked: std::sync::atomic::AtomicU64,
}

#[derive(Default)]
struct Overrides {
    changes: Vec<Change>,
    /// The changes that are not of the pool, in their order: the light
    /// view's, kept as they come and go so that reading it never goes
    /// through the pool's.
    light: Vec<Change>,
    /// Moves with every change forgotten: a view made before is then made
    /// again, where an appended change is only applied to it.
    forgotten: u64,
    /// Moves with every change forgotten that is not of the pool.
    light_forgotten: u64,
}

#[cfg(test)]
thread_local! {
    static SORTED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many changes this thread has sorted into the pool's and the rest.
#[cfg(test)]
pub(crate) fn sorted() -> u64 {
    SORTED.get()
}

/// Whether `change` is one of the pool's: a place granted or given back.
/// Those come by the thousand under load, and nothing that reads the light
/// view needs this node's own that are not agreed yet.
fn of_the_pool(change: &Change) -> bool {
    #[cfg(test)]
    SORTED.set(SORTED.get() + 1);
    matches!(
        &change.change,
        Some(crate::proto::change::Change::Reported(
            crate::proto::Reported {
                reported: Some(
                    crate::proto::reported::Reported::Granted(_)
                        | crate::proto::reported::Reported::GivenBack(_)
                ),
                ..
            }
        ))
    )
}

/// The agreed state with this node's own changes on top, as last made, and
/// what it was made from.
struct Merged {
    agreed: Arc<State>,
    /// The version of `agreed`.
    agreed_version: crate::lineage::Version,
    /// What this node's own changes touched as they were applied on
    /// `agreed`, one change's each, in their order.
    own: Vec<Arc<crate::state::Touched>>,
    /// The lineage of the views made, this one last.
    following: crate::lineage::Following,
    /// How many changes had been forgotten when it was made.
    forgotten: u64,
    /// How many of this node's own changes, in their order, it holds.
    applied: usize,
    state: Arc<State>,
}

/// How a view is made from the one made before, read under the changes'
/// lock: what it is made from, and the changes it applies.
enum Making {
    /// The view made before holds every change: it is the view.
    Made(Arc<State>),
    /// The changes appended since: applied to the view made before.
    Appended(Arc<State>, Vec<Change>),
    /// Every change, applied to the agreed state: the version moved, or a
    /// change was forgotten.
    Anew(Vec<Change>),
}

/// The view of `agreed` with this node's `changes` on top, from the one made
/// before (`made`): see [`Repository::merged`].
/// It looks at no change when the view made before holds them all, at the
/// appended ones alone when some were appended, and at every one only when
/// the version moved or a change was forgotten.
fn making(
    made: &Option<Merged>,
    agreed: &Arc<State>,
    forgotten: u64,
    changes: &[Change],
) -> Making {
    match made {
        Some(made)
            if Arc::ptr_eq(&made.agreed, agreed)
                && made.forgotten == forgotten
                && made.applied <= changes.len() =>
        {
            match made.applied == changes.len() {
                true => Making::Made(Arc::clone(&made.state)),
                false => {
                    Making::Appended(Arc::clone(&made.state), changes[made.applied..].to_vec())
                }
            }
        }
        _ => Making::Anew(changes.to_vec()),
    }
}

/// Applies `changes` to `from`, as this node's own, and says what each
/// touched.
fn applied(
    from: &State,
    changes: Vec<Change>,
    node: &str,
) -> (State, Vec<Arc<crate::state::Touched>>) {
    let mut state = State::clone(from);
    let mut touched = Vec::with_capacity(changes.len());
    tracing::dispatcher::with_default(&crate::quiet::QUIET, || {
        for change in changes {
            let (_, wrote) = apply::apply_own_noting(&mut state, change, node);
            touched.push(Arc::new(wrote));
        }
    });
    (state, touched)
}

impl Repository {
    pub(crate) fn new(shared: Option<Arc<Shared>>, node: &str) -> Self {
        Self {
            shared,
            node: String::from(node),
            overrides: Mutex::new(Overrides::default()),
            merged: Mutex::new(None),
            light: Mutex::new(None),
            #[cfg(test)]
            looked: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn register(&self, change: Change) {
        if let Ok(mut overrides) = self.overrides.lock() {
            if !of_the_pool(&change) {
                overrides.light.push(change.clone());
            }
            overrides.changes.push(change);
        }
    }

    pub fn forget(&self, change: &Change) {
        if let Ok(mut overrides) = self.overrides.lock()
            && let Some(at) = overrides
                .changes
                .iter()
                .position(|registered| registered == change)
        {
            overrides.changes.remove(at);
            overrides.forgotten += 1;
            if !of_the_pool(change) {
                if let Some(at) = overrides
                    .light
                    .iter()
                    .position(|registered| registered == change)
                {
                    overrides.light.remove(at);
                }
                overrides.light_forgotten += 1;
            }
        }
    }

    /// How many of this node's own changes are on their way.
    pub fn pending(&self) -> usize {
        self.overrides
            .lock()
            .map_or(0, |overrides| overrides.changes.len())
    }

    /// Waits until this node's copy of the state has stopped and is kept, for
    /// at most `patience`; at once on a node that keeps no copy.
    pub async fn stopped(&self, patience: std::time::Duration) -> bool {
        match &self.shared {
            Some(shared) => shared.stopped(patience).await,
            None => true,
        }
    }

    /// What holds this node up while its build cannot apply what the
    /// cluster agreed, in plain words; none while nothing does.
    /// What this node holds, in figures: of the merged view, every state
    /// alive, and its stores.
    pub fn figures(&self) -> crate::figures::Figures {
        let state = self.merged();
        let count = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        crate::figures::Figures {
            rows: count(state.rows()),
            bytes: state.bytes(),
            versions: State::alive(),
            rows_store: self.shared.as_ref().and_then(|shared| shared.rows_store()),
            log: self.shared.as_ref().and_then(|shared| shared.log_store()),
        }
    }

    pub fn held(&self) -> Option<String> {
        self.shared.as_ref().and_then(|shared| shared.held())
    }

    /// What this node says where a node's held is shown: what holds it up,
    /// else why it cannot keep its state, which holds nothing up.
    pub fn said_held(&self) -> Option<String> {
        self.shared
            .as_ref()
            .and_then(|shared| shared.held().or_else(|| shared.unkept()))
    }

    /// Follows what holds this node up; none for a repository without a
    /// state machine.
    pub fn watch_held(&self) -> Option<tokio::sync::watch::Receiver<Option<String>>> {
        self.shared.as_ref().map(|shared| shared.watch_held())
    }

    /// What each node's newest stamped reports came to, as this node applied
    /// them; none for a node that keeps no copy of the state.
    pub fn told(&self) -> Option<&crate::told::Told> {
        self.shared.as_ref().map(|shared| shared.told())
    }

    pub fn agreed(&self) -> (Position, Arc<State>) {
        let (at, state, _) = self.agreed_followed();
        (at, state)
    }

    /// The agreed state as [`Repository::agreed`] gives it, with its
    /// lineage: what the changes since the copies handed before touched.
    pub fn agreed_followed(&self) -> (Position, Arc<State>, crate::lineage::Lineage) {
        self.shared.as_ref().map_or_else(
            || {
                (
                    Position(0),
                    Arc::new(State::default()),
                    crate::lineage::Lineage::alone(),
                )
            },
            |shared| {
                let current = shared.current();
                (current.at, current.state, current.lineage)
            },
        )
    }

    /// The agreed state with this node's own changes on top: what this node
    /// would see if its changes still on their way were applied, in their
    /// order, to the version it has. It is not a prediction of what they come
    /// to once agreed: one refused here may be applied at the leader, and the
    /// other way round. Made once for each agreed state and each change of
    /// this node's own and shared by every caller until either moves on: a
    /// change appended is applied to the view made before, so a burst of them
    /// costs by what each touches; a version that moves, or a change
    /// forgotten, makes it anew. The changes and the agreed state are read
    /// together under the changes' lock, changes first.
    pub fn merged(&self) -> Arc<State> {
        self.merged_followed().0
    }

    /// The view [`Repository::merged`] gives, with its lineage.
    pub fn merged_followed(&self) -> (Arc<State>, crate::lineage::Lineage) {
        let mut merged = self
            .merged
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (forgotten, count, making, agreed) = {
            let overrides = self
                .overrides
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let (_, agreed, lineage) = self.agreed_followed();
            let making = making(&merged, &agreed, overrides.forgotten, &overrides.changes);
            (
                overrides.forgotten,
                overrides.changes.len(),
                making,
                (agreed, lineage),
            )
        };
        self.made(&mut merged, agreed, forgotten, count, making)
    }

    fn made(
        &self,
        merged: &mut Option<Merged>,
        (agreed, agreed_lineage): (Arc<State>, crate::lineage::Lineage),
        forgotten: u64,
        applied: usize,
        making: Making,
    ) -> (Arc<State>, crate::lineage::Lineage) {
        #[cfg(test)]
        self.looked.fetch_add(
            match &making {
                Making::Made(_) => 0,
                Making::Appended(_, changes) | Making::Anew(changes) => changes.len() as u64,
            },
            std::sync::atomic::Ordering::Relaxed,
        );
        let before = merged.take();
        let (mut following, before_own, before_agreed) = match before {
            Some(before) => (before.following, before.own, Some(before.agreed_version)),
            None => (crate::lineage::Following::default(), Vec::new(), None),
        };
        let (state, own, lineage) = match making {
            Making::Made(state) => (state, before_own, following.lineage()),
            Making::Appended(from, changes) => {
                let (state, touched) = self::applied(&from, changes, &self.node);
                let lineage = following.step(crate::state::Since::of(touched.iter().cloned()));
                let own = before_own.into_iter().chain(touched).collect();
                (Arc::new(state), own, lineage)
            }
            Making::Anew(changes) => {
                let (state, touched) = match changes.is_empty() {
                    true => (Arc::clone(&agreed), Vec::new()),
                    false => {
                        let (state, touched) = self::applied(&agreed, changes, &self.node);
                        (Arc::new(state), touched)
                    }
                };
                let lineage = match before_agreed.and_then(|from| agreed_lineage.since(from)) {
                    Some(agreed_since) => following.step(
                        crate::state::Since::of(before_own)
                            .then(agreed_since)
                            .then(crate::state::Since::of(touched.iter().cloned())),
                    ),
                    None => following.anew(),
                };
                (state, touched, lineage)
            }
        };
        *merged = Some(Merged {
            agreed,
            agreed_version: agreed_lineage.version,
            own,
            following,
            forgotten,
            applied,
            state: Arc::clone(&state),
        });
        (state, lineage)
    }

    /// The agreed state and this node's own changes still on their way, read
    /// together under the changes' lock, changes first, as
    /// [`Repository::merged`] reads them, but not merged: the agreed state is
    /// shared, not copied. A change agreed and forgotten between the two
    /// reads is in the agreed state.
    pub fn agreed_and_own(&self) -> (Arc<State>, Vec<Change>) {
        let overrides = self
            .overrides
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_, agreed) = self.agreed();
        (agreed, overrides.changes.clone())
    }

    /// The agreed state with this node's own changes on top, except the
    /// pool's that are not agreed yet, made as [`Repository::merged`] is from
    /// the changes that are not of the pool: the places it grants and gives
    /// back, however many, neither make it again nor are replayed into it.
    /// What reads it sees those only once they are agreed.
    pub fn merged_light(&self) -> Arc<State> {
        self.merged_light_followed().0
    }

    /// The view [`Repository::merged_light`] gives, with its lineage.
    pub fn merged_light_followed(&self) -> (Arc<State>, crate::lineage::Lineage) {
        let mut light = self
            .light
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (forgotten, count, making, agreed) = {
            let overrides = self
                .overrides
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let (_, agreed, lineage) = self.agreed_followed();
            let count = overrides.light.len();
            let making = making(&light, &agreed, overrides.light_forgotten, &overrides.light);
            (overrides.light_forgotten, count, making, (agreed, lineage))
        };
        self.made(&mut light, agreed, forgotten, count, making)
    }

    /// Waits until this node's copy of the state holds the change at `at`;
    /// it never will once the node is held up, and the wait then ends with
    /// what holds it up.
    pub async fn reached(&self, at: Position) -> Result<(), Held> {
        let Some(shared) = &self.shared else {
            return Ok(());
        };
        let mut current = shared.watch();
        let mut held = shared.watch_held();
        loop {
            if current.borrow_and_update().at >= at {
                return Ok(());
            }
            let why = held.borrow_and_update().clone();
            if let Some(why) = why {
                return Err(Held(why));
            }
            tokio::select! {
                changed = current.changed() => {
                    if changed.is_err() {
                        return Err(Held(String::from("this node's state machine has stopped")));
                    }
                }
                changed = held.changed() => {
                    if changed.is_err() {
                        return Err(Held(String::from("this node's state machine has stopped")));
                    }
                }
            }
        }
    }

    pub fn changes(&self) -> Changes {
        Changes(
            self.shared
                .as_ref()
                .map(|shared| ReusableBoxFuture::new(heard(shared.agreed()))),
        )
    }

    /// How many snapshots this node has installed since it started: a change
    /// of it between two reads means the state was replaced whole between
    /// them, and the changes it covers were never announced to subscribers.
    pub fn snapshots_installed(&self) -> u64 {
        self.shared.as_ref().map_or(0, |shared| shared.installed())
    }

    pub fn subscribe(&self) -> Option<crate::agreed::Receiver> {
        self.shared.as_ref().map(|shared| shared.agreed())
    }

    /// Follows this node's copy of the agreed state: it moves on with every
    /// change applied and with every snapshot installed, which no agreed
    /// change announces. `None` on a node that keeps no copy.
    pub fn moves(&self) -> Option<Moves> {
        self.shared.as_ref().map(|shared| Moves(shared.watch()))
    }
}

/// This node's copy of the agreed state moving on; see [`Repository::moves`].
pub struct Moves(tokio::sync::watch::Receiver<crate::raft::Current>);

impl Moves {
    /// Waits until the copy has moved on since it was last looked at, and
    /// says where it is now; `None` once the node is gone.
    pub async fn moved(&mut self) -> Option<Position> {
        self.0.changed().await.ok()?;
        Some(self.0.borrow_and_update().at)
    }
}

type Heard = (Result<Agreed, RecvError>, crate::agreed::Receiver);

async fn heard(mut receiver: crate::agreed::Receiver) -> Heard {
    (receiver.recv().await, receiver)
}

pub struct Changes(Option<ReusableBoxFuture<'static, Heard>>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("this node fell behind by {0} changes; read the state again")]
pub struct Behind(pub u64);

impl Stream for Changes {
    type Item = Result<Agreed, Behind>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(waiting) = &mut self.0 else {
            return Poll::Pending;
        };
        let (next, receiver) = std::task::ready!(waiting.poll(context));
        waiting.set(heard(receiver));
        Poll::Ready(match next {
            Ok(agreed) => Some(Ok(agreed)),
            Err(RecvError::Lagged(missed)) => Some(Err(Behind(missed))),
            Err(RecvError::Closed) => None,
        })
    }
}

impl Repository {
    /// What `found` makes of the agreed state, as soon as it makes something
    /// of it: asked now and again each time the state moves on. `found` is
    /// handed the state after the watch on it is let go, so it may ask the
    /// repository anything: while a reader holds the watch, the machine that
    /// waits to hand over a newer state keeps every other reader out, and a
    /// reader that asked again from inside would wait for itself.
    pub async fn until<T>(&self, mut found: impl FnMut(&State) -> Option<T>) -> Option<T> {
        let shared = self.shared.as_ref()?;
        let mut watch = shared.watch();
        loop {
            let state = Arc::clone(&watch.borrow_and_update().state);
            if let Some(found) = found(&state) {
                return Some(found);
            }
            watch.changed().await.ok()?;
        }
    }
}

#[cfg(test)]
mod until_tests;

/// The agreed state with `overrides`, this node's own changes still on their
/// way, on top, reading the overrides first: a change leaves them only once
/// it is agreed, so what is read holds every change in one or the other.
/// Nothing is logged as they are applied: a view is made again and again
/// while a change is on its way, and what applying it says belongs to the
/// agreed change, which every node applies once.
#[cfg(test)]
fn merge(
    overrides: impl FnOnce() -> Vec<Change>,
    agreed: impl FnOnce() -> Arc<State>,
    node: &str,
) -> State {
    let overrides = overrides();
    let agreed = agreed();
    let mut state = State::clone(&agreed);
    tracing::dispatcher::with_default(&crate::quiet::QUIET, || {
        for change in overrides {
            let _ = apply::apply_own(&mut state, change, node);
        }
    });
    state
}

#[cfg(test)]
mod own_tests;

#[cfg(test)]
#[allow(deprecated, reason = "tests build and read agreed states whole")]
mod merged_tests {
    use std::cell::Cell;

    use super::*;
    use crate::proto;

    fn granted(at: u64) -> Change {
        Change {
            change: Some(proto::change::Change::Reported(proto::Reported {
                reported: Some(proto::reported::Reported::Granted(
                    proto::reported::Granted {
                        runs: Vec::new(),
                        granted: Some(proto::Segment {
                            on: "pool".into(),
                            at,
                            r#use: None,
                        }),
                        to: Some(proto::StoredLayerName {
                            name: Some(proto::stored_layer_name::Name::Disk("lyr_live".into())),
                        }),
                        by: "worker-0".into(),
                        also: Vec::new(),
                    },
                )),
                ..Default::default()
            })),
        }
    }

    fn holds(state: &State, at: u64) -> bool {
        state.segments().iter().any(|segment| {
            segment.on == "pool"
                && segment.at == at
                && matches!(segment.r#use, Some(proto::segment::Use::Held(_)))
        })
    }

    #[test]
    fn a_report_agreed_and_forgotten_between_the_two_reads_is_still_held() {
        let mut before = State::default();
        assert!(
            before
                .put::<crate::state::Volumes>(proto::Volume {
                    name: "dsk_a".into(),
                    size: 1 << 30,
                    chain: vec![proto::ChainLayer {
                        layer: "lyr_live".into(),
                        is: proto::chain_layer::Is::Live.into(),
                    }],
                    ..Default::default()
                })
                .is_ok_and(|before| before.is_none())
        );
        let mut after = before.clone();
        let before = Arc::new(before);
        let applied = apply::apply_to(&mut after, granted(7));
        assert!(matches!(applied, apply::Outcome::Done(_)), "{applied:?}");
        let after = Arc::new(after);
        // The report is agreed and forgotten the moment the first of the two
        // reads is done, whichever it is.
        let moved = Cell::new(false);
        let read = || moved.replace(true);
        let state = merge(
            || match read() {
                false => vec![granted(7)],
                true => Vec::new(),
            },
            || match read() {
                false => Arc::clone(&before),
                true => Arc::clone(&after),
            },
            "worker-0",
        );
        assert!(
            holds(&state, 7),
            "the place is held, in one or the other: {:?} after {:?}",
            state.segments().iter().collect::<Vec<_>>(),
            after.segments().iter().collect::<Vec<_>>()
        );
    }
}

#[cfg(test)]
#[allow(deprecated, reason = "tests build and read agreed states whole")]
mod light_tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::proto;
    use crate::raft::Shared;

    const SEGMENT: u64 = 64 << 20;

    fn report(reported: proto::reported::Reported) -> Change {
        Change {
            change: Some(proto::change::Change::Reported(proto::Reported {
                reported: Some(reported),
                ..Default::default()
            })),
        }
    }

    fn granted(at: u64) -> Change {
        report(proto::reported::Reported::Granted(
            proto::reported::Granted {
                runs: Vec::new(),
                granted: Some(proto::Segment {
                    on: "pool".into(),
                    at,
                    r#use: None,
                }),
                to: Some(proto::StoredLayerName {
                    name: Some(proto::stored_layer_name::Name::Disk("lyr_live".into())),
                }),
                by: "worker-0".into(),
                also: Vec::new(),
            },
        ))
    }

    fn given_back(at: u64) -> Change {
        report(proto::reported::Reported::GivenBack(
            proto::reported::GivenBack {
                runs: Vec::new(),
                layer: Some(proto::StoredLayerName {
                    name: Some(proto::stored_layer_name::Name::Disk("lyr_0".into())),
                }),
                segments: vec![proto::SegmentAt {
                    on: "pool".into(),
                    at,
                }],
                node: "worker-0".into(),
            },
        ))
    }

    fn transition(machine: &str) -> Change {
        report(proto::reported::Reported::Transition(proto::Transition {
            machine: machine.into(),
            to: virtax_machine::proto::Phase::Running.into(),
            on: "worker-0".into(),
        }))
    }

    /// A cluster's state with `segments` places of the pool held.
    fn holding(segments: u64) -> Repository {
        let state = State::from_ordered(
            crate::proto::State::default(),
            (0..segments).map(|index| proto::Segment {
                on: "pool".into(),
                at: index * SEGMENT,
                r#use: Some(proto::segment::Use::Held(proto::segment::Held {
                    by: "worker-0".into(),
                    layer: Some(proto::StoredLayerName {
                        name: Some(proto::stored_layer_name::Name::Disk(format!(
                            "lyr_{}",
                            index % 500
                        ))),
                    }),
                    ..Default::default()
                })),
            }),
        );
        Repository::new(Some(Arc::new(Shared::holding(state))), "worker-0")
    }

    #[test]
    fn a_pending_grant_or_give_back_neither_makes_the_light_view_again_nor_is_in_it() {
        let repository = holding(4);
        let first = repository.merged_light();
        repository.register(granted(100 * SEGMENT));
        repository.register(given_back(0));
        let light = repository.merged_light();
        assert!(
            Arc::ptr_eq(&first, &light),
            "the light view is the one made before"
        );
        let merged = repository.merged();
        let held = |state: &State, at: u64| {
            state.segments().iter().any(|segment| {
                segment.at == at && matches!(segment.r#use, Some(proto::segment::Use::Held(_)))
            })
        };
        assert!(!held(&merged, 0), "the full view has the give-back");
        assert!(
            held(&light, 0),
            "a give-back on its way keeps its place held in the light view until it is agreed"
        );
        assert!(
            !held(&light, 100 * SEGMENT),
            "a grant on its way is not in the light view"
        );
        repository.register(transition("mch_a"));
        assert!(
            !Arc::ptr_eq(&first, &repository.merged_light()),
            "a change that is not of the pool makes it again"
        );
        repository.forget(&granted(100 * SEGMENT));
        let after = repository.merged_light();
        assert!(Arc::ptr_eq(&after, &repository.merged_light()));
        repository.forget(&given_back(0));
        assert!(
            Arc::ptr_eq(&after, &repository.merged_light()),
            "forgetting what is of the pool does not make it again"
        );
    }

    fn build(repository: &Repository, round: usize) -> Duration {
        repository.register(transition(&format!("mch_{round}")));
        let started = Instant::now();
        drop(repository.merged_light());
        started.elapsed()
    }

    #[test]
    fn the_light_view_costs_the_same_however_many_of_the_pool_s_reports_are_pending() {
        const SEGMENTS: u64 = 22_000;
        const PENDING: u64 = 5_000;
        let repository = holding(SEGMENTS);
        let quiet: Duration = (0..5)
            .map(|round| build(&repository, round))
            .min()
            .unwrap_or_default();
        for index in 0..PENDING {
            repository.register(granted((SEGMENTS + index) * SEGMENT));
        }
        let busy: Duration = (5..10)
            .map(|round| build(&repository, round))
            .min()
            .unwrap_or_default();
        println!(
            "virtax-try: the light view at {SEGMENTS} segments: {quiet:?} with no grant pending, {busy:?} with {PENDING}"
        );
        assert!(
            busy < quiet * 3 + Duration::from_millis(5),
            "{PENDING} pending grants made the light view cost {busy:?}, against {quiet:?} with none"
        );
    }
}

#[cfg(test)]
mod view_tests;

#[cfg(test)]
mod forget_tests;
