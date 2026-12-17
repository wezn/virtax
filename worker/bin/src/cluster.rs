use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use tokio::sync::watch;
use virtax_cluster::Usage;

use crate::names::{MachineId, NodeName};
use crate::reported::{self, Reporting};
use crate::state::{AnyLayer, Change, Placed, Refused, State, Stretch, Switch};

/// What a wait needs to know of a layer of memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryFacts {
    pub whole: bool,
    pub here: std::collections::BTreeSet<NodeName>,
}

/// What a wait needs to know of a point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PointFacts {
    pub taken: bool,
    pub kept_in_pool: bool,
}

/// Why a switch did not happen: the machine is still the worker's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unswitched {
    /// It was never proposed.
    NotProposed(String),
    /// The cluster refused it, or refused it when it was proposed again.
    Refused(String),
}

/// Where the cluster has a machine, as a change about it was answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Placement {
    /// In the cluster: the worker it is on, and the one it moves to.
    On {
        on: Option<NodeName>,
        moving: Option<NodeName>,
    },
    /// No longer in the cluster.
    Gone,
}

impl Placement {
    /// Where `state` has `machine`.
    pub fn in_state(state: &State, machine: &MachineId) -> Self {
        match state.machines.get(machine) {
            Some(found) => Self::On {
                on: found.on.clone(),
                moving: found.moving.clone(),
            },
            None => Self::Gone,
        }
    }
}

/// Why a machine on its way to another worker was not brought back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unbrought {
    /// The worker it moved to said it runs it, or holds it paused.
    RunsThere,
    /// It is not on its way between two workers (any more).
    NotArriving,
    /// The cluster did not take the change, or refused it otherwise.
    Refused(String),
}

pub trait Cluster: Send + Sync + 'static {
    fn node(&self) -> &NodeName;

    /// The cluster as this worker sees it: shared, made once for each change
    /// and given to everything that looks. The places of the pool this
    /// worker granted or gave back are in it once the cluster agrees them:
    /// what needs them before that has [`Cluster::granted_to`].
    fn state(&self) -> Arc<State>;

    /// The places of the pool this worker granted to `layer` that the
    /// agreed state does not hold yet: what an answer to the storage server
    /// adds to [`Cluster::state`], so that it never misses a place of a layer
    /// whose only trace is a grant still on its way.
    fn granted_to(&self, _layer: &AnyLayer) -> Vec<crate::state::Placed> {
        Vec::new()
    }

    /// The places this worker's view holds by this worker for disk layer
    /// `layer` that are not in `named` (the places its storage server holds
    /// for the layer, let go as it is) and whose grant this worker is not
    /// making now: places nothing here writes, such as a grant agreed whose
    /// answer the storage server never had, a give-back the cluster never
    /// had, or a place left unsure. A switch would find them held beyond the
    /// places it names. This default reads [`Cluster::state`], which holds
    /// this worker's own reports as soon as they are made, as the stand-in's
    /// does; a view that leaves out its own pool reports on their way, as the
    /// real one's does, must not use it, or a give-back on its way would be
    /// found again.
    fn unnamed(
        &self,
        layer: &crate::names::LayerName,
        named: &[(crate::names::PoolVolumeName, u64)],
    ) -> Vec<(crate::names::PoolVolumeName, u64)> {
        self.state()
            .layers
            .get(layer)
            .map(|found| {
                found
                    .segments
                    .iter()
                    .filter(|placed| placed.by == *self.node())
                    .map(|placed| (placed.on.clone(), placed.at))
                    .filter(|place| !named.contains(place))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The state as the cluster has agreed it, without this node's own
    /// reports that are still on their way. What another program is told
    /// to rely on, such as a point the storage server is to keep, is taken
    /// from it.
    fn agreed(&self) -> Arc<State> {
        self.state()
    }

    /// Waits until this worker's view has applied a report of this program
    /// of its own: everything the cluster agreed before this program started,
    /// a grant an earlier run of it made included, is in the view from then
    /// on. Once that is so, at once.
    fn caught_up(&self) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// Waits until this worker's view has caught up ([`Cluster::caught_up`])
    /// and the worker is not held up: a view that may lack what the cluster
    /// agreed, as a held worker's does for good, answers no storage server's
    /// question about a volume, since it would open that volume's live layer
    /// from it. Once that is so, at once.
    fn follows(&self) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// Whether a report of this node's own that `thing` (a layer, or a point's
    /// state) is whole or kept is on its way to the cluster: proposed, and not
    /// agreed or refused yet. Its view may show it applied already.
    fn own_report_pending(&self, _thing: &AnyLayer) -> bool {
        false
    }

    /// Whether this worker follows the cluster now, as [`Cluster::follows`]
    /// waits for: its view has applied a report of this program, so every
    /// report of an earlier run of it that the cluster agreed is in the view,
    /// and it is not held up.
    fn follows_now(&self) -> bool {
        self.held().is_none()
    }

    /// The incarnation and sequence of this worker's last report the cluster
    /// has agreed; nothing before it has agreed one.
    fn agreed_reports(&self) -> (u64, u64) {
        (0, 0)
    }

    /// What this node's view says of the layer of memory `layer`, when it
    /// knows it: answered without making a view where it can be.
    fn memory_layer(&self, layer: &crate::names::MemoryLayerName) -> Option<MemoryFacts> {
        self.state().memory.get(layer).map(|found| MemoryFacts {
            whole: found.whole,
            here: found.here.clone(),
        })
    }

    /// What this node's view says of the point `point`, when it knows it:
    /// answered without making a view where it can be.
    fn point_facts(&self, point: &crate::names::PointId) -> Option<PointFacts> {
        self.state().points.get(point).map(|found| PointFacts {
            taken: found.taken.is_some(),
            kept_in_pool: found.kept_in_pool,
        })
    }

    /// Where this node's view has the machine `id`, and in what phase:
    /// answered without making a view where it can be.
    fn placed_where(
        &self,
        id: &crate::names::MachineId,
    ) -> Option<(Option<NodeName>, crate::state::Phase)> {
        self.state()
            .machines
            .get(id)
            .map(|machine| (machine.on.clone(), machine.phase))
    }

    /// Once a worker has taken a surviving VMM back and checked its
    /// devices, retire a wait left by the previous worker. The local
    /// stand-in does not persist machine waiting reports.
    fn clear_previous_wait(&self, _id: &MachineId) {}

    fn changes(&self) -> watch::Receiver<u64>;

    fn position(&self) -> u64;

    /// A number that grows whenever this node's view of the state changes:
    /// a change agreed, or a report of this node's own made or forgotten,
    /// which moves the view without moving [`Cluster::position`].
    fn generation(&self) -> u64 {
        self.position()
    }

    fn register(&self, change: Change);

    fn decide(&self, change: Change) -> impl Future<Output = Result<(), String>> + Send;

    /// Why this worker is held up: its build cannot apply what the cluster
    /// agreed, so its view stays where it was and nothing may be decided
    /// from it. None while it follows the cluster.
    fn held(&self) -> Option<String> {
        None
    }

    /// Decides `change`, which is about `machine`, and says where the cluster
    /// has the machine once it is decided: from the change's own answer
    /// where the cluster gave one, else from this worker's view, and not at
    /// all while this worker is held and the cluster gave none. A change the
    /// cluster agreed while this worker is held is decided.
    fn decide_placing(
        &self,
        change: Change,
        machine: &MachineId,
    ) -> impl Future<Output = (Result<(), String>, Option<Placement>)> + Send {
        let machine = machine.clone();
        async move {
            let decided = self.decide(change).await;
            let placement = match self.held() {
                Some(_) => None,
                None => Some(Placement::in_state(&self.state(), &machine)),
            };
            (decided, placement)
        }
    }

    /// Proposes the switch of a moving machine, as one change on its own
    /// lane, once every report this worker made before it is decided; no
    /// later report is proposed until it is decided. When those reports are
    /// not decided by `by`, the switch is not proposed. Once proposed, it is
    /// answered only with the cluster's outcome. Answers the position of the
    /// agreed change.
    fn switch(
        &self,
        switch: Switch,
        _by: std::time::Instant,
    ) -> impl Future<Output = Result<u64, Unswitched>> + Send {
        async move {
            Err(Unswitched::NotProposed(format!(
                "machine {} cannot be switched to {} here",
                switch.machine, switch.to
            )))
        }
    }

    fn grant(&self, layer: &AnyLayer) -> impl Future<Output = Result<Placed, Refused>> + Send;

    /// Lends live layer `layer`, at a short pool, up to `count` places out of
    /// what is kept for what is new, as [`crate::state::may_lend`] allows,
    /// stopping at the first refused: those granted. The storage server gives
    /// them back unless they are all it asked for.
    fn lend(
        &self,
        _layer: &AnyLayer,
        _count: u32,
        _returns: u32,
    ) -> impl Future<Output = Vec<Placed>> + Send {
        async { Vec::new() }
    }

    /// This worker's room for live layers: the places free to grant, and
    /// those kept for what is new; none when it cannot say.
    fn pool_room(&self) -> impl Future<Output = Option<(u64, u64)>> + Send {
        async { None }
    }

    /// Tells the control nodes `usage`: the leader alone while this worker
    /// knows one, every control node while it knows none, so that whichever
    /// leads hears it.
    fn usage(&self, usage: Usage) -> impl Future<Output = ()> + Send;

    /// Keeps how large each pool volume is, as this worker's storage server
    /// last said, for the worker to say to the cluster; a size only grows.
    fn sizes(&self, _sizes: std::collections::BTreeMap<String, u64>) {}

    /// Asks the cluster to hand this worker one more piece of the pool; once
    /// it answers, the piece is in [`State::handed`].
    fn room(&self) -> impl Future<Output = Result<(), String>> + Send {
        async { Err(String::from("no room of the pool is handed out here")) }
    }

    /// The places of the pool this worker granted that the agreed state does
    /// not hold yet: in use all the same, for asking room and giving it back.
    fn granted(&self) -> crate::state::Places {
        crate::state::Places::default()
    }

    /// Gives a piece of the pool this worker has no segment in back to the
    /// cluster.
    fn give_back(&self, piece: Stretch) -> impl Future<Output = Result<(), String>> + Send {
        async move {
            Err(format!(
                "{}:{}:{} cannot be given back here",
                piece.on.0, piece.from, piece.to
            ))
        }
    }

    fn routes(&self, _tap: &dyn Fn(&str, &str) -> String) -> Option<virtax_network::Routes> {
        None
    }

    fn directory(&self) -> crate::dns::Directory {
        crate::dns::Directory::default()
    }

    /// The machine placed on this node that has `address` on one of its nets.
    fn placed_at(&self, _address: &str) -> Option<virtax_cluster::proto::Placed> {
        None
    }

    /// The value of the secret `name` of the store `store`, when it exists.
    fn secret(&self, _store: &str, _name: &str) -> Option<Vec<u8>> {
        None
    }

    fn worker_at(&self, _worker: &NodeName) -> Option<std::net::Ipv4Addr> {
        None
    }

    fn peer(&self, _worker: &NodeName) -> Option<crate::peers::Client> {
        None
    }

    /// Whether `worker` runs `machine`, as it answers (Reach.Runs): none
    /// when it cannot tell or does not answer.
    fn runs_there(
        &self,
        _worker: &NodeName,
        _machine: &MachineId,
    ) -> impl Future<Output = Option<bool>> + Send {
        async { None }
    }

    /// Proposes that `machine`, on its way to another worker, is on this
    /// worker again (BringBack), and answers with the cluster's outcome.
    fn bring_back(
        &self,
        machine: &MachineId,
        to: &NodeName,
    ) -> impl Future<Output = Result<(), Unbrought>> + Send {
        let _ = to;
        let machine = machine.clone();
        async move {
            Err(Unbrought::Refused(format!(
                "machine {machine} cannot be brought back here"
            )))
        }
    }

    fn triggered(
        &self,
        _of: &crate::triggers::Subject,
        _through: u64,
    ) -> impl Future<Output = Option<crate::triggers::Triggered>> + Send {
        async { None }
    }

    fn keep_triggers(
        &self,
        _through: u64,
        _relevant: &(dyn Fn(&crate::triggers::Subject) -> bool + Sync),
    ) -> impl Future<Output = ()> + Send {
        async {}
    }
}

pub struct Local {
    node: NodeName,
    path: PathBuf,
    steps: Mutex<Arc<dyn crate::work::durable::Steps>>,
    state: Arc<Mutex<State>>,
    changed: Arc<watch::Sender<u64>>,
    usage: Mutex<Option<Usage>>,
    #[cfg(test)]
    stayed: Mutex<Vec<(MachineId, String)>>,
    #[cfg(test)]
    registered: Mutex<Vec<Change>>,
    #[cfg(test)]
    held: Mutex<Option<String>>,
    /// Whether a test's cluster takes a machine's transition for one that
    /// changes nothing and drops it, as a leader that does not look at
    /// `arriving` does.
    #[cfg(test)]
    dropping_transitions: std::sync::atomic::AtomicBool,
}

impl Local {
    pub fn open(
        node: NodeName,
        path: PathBuf,
        empty: impl FnOnce() -> State,
    ) -> anyhow::Result<Self> {
        let state = match path.exists() {
            true => serde_json::from_slice(&std::fs::read(&path)?)?,
            false => empty(),
        };
        store(&state, &path, &crate::work::durable::Disk)?;
        Ok(Self {
            node,
            path,
            steps: Mutex::new(Arc::new(crate::work::durable::Disk)),
            state: Arc::new(Mutex::new(state)),
            changed: Arc::new(watch::Sender::new(0)),
            usage: Mutex::new(None),
            #[cfg(test)]
            stayed: Mutex::default(),
            #[cfg(test)]
            registered: Mutex::default(),
            #[cfg(test)]
            held: Mutex::default(),
            #[cfg(test)]
            dropping_transitions: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Has the cluster drop every machine's transition registered from now
    /// on, or take them again.
    #[cfg(test)]
    pub fn drop_transitions(&self, dropping: bool) {
        self.dropping_transitions
            .store(dropping, std::sync::atomic::Ordering::SeqCst);
    }

    /// Holds this worker up for `why`, or lets it follow again.
    #[cfg(test)]
    pub fn hold(&self, why: Option<&str>) {
        *self.held.lock().expect("the hold is not poisoned") = why.map(str::to_owned);
        self.changed.send_modify(|generation| *generation += 1);
    }

    /// Every change registered here, in order.
    #[cfg(test)]
    pub fn registered(&self) -> Vec<Change> {
        self.registered
            .lock()
            .expect("the changes are not poisoned")
            .clone()
    }

    /// Why each move or hibernation reported called off was, in order.
    #[cfg(test)]
    pub fn stayed(&self) -> Vec<(MachineId, String)> {
        self.stayed
            .lock()
            .expect("the reasons are not poisoned")
            .clone()
    }

    #[cfg(test)]
    pub fn told_usage(&self) -> Option<Usage> {
        *self.usage.lock().expect("the usage is not poisoned")
    }

    /// Another worker on the same stand-in: it shares the state, and the pool
    /// with it.
    #[cfg(test)]
    pub fn beside(&self, node: NodeName) -> Self {
        Self {
            node,
            path: self.path.clone(),
            steps: Mutex::new(Arc::clone(
                &self.steps.lock().expect("the steps are not poisoned"),
            )),
            state: Arc::clone(&self.state),
            changed: Arc::clone(&self.changed),
            usage: Mutex::new(None),
            stayed: Mutex::default(),
            registered: Mutex::default(),
            held: Mutex::default(),
            #[cfg(test)]
            dropping_transitions: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Writes the record with `steps` from now on.
    #[cfg(test)]
    pub fn written_with(&self, steps: Arc<dyn crate::work::durable::Steps>) {
        *self.steps.lock().expect("the steps are not poisoned") = steps;
    }

    pub fn change<T>(&self, change: impl FnOnce(&mut State) -> T) -> anyhow::Result<T> {
        let steps = Arc::clone(&self.steps.lock().expect("the steps are not poisoned"));
        let mut state = self.state.lock().expect("the state is not poisoned");
        let mut changed = state.clone();
        let answer = change(&mut changed);
        if changed != *state {
            store(&changed, &self.path, &*steps)?;
            *state = changed;
            drop(state);
            self.changed.send_modify(|generation| *generation += 1);
        }
        Ok(answer)
    }

    pub fn latest_usage(&self) -> Option<Usage> {
        *self.usage.lock().expect("the usage is not poisoned")
    }
}

fn proposing(reporting: &Reporting) {
    match reporting {
        Reporting::Reported(reported) => tracing::debug!(?reported, "proposed"),
        Reporting::Lacking(what) => {
            tracing::debug!(
                what,
                "the cluster has no change for this; kept by the stand-in alone"
            )
        }
        Reporting::Unreported => {}
    }
}

fn store(
    state: &State,
    path: &Path,
    steps: &dyn crate::work::durable::Steps,
) -> anyhow::Result<()> {
    if let Some(directory) = path.parent() {
        std::fs::create_dir_all(directory)?;
    }
    let temporary = PathBuf::from(format!("{}.new", path.display()));
    steps.write(&temporary, &serde_json::to_vec_pretty(state)?)?;
    steps.rename(&temporary, path)?;
    Ok(())
}

impl Cluster for Local {
    fn node(&self) -> &NodeName {
        &self.node
    }

    fn state(&self) -> Arc<State> {
        Arc::new(
            self.state
                .lock()
                .expect("the state is not poisoned")
                .clone(),
        )
    }

    #[cfg(test)]
    fn held(&self) -> Option<String> {
        self.held.lock().expect("the hold is not poisoned").clone()
    }

    fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn position(&self) -> u64 {
        *self.changed.borrow()
    }

    fn register(&self, change: Change) {
        proposing(&reported::reporting(&change));
        #[cfg(test)]
        self.registered
            .lock()
            .expect("the changes are not poisoned")
            .push(change.clone());
        #[cfg(test)]
        if let Change::Stayed { machine, why, .. } = &change {
            self.stayed
                .lock()
                .expect("the reasons are not poisoned")
                .push((machine.clone(), why.clone()));
        }
        #[cfg(test)]
        if matches!(change, Change::Transition { .. })
            && self
                .dropping_transitions
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            tracing::info!(?change, "dropped as a change of nothing");
            return;
        }
        match self.change(|state| state.apply(&change)) {
            Ok(Ok(())) => tracing::info!(?change, "registered"),
            Ok(Err(refused)) => {
                tracing::warn!(?change, %refused, "the cluster turned a change down")
            }
            Err(error) => tracing::error!(?change, "cannot keep the state: {error:#}"),
        }
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        proposing(&reported::reporting(&change));
        match self.change(|state| state.apply(&change)) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(refused)) => Err(refused.to_string()),
            Err(error) => Err(format!("cannot keep the state: {error:#}")),
        }
    }

    async fn decide_placing(
        &self,
        change: Change,
        machine: &MachineId,
    ) -> (Result<(), String>, Option<Placement>) {
        proposing(&reported::reporting(&change));
        let decided = match self.change(|state| state.apply(&change)) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(refused)) => Err(refused.to_string()),
            Err(error) => Err(format!("cannot keep the state: {error:#}")),
        };
        let state = self.state.lock().expect("the state is not poisoned");
        (decided, Some(Placement::in_state(&state, machine)))
    }

    async fn switch(&self, switch: Switch, _by: std::time::Instant) -> Result<u64, Unswitched> {
        match self.change(|state| state.switch(&switch)) {
            Ok(Ok(())) => Ok(self.position()),
            Ok(Err(refused)) => Err(Unswitched::Refused(refused.to_string())),
            Err(error) => Err(Unswitched::NotProposed(format!(
                "cannot keep the state: {error:#}"
            ))),
        }
    }

    async fn lend(&self, layer: &AnyLayer, count: u32, returns: u32) -> Vec<Placed> {
        let node = self.node.clone();
        let lent = self
            .change(|state| state.lend(layer, &node, count, returns))
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default();
        for placed in &lent {
            proposing(&reported::granted(placed, layer));
        }
        lent
    }

    async fn grant(&self, layer: &AnyLayer) -> Result<Placed, Refused> {
        let node = self.node.clone();
        let placed = self
            .change(|state| state.grant(layer, &node))
            .map_err(|error| Refused::Wrong(format!("cannot keep the state: {error:#}")))??;
        proposing(&reported::granted(&placed, layer));
        Ok(placed)
    }

    async fn usage(&self, usage: Usage) {
        tracing::debug!(?usage, "usage");
        *self.usage.lock().expect("the usage is not poisoned") = Some(usage);
    }

    async fn room(&self) -> Result<(), String> {
        let node = self.node.clone();
        let handed = self
            .change(|state| state.hand_out(&node))
            .map_err(|error| format!("cannot keep the state: {error:#}"))?
            .map_err(|refused| refused.to_string())?;
        tracing::info!(node = %self.node, on = %handed.on, from = handed.from, to = handed.to, "the stand-in hands a piece of the pool");
        Ok(())
    }

    async fn give_back(&self, piece: Stretch) -> Result<(), String> {
        let node = self.node.clone();
        self.change(|state| state.take_back(&node, &piece))
            .map_err(|error| format!("cannot keep the state: {error:#}"))?
            .map_err(|refused| refused.to_string())?;
        tracing::info!(node = %self.node, on = %piece.on, from = piece.from, to = piece.to, "a piece of the pool is given back to the stand-in");
        Ok(())
    }
}
