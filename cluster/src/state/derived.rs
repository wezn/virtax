//! What is worked out from the rows of several kinds together: the hook a
//! kind's writes feed, beside the indexes, which belong to one kind each.
//! Like an index, a derivation is built again whenever a state is taken in,
//! kept in the same put and delete as the rows that feed it, and never
//! kept nor agreed, so adding one needs no migration and no raise of the
//! rules unless an outcome comes to depend on it.

use rpds::RedBlackTreeMapSync;

use crate::proto;

/// How many rows stand for each value: a count kept as rows are put and
/// deleted, whose copies share every part they did not change.
pub struct Counted<V: Ord + Clone> {
    counts: RedBlackTreeMapSync<V, u64>,
    /// While a whole state is taken in: the counts gathered in a plain map,
    /// made shared once by [`Counted::gathered`].
    gathering: Option<std::collections::BTreeMap<V, u64>>,
}

impl<V: Ord + Clone> Counted<V> {
    /// One more row stands for `value`.
    pub fn add(&mut self, value: V) {
        let Self { counts, gathering } = self;
        if let Some(gathering) = gathering {
            *gathering
                .entry(value)
                .or_insert_with_key(|value| counts.get(value).copied().unwrap_or(0)) += 1;
            return;
        }
        let count = self.counts.get(&value).copied().unwrap_or(0);
        self.counts.insert_mut(value, count + 1);
    }

    /// One row fewer stands for `value`; a value no row stands for is gone.
    ///
    /// # Panics
    ///
    /// When no row stood for `value`: what feeds the count fed it a row it
    /// never added, so the count is out of step with the rows. The panic
    /// ends the task applying the change, and the node's raft stops as on any
    /// fault of its state machine: it applies, votes and answers no more, and
    /// its state stays as it stood, the change perhaps half applied (the
    /// write that fed the count is not made: a state works out what a write
    /// feeds on a copy before it writes). Started
    /// again, the node applies that change again and panics again; every node
    /// of one build does the same at the same change, since the rows are the
    /// same on all of them. The count's own tests and every feeder's are what
    /// keep it from happening.
    pub fn take(&mut self, value: &V) {
        let Self { counts, gathering } = self;
        if let Some(gathering) = gathering {
            let count = match gathering.get_mut(value) {
                Some(count) => count,
                None => gathering
                    .entry(value.clone())
                    .or_insert(counts.get(value).copied().unwrap_or(0)),
            };
            *count = count
                .checked_sub(1)
                .expect("a count taken from a value no row stood for");
            return;
        }
        match self.counts.get(value).copied() {
            Some(1) => {
                self.counts.remove_mut(value);
            }
            Some(count) => {
                self.counts.insert_mut(value.clone(), count - 1);
            }
            None => panic!("a count taken from a value no row stood for"),
        }
    }

    /// An empty count that gathers in a plain map, for a whole state taken
    /// in: read nothing of it before [`Counted::gathered`] makes it.
    pub(super) fn gathering() -> Self {
        Self {
            counts: RedBlackTreeMapSync::new_sync(),
            gathering: Some(std::collections::BTreeMap::new()),
        }
    }

    /// The same count, gathering what is added and taken from now in a
    /// plain map of the counts it changes, for a write of many rows: read
    /// nothing of it before [`Counted::gathered`] makes it.
    pub(super) fn gather(&mut self) {
        self.gathering
            .get_or_insert_with(std::collections::BTreeMap::new);
    }

    /// What was gathered, made shared once: the same counts as each value
    /// added and taken one at a time.
    pub(super) fn gathered(mut self) -> Self {
        if let Some(gathering) = self.gathering.take() {
            for (value, count) in gathering {
                if count == 0 {
                    self.counts.remove_mut(&value);
                } else {
                    self.counts.insert_mut(value, count);
                }
            }
        }
        self
    }

    /// How many rows stand for `value`.
    pub fn count(&self, value: &V) -> u64 {
        super::table::tally(1, 0, 0);
        self.counts.get(value).copied().unwrap_or(0)
    }

    /// Whether some row stands for `value`.
    pub fn holds(&self, value: &V) -> bool {
        self.count(value) > 0
    }

    /// How many values some row stands for.
    pub fn len(&self) -> usize {
        self.counts.size()
    }

    pub fn is_empty(&self) -> bool {
        self.counts.is_empty()
    }

    /// The values in `values` some row stands for, with their counts, in
    /// value order: each value read.
    pub fn within(&self, values: impl std::ops::RangeBounds<V>) -> impl Iterator<Item = (&V, u64)> {
        self.counts.range(values).map(|(value, count)| {
            super::table::tally(1, 0, 0);
            (value, *count)
        })
    }

    /// Every value some row stands for, with its count, in value order: a
    /// walk of the whole count.
    pub fn values(&self) -> impl Iterator<Item = (&V, u64)> {
        super::table::tally(0, 0, 1);
        self.counts
            .iter()
            .map(|(value, count)| (value, *count))
            .inspect(|_| super::table::walked_past())
    }

    /// Moves a row from the values `gone` to the values `made`.
    pub fn moved(&mut self, gone: impl IntoIterator<Item = V>, made: impl IntoIterator<Item = V>) {
        for value in made {
            self.add(value);
        }
        for value in gone {
            self.take(&value);
        }
    }
}

impl<V: Ord + Clone> Default for Counted<V> {
    fn default() -> Self {
        Self {
            counts: RedBlackTreeMapSync::new_sync(),
            gathering: None,
        }
    }
}

impl<V: Ord + Clone> Clone for Counted<V> {
    fn clone(&self) -> Self {
        Self {
            counts: self.counts.clone(),
            gathering: self.gathering.clone(),
        }
    }
}

impl<V: Ord + Clone> PartialEq for Counted<V> {
    fn eq(&self, other: &Self) -> bool {
        self.counts == other.counts && self.gathering == other.gathering
    }
}

impl<V: Ord + Clone + std::fmt::Debug> std::fmt::Debug for Counted<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map().entries(self.counts.iter()).finish()
    }
}

/// What was taken of points that have no row of their own (hidden points,
/// and points removed since), by the point: what the pool's collection
/// looks through for what nothing keeps any more. Fed by the points and by
/// what was taken of them, each by its key alone.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Unpointed {
    points: Counted<String>,
    taken: Counted<String>,
    alone: Counted<String>,
}

impl Unpointed {
    /// Empty and gathering, for a whole state taken in: what is alone is
    /// worked out once both kinds are gathered.
    fn gathering() -> Self {
        Self {
            points: Counted::gathering(),
            taken: Counted::gathering(),
            alone: Counted::default(),
        }
    }

    /// What was gathered, made shared once, with what is alone worked out.
    fn gathered(self) -> Self {
        let points = self.points.gathered();
        let taken = self.taken.gathered();
        let mut alone = Counted::gathering();
        for point in taken.counts.keys() {
            if !points.counts.contains_key(point) {
                alone.add(point.clone());
            }
        }
        Self {
            points,
            taken,
            alone: alone.gathered(),
        }
    }

    fn gathering_now(&self) -> bool {
        self.points.gathering.is_some()
    }

    /// A point's row under `before` is replaced by one under `after`.
    pub(super) fn point(&mut self, before: Option<&String>, after: Option<&String>) {
        if let Some(point) = before {
            self.points.take(point);
            if !self.gathering_now() && self.taken.counts.contains_key(point) {
                self.alone.add(point.clone());
            }
        }
        if let Some(point) = after {
            self.points.add(point.clone());
            if !self.gathering_now() && self.alone.counts.contains_key(point) {
                self.alone.take(point);
            }
        }
    }

    /// What was taken of the point `before` is replaced by what was taken
    /// of the point `after`.
    pub(super) fn taken(&mut self, before: Option<&String>, after: Option<&String>) {
        if let Some(point) = before {
            self.taken.take(point);
            if !self.gathering_now() && self.alone.counts.contains_key(point) {
                self.alone.take(point);
            }
        }
        if let Some(point) = after {
            self.taken.add(point.clone());
            if !self.gathering_now() && !self.points.counts.contains_key(point) {
                self.alone.add(point.clone());
            }
        }
    }

    /// The points what was taken of has no row of its own, in their order:
    /// one read each.
    pub fn alone(&self) -> impl Iterator<Item = &String> {
        self.alone
            .counts
            .keys()
            .inspect(|_| super::table::tally(1, 0, 0))
    }
}

/// A sum kept for each value as rows are put and deleted, with how many
/// rows add to it: copies share every part they did not change. A sum is
/// read whole and given at most `u64::MAX`, as a saturating sum of the same
/// amounts in any order is.
pub struct Summed<V: Ord + Clone> {
    sums: RedBlackTreeMapSync<V, (u128, u64)>,
    /// While a whole state is taken in: the sums gathered in a plain map,
    /// made shared once by [`Summed::gathered`].
    gathering: Option<std::collections::BTreeMap<V, (u128, u64)>>,
}

impl<V: Ord + Clone> Summed<V> {
    /// One more row adds `amount` to `value`.
    pub fn add(&mut self, value: V, amount: u64) {
        if let Some(gathering) = &mut self.gathering {
            let (sum, rows) = gathering.entry(value).or_default();
            *sum += u128::from(amount);
            *rows += 1;
            return;
        }
        let (sum, rows) = self.sums.get(&value).copied().unwrap_or((0, 0));
        self.sums
            .insert_mut(value, (sum + u128::from(amount), rows + 1));
    }

    /// One row that added `amount` to `value` no longer does; a value no row
    /// adds to is gone.
    ///
    /// # Panics
    ///
    /// When no row added to `value`, or less than `amount` stands: what
    /// feeds the sum is out of step with the rows, as for [`Counted::take`].
    pub fn take(&mut self, value: &V, amount: u64) {
        let taken = |(sum, rows): (u128, u64)| -> Option<(u128, u64)> {
            let sum = sum
                .checked_sub(u128::from(amount))
                .expect("a sum taken below what rows added to it");
            (rows > 1).then_some((sum, rows - 1))
        };
        if let Some(gathering) = &mut self.gathering {
            let stood = gathering
                .remove(value)
                .expect("a sum taken from a value no row added to");
            if let Some(left) = taken(stood) {
                gathering.insert(value.clone(), left);
            }
            return;
        }
        let stood = self
            .sums
            .get(value)
            .copied()
            .expect("a sum taken from a value no row added to");
        match taken(stood) {
            Some(left) => self.sums.insert_mut(value.clone(), left),
            None => {
                self.sums.remove_mut(value);
            }
        }
    }

    /// Moves a row's amounts from `gone` to `made`.
    pub fn moved(
        &mut self,
        gone: impl IntoIterator<Item = (V, u64)>,
        made: impl IntoIterator<Item = (V, u64)>,
    ) {
        for (value, amount) in made {
            self.add(value, amount);
        }
        for (value, amount) in gone {
            self.take(&value, amount);
        }
    }

    /// What the rows add to `value`, at most `u64::MAX`.
    pub fn sum(&self, value: &V) -> u64 {
        super::table::tally(1, 0, 0);
        self.sums
            .get(value)
            .map_or(0, |(sum, _)| u64::try_from(*sum).unwrap_or(u64::MAX))
    }

    /// An empty sum that gathers in a plain map, for a whole state taken
    /// in: read nothing of it before [`Summed::gathered`] makes it.
    pub(super) fn gathering() -> Self {
        Self {
            sums: RedBlackTreeMapSync::new_sync(),
            gathering: Some(std::collections::BTreeMap::new()),
        }
    }

    /// What was gathered, made shared once.
    pub(super) fn gathered(mut self) -> Self {
        if let Some(gathering) = self.gathering.take() {
            for (value, stood) in gathering {
                self.sums.insert_mut(value, stood);
            }
        }
        self
    }
}

impl<V: Ord + Clone> Default for Summed<V> {
    fn default() -> Self {
        Self {
            sums: RedBlackTreeMapSync::new_sync(),
            gathering: None,
        }
    }
}

impl<V: Ord + Clone> Clone for Summed<V> {
    fn clone(&self) -> Self {
        Self {
            sums: self.sums.clone(),
            gathering: self.gathering.clone(),
        }
    }
}

impl<V: Ord + Clone> PartialEq for Summed<V> {
    fn eq(&self, other: &Self) -> bool {
        self.sums == other.sums && self.gathering == other.gathering
    }
}

impl<V: Ord + Clone + std::fmt::Debug> std::fmt::Debug for Summed<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map().entries(self.sums.iter()).finish()
    }
}

/// A stored layer as the rows that refer to it name it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LayerRef {
    Disk(String),
    Memory(String),
    State(String),
}

impl LayerRef {
    pub fn of(name: &proto::StoredLayerName) -> Option<Self> {
        use proto::stored_layer_name::Name;
        match name.name.as_ref()? {
            Name::Disk(name) => Some(Self::Disk(name.clone())),
            Name::Memory(name) => Some(Self::Memory(name.clone())),
            Name::State(point) => Some(Self::State(point.clone())),
        }
    }

    /// The stored layer's name this stands for.
    pub fn name(&self) -> proto::StoredLayerName {
        use proto::stored_layer_name::Name;
        let name = match self {
            Self::Disk(name) => Name::Disk(name.clone()),
            Self::Memory(name) => Name::Memory(name.clone()),
            Self::State(point) => Name::State(point.clone()),
        };
        proto::StoredLayerName { name: Some(name) }
    }
}

/// Everything worked out from the rows of several kinds: fed by every held
/// kind's writes ([`Feeds::feed`](super::Feeds::feed)) and by every row when
/// a state is taken in.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Derived {
    /// The stored layers some row refers to, with how many rows do: what
    /// the pool's collection asks of a layer (apply::pool's `Referenced`).
    /// Fed, as their kinds become tables: disk layers by volumes' chains
    /// and images; memory layers by points taken and machines' regions;
    /// state layers by points, points taken and what is carried.
    pub(super) layers: Counted<LayerRef>,
    /// What was taken of points that have no row of their own.
    pub(super) unpointed: Unpointed,
    /// The memory given to each worker, by name: by the machines on it
    /// wanted running or paused, and by those moving to it. Fed by the
    /// machines table; what placement asks of a worker's room.
    pub(super) given: Summed<String>,
    /// Accounts by directory, fed by the accounts table: the hook's own
    /// proof until a real feeder is converted.
    #[cfg(test)]
    pub(super) directories: Counted<String>,
    /// The pool's places held and sealed by pool volume, each place listed
    /// counted; a free place counts nowhere: fed by the places.
    pub(super) pool_volumes: Counted<String>,
    /// The pool's places held and sealed, by pool volume and use, each place
    /// listed counted: fed by the places.
    pub(super) pool_uses: Counted<(String, PlaceTaken)>,
    /// The pool's places held and sealed, by pool volume and the chunk of
    /// the grid they lie in, each place listed counted: fed by the places.
    pub(super) pool_chunks: Counted<(String, u64)>,
}

/// How a place of the pool that is not free is used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PlaceTaken {
    Held,
    Sealed,
}

/// What is counted of the pool's places, for the pool's figures and for
/// the room a stretch of it has.
impl Derived {
    /// The pool volumes some place is held or sealed on, by name.
    pub fn pool_volumes(&self) -> impl Iterator<Item = &str> {
        self.pool_volumes
            .values()
            .map(|(volume, _)| volume.as_str())
    }

    /// How many places of pool volume `on` are used as `taken`.
    pub fn pool_used(&self, on: &str, taken: PlaceTaken) -> u64 {
        self.pool_uses.count(&(String::from(on), taken))
    }

    /// How many places of pool volume `on` in the chunks `from` up to `to`
    /// of its grid are held or sealed, each place listed counted: the
    /// chunks' counts read.
    pub fn pool_taken_chunks(&self, on: &str, from: u64, to: u64) -> u64 {
        if from >= to {
            return 0;
        }
        self.pool_chunks
            .within((String::from(on), from)..(String::from(on), to))
            .map(|(_, count)| count)
            .sum()
    }

    /// How many places of pool volume `on` are held or sealed, each place
    /// listed counted.
    pub fn pool_taken_on(&self, on: &str) -> u64 {
        self.pool_used(on, PlaceTaken::Held) + self.pool_used(on, PlaceTaken::Sealed)
    }
}

impl Derived {
    /// Everything derived, empty and gathering, for a whole state taken in:
    /// read nothing of it before [`Derived::gathered`] makes it.
    pub(super) fn gathering() -> Self {
        Self {
            layers: Counted::gathering(),
            unpointed: Unpointed::gathering(),
            given: Summed::gathering(),
            #[cfg(test)]
            directories: Counted::gathering(),
            pool_volumes: Counted::gathering(),
            pool_uses: Counted::gathering(),
            pool_chunks: Counted::gathering(),
        }
    }

    /// The same, gathering what a write of many rows feeds: read nothing
    /// of it before [`Derived::gathered`] makes it.
    pub(super) fn gather(mut self) -> Self {
        self.layers.gather();
        #[cfg(test)]
        self.directories.gather();
        self.pool_volumes.gather();
        self.pool_uses.gather();
        self.pool_chunks.gather();
        self
    }

    /// What was gathered, made shared once.
    pub(super) fn gathered(self) -> Self {
        Self {
            layers: self.layers.gathered(),
            unpointed: self.unpointed.gathered(),
            given: self.given.gathered(),
            #[cfg(test)]
            directories: self.directories.gathered(),
            pool_volumes: self.pool_volumes.gathered(),
            pool_uses: self.pool_uses.gathered(),
            pool_chunks: self.pool_chunks.gathered(),
        }
    }
}

/// Every kind that refers to a disk layer feeds `layers` (volumes' chains
/// and images), so a disk layer's count is whole and the pool's collection
/// asks it.
impl Derived {
    /// Whether some volume's chain or some image names the disk layer `name`.
    #[cfg(test)]
    pub(crate) fn refers_to_disk(&self, name: &str) -> bool {
        self.refers_to(&LayerRef::Disk(String::from(name)))
    }
}

impl super::Touched {
    /// The stored layers the rows of `K` that were written refer to, before
    /// or after, each once; `None` when `K` was taken in whole.
    pub(crate) fn layers_named<K: super::Registered>(
        &self,
    ) -> Option<std::collections::BTreeSet<LayerRef>> {
        let mut named = Derived::default();
        match self.of::<K>() {
            None => {}
            Some(super::Rows::Whole) => return None,
            Some(super::Rows::Changed(changed)) => {
                for wrote in changed.values() {
                    for placed in wrote.before.iter().chain(&wrote.after) {
                        K::feed(&mut named, None, Some(&placed.row));
                    }
                }
            }
        }
        Some(named.layers.counts.keys().cloned().collect())
    }
}

impl Derived {
    /// The memory given to `worker` by the machines on it wanted running or
    /// paused and by those moving to it.
    pub fn given(&self, worker: &str) -> u64 {
        self.given.sum(&worker.to_owned())
    }

    /// What was taken of points that have no row of their own.
    pub fn unpointed(&self) -> &Unpointed {
        &self.unpointed
    }
}

/// What the pool's collection asks: every kind that refers to a stored
/// layer feeds `layers` (volumes' chains and images, points taken and
/// machines' regions, points, points taken and what is carried), so a layer
/// no row counts is referred to by none.
impl Derived {
    /// Whether some row refers to `layer`.
    pub(crate) fn referenced(&self, layer: &proto::StoredLayerName) -> bool {
        LayerRef::of(layer).is_some_and(|layer| self.layers.holds(&layer))
    }

    /// Whether some row refers to the layer `layer` names.
    pub(crate) fn refers_to(&self, layer: &LayerRef) -> bool {
        self.layers.holds(layer)
    }

    /// The stored layers rows refer to, counted.
    #[cfg(test)]
    pub(crate) fn layers(&self) -> &Counted<LayerRef> {
        &self.layers
    }
}
