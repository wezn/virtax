//! The state itself: the rest, its tables, what is derived from them and
//! what the writes touched, private to this module, so that a kind's own
//! module beside it reads and writes only through [`State`]'s calls.

use std::ops::RangeBounds;

use super::kinds;
use super::table::{length_of, tally_bytes, tally_handed, untallied};
use super::{
    ClashOf, Derived, Feeds, Held, Holding, Placed, PoolPlaces, Registered, Table, Tables, Taking,
    Touched, Unreadable,
};
use crate::proto;

/// The agreed state with what is worked out from it beside it.
///
/// It reads as the agreed state it holds, but for the kinds held as tables.
/// Every whole agreed state a node takes in (opened from its keep, installed
/// from a snapshot, sent by another node) is read by [`State::decode`], and
/// a node gives one out whole as [`State::encode`]'s bytes. [`State::rest`]
/// and [`State::into_rest`] give the rest alone, typed as the generated
/// state.
#[derive(Debug, Default)]
pub struct State {
    /// The agreed state without the kinds held as tables.
    agreed: proto::State,
    tables: Tables,
    /// Worked out from the tables, and kept with them.
    derived: Derived,
    touched: Touched,
    /// The pool's places as runs, each place as its first listing has it:
    /// what the fifth rules keep of them.
    runs: super::runs::Runs,
    /// The runs written since they were last taken.
    ran: Vec<super::runs::Wrote>,
    /// Whether every pass that follows a change ran over this state since
    /// it was taken in: only then are the rows a change touches all it can
    /// leave to settle or collect. A state taken in, or held anew, was
    /// settled by whichever build kept it, or by none, so the first change
    /// after it settles and collects by a whole walk, as the builds before
    /// did at every change.
    settled: bool,
    /// Counts this version among those alive: see [`State::alive`].
    _alive: Alive,
}

/// How many states the process holds, every version and copy: each counts
/// itself while it lives.
static ALIVE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// One state counted among [`ALIVE`] from when it is made to when it is
/// dropped.
#[derive(Debug)]
struct Alive(());

impl Alive {
    /// One more state counted alive.
    fn counted() -> Self {
        ALIVE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self(())
    }
}

impl Default for Alive {
    fn default() -> Self {
        Self::counted()
    }
}

impl Drop for Alive {
    fn drop(&mut self) {
        ALIVE.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// One write of [`State::write_places`]: a use given to the place listed
/// at a position, or a place listed last.
#[derive(Debug, Clone, PartialEq)]
pub enum PlaceWrite {
    Use(u64, Option<proto::segment::Use>),
    List(proto::Segment),
}

/// A write of many rows refused: the clash of the row at `position` in the
/// rows given, where a put of each in turn would have been refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused<C> {
    pub position: usize,
    pub clash: C,
}

type Wrote<K> = (
    <K as super::Field>::Key,
    Option<Placed<<K as super::Field>::Row>>,
    Option<Placed<<K as super::Field>::Row>>,
);

/// A copy shares every part of the tables it did not change, and carries
/// nothing of what the writes to the original touched.
impl Clone for State {
    fn clone(&self) -> Self {
        Self {
            agreed: self.agreed.clone(),
            tables: self.tables.clone(),
            derived: self.derived.clone(),
            touched: Touched::default(),
            runs: self.runs.clone(),
            ran: Vec::new(),
            settled: self.settled,
            _alive: Alive::counted(),
        }
    }
}

impl State {
    /// How many states the process holds now, every version and copy: each
    /// shares the rows it did not change with the one it came from, so this
    /// says how many hold on to old rows, not how many rows are held.
    pub fn alive() -> u64 {
        ALIVE.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many rows the kinds held as tables hold, together.
    pub fn rows(&self) -> usize {
        self.tables.rows()
    }

    /// How long [`State::encode`] is, worked out from each row's length
    /// with nothing written: for a figure a minute, not a hot path.
    pub fn bytes(&self) -> u64 {
        let rest = prost::Message::encoded_len(&self.agreed);
        u64::try_from(rest.saturating_add(self.tables.encoded_len())).unwrap_or(u64::MAX)
    }

    /// A copy that keeps what this state noted since it was last taken, its
    /// touched rows and its runs written, where [`Clone`] starts with none:
    /// what a change refused after it was applied puts back, so that the
    /// marks a state taken in whole holds for the first change after it are
    /// not lost when that change is the one refused.
    pub(crate) fn copy_noting(&self) -> Self {
        Self {
            touched: self.touched.clone(),
            ran: self.ran.clone(),
            ..self.clone()
        }
    }

    /// A whole agreed state written out ([`State::encode`]), taken in: the
    /// kinds held as tables read into their tables by their field numbers,
    /// the rest by prost. Refused when the bytes do not read or a kind lists
    /// two rows of one key.
    pub fn decode(whole: &[u8]) -> Result<Self, Unreadable> {
        let agreed = <proto::State as prost::Message>::decode(whole)?;
        let mut touched = Touched::default();
        let mut tables = Tables::read(whole, &mut touched)?;
        tables.stand_by_key(crate::rules::fifth::waits);
        Ok(Self {
            agreed,
            derived: tables.derived(),
            runs: runs_of(&tables),
            ran: Vec::new(),
            tables,
            touched,
            settled: false,
            _alive: Alive::counted(),
        })
    }

    /// The agreed state but its kinds held as tables, which its Rust type
    /// has no field for: never the whole state ([`State::encode`] is). For
    /// tests and tools alone: readers ask the state's own calls.
    #[cfg(any(test, feature = "from-rest"))]
    pub fn into_rest(self) -> proto::State {
        self.agreed
    }

    /// [`State::into_rest`], copied.
    #[cfg(any(test, feature = "from-rest"))]
    pub fn rest(&self) -> proto::State {
        self.agreed.clone()
    }

    /// The agreed state written whole: the rest as prost writes it, with each
    /// kind held as a table at its place by field number, byte for byte as
    /// prost writes the agreed state with every field.
    pub fn encode(&self) -> Vec<u8> {
        self.encode_but(&[])
    }

    /// The pool's places written as their runs make them (each place once,
    /// in the order of their keys, no free place), whatever the list in
    /// memory holds: from the fifth rules, where the runs are what the places
    /// are, so that every node writes the same bytes, restarted from its
    /// store or not.
    fn places_written(&self, but: &[&str]) -> Option<(u32, Vec<u8>)> {
        let field = <PoolPlaces as super::Field>::FIELD;
        (!but.contains(&field)).then(|| kinds::written_places(self.runs.places()))
    }

    /// [`State::encode`], under prost's name, so that a call that would
    /// otherwise reach the bare agreed state through `Deref` writes it whole.
    pub fn encode_to_vec(&self) -> Vec<u8> {
        self.encode()
    }

    /// prost's other ways to write or read a message, which through `Deref`
    /// would reach the bare agreed state without its tables: shadowed here,
    /// written whole, and deprecated so that a caller does not build.
    #[deprecated(note = "write the state with State::encode")]
    pub fn encode_raw(&self, into: &mut impl prost::bytes::BufMut) {
        into.put_slice(&self.encode());
    }

    #[deprecated(note = "write the state with State::encode")]
    pub fn encode_length_delimited_to_vec(&self) -> Vec<u8> {
        let whole = self.encode();
        let mut into = Vec::with_capacity(whole.len() + 10);
        prost::encoding::encode_varint(whole.len() as u64, &mut into);
        into.extend_from_slice(&whole);
        into
    }

    #[deprecated(note = "write the state with State::encode")]
    pub fn encode_length_delimited(
        &self,
        into: &mut impl prost::bytes::BufMut,
    ) -> Result<(), prost::EncodeError> {
        #[allow(deprecated, reason = "the one way it is written")]
        into.put_slice(&self.encode_length_delimited_to_vec());
        Ok(())
    }

    #[deprecated(note = "take a state in whole with State::decode")]
    pub fn merge(&mut self, mut from: impl prost::bytes::Buf) -> Result<(), prost::DecodeError> {
        let mut whole = self.encode();
        whole.extend_from_slice(&from.copy_to_bytes(from.remaining()));
        self.merged(&whole)
    }

    #[deprecated(note = "take a state in whole with State::decode")]
    pub fn merge_length_delimited(
        &mut self,
        mut from: impl prost::bytes::Buf,
    ) -> Result<(), prost::DecodeError> {
        let length = prost::encoding::decode_varint(&mut from)? as usize;
        let mut whole = self.encode();
        whole.extend_from_slice(&from.copy_to_bytes(length.min(from.remaining())));
        self.merged(&whole)
    }

    /// Takes `whole` in, as prost's merge would have left the state.
    fn merged(&mut self, whole: &[u8]) -> Result<(), prost::DecodeError> {
        *self = match Self::decode(whole) {
            Ok(state) => state,
            Err(Unreadable::Bytes(error)) => return Err(error),
            Err(unread @ (Unreadable::Rows(_) | Unreadable::Wire { .. })) => {
                panic!("a merged state is not taken in: {unread}")
            }
        };
        Ok(())
    }

    #[deprecated(note = "make an empty state with State::default")]
    pub fn clear(&mut self) {
        *self = Self::default();
    }

    /// How long [`State::encode`] is, without writing it.
    pub fn encoded_len(&self) -> usize {
        self.encode().len()
    }

    /// A kind held as a table.
    pub fn table<K: Held>(&self) -> &Table<K> {
        K::table(&self.tables)
    }

    /// What is worked out from the rows of several kinds.
    pub fn derived(&self) -> &Derived {
        &self.derived
    }

    /// The fields of the kinds held as tables whose rows, or their order,
    /// differ from `other`'s: for tools that say where two states part.
    pub fn differing_tables(&self, other: &Self) -> Vec<&'static str> {
        let mut differing = self.tables.differing(&other.tables);
        differing.retain(|field| {
            !(*field == <PoolPlaces as super::Field>::FIELD && self.runs == other.runs)
        });
        differing
    }

    /// How many rows the kind held under `field` has; `None` when the field
    /// is not held as a table.
    pub fn rows_of(&self, field: &str) -> Option<usize> {
        self.tables.rows_of(field)
    }

    #[cfg(any(test, feature = "from-rest"))]
    /// Puts the rows of the kind held under `field` again by its own writes,
    /// taking them in the order `order` gives by their places in the blob (a
    /// permutation of `0..rows`), for the tools that show an order decides
    /// nothing: whether its holding did (one whose writes do not decide its
    /// order does not), or `None` when the field is not held as a table.
    pub fn put_again(&mut self, field: &str, order: &[usize]) -> Option<bool> {
        kinds::put_again(self, field, order)
    }

    /// What is derived once a write of `K` replaces `before` with `after`,
    /// worked out on a copy before the write is made, as a table works out a
    /// put before it changes anything: should feeding fail (a count taken
    /// from a value no row stood for panics), the rows, what is derived and
    /// what is touched are all left as they were.
    fn fed<K: Feeds>(&self, before: Option<&K::Row>, after: Option<&K::Row>) -> Derived {
        let mut derived = self.derived.clone();
        K::feed(&mut derived, before, after);
        derived
    }

    /// Puts `row` under its key, as [`Table`] says, and notes it touched.
    /// A kind with a unique index can be refused, and its change's code then
    /// refuses the change in its own words; a kind without one cannot.
    pub fn put<K: Held>(&mut self, row: K::Row) -> Result<Option<K::Row>, ClashOf<K>> {
        let key = K::key(&row);
        let derived = self.fed::<K>(K::table(&self.tables).held(&key), Some(&row));
        let (at, before) = K::table_mut(&mut self.tables).put(row.clone())?;
        self.derived = derived;
        let length = length_of(&row);
        let again = self.touched.wrote::<K>(
            key.clone(),
            before.clone().map(|row| Placed { at, row }),
            Some(Placed { at, row }),
        );
        tally_bytes(length, again);
        if before.is_none() {
            K::taken(self, &key, Taking::In);
        }
        Ok(before)
    }

    /// Changes the row of `key` where it stands: `change` is run on a copy,
    /// and the copy is put back ([`State::put`]) only if it differs, so a
    /// row left as it was is not noted touched. Gives what `change` gave,
    /// or the put's refusal, with nothing changed; `None` when there is no
    /// row of `key`. `change` cannot reach the state, so nothing reads it
    /// while the row is half written. A `change` that alters the row's key
    /// panics, before anything is written. A row that is not equal to
    /// itself (a NaN in a double, as a usage or an overcommit can hold) is
    /// put back even when nothing changed.
    pub fn update<K: Held, T>(
        &mut self,
        key: &K::Key,
        change: impl FnOnce(&mut K::Row) -> T,
    ) -> Option<Result<T, ClashOf<K>>> {
        let held = self.table::<K>().get(key)?;
        tally_handed(length_of(held));
        let mut row = held.clone();
        let made = change(&mut row);
        if row == *held {
            return Some(Ok(made));
        }
        assert!(
            K::key(&row) == *key,
            "a row changed where it stands keeps its key"
        );
        Some(self.put::<K>(row).map(|_| made))
    }

    /// Takes the row of `key` out, as [`Table`] says, and notes it touched.
    pub fn delete<K: Held>(&mut self, key: &K::Key) -> Option<K::Row> {
        let derived = match K::table(&self.tables).held(key) {
            Some(held) => self.fed::<K>(Some(held), None),
            None => self.derived.clone(),
        };
        let (at, before) = K::table_mut(&mut self.tables).delete(key)?;
        self.derived = derived;
        self.touched.wrote::<K>(
            key.clone(),
            Some(Placed {
                at,
                row: before.clone(),
            }),
            None,
        );
        K::taken(self, key, Taking::Out);
        Some(before)
    }

    /// Puts each of `rows` in turn, as [`State::put`] of each would: the
    /// same rows, places, what is derived and what is touched, with what is
    /// derived fed once for the whole call. All or nothing: refused at the
    /// first row a put of each in turn would refuse, with its clash and its
    /// position in `rows`, and nothing changed.
    pub fn put_many<K: Held>(
        &mut self,
        rows: impl IntoIterator<Item = K::Row>,
    ) -> Result<(), Refused<ClashOf<K>>> {
        let mut table = K::table(&self.tables).clone();
        let mut derived = self.derived.clone().gather();
        let mut wrote = Vec::new();
        for (position, row) in rows.into_iter().enumerate() {
            let key = K::key(&row);
            K::feed(&mut derived, table.held(&key), Some(&row));
            let (at, before) = table
                .put(row.clone())
                .map_err(|clash| Refused { position, clash })?;
            wrote.push((
                key,
                before.map(|row| Placed { at, row }),
                Some(Placed { at, row }),
            ));
        }
        self.wrote_many::<K>(table, derived, wrote);
        Ok(())
    }

    /// Takes out the row of each of `keys` in turn, as [`State::delete`] of
    /// each would, with what is derived fed once for the whole call; answers
    /// how many rows were taken out.
    pub fn delete_many<K: Held>(&mut self, keys: impl IntoIterator<Item = K::Key>) -> usize {
        let mut table = K::table(&self.tables).clone();
        let mut derived = self.derived.clone().gather();
        let mut wrote = Vec::new();
        for key in keys {
            if let Some(held) = table.held(&key) {
                K::feed(&mut derived, Some(held), None);
            }
            if let Some((at, row)) = table.delete(&key) {
                wrote.push((key, Some(Placed { at, row }), None));
            }
        }
        let taken = wrote.len();
        self.wrote_many::<K>(table, derived, wrote);
        taken
    }

    /// Takes out every row whose key is in `keys`, in key order, as a scan
    /// of them and [`State::delete_many`] of their keys would; answers how
    /// many.
    pub fn delete_range<K: Held>(&mut self, keys: impl RangeBounds<K::Key>) -> usize {
        let keys: Vec<K::Key> = self.table::<K>().scan(keys).map(K::key).collect();
        self.delete_many::<K>(keys)
    }

    fn wrote_many<K: Held>(&mut self, table: Table<K>, derived: Derived, wrote: Vec<Wrote<K>>) {
        *K::table_mut(&mut self.tables) = table;
        self.derived = derived.gathered();
        for (key, before, after) in wrote {
            self.touched.wrote::<K>(key, before, after);
        }
    }

    /// A write to a kind whose holding is not a [`Table`]: `row` under `key`
    /// (`None`: taken out), made by `write` on a copy of the holding, which
    /// answers the place of the row it wrote and the row it replaced, or
    /// `None` when it wrote nothing. What the write feeds is worked out
    /// first, from the row the holding has under `key`. Only a copy that
    /// answers it wrote takes the holding's place, with what it fed and its
    /// note in what is touched, as [`State::put`] notes a table's: a `write`
    /// that answers `None`, or panics, leaves the state as it was, whatever
    /// it did to its copy. A write that wrote elsewhere than at `key`
    /// panics before the state changes, so nothing is fed or noted under a
    /// key not written, as far as these checks reach. In every build: the
    /// row it answers it replaced is the row the holding had under `key`,
    /// and its copy holds `row` there. Only in a build with debug
    /// assertions, so in every test: its copy holds what the holding held
    /// under every other key, at the same places
    /// ([`Holding::alike_but_at`]), and the place it answers is where `row`
    /// stands in its copy, or where the row taken out stood
    /// ([`Holding::place`]). A release build lets through a write that also
    /// changes another key's row, or answers another place, and notes it
    /// under `key` alone, and what is derived is then out of step with the
    /// rows (it was fed by `key`'s row alone).
    pub(crate) fn write<K: Registered>(
        &mut self,
        key: K::Key,
        row: Option<K::Row>,
        write: impl FnOnce(&mut K::Holding, Option<K::Row>) -> Option<(u64, Option<K::Row>)>,
    ) -> Option<K::Row> {
        let held = K::holding(&self.tables);
        tally_handed(row.as_ref().and_then(length_of));
        let derived = self.fed::<K>(held.held(&key), row.as_ref());
        let mut holding = held.clone();
        holding.mark_for_a_write();
        let (at, before) = write(&mut holding, row.clone())?;
        assert!(
            before.as_ref() == held.held(&key) && holding.held(&key) == row.as_ref(),
            "a write replaces the row its holding had under its key with the row it was given there"
        );
        if cfg!(debug_assertions) {
            let place = match &row {
                Some(_) => holding.place(&key),
                None => held.place(&key),
            };
            assert!(
                place == Some(at) && holding.alike_but_at(held, &key),
                "a write changes its holding at its key alone and answers the place of its row"
            );
        }
        *K::holding_mut(&mut self.tables) = holding;
        self.derived = derived;
        let length = row.as_ref().and_then(length_of);
        let again = self.touched.wrote::<K>(
            key,
            before.clone().map(|row| Placed { at, row }),
            row.map(|row| Placed { at, row }),
        );
        tally_bytes(length, again);
        before
    }

    /// The rules the state names, as it holds them: [`crate::rules_of`]
    /// reads them as the first where none are named.
    pub fn rules(&self) -> u32 {
        self.agreed.rules
    }

    /// Names `rules`: only the raise writes them.
    pub(crate) fn set_rules(&mut self, rules: u32) {
        self.agreed.rules = rules;
    }

    /// The state naming `rules`, for tests and tools that make a state at
    /// some rules: only the `from-rest` feature has it.
    #[cfg(any(test, feature = "from-rest"))]
    pub fn with_rules(mut self, rules: u32) -> Self {
        self.agreed.rules = rules;
        self
    }

    /// The cluster's own id, once it has one: from the sixth rules on.
    pub fn id(&self) -> Option<[u8; 16]> {
        <[u8; 16]>::try_from(self.agreed.id.as_slice()).ok()
    }

    /// Gives the cluster its id: only the change that brings one does.
    pub(crate) fn set_id(&mut self, id: [u8; 16]) {
        self.agreed.id = id.to_vec();
    }

    /// The license installed in the cluster, as the text it was installed
    /// from: from the sixth rules on.
    pub fn license(&self) -> Option<&str> {
        Some(self.agreed.license.as_str()).filter(|text| !text.is_empty())
    }

    /// Installs `text` as the cluster's license, or none.
    pub(crate) fn set_license(&mut self, text: Option<String>) {
        self.agreed.license = text.unwrap_or_default();
    }

    /// How many names the cluster has given images' layers so far.
    pub fn image_names(&self) -> u64 {
        self.agreed.image_names
    }

    /// The count of the names given images' layers, to give the next from.
    pub(crate) fn image_names_mut(&mut self) -> &mut u64 {
        &mut self.agreed.image_names
    }

    /// [`State::encode`] without the rows of the kinds held under the
    /// fields in `but`.
    pub(super) fn encode_but(&self, but: &[&str]) -> Vec<u8> {
        self.tables
            .encoded_with(&self.agreed, but, self.places_written(but))
    }

    /// The holding of kind `K`.
    pub(super) fn holding<K: Registered>(&self) -> &K::Holding {
        K::holding(&self.tables)
    }

    /// This state with holdings that `fill` puts in place of its own, and
    /// what is derived worked out again from every holding: for a store
    /// that keeps some kinds apart from the rest. What is touched is left
    /// as the state was taken in.
    pub(super) fn with_holdings<E>(
        mut self,
        fill: impl FnOnce(&mut Tables) -> Result<(), E>,
    ) -> Result<Self, E> {
        fill(&mut self.tables)?;
        self.tables.stand_by_key(crate::rules::fifth::waits);
        self.derived = self.tables.derived();
        self.runs = runs_of(&self.tables);
        Ok(self)
    }

    /// Whether every pass that follows a change ran over this state since
    /// it was taken in or held anew: each change's passes mark it.
    pub fn is_settled(&self) -> bool {
        self.settled
    }

    /// Every pass that follows a change has run over this state.
    pub(crate) fn mark_settled(&mut self) {
        self.settled = true;
    }

    /// What the writes touched since the last take, or since the state was
    /// taken in whole.
    pub fn touched(&self) -> &Touched {
        &self.touched
    }

    /// What the writes touched since the last take, taken out.
    pub fn take_touched(&mut self) -> Touched {
        std::mem::take(&mut self.touched)
    }

    /// The pool's places as the state lists them, in the state's order.
    pub fn segments(&self) -> crate::apply::Segments<'_> {
        crate::apply::Segments::of(PoolPlaces::holding(&self.tables), &self.derived)
    }

    /// Every table in the order of its keys from now on, but the kinds
    /// whose order still waits for a carrier ([`crate::rules::fifth::WAITING`]):
    /// the raise to the fifth rules.
    pub(crate) fn stand_by_key(&mut self) {
        self.tables.stand_by_key(crate::rules::fifth::waits);
    }

    /// The pool's places listed anew in the order of their keys, each place
    /// once with its first listing's use and a place nobody has left out, as
    /// a store of the fifth rules keeps them and reads them back: the raise's
    /// step for the places, the same on every node, so that a node that reads
    /// its places back from its store holds what every other node holds.
    pub(crate) fn list_places_by_key(&mut self) {
        let places: super::Places = self.runs.places().collect();
        *PoolPlaces::holding_mut(&mut self.tables) = places;
        self.touched.whole::<PoolPlaces>();
        self.derived = self.tables.derived();
        self.runs = runs_of(&self.tables);
    }

    /// Lists `segment` last and answers its position.
    pub(crate) fn list_place(&mut self, segment: proto::Segment) -> u64 {
        let position = PoolPlaces::holding(&self.tables).listed();
        let (on, at) = (segment.on.clone(), segment.at);
        self.write::<PoolPlaces>(position, Some(segment), |places, segment| {
            Some((places.push(segment?), None))
        });
        self.rerun(&on, at);
        position
    }

    /// Gives the place at `position` the use `r#use`; nothing changes when
    /// no place is listed there.
    pub(crate) fn use_place(&mut self, position: u64, r#use: Option<proto::segment::Use>) {
        let Some(mut segment) = PoolPlaces::holding(&self.tables).held(&position).cloned() else {
            return;
        };
        segment.r#use = r#use;
        let (on, at) = (segment.on.clone(), segment.at);
        self.write::<PoolPlaces>(position, Some(segment), |places, segment| {
            let before = places.set(position, segment?)?;
            Some((position, Some(before)))
        });
        self.rerun(&on, at);
    }

    /// The run of the place at `at` of `on` made again from its first
    /// listing, once a write of the places changed a listing of it.
    fn rerun(&mut self, on: &str, at: u64) {
        let r#use = untallied(|| {
            PoolPlaces::holding(&self.tables)
                .first_quietly(on, at)
                .and_then(|(_, place)| place.r#use.clone())
        });
        let wrote = self.runs.set(on, at, r#use);
        self.ran.extend(wrote);
    }

    /// The pool's places as runs, as the fifth rules keep them.
    pub fn runs(&self) -> &super::runs::Runs {
        &self.runs
    }

    /// The runs written since this was last asked, in the order written:
    /// what a keep of the fifth rules writes of the places.
    pub fn take_ran(&mut self) -> Vec<super::runs::Wrote> {
        std::mem::take(&mut self.ran)
    }

    /// Gives each place at a position of `uses` its use, in turn, as
    /// [`State::use_place`] of each would: [`State::write_places`] of them.
    pub(crate) fn use_places(
        &mut self,
        uses: impl IntoIterator<Item = (u64, Option<proto::segment::Use>)>,
    ) {
        self.write_places(
            uses.into_iter()
                .map(|(position, r#use)| PlaceWrite::Use(position, r#use)),
        );
    }

    /// Makes each write of `writes` in turn, as [`State::use_place`] and
    /// [`State::list_place`] of each would: the same rows, positions, what is
    /// derived and what is touched, with the places' list copied once for the
    /// whole call (so each chunk written is copied at most once) and what is
    /// derived fed once; a use given at a position no place is listed at
    /// changes nothing.
    pub(crate) fn write_places(&mut self, writes: impl IntoIterator<Item = PlaceWrite>) {
        let held = PoolPlaces::holding(&self.tables);
        let mut places = held.clone();
        let mut derived = self.derived.clone().gather();
        let mut wrote = Vec::new();
        let mut listed = false;
        for write in writes {
            match write {
                PlaceWrite::Use(position, r#use) => {
                    let Some(before) = places.held(&position) else {
                        continue;
                    };
                    let row = proto::Segment {
                        on: before.on.clone(),
                        at: before.at,
                        r#use,
                    };
                    PoolPlaces::feed(&mut derived, Some(before), Some(&row));
                    let Some(replaced) = places.set(position, row.clone()) else {
                        continue;
                    };
                    wrote.push((
                        position,
                        Some(Placed {
                            at: position,
                            row: replaced,
                        }),
                        Some(Placed { at: position, row }),
                    ));
                }
                PlaceWrite::List(row) => {
                    listed = true;
                    PoolPlaces::feed(&mut derived, None, Some(&row));
                    let position = places.push(row.clone());
                    wrote.push((position, None, Some(Placed { at: position, row })));
                }
            }
        }
        if cfg!(debug_assertions) && !listed {
            let written: std::collections::BTreeSet<u64> =
                wrote.iter().map(|(position, ..)| *position).collect();
            assert!(
                places.alike_but_at_each(held, &written),
                "a write changes its holding at its keys alone"
            );
        }
        *PoolPlaces::holding_mut(&mut self.tables) = places;
        self.derived = derived.gathered();
        let placed: Vec<(&str, u64)> = wrote
            .iter()
            .filter_map(|(_, _, after)| after.as_ref())
            .map(|placed| (placed.row.on.as_str(), placed.row.at))
            .collect();
        let (runs, holding) = (&mut self.runs, PoolPlaces::holding(&self.tables));
        let ran = untallied(|| rerun_all(runs, holding, placed));
        self.ran.extend(ran);
        for (position, before, after) in wrote {
            self.touched.wrote::<PoolPlaces>(position, before, after);
        }
    }

    #[cfg(any(test, feature = "from-rest"))]
    /// `holding` in place of `K`'s whole: its rows noted taken in whole and
    /// what they feed worked out again, as for a state taken in. For a tool
    /// or a test that puts a kind's rows in another order, never for
    /// applying a change.
    pub(crate) fn hold_anew<K: Registered>(&mut self, holding: K::Holding) {
        *K::holding_mut(&mut self.tables) = holding;
        self.touched.whole::<K>();
        self.derived = self.tables.derived();
        self.runs = runs_of(&self.tables);
        self.settled = false;
    }
}

/// Made from a rest, for tests and tools only (the crate's `from-rest`
/// feature, which only their dev-dependencies turn on): a program takes a
/// state in by [`State::decode`] alone.
#[cfg(any(test, feature = "from-rest"))]
impl State {
    /// The state `rest` with the pool's places `segments`, in their order:
    /// what `rest` lists of them itself is replaced.
    pub fn from_ordered(
        rest: proto::State,
        segments: impl IntoIterator<Item = proto::Segment>,
    ) -> Self {
        let mut state = Self::from(rest);
        state.list_places_anew(segments);
        state
    }

    /// This state with the pool's places listed anew as `segments`, in
    /// their order: [`State::list_places_anew`] for a state built in one
    /// expression.
    pub fn with_places(mut self, segments: impl IntoIterator<Item = proto::Segment>) -> Self {
        self.list_places_anew(segments);
        self
    }

    /// Lists the pool's places anew as `segments`, in their order, each at
    /// its position among them: for a tool or a test that puts the places in
    /// another order, never for applying a change, which only lists a place
    /// last or writes one where it stands.
    pub fn list_places_anew(&mut self, segments: impl IntoIterator<Item = proto::Segment>) {
        self.hold_anew::<PoolPlaces>(segments.into_iter().collect());
    }
}

/// An agreed state given without its kinds held as tables (its Rust type
/// has no field for them): those tables are empty. For tests and tools
/// only (the crate's `from-rest` feature): a program takes a state in by
/// [`State::decode`], so it never makes one from another's rest. In a
/// test of another crate, turn `from-rest` on through that crate's
/// dev-dependency on this one (`features = ["from-rest"]`), as control,
/// the worker, ingress and the command line do.
#[cfg(any(test, feature = "from-rest"))]
impl From<proto::State> for State {
    fn from(agreed: proto::State) -> Self {
        let mut touched = Touched::default();
        let mut tables = Tables::none(&mut touched);
        tables.stand_by_key(crate::rules::fifth::waits);
        Self {
            agreed,
            derived: tables.derived(),
            runs: runs_of(&tables),
            ran: Vec::new(),
            tables,
            touched,
            settled: false,
            _alive: Alive::counted(),
        }
    }
}
/// The same agreed state: the rest and every kind's rows the same, the
/// pool's places compared as runs from the fifth rules, where their runs are
/// what they are and where each is listed says nothing (a node that read its
/// places back from its store lists them otherwise than one that did not).
impl PartialEq for State {
    fn eq(&self, other: &Self) -> bool {
        self.agreed == other.agreed && self.differing_tables(other).is_empty()
    }
}

/// The same as an agreed state given without its kinds held as tables when
/// those are empty here too.
impl PartialEq<proto::State> for State {
    fn eq(&self, other: &proto::State) -> bool {
        self.tables == Tables::default() && self.agreed == *other
    }
}

/// Reached by the state's own tests alone.
#[cfg(test)]
impl State {
    pub(super) fn test_tables(&self, _: &super::tests::Only) -> &Tables {
        &self.tables
    }

    pub(super) fn test_derived_mut(&mut self, _: &super::tests::Only) -> &mut Derived {
        &mut self.derived
    }
}

/// The runs of the places `tables` hold, each place as its first listing
/// has it: worked out whole when a state is taken in, as what is derived is.
fn runs_of(tables: &Tables) -> super::runs::Runs {
    untallied(|| super::runs::Runs::of(PoolPlaces::holding(tables).rows()))
}

/// The runs of the places `placed` made again from their first listings in
/// `holding`, once a write of many places changed them: places side by side
/// with one use are given it as one stretch, so that the runs about the
/// stretch are written, not each place. Answers the runs written.
fn rerun_all(
    runs: &mut super::runs::Runs,
    holding: &super::Places,
    mut placed: Vec<(&str, u64)>,
) -> Vec<super::runs::Wrote> {
    placed.sort_unstable();
    placed.dedup();
    let uses: Vec<(&str, u64, Option<&proto::segment::Use>)> = placed
        .into_iter()
        .map(|(on, at)| {
            let r#use = holding
                .first_quietly(on, at)
                .and_then(|(_, place)| place.r#use.as_ref());
            (on, at, r#use)
        })
        .collect();
    let mut ran = Vec::new();
    let mut first = 0;
    while let Some((on, from, r#use)) = uses.get(first) {
        let mut last = first;
        while let Some((next_on, next_at, next_use)) = uses.get(last + 1)
            && next_on == on
            && uses[last].1.checked_add(super::runs::PLACE) == Some(*next_at)
            && next_use == r#use
        {
            last += 1;
        }
        let count = (last - first + 1) as u64;
        ran.extend(match count {
            1 => runs.set(on, *from, r#use.cloned()),
            _ => runs.set_range(on, *from, count, r#use.cloned()),
        });
        first = last + 1;
    }
    ran
}
