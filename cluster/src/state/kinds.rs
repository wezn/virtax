//! The kinds of the agreed state that are held as tables, and the one
//! encoder that writes them back at their place in the agreed state.

use super::machines::Machines;
use prost::Message;
use prost::encoding::{WireType, decode_key, encoded_len_varint, key_len};

use super::State;
use super::access::{Attempts, Challenges, OwnNames, Pairings, People, Sessions};
use super::derived::{Derived, LayerRef};
use super::disks::Disks;
use super::hosts_secrets_regions::{
    Certificates, Credentials, Hosts, Keys, Regions, Stores, Zones,
};
use super::images::{Images, Makings, ReportedUpTo};
use super::listed::Listed;
use super::maps::{
    AskedOn, CallsOff, Carried, ControlApplies, ControlBuilds, PointsOn, PoolSizes, Pools,
};
use super::members::Members;
use super::networks::{Gateways, Listeners, Networks, Ports, Ranges};
use super::places::PoolPlaces;
use super::points::{Points, Taken};
use super::table::{Field, Kind, NoIndexes, Table, Untaken, untallied};
use super::taken::{Counters, Taken as TakenOf, Taking};
use super::touched::{Rows, Touched};
use super::volumes::{Layers, Volumes};
use crate::proto;

/// The one list of the kinds held in [`Tables`], one line a kind: its
/// field, and its holding of its kind (`accounts: Table<Accounts>`). Taking
/// a state in, writing it out, measuring it, working out what is derived
/// from its rows, noting what its writes touched and reaching each kind's
/// holding all go through this list, so a kind listed is read, written, fed
/// and followed alike, and none can be held and left out of one.
macro_rules! held {
    (
        $($field:ident: $holding:ident<$kind:ty>),+ $(,)?
        $(; #[cfg(test)] tests: $($test:ident: $test_holding:ident<$test_kind:ty>),+ $(,)?)?
    ) => {
        /// Every kind held as a table. Two are the same when every kind of
        /// the list holds the same rows in the same order; the test kinds,
        /// held in memory only, are no part of it.
        #[derive(Debug, Clone, Default)]
        pub struct Tables {
            $($field: $holding<$kind>,)+
            $($(#[cfg(test)] $test: $test_holding<$test_kind>,)+)?
        }

        impl PartialEq for Tables {
            fn eq(&self, other: &Self) -> bool {
                true $(&& self.$field == other.$field)+
            }
        }

        /// What each kind's rows came to since the last take, by kind.
        #[derive(Default, Clone)]
        pub(super) struct Slots {
            $($field: Option<Rows<$kind>>,)+
            $($(#[cfg(test)] $test: Option<Rows<$test_kind>>,)+)?
        }

        impl Slots {
            /// The kinds touched, by field, in the order of the list.
            pub(super) fn kinds(&self) -> impl Iterator<Item = &'static str> + '_ {
                let mut kinds = Vec::new();
                $(if self.$field.is_some() {
                    kinds.push(<$kind as Field>::FIELD);
                })+
                $($(#[cfg(test)]
                if self.$test.is_some() {
                    kinds.push(<$test_kind as Field>::FIELD);
                })+)?
                kinds.into_iter()
            }

            /// What `later` touched laid over this, kind by kind: see
            /// [`Touched::then`].
            pub(super) fn then(&mut self, later: Self) {
                $(super::touched::then(&mut self.$field, later.$field);)+
                $($(#[cfg(test)]
                super::touched::then(&mut self.$test, later.$test);)+)?
            }

            /// Whether no kind was touched.
            pub(super) fn is_empty(&self) -> bool {
                let empty = true $(&& self.$field.is_none())+;
                $($(#[cfg(test)]
                let empty = empty && self.$test.is_none();)+)?
                empty
            }
        }

        held!(@registered $($field: $holding<$kind>),+);
        $(#[cfg(test)]
        mod registered_for_tests {
            use super::*;
            held!(@registered $($test: $test_holding<$test_kind>),+);
        })?

        impl Tables {
            /// How many rows every kind held as a table holds, together.
            pub(super) fn rows(&self) -> usize {
                0 $(+ Holding::len(&self.$field))+
            }

            /// The fields of the kinds held, in the order of the list: the
            /// protocol's `HELD_FIELDS`, which a test holds it to.
            pub const FIELDS: &'static [&'static str] = &[$(<$kind as Field>::FIELD,)+];

            /// The fields of the test kinds, in the order of the list.
            #[cfg(test)]
            pub(super) const TEST_FIELDS: &'static [&'static str] =
                &[$($(<$test_kind as Field>::FIELD,)+)?];

            /// Each line of the list: the name it gives the field, and its
            /// kind's field.
            #[cfg(test)]
            pub(super) const LINES: &'static [(&'static str, &'static str)] =
                &[$((stringify!($field), <$kind as Field>::FIELD),)+];

            /// Every kind held as a table, read from a whole agreed state
            /// written out, in the order it lists them.
            pub(super) fn read(whole: &[u8], touched: &mut Touched) -> Result<Self, Unreadable> {
                let mut tables = Self::none(touched);
                untallied(|| -> Result<(), Unreadable> {
                    $(tables.$field = <$holding<$kind> as Holding>::of(read::<$kind>(whole))?;)+
                    Ok(())
                })?;
                Ok(tables)
            }

            /// Every kind taken in whole with none of its rows: the tables
            /// of an agreed state given without them.
            pub(super) fn none(touched: &mut Touched) -> Self {
                $(touched.whole::<$kind>();)+
                Self::default()
            }

            /// The fields held as tables but those in `but`, each with its
            /// rows as the agreed state writes them, by field number.
            fn fields(&self, but: &[&str]) -> Vec<(u32, Vec<u8>)> {
                let mut fields = Vec::new();
                $(if !but.contains(&<$kind as Field>::FIELD) {
                    fields.push(written(&self.$field));
                })+
                fields.retain(|(_, bytes)| !bytes.is_empty());
                fields.sort_by_key(|(number, _)| *number);
                fields
            }

            /// How long the fields held as tables are, written.
            pub(super) fn encoded_len(&self) -> usize {
                0 $(+ length(&self.$field))+
            }

            /// What every kind's rows feed, worked out from all of them: a
            /// walk of every holding, made whenever a state is taken in and
            /// counted as none of the change it is taken in for.
            pub(super) fn derived(&self) -> Derived {
                untallied(|| {
                    let mut derived = Derived::gathering();
                    $(fed_by(&self.$field, &mut derived);)+
                    $($(#[cfg(test)]
                    fed_by(&self.$test, &mut derived);)+)?
                    derived.gathered()
                })
            }

            /// The fields of the kinds whose rows, or their order, differ
            /// from `other`'s, in the order of the list.
            pub(super) fn differing(&self, other: &Self) -> Vec<&'static str> {
                let mut differing = Vec::new();
                $(if self.$field != other.$field {
                    differing.push(<$kind as Field>::FIELD);
                })+
                differing
            }

            /// Every holding in the order of its keys from now on, but the
            /// kinds `waits` names, which keep the order they were put in.
            pub(super) fn stand_by_key(&mut self, waits: impl Fn(&str) -> bool) {
                $(if !waits(<$kind as Field>::FIELD) {
                    <$holding<$kind> as Holding>::stand_by_key(&mut self.$field);
                })+
                $($(#[cfg(test)]
                if !waits(<$test_kind as Field>::FIELD) {
                    <$test_holding<$test_kind> as Holding>::stand_by_key(&mut self.$test);
                })+)?
            }

            /// How many rows the kind held under `field` has; `None` when no
            /// kind is held under it.
            pub(super) fn rows_of(&self, field: &str) -> Option<usize> {
                $(if field == <$kind as Field>::FIELD {
                    return Some(self.$field.len());
                })+
                None
            }
        }

        #[cfg(any(test, feature = "from-rest"))]
        /// The rows of the kind held under `field` put again by its own
        /// writes, taken in the order `order` gives by their places in the
        /// blob: whether its holding did, or `None` when no kind is held
        /// under it.
        pub(super) fn put_again(state: &mut State, field: &str, order: &[usize]) -> Option<bool> {
            $(if field == <$kind as Field>::FIELD {
                return Some(<$holding<$kind> as Holding>::put_again(state, order));
            })+
            None
        }
    };
    (@registered $($field:ident: $holding:ident<$kind:ty>),+) => {
        $(impl Registered for $kind {
            type Holding = $holding<$kind>;

            fn holding(tables: &Tables) -> &Self::Holding {
                &tables.$field
            }

            fn holding_mut(tables: &mut Tables) -> &mut Self::Holding {
                &mut tables.$field
            }

            fn touched(touched: &Touched) -> &Option<Rows<Self>> {
                &touched.slots.$field
            }

            fn touched_mut(touched: &mut Touched) -> &mut Option<Rows<Self>> {
                &mut touched.slots.$field
            }
        })+
    };
}

held!(
    members: Table<Members>,
    machines: Table<Machines>,
    networks: Table<Networks>,
    disks: Table<Disks>,
    points: Table<Points>,
    ranges: Table<Ranges>,
    ports: Table<Ports>,
    gateways: Table<Gateways>,
    hosts: Table<Hosts>,
    zones: Table<Zones>,
    certificates: Table<Certificates>,
    own_names: Table<OwnNames>,
    stores: Table<Stores>,
    keys: Table<Keys>,
    challenges: Table<Challenges>,
    accounts: Table<Accounts>,
    volumes: Table<Volumes>,
    segments: Listed<PoolPlaces>,
    layers: Table<Layers>,
    taken: Table<Taken>,
    regions: Table<Regions>,
    sessions: Table<Sessions>,
    people: Table<People>,
    attempts: Table<Attempts>,
    pairings: Table<Pairings>,
    making: Table<Makings>,
    images: Table<Images>,
    listeners: Table<Listeners>,
    control_builds: Table<ControlBuilds>,
    reported: Table<ReportedUpTo>,
    carried: Table<Carried>,
    point_on: Table<PointsOn>,
    credentials: Table<Credentials>,
    pools: Table<Pools>,
    pool_sizes: Table<PoolSizes>,
    called_off: Table<CallsOff>,
    asked_on: Table<AskedOn>,
    control_applies: Table<ControlApplies>,
    members_taken: Table<TakenOf<Members>>,
    counted: Table<Counters>,
    networks_taken: Table<TakenOf<Networks>>,
    ports_taken: Table<TakenOf<Ports>>,
    gateways_taken: Table<TakenOf<Gateways>>,
    machines_taken: Table<TakenOf<Machines>>,
    hosts_taken: Table<TakenOf<Hosts>>,
    zones_taken: Table<TakenOf<Zones>>,
    certificates_taken: Table<TakenOf<Certificates>>,
    stores_taken: Table<TakenOf<Stores>>,
    keys_taken: Table<TakenOf<Keys>>,
    credentials_taken: Table<TakenOf<Credentials>>,
    points_taken: Table<TakenOf<Points>>,
    disks_taken: Table<TakenOf<Disks>>;
    #[cfg(test)] tests:
    clashing: Table<Clashing>,
    numbered: Positions<Numbered>,
);

#[cfg(test)]
use super::tests::holdings::{Clashing, Numbered, Positions};

/// A kind whose writes feed what is derived from several kinds.
pub trait Feeds: Field {
    /// Feeds what is derived from several kinds with one write of a row:
    /// its row before and after (`None` where there was none). Called by
    /// every write of the kind's holding, and with every row when a state is
    /// taken in. A kind that refers to nothing derived feeds nothing.
    fn feed(derived: &mut Derived, before: Option<&Self::Row>, after: Option<&Self::Row>) {
        let _ = (derived, before, after);
    }

    /// Numbers a thing of the kind beside it, from the fifth rules: what
    /// [`ordered!`](crate::ordered) makes of an ordered kind's writes. Called
    /// by [`State::put`] of a key the kind did not hold and by
    /// [`State::delete`]; a kind that is not ordered numbers nothing.
    fn taken(state: &mut State, key: &Self::Key, taking: Taking) {
        let _ = (state, key, taking);
    }
}

/// A kind in [`held!`]'s list: where its holding is in [`Tables`] and where
/// what its writes touched is in [`Touched`]. The list implements it, and
/// nothing else does. A kind whose rows are keyed by their place in a list
/// is a [`Field`] and no [`Kind`]: it names its key's type (the place) and
/// has no `key` to work out from a row, since its row does not carry its
/// place; its holding knows each row's place, answers the row of a place
/// ([`Holding::held`]) and is written through [`State::write`], which is
/// given the place (the test kind `Numbered` is one).
pub trait Registered: Feeds {
    type Holding: Holding<Kind = Self>;
    fn holding(tables: &Tables) -> &Self::Holding;
    fn holding_mut(tables: &mut Tables) -> &mut Self::Holding;
    fn touched(touched: &Touched) -> &Option<Rows<Self>>;
    fn touched_mut(touched: &mut Touched) -> &mut Option<Rows<Self>>;
}

/// What holds a kind's rows in [`Tables`]. A [`Table`] is one; any other
/// holding that is made from the rows a whole agreed state lists and gives
/// them back in the order they are written joins [`held!`]'s list the same
/// way. [`State::write`] writes a copy of the holding and keeps it only
/// once the write is made, so the copy is the holding's to make O(1), its
/// parts shared as a table's are: `Clone` alone does not promise it, and a
/// holding shows its own figure (a table's is held by a test).
/// A holding that is not a table has no [`Kind::taken_in`]: what it works
/// out from the rows as a whole state lists them, it works out in
/// [`Holding::of`]. The test holding (`Positions`) shows such a holding
/// fed, noted and written through [`State::write`] only, in memory; being
/// read from a whole state's bytes and written back into them is first
/// shown by the first real one, the pool's places.
pub trait Holding: Default + PartialEq + Clone {
    type Kind: Feeds;

    /// The holding of `rows`, as a whole agreed state lists them, each read
    /// as it is asked for.
    fn of(
        rows: impl Iterator<Item = Result<<Self::Kind as Field>::Row, Unreadable>>,
    ) -> Result<Self, Unreadable>;

    /// Every row, in the order the agreed state writes them.
    fn rows(&self) -> impl Iterator<Item = &<Self::Kind as Field>::Row>;

    /// How many rows it holds.
    fn len(&self) -> usize;

    /// The row of `key`, uncounted: for the state's write of it, which
    /// works out what that write feeds before it is made.
    fn held(&self, key: &<Self::Kind as Field>::Key) -> Option<&<Self::Kind as Field>::Row>;

    /// Where the row of `key` stands, as [`Placed::at`](super::Placed)
    /// names it; uncounted.
    fn place(&self, key: &<Self::Kind as Field>::Key) -> Option<u64>;

    /// Whether `self` holds what `other` holds under every key but `key`, at
    /// the same places; what the two share is passed over unread. Uncounted:
    /// [`State::write`]'s check, in a build with debug assertions, that a
    /// write changed its holding at its key alone.
    fn alike_but_at(&self, other: &Self, key: &<Self::Kind as Field>::Key) -> bool;

    /// Marks `self` as the copy [`State::write`] makes its write on, for
    /// [`Holding::alike_but_at`] to hold it to what it writes from here.
    fn mark_for_a_write(&mut self) {}

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Its rows from now on in the order of their keys, for good: what the
    /// raise to the fifth rules does to every holding.
    fn stand_by_key(&mut self);

    #[cfg(any(test, feature = "from-rest"))]
    /// Its rows put again by their own writes, in the order `order` gives by
    /// their places in the blob, for the tools that show an order decides
    /// nothing; whether it did, as a holding whose writes do not decide its
    /// order leaves it and says so.
    fn put_again(state: &mut State, order: &[usize]) -> bool
    where
        Self::Kind: Registered<Holding = Self>;
}

impl<K: Kind + Feeds> Holding for Table<K> {
    type Kind = K;

    fn of(rows: impl Iterator<Item = Result<K::Row, Unreadable>>) -> Result<Self, Unreadable> {
        let rows = rows.collect::<Result<Vec<_>, _>>()?;
        Ok(Table::of(K::taken_in(rows))?)
    }

    fn rows(&self) -> impl Iterator<Item = &K::Row> {
        self.ordered_rows()
    }

    fn len(&self) -> usize {
        Table::len(self)
    }

    fn held(&self, key: &K::Key) -> Option<&K::Row> {
        Table::held(self, key)
    }

    fn place(&self, key: &K::Key) -> Option<u64> {
        Table::place(self, key)
    }

    fn alike_but_at(&self, other: &Self, key: &K::Key) -> bool {
        Table::alike_but_at(self, other, key)
    }

    fn mark_for_a_write(&mut self) {
        Table::mark_for_a_write(self);
    }

    fn stand_by_key(&mut self) {
        Table::stand_by_key(self);
    }

    #[cfg(any(test, feature = "from-rest"))]
    fn put_again(state: &mut State, order: &[usize]) -> bool
    where
        K: Registered<Holding = Self>,
    {
        let rows: Vec<K::Row> = state.table::<K>().in_order().cloned().collect();
        for row in &rows {
            state.delete::<K>(&K::key(row));
        }
        for at in order {
            if state.put::<K>(rows[*at].clone()).is_err() {
                panic!("a row taken out is put back without a clash");
            }
        }
        true
    }
}

/// A kind held in a [`Table`] in [`Tables`]: every kind of the list whose
/// holding is a table.
pub trait Held: Kind + Registered<Holding = Table<Self>> {
    fn table(tables: &Tables) -> &Table<Self> {
        Self::holding(tables)
    }

    fn table_mut(tables: &mut Tables) -> &mut Table<Self> {
        Self::holding_mut(tables)
    }
}

impl<K: Kind + Registered<Holding = Table<K>>> Held for K {}

/// The ACME accounts, one per issuer: the one write puts an issuer's
/// account last, taking out any it had (`apply::public::acme_account`).
pub struct Accounts;

impl Field for Accounts {
    const FIELD: &'static str = "accounts";
    type Key = String;
    type Row = proto::AcmeAccount;
}

impl Kind for Accounts {
    type Indexes = NoIndexes;

    fn key(row: &proto::AcmeAccount) -> String {
        row.issuer.clone()
    }
}

impl Feeds for ControlBuilds {}

/// What is carried refers to the state layer of the hidden point it carries
/// (apply::pool's collection keeps a carried point's state).
impl Feeds for Carried {
    fn feed(derived: &mut Derived, before: Option<&Self::Row>, after: Option<&Self::Row>) {
        derived.layers.moved(
            before.map(|row| LayerRef::State(row.hidden.clone())),
            after.map(|row| LayerRef::State(row.hidden.clone())),
        );
    }
}

impl Feeds for PointsOn {}

impl Feeds for Pools {}

impl Feeds for PoolSizes {}

impl Feeds for CallsOff {}

impl Feeds for AskedOn {}

impl Feeds for ControlApplies {}

impl Feeds for Accounts {
    #[cfg(test)]
    fn feed(derived: &mut Derived, before: Option<&Self::Row>, after: Option<&Self::Row>) {
        derived.directories.moved(
            before.map(|row| row.directory.clone()),
            after.map(|row| row.directory.clone()),
        );
    }
}

/// The field number of `field` in the agreed state, as its descriptor
/// declares it.
/// The pool's places `places` as the agreed state writes them, by their
/// field number.
pub(super) fn written_places(places: impl Iterator<Item = proto::Segment>) -> (u32, Vec<u8>) {
    let number = number(<super::PoolPlaces as Field>::FIELD);
    let mut bytes = Vec::new();
    for place in places {
        prost::encoding::message::encode(number, &place, &mut bytes);
    }
    (number, bytes)
}

fn number(field: &str) -> u32 {
    proto::STATE_FIELDS
        .iter()
        .find(|(name, _)| *name == field)
        .map(|(_, number)| *number)
        .unwrap_or_else(|| panic!("the agreed state has no field {field}"))
}

/// A kind's rows as the agreed state writes them, each a record of its
/// field number, with that number.
pub(super) fn written<H: Holding>(holding: &H) -> (u32, Vec<u8>) {
    let number = number(H::Kind::FIELD);
    let mut bytes = Vec::new();
    for row in holding.rows() {
        prost::encoding::message::encode(number, row, &mut bytes);
    }
    (number, bytes)
}

fn length<H: Holding>(holding: &H) -> usize {
    let number = number(H::Kind::FIELD);
    holding
        .rows()
        .map(|row| {
            key_len(number) + encoded_len_varint(row.encoded_len() as u64) + row.encoded_len()
        })
        .sum()
}

/// Feeds `derived` with every row of `holding`, as a state taken in does.
fn fed_by<H: Holding>(holding: &H, derived: &mut Derived) {
    for row in holding.rows() {
        H::Kind::feed(derived, None, Some(row));
    }
}

/// Why a whole agreed state written out cannot be taken in.
#[derive(Debug, thiserror::Error)]
pub enum Unreadable {
    #[error("the state cannot be read: {0}")]
    Bytes(#[from] prost::DecodeError),
    #[error("the state lists rows no table holds: {0}")]
    Rows(#[from] Untaken),
    #[error("the state cannot be read: its field {field} is written as {wire:?}, not as records")]
    Wire { field: &'static str, wire: WireType },
}

/// The rows of `K` in a whole agreed state written out, in the order it
/// lists them: each a record of the kind's field number.
fn read<K: Field>(whole: &[u8]) -> Records<'_, K> {
    Records {
        left: whole,
        number: number(K::FIELD),
        failed: false,
        kind: std::marker::PhantomData,
    }
}

/// The rows of `K` in a whole agreed state written out, each read as it is
/// asked for, so that no list of them is held beside what is made of them.
/// After a row that cannot be read it gives no more.
struct Records<'a, K> {
    left: &'a [u8],
    number: u32,
    failed: bool,
    kind: std::marker::PhantomData<K>,
}

impl<K: Field> Records<'_, K> {
    fn next_row(&mut self) -> Result<Option<K::Row>, Unreadable> {
        while !self.left.is_empty() {
            let (field, wire) = decode_key(&mut self.left)?;
            match (field == self.number, wire) {
                (true, WireType::LengthDelimited) => {
                    return Ok(Some(K::Row::decode_length_delimited(&mut self.left)?));
                }
                (true, wire) => {
                    return Err(Unreadable::Wire {
                        field: K::FIELD,
                        wire,
                    });
                }
                (false, _) => skip(field, wire, &mut self.left)?,
            }
        }
        Ok(None)
    }
}

impl<K: Field> Iterator for Records<'_, K> {
    type Item = Result<K::Row, Unreadable>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let row = self.next_row().transpose();
        self.failed = matches!(row, Some(Err(_)));
        row
    }
}

impl Tables {
    /// The agreed state written whole: `rest` (the agreed state without the
    /// kinds held as tables) as prost writes it, with each kind's rows put
    /// at its place by field number, where prost would have written them,
    /// but the rows of the kinds held under the fields in `but` (as if those
    /// had none), and the field `instead` names written as its bytes in
    /// place of its kind's rows.
    pub(super) fn encoded_with(
        &self,
        rest: &proto::State,
        but: &[&str],
        instead: Option<(u32, Vec<u8>)>,
    ) -> Vec<u8> {
        let rest = rest.encode_to_vec();
        let mut fields = self.fields(but);
        if let Some((number, bytes)) = instead {
            fields.retain(|(held, _)| *held != number);
            if !bytes.is_empty() {
                fields.push((number, bytes));
                fields.sort_by_key(|(held, _)| *held);
            }
        }
        let mut fields = fields.into_iter().peekable();
        if fields.peek().is_none() {
            return rest;
        }
        let mut whole = Vec::with_capacity(rest.len() + self.encoded_len());
        let mut left = rest.as_slice();
        while !left.is_empty() {
            let start = rest.len() - left.len();
            let (number, wire) = decode_key(&mut left).expect("prost wrote the agreed state");
            skip(number, wire, &mut left).expect("prost wrote the agreed state");
            let end = rest.len() - left.len();
            while let Some((_, bytes)) = fields.next_if(|(held, _)| *held < number) {
                whole.extend_from_slice(&bytes);
            }
            whole.extend_from_slice(&rest[start..end]);
        }
        for (_, bytes) in fields {
            whole.extend_from_slice(&bytes);
        }
        whole
    }
}

fn skip(number: u32, wire: WireType, left: &mut &[u8]) -> Result<(), prost::DecodeError> {
    prost::encoding::skip_field(
        wire,
        number,
        left,
        prost::encoding::DecodeContext::default(),
    )
}
