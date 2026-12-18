//! The cluster's state as a node holds it: the agreed state, its kinds held
//! as tables apart from the rest, and the indexes worked out from those
//! tables, so that applying a change costs by what the change touches. Two
//! states are the same when their rests are and their tables hold the same
//! rows in the same order; the indexes are never encoded nor compared.
//!
//! The pool's places (the state's segments) are held as a list, each known
//! by its position ([`places`]): read through [`State::segments`] and
//! written only by the calls of `apply::pool`, each write through
//! [`State::write`].
//!
//! The rest, the tables, what is derived from them and what the writes
//! touched are private to the module that holds the state (`layer`), so a
//! kind's own module, beside it, reads and writes the tables only through
//! [`State`]'s calls.
//!
//! A kind held as a table ([`kinds`]) has no field in the generated agreed
//! state (`proto::State`, which is only the rest): it is read with
//! [`State::table`] and written with [`State::put`] and [`State::delete`],
//! and written at its place in the agreed state's bytes by
//! [`State::encode`]. A whole state is read only by [`State::decode`]; no
//! message of the protocol holds a `State` field, so the whole state travels
//! as bytes.
//!
//! # How to convert a kind
//!
//! A pull request moves one kind, or a few that are written together, in
//! three steps:
//!
//! 1. register it, one line in each of two lists: its field in `HELD` in
//!    `cluster/protocol/build.rs` (the field leaves the generated state, and
//!    every use of it stops compiling; the list stands one item a line under
//!    `#[rustfmt::skip]`), and `field: Table<Kind>` in the `held!` list in
//!    [`kinds`], beside a `use` of the kind there. That list makes everything else a kind
//!    needs: its place in [`Tables`] and in [`Touched`], its [`Held`] and
//!    [`Registered`] impls, its reading, writing, measuring and
//!    [`Derived`] feeding, and the field-named calls tools use
//!    ([`State::differing_tables`], [`State::rows_of`],
//!    [`State::put_again`]). A test holds the two lists to the same fields.
//!    In both, and in every other list, each item stands on its own line in
//!    the order the agreed state declares its fields, never appended at the
//!    end, so that groups registering at once merge without a conflict; a
//!    test holds `held!` to that order and each line's name to its kind's
//!    field. A holding that is not a [`Table`] joins the same list through
//!    [`Holding`]. The field also leaves the lists of the rest's fields
//!    that name it (the compiler points at each: `rest:` in
//!    `cluster/examples/order.rs`, and the parts listed in
//!    `cluster/examples/same.rs` and `cluster/examples/raise_copy.rs`), and
//!    the snapshot test in `cluster/tests/agreeing.rs` makes a row of the
//!    kind (it fails until one is made). The state's own tests name every
//!    field of the rest: the literal of
//!    `bytes::with_every_field_filled_each_is_written_once_in_number_order`
//!    leaves the field and its rows are given with the tables'; and the
//!    order run's test (`cluster/examples/order.rs`) takes a seed and a
//!    length that hold two rows of the kind, or says the kind was never
//!    reordered;
//! 2. declare it, in a module of the group's own (its rows, its [`Kind`]:
//!    field, key, row, indexes, `keyed` when a row can lack its key,
//!    `taken_in` when its rows are worked out from the list, and its
//!    [`Feeds`] impl, which feeds nothing unless its rows refer to something
//!    derived from several kinds, [`Derived`]); one `pub mod` and one `pub
//!    use` line in this file. A kind that feeds runs
//!    `tests::derived::fed_is_built_again` for itself;
//! 3. move every reader and writer onto [`State::table`], [`State::put`]
//!    and [`State::delete`]. Where today's code walks the list and its order
//!    reaches an outcome, the agreed bytes or an answer (the kind's identity
//!    sheet says where), it walks [`Table::in_order`] or
//!    [`Table::by_in_order`]; elsewhere a key or an index. Then its proofs:
//!    same_state on every seed and rules against fixtures the base wrote, an
//!    index against a scan after every write, and its seeded faults in
//!    `cluster/tests/same-state/faults.d/<group>.list`, each caught.
//!
//! # How to add an index
//!
//! An index finds a kind's rows by a value worked out from each row. It is
//! derived: built from the rows whenever a state is taken in, kept in the
//! same put and delete as the rows, and never written anywhere, so adding,
//! changing or removing one needs no migration and no raise of the rules,
//! unless an outcome of applying a change comes to depend on it (then that
//! change of outcome needs the raise, not the index). Each value a row is
//! found under costs one entry: the value and the key, and about 60 bytes
//! of tree around them.
//!
//! Declare it with [`index!`](crate::index) next to the kind, list it in the
//! kind's [`indexes!`](crate::indexes), and ask it through the kind's
//! [`Table`]:
//!
//! ```ignore
//! // plain: one value a row
//! index!(ByWorker on Machines: String = |m| Some(m.on.clone()));
//! // composite, for a paged list in creation order
//! index!(ByMade on Disks: (u64, String) = |d| Some((made_secs(d), d.id.clone())));
//! // several values a row: one entry each
//! index!(ByLabel on Machines: (String, String) = |m| labels(m).map(|(k, v)| (k.clone(), v.clone())));
//! // partial: a row with no value is not in the index
//! index!(FreeByVolume on Places: String = |p| free(p).then(|| p.on.clone()));
//! // unique: a put that would make two rows hold one value is refused
//! index!(unique ByHostname on Hosts: String = |h| Some(h.hostname.clone()));
//!
//! indexes!(MachineIndexes for Machines { ByWorker, ByLabel });
//! indexes!(HostIndexes for Hosts { ByZone; unique ByHostname });
//!
//! let on_w1 = state.table::<Machines>().on::<ByWorker>(&"w1".into());
//! let first: Vec<_> = state.table::<Disks>().page::<ByMade>(None).take(50).collect();
//! let next = first.last().map(|last| last.cursor());
//! let then = state.table::<Disks>().page::<ByMade>(next.as_ref()).take(50);
//! let free = state.table::<Places>().count::<FreeByVolume>(&"storage-1".into());
//! ```
//!
//! Return an `Option` or an iterator from the closure, never a `Vec`: a put
//! then builds nothing for the index but its entry. A read that needs two
//! conditions goes through the narrower index and filters the other. And a
//! test of a read or a change says what it may touch:
//! `assert!(cost_of(|| list()).fits(20, 0))`, at most 20 rows and no
//! walk of a whole kind.

pub mod access;
pub mod declare;
pub mod derived;
pub mod disks;
pub mod hosts_secrets_regions;
pub mod images;
mod keeper;
mod keys;
pub mod kinds;
mod layer;
pub mod listed;
pub mod machines;
pub mod maps;
pub mod members;
pub mod networks;
pub mod places;
pub mod points;
#[cfg(feature = "keeper-rig")]
pub mod rig;
pub mod runs;
mod streamed;
pub mod table;
pub mod taken;
pub mod touched;
pub mod volumes;

pub(crate) use access::people_of_sessions;
pub use access::{
    AttemptByUntil, AttemptIndexes, Attempts, ChallengeByCertificate, ChallengeIndexes, Challenges,
    OwnNameByCertificate, OwnNameIndexes, OwnNames, PairingByCode, PairingByUntil, PairingIndexes,
    Pairings, People, SessionByPerson, SessionByUntil, SessionIndexes, Sessions, Until,
};
pub use derived::{Counted, Derived, LayerRef, PlaceTaken, Unpointed};
pub use disks::{DiskByState, DiskSettling, DiskState, DiskWaiting, Disks};
pub use hosts_secrets_regions::{
    CertificateByAlone, CertificateBySecret, CertificateByState, CertificateIndexes,
    CertificateIssuedByExpiry, Certificates, CredentialBySecret, CredentialIndexes, Credentials,
    HostByCertificate, HostByHostname, HostByMachine, HostByZone, HostIndexes, Hosts, KeyByHash,
    KeyByOf, KeyIndexes, Keys, Region, Regions, Stores, ZoneByDomain, ZoneIndexes, Zones,
};
pub use images::{
    ImageByLayer, ImageIndexes, Images, MakingByDigest, MakingIndexes, Makings, ReportedUpTo,
    UnmadeImage,
};
#[cfg(test)]
pub(crate) use keeper::each_put_key;
pub(crate) use keeper::{Keeper, KeptAt, LONGEST_KEY, Unkeepable, unkeepable_key};
pub use kinds::{Accounts, Feeds, Held, Holding, Registered, Tables, Unreadable};
pub use layer::{PlaceWrite, Refused, State};
pub use listed::{Beside, Listed, Listing};
pub use machines::{
    MachineAddress, MachineDisk, MachineEnvFrom, MachineFrom, MachineHibernatedToStop,
    MachineIndexes, MachineMoving, MachineNetwork, MachineOn, MachineSecret, MachineStartingFrom,
    MachineStranded, MachineUnsettled, Machines, waits_for_room,
};
pub use maps::{
    AskOn, AskedOn, ByHidden, BySegment, CallOff, CallsOff, Carried, CarriedPoint, ControlApplied,
    ControlApplies, ControlBuild, ControlBuilds, Entry, PointOn, PointsOn, Pool, PoolSize,
    PoolSizes, Pools,
};
pub use members::{
    MemberByMembership, MemberIndexes, MemberTakingMachines, Members, is_worker, member_name,
    takes_machines,
};
pub use networks::{
    GatewayByAddress, GatewayByKey, GatewayByMachine, GatewayByRange, GatewayIndexes, Gateways,
    ListenerByAddress, ListenerByName, ListenerIndexes, Listeners, Networks, PortByAddress,
    PortByMachine, PortByRange, PortIndexes, Ports, RangeByAddress, RangeByHolder, RangeByUse,
    RangeIndexes, Ranges, answered,
};
pub use places::{Places, PoolPlaces, first_places_missed};
pub use points::{ByDisk, ByMachine, ByOf, Points, Taken, Unready};
#[cfg(test)]
pub(crate) use streamed::each_row_as_before;
pub(crate) use streamed::{PIECE_BYTES, Summed, each_row};
#[cfg(any(test, feature = "counted"))]
pub use table::cost_of;
pub use table::{
    Changed, Clash, ClashOf, Cost, Cursor, Entries, Field, Has, Index, Indexes, Kind, NoIndexes,
    Order, Paged, Pairs, Table, Untaken, Values,
};
pub use taken::{
    Beside as KeptBeside, Counters, KEPT_BESIDE, ORDERED, Ordered, Taken as TakenOf, TakenIndexes,
    TakenThing, Taking,
};
pub use touched::{Placed, Rows, Since, Touched, TouchedKeys, Written, Wrote};
pub use volumes::{LayerKey, Layers, VolumeByHolder, VolumeByLayer, Volumes};

#[cfg(test)]
pub(crate) mod tests;
