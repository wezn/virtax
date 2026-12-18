//! The generated logs of the `same_state` test, taken through the way a node
//! really holds the state: one state kept across the whole log, a state
//! machine applying it in batches (its copies brought up again, readers
//! holding some of them, and the node opened again from what it kept at
//! entries the dice pick, so that every list is numbered anew there), and
//! the view a node works out with its own changes laid over what is agreed.
//! Each must be, after every change, exactly what the state built afresh
//! from the agreed state and the change is: the build's own oracle, which
//! the `same_state` test holds to the build before.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use std::sync::Arc;

use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::type_config::alias::CommittedLeaderIdOf;
use openraft::vote::RaftLeaderId;
use sha2::{Digest, Sha256};

use super::*;
use crate::proto;
use crate::raft::Proposal;
use virtax_machine::proto as model;

#[path = "../../../tests/same_state/canonical.rs"]
mod canonical;
#[path = "../../../tests/same_state/generator.rs"]
pub(super) mod generator;

const STEPS: usize = 1_500;
const SEEDS: [u64; 3] = [11, 12, 13];
const RULES: [u32; 2] = [5, 7];
/// The node whose own changes are laid over what is agreed in the view.
const OWN: &str = "w1";

fn id(index: u64) -> LogIdOf<Types> {
    LogIdOf::<Types>::new(CommittedLeaderIdOf::<Types>::new(1, 7), index)
}

fn entry(index: u64, change: &proto::Change) -> EntryOf<Types> {
    EntryOf::<Types>::new_normal(
        id(index),
        Proposal {
            from: String::from("ctl-0"),
            change: change.encode_to_vec(),
            trace: None,
        },
    )
}

/// The generated start at `rules`, as a node reads it and writes it back:
/// every way through a node starts from these bytes.
fn start(rules: u32, seed: u64) -> Vec<u8> {
    crate::state::State::decode(&generator::start(rules, seed))
        .expect("a start the harness wrote reads")
        .encode()
}

/// A state written out the one way, from what its keep writes.
fn digest(shape: &canonical::Shape, written: &[u8]) -> [u8; 32] {
    Sha256::digest(canonical::canonical_message(
        shape,
        "virtax.cluster.State",
        written,
    ))
    .into()
}

/// A state built afresh: what it writes, and that written out the one way.
struct Afresh {
    written: Vec<u8>,
    digest: [u8; 32],
}

impl Afresh {
    fn of(shape: &canonical::Shape, written: Vec<u8>) -> Self {
        let digest = digest(shape, &written);
        Self { written, digest }
    }

    /// Whether `state` is this state: written out the one way, the same.
    /// Bytes alike are the same state written out any way, so the one way
    /// is worked out only for `state`'s when they differ.
    fn holds(&self, shape: &canonical::Shape, state: &crate::state::State) -> bool {
        let written = state.encode();
        written == self.written || digest(shape, &written) == self.digest
    }
}

/// The state after each change, built afresh: the agreed state of the change
/// before, read anew from what it writes, and given the change. Each is kept
/// as it writes itself, with what applying the change came to.
fn oracle(
    shape: &canonical::Shape,
    seed: u64,
    rules: u32,
    changes: &[proto::Change],
) -> Vec<(Afresh, [u8; 32])> {
    let mut before = start(rules, seed);
    changes
        .iter()
        .map(|change| {
            let mut state = crate::state::State::decode(&before).expect("afresh");
            let outcome = apply::apply_to(&mut state, change.clone());
            before = state.encode();
            (Afresh::of(shape, before.clone()), told(shape, &outcome))
        })
        .collect()
}

/// The whole of what applying a change came to, written out the one way.
fn told(shape: &canonical::Shape, outcome: &apply::Outcome) -> [u8; 32] {
    let mut said = Sha256::new();
    match outcome {
        apply::Outcome::Done(answer) => {
            said.update(answer.type_name.as_bytes());
            said.update(canonical::canonical_message(
                shape,
                &answer.type_name,
                &answer.bytes,
            ));
        }
        apply::Outcome::Refused(refusal) => {
            said.update(refusal.reason.as_bytes());
            said.update(refusal.detail_type.as_bytes());
            said.update(canonical::canonical_message(
                shape,
                &refusal.detail_type,
                &refusal.detail,
            ));
        }
    }
    said.finalize().into()
}

/// The view the state `written` gives with `own` laid over it, built afresh.
fn view_afresh(written: &[u8], own: &[proto::Change]) -> crate::state::State {
    let mut view = crate::state::State::decode(written).expect("afresh");
    for change in own {
        let _ = apply::apply_own(&mut view, change.clone(), OWN);
    }
    view
}

async fn open(directory: &std::path::Path) -> (Log, Machine) {
    let mut log = Log::open(&directory.join("log")).expect("the log opens");
    let machine = Machine::open_raised(&directory.join("state.sqlite"), &mut log)
        .await
        .expect("the state opens");
    (log, machine)
}

/// One generated log at `rules`, through every way a node holds the state.
async fn through_a_node(shape: &canonical::Shape, seed: u64, rules: u32) -> Vec<String> {
    let changes = generator::generated(seed, STEPS, rules);
    through_a_node_along(shape, seed, rules, &changes, &[]).await
}

/// `changes` from the generated start at `rules`, through every way a node
/// holds the state: the node is opened again from its keep where the dice
/// say, and after each change of `reopened`, which ends a batch.
async fn through_a_node_along(
    shape: &canonical::Shape,
    seed: u64,
    rules: u32,
    changes: &[proto::Change],
    reopened: &[usize],
) -> Vec<String> {
    let afresh = oracle(shape, seed, rules, changes);
    let mut differ = Vec::new();

    let mut held = crate::state::State::decode(&start(rules, seed)).expect("the start reads");
    for (at, change) in changes.iter().enumerate() {
        let outcome = apply::apply_to(&mut held, change.clone());
        if !afresh[at].0.holds(shape, &held) || told(shape, &outcome) != afresh[at].1 {
            differ.push(format!(
                "seed {seed}, rules {rules}: one state kept across the log differs at change {at}"
            ));
            break;
        }
    }

    let directory = tempfile::tempdir().expect("a directory");
    let (mut log, mut machine) = open(directory.path()).await;
    *machine.kept.state =
        crate::state::State::decode(&start(rules, seed)).expect("the start reads");
    machine.publish();
    machine.store_anew = true;
    machine.keep().expect("kept");
    let dice = std::cell::Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let roll = |sides: u64| {
        let next = dice.get() ^ (dice.get() << 13);
        let next = next ^ (next >> 7);
        let next = next ^ (next << 17);
        dice.set(next);
        next % sides
    };
    let mut readers: Vec<Arc<crate::state::State>> = Vec::new();
    let mut next = 0usize;
    while next < changes.len() {
        let rolled = (next + 1 + roll(8) as usize).min(changes.len());
        let forced = reopened
            .iter()
            .map(|at| at + 1)
            .find(|end| *end > next && *end <= rolled);
        let last = forced.unwrap_or(rolled);
        let batch = &changes[next..last];
        let agreed_before = match next {
            0 => start(rules, seed),
            _ => afresh[next - 1].0.written.clone(),
        };
        let repository = crate::repository::Repository::new(Some(machine.shared()), OWN);
        for change in batch {
            repository.register(change.clone());
        }
        let view = repository.merged();
        let view_afresh = Afresh::of(shape, view_afresh(&agreed_before, batch).encode());
        if !view_afresh.holds(shape, &view) {
            differ.push(format!(
                "seed {seed}, rules {rules}: the view with its own changes laid over differs before change {next}"
            ));
            break;
        }
        drop(view);
        drop(repository);
        let entries: Vec<EntryOf<Types>> = batch
            .iter()
            .enumerate()
            .map(|(offset, change)| entry((next + offset + 1) as u64, change))
            .collect();
        log.append(entries.clone(), IOFlushed::noop())
            .await
            .expect("appended");
        log.save_committed(Some(id(last as u64)))
            .await
            .expect("committed");
        machine
            .apply(tokio_stream::iter(
                entries.into_iter().map(|entry| Ok((entry, None))),
            ))
            .await
            .expect("applied");
        next = last;
        let current = machine.shared().current();
        if !afresh[next - 1].0.holds(shape, &current.state) {
            differ.push(format!(
                "seed {seed}, rules {rules}: what readers are handed differs after change {}",
                next - 1
            ));
            break;
        }
        match (forced.is_some(), roll(12)) {
            (false, 0) => readers.push(Arc::clone(&current.state)),
            (false, 1) => readers.clear(),
            (true, _) | (false, 2) => {
                let held = machine.shared().current();
                machine.keep().expect("kept");
                drop(machine);
                drop(log);
                (log, machine) = open(directory.path()).await;
                let opened = machine.shared().current();
                if opened.at.0 != next as u64 || !afresh[next - 1].0.holds(shape, &opened.state) {
                    differ.push(format!(
                        "seed {seed}, rules {rules}: the node opened again at change {} differs",
                        next - 1
                    ));
                    break;
                }
                if forced.is_some() {
                    let anew = crate::state::State::decode(&afresh[next - 1].0.written)
                        .expect("decoded anew");
                    let index = |state: &crate::state::State| {
                        state
                            .table::<crate::state::Machines>()
                            .entries::<crate::state::MachineAddress>()
                    };
                    let wanted = index(&anew);
                    if index(&held.state) != wanted || index(&opened.state) != wanted {
                        differ.push(format!(
                            "seed {seed}, rules {rules}: the address index after change {} is not the one of the state decoded anew",
                            next - 1
                        ));
                        break;
                    }
                }
            }
            _ => {}
        }
    }
    differ
}

#[test]
fn a_node_holds_exactly_the_state_built_afresh_after_every_change_of_long_generated_logs() {
    let shape = canonical::Shape::of(&canonical::descriptors());
    let differ: Vec<String> = std::thread::scope(|scope| {
        let shape = &shape;
        let started: Vec<_> = SEEDS
            .iter()
            .flat_map(|seed| RULES.iter().map(move |rules| (*seed, *rules)))
            .map(|(seed, rules)| {
                scope.spawn(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("a runtime")
                        .block_on(through_a_node(shape, seed, rules))
                })
            })
            .collect();
        started
            .into_iter()
            .flat_map(|run| run.join().expect("a run"))
            .collect()
    });
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// The pool's places' indexes against a scan after every change of the
/// generated logs.
mod places_indexed {
    use std::collections::BTreeMap;

    use super::{apply, generator};
    use crate::proto::segment::Use;
    use crate::state::places::{ByHolder, ByLayer, LayerKey};

    type Scanned = (
        Vec<(LayerKey, Vec<u64>)>,
        Vec<((String, Option<LayerKey>), Vec<u64>)>,
    );

    fn scanned(state: &crate::state::State) -> Scanned {
        let mut by_layer = BTreeMap::<LayerKey, Vec<u64>>::new();
        let mut by_holder = BTreeMap::<(String, Option<LayerKey>), Vec<u64>>::new();
        for (position, place) in state.segments().positioned() {
            match &place.r#use {
                Some(Use::Held(held)) => {
                    let layer = held.layer.as_ref().map(LayerKey::of);
                    if let Some(layer) = layer.clone() {
                        by_layer.entry(layer).or_default().push(position);
                    }
                    by_holder
                        .entry((held.by.clone(), layer))
                        .or_default()
                        .push(position);
                }
                Some(Use::Sealed(sealed)) => {
                    if let Some(layer) = sealed.layer.as_ref() {
                        by_layer
                            .entry(LayerKey::of(layer))
                            .or_default()
                            .push(position);
                    }
                }
                Some(Use::Free(_)) | None => {}
            }
        }
        (
            by_layer.into_iter().collect(),
            by_holder.into_iter().collect(),
        )
    }

    #[test]
    fn the_places_indexes_agree_with_a_scan_after_every_change_of_generated_logs() {
        for seed in 1..=8 {
            for rules in 1..=4 {
                let mut state = crate::state::State::decode(&generator::start(rules, seed))
                    .expect("a start the harness wrote");
                for (at, change) in generator::generated(seed, 600, rules)
                    .into_iter()
                    .enumerate()
                {
                    let _ = apply::apply_to(&mut state, change);
                    let (by_layer, by_holder) = scanned(&state);
                    let held = state.segments().held();
                    assert_eq!(
                        held.entries::<ByLayer>(),
                        by_layer,
                        "seed {seed}, rules {rules}, change {at}"
                    );
                    assert_eq!(
                        held.entries::<ByHolder>(),
                        by_holder,
                        "seed {seed}, rules {rules}, change {at}"
                    );
                }
            }
        }
    }
}

/// `state` sent row by row, as a leader of this build sends it or, `before`,
/// as a leader of a build before it did (its places inside the rest), into
/// a store of its own, and read back from there as a learner installs it.
fn sent_row_by_row(
    state: &crate::state::State,
    before: bool,
) -> Result<crate::state::State, String> {
    let directory = tempfile::tempdir().expect("a directory");
    let at = directory.path().join("receiving");
    let mut receiving = Keeper::receive(&at).map_err(|error| error.to_string())?;
    let mut summed = crate::state::Summed::new();
    let mut counts: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    let mut rows = Vec::new();
    let each = |kind: &'static str, key: Vec<u8>, record: Vec<u8>| {
        summed.add(kind, &key, &record);
        *counts.entry(kind.to_owned()).or_default() += 1;
        rows.push((kind.to_owned(), key, record));
        true
    };
    match before {
        false => crate::state::each_row(state, each),
        true => crate::state::each_row_as_before(state, each),
    };
    receiving.rows(rows).map_err(|error| error.to_string())?;
    receiving
        .finish(&KeptAt::default(), &counts, &summed.finish())
        .map_err(|error| error.to_string())?;
    let keeper = Keeper::open(&at).map_err(|error| error.to_string())?;
    match keeper.read() {
        Ok(Some((_, read))) => Ok(read),
        Ok(None) => Err(String::from("the store holds no state")),
        Err(unreadable) => Err(unreadable.to_string()),
    }
}

/// A state at rules 5 sent row by row, after every 25th change of a
/// generated log, is read back by the learner as the leader's state, its
/// pool's places held as runs included: sent as the runs a keep writes, and
/// sent as a leader of a build before this one sends them, inside the rest,
/// which the learner takes out of it. How a change is applied is not at
/// stake: no rules number changes, only how the state travels.
#[test]
fn a_state_sent_row_by_row_along_a_generated_log_is_the_learner_s_state() {
    for rules in [5, 7] {
        sent_along(rules);
    }
}

/// [`a_state_sent_row_by_row_along_a_generated_log_is_the_learner_s_state`]
/// at `rules`: at the seventh, a state holding connected networks, nets of
/// them and the workers' endpoints.
fn sent_along(rules: u32) {
    let mut state = crate::state::State::default();
    let raise = proto::Change {
        change: Some(proto::change::Change::RaiseRules(proto::RaiseRules {
            to: rules,
        })),
    };
    let _ = apply::apply_to(&mut state, raise);
    let mut runs = 0;
    let mut connected = 0;
    for (at, change) in generator::generated(7, 600, rules).into_iter().enumerate() {
        let _ = apply::apply_to(&mut state, change);
        runs = runs.max(state.runs().rows().count());
        connected = connected.max(
            state
                .table::<crate::state::Networks>()
                .in_order()
                .filter(|network| network.extern_.is_some())
                .count(),
        );
        if at % 25 != 24 {
            continue;
        }
        for before in [false, true] {
            match sent_row_by_row(&state, before) {
                Ok(read) => assert!(
                    read == state,
                    "rules {rules}, after change {at}, sent as before: {before}: the learner's state differs"
                ),
                Err(why) => {
                    panic!("rules {rules}, after change {at}, sent as before: {before}: {why}")
                }
            }
        }
    }
    assert!(runs > 0, "the log holds places as runs");
    assert!(
        rules < 7 || connected > 0,
        "at the seventh rules the learner is sent connected networks"
    );
    assert!(
        rules < 7 || two_scopes(&state),
        "and one address held in two scopes"
    );
}

/// Whether some address is a net's in two scopes of `state`.
fn two_scopes(state: &crate::state::State) -> bool {
    let mut scopes: std::collections::BTreeMap<String, std::collections::BTreeSet<Option<u32>>> =
        Default::default();
    for machine in state.table::<crate::state::Machines>().in_order() {
        for device in machine.shape.iter().flat_map(|shape| &shape.devices) {
            if let Some(model::device::Kind::Net(net)) = &device.kind
                && let Some(address) = &net.address
            {
                scopes.entry(address.clone()).or_default().insert(net.scope);
            }
        }
    }
    scopes.values().any(|scopes| scopes.len() > 1)
}

/// A log at the sixth rules raised to the seventh in its middle, through
/// every way a node holds the state, the node opened again from its keep
/// just before the raise, at it and just after; and the state sent to a
/// learner row by row on both sides of the raise and at the end.
#[test]
fn a_log_raised_to_the_seventh_rules_in_its_middle_is_held_alike_every_way() {
    let shape = canonical::Shape::of(&canonical::descriptors());
    for seed in SEEDS {
        let (changes, raised) = generator::generated_raising_to_seventh(seed, STEPS);
        let differ = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime")
            .block_on(through_a_node_along(
                &shape,
                seed,
                6,
                &changes,
                &[raised - 1, raised, raised + 1],
            ));
        assert!(differ.is_empty(), "{differ:#?}");
        let mut state = crate::state::State::decode(&start(6, seed)).expect("the start reads");
        for (at, change) in changes.iter().enumerate() {
            let _ = apply::apply_to(&mut state, change.clone());
            if [raised - 1, raised + 1, changes.len() - 1].contains(&at) {
                for before in [false, true] {
                    let read = sent_row_by_row(&state, before)
                        .unwrap_or_else(|why| panic!("seed {seed}, after change {at}: {why}"));
                    assert!(
                        read == state,
                        "seed {seed}, after change {at}, sent as before: {before}: the learner's state differs"
                    );
                }
            }
        }
        assert_eq!(crate::rules_of(&state), 7, "seed {seed}: raised");
        assert!(
            state
                .table::<crate::state::Networks>()
                .in_order()
                .any(|network| network.extern_.is_some()),
            "seed {seed}: the learner is sent connected networks"
        );
        assert!(
            two_scopes(&state),
            "seed {seed}: and an address in two scopes"
        );
    }
}
