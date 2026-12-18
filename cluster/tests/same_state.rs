//! Long generated logs of every kind of change must leave, after every
//! change and at every one of the rules 1 to 5, and in a log raised from the
//! fourth rules to the fifth halfway, the same state and the same outcome as
//! the build before. "The same state" is the whole state written
//! out in one fixed way (every map in the order of its keys, see
//! `canonical`), so nothing of it escapes; what each run came to is a chain
//! of SHA-256 digests over each change's outcome and the state it left, and
//! the fixtures keep the first four bytes of the chain after every change,
//! so a difference is found at the very change that made it.
//!
//! The fixtures are written by the commit before, never by hand:
//! cluster/tests/same-state/make BASE runs this very test there, in write
//! mode, and puts what it wrote here.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

#[path = "same_state/adapter.rs"]
mod adapter;
#[path = "same_state/canonical.rs"]
mod canonical;
#[path = "same_state/generator.rs"]
mod generator;

use sha2::{Digest, Sha256};
use virtax_cluster::apply::Outcome;
use virtax_cluster::proto;
use virtax_machine::proto as model;

const STEPS: usize = 1_500;
const SEEDS: [u64; 9] = [1, 2, 3, 4, 5, 6, 7, 8, 9];

/// How many steps the log of `seed` takes before the coverage that ends
/// it: none for seed 9, so that every kind of change is made in a state
/// that holds few rows of each kind as well as in the long ones.
fn steps(seed: u64) -> usize {
    match seed {
        9 => 0,
        _ => STEPS,
    }
}
const RULES: [u32; 1] = [5];

/// What a run's rules are: those of its start throughout, or the fourth
/// raised to the fifth by a change halfway through its log
/// ([`generator::generated_raising`]), so that each part's step at the raise
/// is taken in a state that holds rows.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Ruled {
    At(u32),
}

impl Ruled {
    /// The rules the run starts at.
    fn start(self) -> u32 {
        match self {
            Ruled::At(rules) => rules,
        }
    }

    /// The run's rules in words, as a difference names them.
    fn told(self) -> String {
        match self {
            Ruled::At(rules) => format!("rules {rules}"),
        }
    }

    /// The run's log, with the place of the raise in it where it raises.
    fn log(self, seed: u64) -> (Vec<proto::Change>, Option<usize>) {
        match self {
            Ruled::At(rules) => (generator::generated(seed, steps(seed), rules), None),
        }
    }
}

/// Every run's rules: each of [`RULES`], then the raise to the fifth.
fn every_ruled() -> impl Iterator<Item = Ruled> {
    RULES.into_iter().map(Ruled::At)
}
/// The runs whose last state is kept whole as well, in the canonical form.
const WHOLE: [(u64, Ruled); 0] = [];

/// The choices of those kinds, which no change that went through takes.
const NEVER_TAKEN_AT_FIVE: &[&str] = &[
    "virtax.cluster.Change.change=bring_back",
    "virtax.cluster.Change.change=raise_rules",
    "virtax.cluster.Change.change=identify",
    "virtax.cluster.Change.change=set_license",
    "virtax.cluster.Change.change=endpoint_said",
];

/// Kinds of change a log at rules 5 makes but no run applies, with why.
const NEVER_DONE_AT_FIVE: &[(&str, &str)] = &[
    (
        "BringBack",
        "the generator names no arrival, which a bring back at rules 5 must name",
    ),
    (
        "RaiseRules",
        "a log at rules 5 has no newer rules to raise to",
    ),
];
const WRITE: &str = "VIRTAX_WRITE_SAME_STATE";

fn fixtures() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("same-state")
}

fn kind(change: &proto::Change) -> String {
    let debug = format!("{:?}", change.change);
    let name = debug
        .trim_start_matches("Some(")
        .split(['(', ' ', '{'])
        .next()
        .unwrap_or_default()
        .to_owned();
    match &change.change {
        Some(proto::change::Change::Reported(reported)) => {
            let inner = format!("{:?}", reported.reported);
            let inner = inner
                .trim_start_matches("Some(")
                .split(['(', ' ', '{'])
                .next()
                .unwrap_or_default()
                .to_owned();
            format!("Reported::{inner}")
        }
        _ => name,
    }
}

/// What a run of `changes` at `rules` from `seed`'s start came to: the
/// first four bytes of the chain after each change, how many went through,
/// and the last state. One state is kept across the whole run and given
/// each change as a node gives it; the chain covers, for each change, the
/// whole outcome (the answer's type and its message, or the refusal's
/// reason, detail type and detail) and the whole state, each written out the
/// one way.
struct Run {
    marks: Vec<u8>,
    /// Whether the change at the place asked went through, where one was.
    raised: Option<bool>,
    done: std::collections::BTreeMap<String, (usize, usize)>,
    taken: std::collections::BTreeSet<String>,
    last: adapter::Whole,
}

/// Each variant of a oneof, as `message.oneof=field`, that `message` or
/// anything inside it takes.
fn variants_taken(
    message: &prost_reflect::DynamicMessage,
    into: &mut std::collections::BTreeSet<String>,
) {
    use prost_reflect::{ReflectMessage, Value};
    let descriptor = message.descriptor();
    for oneof in descriptor.oneofs().filter(|oneof| !oneof.is_synthetic()) {
        for field in oneof.fields().filter(|field| message.has_field(field)) {
            into.insert(format!(
                "{}.{}={}",
                descriptor.full_name(),
                oneof.name(),
                field.name()
            ));
        }
    }
    for (_, value) in message.fields() {
        let inner: Vec<&prost_reflect::DynamicMessage> = match value {
            Value::Message(inner) => vec![inner],
            Value::List(items) => items.iter().filter_map(Value::as_message).collect(),
            Value::Map(entries) => entries.values().filter_map(Value::as_message).collect(),
            _ => Vec::new(),
        };
        for inner in inner {
            variants_taken(inner, into);
        }
    }
}

/// Every variant of every oneof a change can hold, at any depth, as
/// `message.oneof=field`: the kinds of change and of report, and every
/// choice inside them, read from the protocol's descriptors.
fn every_variant(change: &prost_reflect::MessageDescriptor) -> std::collections::BTreeSet<String> {
    fn walk(
        message: &prost_reflect::MessageDescriptor,
        seen: &mut std::collections::BTreeSet<String>,
        found: &mut std::collections::BTreeSet<String>,
    ) {
        if !seen.insert(message.full_name().to_owned()) {
            return;
        }
        for oneof in message.oneofs().filter(|oneof| !oneof.is_synthetic()) {
            for field in oneof.fields() {
                found.insert(format!(
                    "{}.{}={}",
                    message.full_name(),
                    oneof.name(),
                    field.name()
                ));
            }
        }
        for field in message.fields() {
            if let prost_reflect::Kind::Message(inner) = field.kind() {
                walk(&inner, seen, found);
            }
        }
    }
    let mut found = std::collections::BTreeSet::new();
    walk(change, &mut Default::default(), &mut found);
    found
}

fn run(
    shape: &canonical::Shape,
    described: &prost_reflect::MessageDescriptor,
    seed: u64,
    rules: u32,
    changes: &[proto::Change],
    raise_at: Option<usize>,
) -> Run {
    let mut state = adapter::hold_whole(&generator::start(rules, seed));
    let mut raised = None;
    let mut chain = [0u8; 32];
    let mut marks = Vec::with_capacity(changes.len() * 4);
    let mut done = std::collections::BTreeMap::new();
    let mut taken = std::collections::BTreeSet::new();
    for (at, change) in changes.iter().enumerate() {
        let tally: &mut (usize, usize) = done.entry(kind(change)).or_default();
        let mut next = Sha256::new();
        next.update(chain);
        let outcome = adapter::apply(&mut state, change.clone());
        if raise_at == Some(at) {
            raised = Some(matches!(outcome, Outcome::Done(_)));
        }
        match outcome {
            Outcome::Done(answer) => {
                tally.0 += 1;
                let bytes = prost::Message::encode_to_vec(change);
                variants_taken(
                    &prost_reflect::DynamicMessage::decode(described.clone(), bytes.as_slice())
                        .expect("a change reads as itself"),
                    &mut taken,
                );
                next.update(b"done");
                next.update(answer.type_name.as_bytes());
                next.update(canonical::canonical_message(
                    shape,
                    &answer.type_name,
                    &answer.bytes,
                ));
            }
            Outcome::Refused(refusal) => {
                tally.1 += 1;
                next.update(b"refused");
                next.update(refusal.reason.as_bytes());
                next.update(refusal.detail_type.as_bytes());
                next.update(canonical::canonical_message(
                    shape,
                    &refusal.detail_type,
                    &refusal.detail,
                ));
            }
        }
        next.update(canonical::canonical(shape, &adapter::whole(&state)));
        chain = next.finalize().into();
        marks.extend_from_slice(&chain[..4]);
    }
    Run {
        marks,
        raised,
        done,
        taken,
        last: adapter::whole(&state),
    }
}

fn name(seed: u64, ruled: Ruled) -> String {
    match ruled {
        Ruled::At(rules) => format!("seed-{seed}.rules-{rules}"),
    }
}

#[test]
fn every_change_of_long_generated_logs_leaves_the_state_the_build_before_left() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    let described = pool
        .get_message_by_name("virtax.cluster.Change")
        .expect("the protocol has its change");
    let writing = std::env::var_os(WRITE).map(std::path::PathBuf::from);
    let mut taken = std::collections::BTreeSet::new();
    let mut differ = Vec::new();
    let mut tally: std::collections::BTreeMap<String, (usize, usize)> = Default::default();
    let mut not_raised = Vec::new();
    let runs: Vec<(u64, Ruled, Vec<proto::Change>, Run)> = std::thread::scope(|scope| {
        let (shape, described) = (&shape, &described);
        let started: Vec<_> = SEEDS
            .iter()
            .flat_map(|seed| every_ruled().map(move |ruled| (*seed, ruled)))
            .map(|(seed, ruled)| {
                scope.spawn(move || {
                    let (changes, raise_at) = ruled.log(seed);
                    let ran = run(shape, described, seed, ruled.start(), &changes, raise_at);
                    (seed, ruled, changes, ran)
                })
            })
            .collect();
        started
            .into_iter()
            .map(|run| run.join().expect("a run"))
            .collect()
    });
    for (seed, rules, changes, ran) in runs {
        {
            if ran.raised == Some(false) {
                not_raised.push(seed);
            }
            taken.extend(ran.taken.iter().cloned());
            for (kind, (done, refused)) in &ran.done {
                let all = tally.entry(kind.clone()).or_default();
                all.0 += done;
                all.1 += refused;
            }
            let whole = WHOLE.contains(&(seed, rules));
            if let Some(directory) = &writing {
                std::fs::create_dir_all(directory).expect("a directory for the fixtures");
                std::fs::write(directory.join(name(seed, rules)), &ran.marks).expect("written");
                if whole {
                    std::fs::write(
                        directory.join(format!("{}.last", name(seed, rules))),
                        canonical::canonical(&shape, &ran.last),
                    )
                    .expect("written");
                }
                continue;
            }
            let before = std::fs::read(fixtures().join(name(seed, rules))).unwrap_or_default();
            let at = ran
                .marks
                .chunks(4)
                .zip(before.chunks(4))
                .position(|(now, then)| now != then)
                .or((ran.marks.len() != before.len())
                    .then(|| before.len().min(ran.marks.len()) / 4));
            if let Some(at) = at {
                differ.push(format!(
                    "seed {seed}, {}: first differs at change {at} of {} ({})",
                    rules.told(),
                    changes.len(),
                    changes.get(at).map(kind).unwrap_or_default()
                ));
            }
            if whole {
                let last = std::fs::read(fixtures().join(format!("{}.last", name(seed, rules))))
                    .unwrap_or_default();
                if last != canonical::canonical(&shape, &ran.last) {
                    differ.push(format!(
                        "seed {seed}, {}: the last state differs, in the canonical form",
                        rules.told()
                    ));
                }
            }
        }
    }
    println!("virtax-try: change kind: done / refused over every run");
    for (kind, (done, refused)) in &tally {
        println!("virtax-try:   {kind}: {done} / {refused}");
    }
    for line in &differ {
        println!("virtax-try: DIFFERS {line}");
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
    if writing.is_some() {
        return;
    }
    assert!(
        not_raised.is_empty(),
        "the logs raised to the fifth rules halfway whose raise was refused, by seed: {not_raised:?}"
    );
    let never_done: Vec<&String> = tally
        .iter()
        .filter(|(kind, (done, _))| {
            *done == 0 && !NEVER_DONE_AT_FIVE.iter().any(|(never, _)| never == kind)
        })
        .map(|(kind, _)| kind)
        .collect();
    assert!(
        never_done.is_empty(),
        "kinds of change made but never applied in any run: {never_done:?}"
    );
    let never_refused: Vec<&String> = tally
        .iter()
        .filter(|(kind, (_, refused))| {
            *refused == 0
                && !generator::NEVER_REFUSED
                    .iter()
                    .any(|(never, _)| never == kind)
        })
        .map(|(kind, _)| kind)
        .collect();
    assert!(
        never_refused.is_empty(),
        "kinds of change made but never refused in any run, and not listed as kinds no state refuses: {never_refused:?}"
    );
    let every = every_variant(&described);
    let never_taken: Vec<&String> = every
        .iter()
        .filter(|variant| {
            !taken.contains(*variant)
                && !NEVER_TAKEN_AT_FIVE.contains(&variant.as_str())
                && !generator::NESTED_NOT_MADE
                    .iter()
                    .any(|(listed, _)| listed == variant)
        })
        .collect();
    assert!(
        never_taken.is_empty(),
        "choices a change can hold that no change that went through took: {never_taken:?}"
    );
    let listed_and_taken: Vec<&str> = generator::NESTED_NOT_MADE
        .iter()
        .map(|(listed, _)| *listed)
        .filter(|listed| taken.contains(*listed) || !every.contains(*listed))
        .collect();
    assert!(
        listed_and_taken.is_empty(),
        "choices listed as never made that are taken, or that no change can hold: {listed_and_taken:?}"
    );
    println!(
        "virtax-try: {} choices of {} oneofs a change can hold, {} taken by a change that went through",
        every.len(),
        every
            .iter()
            .map(|variant| variant.split('=').next().unwrap_or_default())
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        every.intersection(&taken).count()
    );
}

/// Every kind of change the cluster's protocol has, by the name `kind`
/// gives it: each variant of the change and of the report, read from the
/// protocol's own descriptors.
fn every_kind() -> Vec<String> {
    let pool = canonical::descriptors();
    let variants = |message: &str, oneof: &str| -> Vec<String> {
        let message = pool
            .get_message_by_name(message)
            .unwrap_or_else(|| panic!("the protocol has {message}"));
        let oneof = message
            .oneofs()
            .find(|found| found.name() == oneof)
            .unwrap_or_else(|| panic!("{} has the oneof {oneof}", message.full_name()));
        oneof
            .fields()
            .map(|field| {
                field
                    .name()
                    .split('_')
                    .map(|part| {
                        let mut letters = part.chars();
                        letters
                            .next()
                            .map(|first| first.to_uppercase().chain(letters).collect::<String>())
                            .unwrap_or_default()
                    })
                    .collect()
            })
            .collect()
    };
    let reports = variants("virtax.cluster.Reported", "reported");
    variants("virtax.cluster.Change", "change")
        .into_iter()
        .filter(|kind| kind != "Reported")
        .chain(reports.into_iter().map(|kind| format!("Reported::{kind}")))
        .collect()
}

#[test]
fn every_kind_of_change_the_protocol_has_is_made_over_the_fixtures_seeds() {
    let kinds = every_kind();
    assert!(
        kinds.len() > 100,
        "the protocol's changes are read: {}",
        kinds.len()
    );
    let mut made: std::collections::BTreeMap<String, usize> = Default::default();
    for seed in SEEDS {
        for rules in RULES {
            for change in generator::generated(seed, steps(seed), rules) {
                *made.entry(kind(&change)).or_default() += 1;
            }
        }
    }
    let unknown: Vec<&String> = made.keys().filter(|kind| !kinds.contains(kind)).collect();
    assert!(
        unknown.is_empty(),
        "kinds made that the protocol does not have: {unknown:?}"
    );
    let never: Vec<&String> = kinds
        .iter()
        .filter(|kind| {
            !made.contains_key(*kind)
                && !generator::NOT_MADE.iter().any(|(listed, _)| listed == kind)
        })
        .collect();
    assert!(
        never.is_empty(),
        "kinds of change the generator never makes over the fixtures' seeds: {never:?}"
    );
    let listed_and_made: Vec<&str> = generator::NOT_MADE
        .iter()
        .map(|(listed, _)| *listed)
        .filter(|listed| made.contains_key(*listed))
        .collect();
    assert!(
        listed_and_made.is_empty(),
        "kinds listed as never made that are made: {listed_and_made:?}"
    );
}

/// An entry of a map of strings to strings, as prost writes one.
#[derive(Clone, PartialEq, prost::Message)]
struct Entry {
    #[prost(string, tag = "1")]
    point: String,
    #[prost(string, tag = "2")]
    hidden: String,
}

#[test]
fn the_canonical_form_is_the_same_however_the_maps_were_filled() {
    let descriptors = canonical::descriptors();
    let shape = canonical::Shape::of(&descriptors);
    let number = |name: &str| {
        descriptors
            .get_message_by_name("virtax.cluster.State")
            .and_then(|state| state.get_field_by_name(name))
            .expect("a field of the state")
            .number()
    };
    let (carried, machines) = (number("carried"), number("machines"));
    let whole = |entries: &mut dyn Iterator<Item = (String, String)>, labels: Vec<usize>| {
        let mut bytes = prost::Message::encode_to_vec(&proto::State::default());
        for (point, hidden) in entries {
            prost::encoding::message::encode(carried, &Entry { point, hidden }, &mut bytes);
        }
        let machine = proto::Placed {
            labels: labels
                .into_iter()
                .map(|at| (format!("k{at}"), format!("v{at}")))
                .collect(),
            ..Default::default()
        };
        prost::encoding::message::encode(machines, &machine, &mut bytes);
        canonical::canonical_message(&shape, "virtax.cluster.State", &bytes)
    };
    let forwards = || (0..50).map(|at| (format!("m{at}"), format!("p{at}")));
    let backwards = || forwards().collect::<Vec<_>>().into_iter().rev();
    assert_eq!(
        whole(&mut forwards(), (0..20).collect()),
        whole(&mut backwards(), (0..20).rev().collect())
    );
    assert_ne!(
        whole(&mut forwards(), (0..20).collect()),
        whole(
            &mut backwards().chain([(String::from("m0"), String::from("other"))]),
            (0..20).rev().collect()
        )
    );
}

/// What a part of the state is: a list of rows, a map of entries, or one
/// value, which is only ever changed.
#[derive(Clone, Copy, PartialEq)]
enum Part {
    List,
    Map,
    Value,
}

/// What happened to the rows of each part of the state over the fixtures'
/// logs: written, changed in place, taken out.
#[derive(Default, Debug, Clone, Copy)]
struct Moved {
    written: usize,
    changed: usize,
    taken_out: usize,
}

/// The parts of the state no change takes a row out of, each with why.
const NEVER_TAKEN_OUT: &[(&str, &str)] = &[
    (
        "accounts",
        "an issuer's account is replaced, never taken out",
    ),
    (
        "segments",
        "the pool's places are kept: freed, never taken out",
    ),
    (
        "ranges",
        "a range held once stays, as what its nodes hold changes",
    ),
    (
        "control_builds",
        "a control node's build stays once said, even after it left",
    ),
    ("pool_sizes", "the largest size a pool was seen at stays"),
];

/// The parts of the state whose rows no change writes again in place, each
/// with why.
const NEVER_CHANGED: &[(&str, &str)] = &[
    (
        "carried",
        "the hidden point a captured point carries is set once, at its capture",
    ),
    (
        "point_on",
        "the worker a point was taken on is set once, at its capture",
    ),
    (
        "asked_on",
        "a machine's entry lives only while it waits, and only a start or a wake writes one, neither of which a waiting machine takes",
    ),
];

/// One part of the state: what it is, its rows in the canonical form when
/// it is a list, and its entries by key when it is a map or one value.
type Rows = (Part, Vec<Vec<u8>>, Vec<(String, Vec<u8>)>);

/// The rows of each list and the entries of each map of the agreed state
/// written whole, by field: each row as its own bytes, an entry by its key.
fn parts(
    pool: &prost_reflect::DescriptorPool,
    shape: &canonical::Shape,
    whole: &[u8],
) -> std::collections::BTreeMap<String, Rows> {
    use prost_reflect::{DynamicMessage, ReflectMessage, Value};
    let descriptor = pool
        .get_message_by_name("virtax.cluster.State")
        .expect("the state");
    let state = DynamicMessage::decode(descriptor.clone(), whole).expect("the state reads");
    let mut parts = std::collections::BTreeMap::new();
    for field in descriptor.fields() {
        let value = state.get_field(&field);
        let (list, rows, entries) = match value.as_ref() {
            Value::List(rows) => (
                Part::List,
                rows.iter()
                    .map(|row| match row {
                        Value::Message(row) => canonical::canonical_message(
                            shape,
                            row.descriptor().full_name(),
                            &prost::Message::encode_to_vec(row),
                        ),
                        other => format!("{other:?}").into_bytes(),
                    })
                    .collect(),
                Vec::new(),
            ),
            Value::Map(entries) => (
                Part::Map,
                Vec::new(),
                entries
                    .iter()
                    .map(|(key, value)| (format!("{key:?}"), format!("{value:?}").into_bytes()))
                    .collect(),
            ),
            other => (
                Part::Value,
                Vec::new(),
                vec![(String::new(), format!("{other:?}").into_bytes())],
            ),
        };
        let _ = state.descriptor();
        parts.insert(field.name().to_owned(), (list, rows, entries));
    }
    parts
}

/// Every part of the state has a row written, changed in place and taken
/// out over the fixtures' logs, at the fourth rules. A list's row counts as
/// changed in place when the list keeps its length and holds other rows;
/// a map's entry when its key stays with another value. Run by hand, as it
/// reads the whole state after every change:
/// cargo test -p virtax-cluster --test same_state every_part -- --ignored --nocapture
#[test]
#[ignore = "a measurement of the fixtures' logs, run by hand"]
fn every_part_of_the_state_is_written_changed_and_taken_out_by_the_fixtures() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    let runs: Vec<std::collections::BTreeMap<String, (Part, Moved)>> =
        std::thread::scope(|scope| {
            let (pool, shape) = (&pool, &shape);
            let started: Vec<_> = SEEDS
                .iter()
                .flat_map(|seed| [1, 4].map(move |rules| (*seed, rules)))
                .map(|(seed, rules)| {
                    scope.spawn(move || {
                        let mut moved: std::collections::BTreeMap<String, (Part, Moved)> =
                            Default::default();
                        let mut state = adapter::hold_whole(&generator::start(rules, seed));
                        let mut before = parts(
                            pool,
                            shape,
                            &prost::Message::encode_to_vec(&adapter::whole(&state)),
                        );
                        for change in generator::generated(seed, steps(seed), rules) {
                            adapter::apply(&mut state, change);
                            let after = parts(
                                pool,
                                shape,
                                &prost::Message::encode_to_vec(&adapter::whole(&state)),
                            );
                            for (name, (part, rows, entries)) in &after {
                                let (_, was_rows, was_entries) = &before[name];
                                let (_, tally) = moved
                                    .entry(name.clone())
                                    .or_insert((*part, Moved::default()));
                                if *part == Part::List {
                                    if rows.len() > was_rows.len() {
                                        tally.written += 1;
                                    } else if rows.len() < was_rows.len() {
                                        tally.taken_out += 1;
                                    } else if rows != was_rows {
                                        tally.changed += 1;
                                    }
                                    continue;
                                }
                                let was: std::collections::BTreeMap<&String, &Vec<u8>> =
                                    was_entries
                                        .iter()
                                        .map(|(key, value)| (key, value))
                                        .collect();
                                let now: std::collections::BTreeMap<&String, &Vec<u8>> =
                                    entries.iter().map(|(key, value)| (key, value)).collect();
                                tally.written +=
                                    usize::from(now.keys().any(|key| !was.contains_key(key)));
                                tally.taken_out +=
                                    usize::from(was.keys().any(|key| !now.contains_key(key)));
                                tally.changed += usize::from(now.iter().any(|(key, value)| {
                                    was.get(key).is_some_and(|old| old != value)
                                }));
                            }
                            before = after;
                        }
                        moved
                    })
                })
                .collect();
            started
                .into_iter()
                .map(|run| run.join().expect("a run"))
                .collect()
        });
    let mut moved: std::collections::BTreeMap<String, (Part, Moved)> = Default::default();
    for run in runs {
        for (name, (part, tally)) in run {
            let (_, all) = moved.entry(name).or_insert((part, Moved::default()));
            all.written += tally.written;
            all.changed += tally.changed;
            all.taken_out += tally.taken_out;
        }
    }
    println!("virtax-try: part of the state: written / changed in place / taken out");
    for (name, (part, tally)) in &moved {
        match part {
            Part::Value => println!("virtax-try:   {name}: - / {} / -", tally.changed),
            _ => println!(
                "virtax-try:   {name}: {} / {} / {}",
                tally.written, tally.changed, tally.taken_out
            ),
        }
    }
    let listed = |list: &[(&str, &str)], name: &str| list.iter().any(|(part, _)| *part == name);
    let missing: Vec<String> = moved
        .iter()
        .flat_map(|(name, (part, tally))| {
            let rows = *part != Part::Value;
            [
                (rows && tally.written == 0).then(|| format!("{name} never written")),
                (tally.changed == 0 && !listed(NEVER_CHANGED, name))
                    .then(|| format!("{name} never changed in place")),
                (rows && tally.taken_out == 0 && !listed(NEVER_TAKEN_OUT, name))
                    .then(|| format!("{name} never taken out")),
            ]
        })
        .flatten()
        .collect();
    assert!(missing.is_empty(), "{missing:?}");
}

/// A value of a field of the kind `kind` other than its default, and
/// another other than both, for the self-tests of the canonical form.
fn two_values(kind: &prost_reflect::Kind) -> Option<(prost_reflect::Value, prost_reflect::Value)> {
    use prost_reflect::{Kind, Value};
    Some(match kind {
        Kind::Bool => (Value::Bool(true), Value::Bool(false)),
        Kind::String => (Value::String("one".into()), Value::String("two".into())),
        Kind::Bytes => (Value::Bytes(vec![1].into()), Value::Bytes(vec![2].into())),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => (Value::I32(1), Value::I32(2)),
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => (Value::I64(1), Value::I64(2)),
        Kind::Uint32 | Kind::Fixed32 => (Value::U32(1), Value::U32(2)),
        Kind::Uint64 | Kind::Fixed64 => (Value::U64(1), Value::U64(2)),
        Kind::Float => (Value::F32(1.0), Value::F32(2.0)),
        Kind::Double => (Value::F64(1.0), Value::F64(2.0)),
        Kind::Enum(values) => {
            let mut numbers = values
                .values()
                .map(|value| value.number())
                .filter(|number| *number != 0);
            let one = numbers.next()?;
            let two = numbers.next().unwrap_or(0);
            (Value::EnumNumber(one), Value::EnumNumber(two))
        }
        Kind::Message(_) => return None,
    })
}

#[test]
fn the_canonical_form_tells_apart_two_states_that_differ_in_one_field_of_one_row() {
    use prost_reflect::{DynamicMessage, Kind, MapKey, Value};
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    let state = pool
        .get_message_by_name("virtax.cluster.State")
        .expect("the state");
    let mut told = 0;
    let mut parts_told = std::collections::BTreeSet::new();
    let mut parts = std::collections::BTreeSet::new();
    for part in state.fields() {
        let Kind::Message(row) = part.kind() else {
            continue;
        };
        let value_kind = match part.is_map() {
            true => row.map_entry_value_field().kind(),
            false => Kind::Message(row.clone()),
        };
        let Kind::Message(row) = value_kind else {
            continue;
        };
        parts.insert(part.name().to_owned());
        for field in row
            .fields()
            .filter(|field| !field.is_list() && !field.is_map())
        {
            let inner = match field.kind() {
                Kind::Message(inner) => inner
                    .fields()
                    .filter(|inner| !inner.is_list() && !inner.is_map())
                    .find(|inner| two_values(&inner.kind()).is_some()),
                _ => None,
            };
            let kind = inner.as_ref().map_or(field.kind(), |inner| inner.kind());
            let Some((one, two)) = two_values(&kind) else {
                continue;
            };
            let whole = |value: &Value| {
                let mut written = DynamicMessage::new(row.clone());
                let value = match (&inner, field.kind()) {
                    (Some(inner), Kind::Message(nested)) => {
                        let mut nested = DynamicMessage::new(nested);
                        nested.set_field(inner, value.clone());
                        Value::Message(nested)
                    }
                    _ => value.clone(),
                };
                written.set_field(&field, value);
                let mut whole = DynamicMessage::new(state.clone());
                match part.is_map() {
                    true => whole.set_field(
                        &part,
                        Value::Map([(MapKey::String("k".into()), Value::Message(written))].into()),
                    ),
                    false => whole.set_field(&part, Value::List(vec![Value::Message(written)])),
                }
                canonical::canonical_message(
                    &shape,
                    "virtax.cluster.State",
                    &prost::Message::encode_to_vec(&whole),
                )
            };
            assert_ne!(
                whole(&one),
                whole(&two),
                "{}: {} in {}",
                part.name(),
                field.name(),
                row.full_name()
            );
            told += 1;
            parts_told.insert(part.name().to_owned());
        }
    }
    let untold: Vec<&String> = parts.difference(&parts_told).collect();
    assert!(
        untold.is_empty(),
        "parts of the state with no field told apart: {untold:?}"
    );
    println!(
        "virtax-try: {told} fields of {} parts of the state told apart",
        parts.len()
    );
}

#[test]
fn the_canonical_form_tells_apart_two_answers_inside_a_reported_many() {
    let shape = canonical::Shape::of(&canonical::descriptors());
    let outcomes = |size: u64, labels: &[(&str, &str)]| {
        let disk = model::Disk {
            id: String::from("d1"),
            size,
            labels: labels
                .iter()
                .map(|(key, value)| (String::from(*key), String::from(*value)))
                .collect(),
            ..Default::default()
        };
        let answered = proto::ReportOutcomes {
            outcomes: vec![proto::report_outcomes::Outcome {
                outcome: Some(proto::report_outcomes::outcome::Outcome::Answered(
                    proto::report_outcomes::Answered {
                        type_name: String::from("virtax.machine.Disk"),
                        bytes: prost::Message::encode_to_vec(&disk),
                    },
                )),
            }],
        };
        canonical::canonical_message(
            &shape,
            "virtax.cluster.ReportOutcomes",
            &prost::Message::encode_to_vec(&answered),
        )
    };
    let labels: Vec<(String, String)> = (0..20)
        .map(|at| (format!("k{at}"), format!("v{at}")))
        .collect();
    let forwards: Vec<(&str, &str)> = labels
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let backwards: Vec<(&str, &str)> = forwards.iter().rev().copied().collect();
    assert_eq!(
        outcomes(1, &forwards),
        outcomes(1, &backwards),
        "an inner answer's map filled in another order is the same"
    );
    assert_ne!(
        outcomes(1, &forwards),
        outcomes(2, &forwards),
        "an inner answer that differs in one field is not the same"
    );
    assert_ne!(
        outcomes(1, &[]),
        canonical::canonical_message(
            &shape,
            "virtax.cluster.ReportOutcomes",
            &prost::Message::encode_to_vec(&proto::ReportOutcomes::default()),
        ),
        "an inner answer left out is not the same"
    );
}

/// A whole agreed state that lists two ACME accounts of one issuer: the one
/// state that a build before any kind was held as a table takes in and a
/// build with tables refuses (cluster/tests/same-state/expected-differences).
fn two_accounts_of_one_issuer() -> Vec<u8> {
    let mut whole = prost::Message::encode_to_vec(&proto::State {
        rules: 4,
        ..Default::default()
    });
    let accounts_field = canonical::descriptors()
        .get_message_by_name("virtax.cluster.State")
        .and_then(|state| state.get_field_by_name("accounts"))
        .expect("the state lists accounts")
        .number();
    for credential in [1u8, 2] {
        prost::encoding::message::encode(
            accounts_field,
            &proto::AcmeAccount {
                issuer: String::from("le"),
                directory: String::from("https://acme.example/directory"),
                credentials: vec![credential],
            },
            &mut whole,
        );
    }
    whole
}

/// How many records of `field` a state written whole lists.
fn records(whole: &[u8], field: &str) -> usize {
    use prost_reflect::{DynamicMessage, Value};
    let state = canonical::descriptors()
        .get_message_by_name("virtax.cluster.State")
        .expect("the state");
    let read = DynamicMessage::decode(state.clone(), whole).expect("the state reads");
    match read.get_field_by_name(field).as_deref() {
        Some(Value::List(rows)) => rows.len(),
        _ => 0,
    }
}

/// The one named difference at load between a build before any kind was
/// held as a table and a build with tables: a state listing two rows of one
/// key in a table kind. A build with tables refuses it, in these words; a
/// build before takes both rows in, and the next account set for that
/// issuer leaves one. Run at both builds (cluster/tests/same-state/fit).
#[test]
fn two_rows_of_one_key_are_refused_at_load_where_a_build_before_tables_took_them_in() {
    let whole = two_accounts_of_one_issuer();
    match adapter::taken_in(&whole) {
        Err(said) => {
            assert_eq!(
                said,
                "the state lists rows no table holds: accounts: two rows of key \"le\": the kind's key is not what tells its things apart",
                "a build with tables refuses it in its words"
            );
            println!("virtax-try: refused at load: {said}");
        }
        Ok(mut held) => {
            let kept = prost::Message::encode_to_vec(&adapter::whole(&held));
            assert_eq!(
                records(&kept, "accounts"),
                2,
                "a build before tables keeps both rows"
            );
            let outcome = adapter::apply(
                &mut held,
                proto::Change {
                    change: Some(proto::change::Change::AcmeAccount(proto::AcmeAccount {
                        issuer: String::from("le"),
                        directory: String::from("https://acme.example/directory"),
                        credentials: vec![3],
                    })),
                },
            );
            assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
            let after = prost::Message::encode_to_vec(&adapter::whole(&held));
            assert_eq!(
                records(&after, "accounts"),
                1,
                "the next account of that issuer takes out both and is put alone"
            );
            println!(
                "virtax-try: taken in with both rows; the next account of the issuer leaves one"
            );
        }
    }
}

/// From the fifth rules every zone's records stand in the order of their
/// keys after every change applied, whatever the change: apply skips the
/// write of a zone that would come out the same by this order alone, so
/// the agreement of two builds rests on it.
#[test]
fn from_the_fifth_rules_every_zone_s_records_stand_in_the_order_of_their_keys() {
    let key = |record: &proto::DnsRecord| {
        (
            record.name.clone(),
            record.kind,
            record.values.clone(),
            record.ttl,
            record.by,
        )
    };
    let mut zoned = 0;
    for rules in [5, 6] {
        for seed in SEEDS {
            let mut state = adapter::hold_whole(&generator::start(rules, seed));
            for (at, change) in generator::generated(seed, steps(seed), rules)
                .into_iter()
                .enumerate()
            {
                let _ = adapter::apply(&mut state, change);
                for zone in state.table::<virtax_cluster::state::Zones>().in_order() {
                    zoned += usize::from(zone.records.len() > 1);
                    assert!(
                        zone.records
                            .windows(2)
                            .all(|two| key(&two[0]) <= key(&two[1])),
                        "rules {rules} seed {seed} change {at}: zone {} out of key order",
                        zone.id
                    );
                }
            }
        }
    }
    assert!(zoned > 0, "the logs make zones of several records");
}

/// What the state keeps and the log holds is what reached.list names, and
/// nothing else, however deep: a message new to either fails here until it
/// is put on the list by hand. What the cluster's hosts say of a connected
/// network is never on it: the state keeps a network as a KeptNetwork,
/// whose extern is the Extern a caller sent; only an answer is a
/// virtax.machine.Network, with the read shape and its figures.
#[test]
fn the_state_and_the_log_reach_only_the_messages_on_their_list() {
    let pool = canonical::descriptors();
    let listed: std::collections::BTreeSet<&str> = include_str!("same_state/reached.list")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect();
    for never in [
        "virtax.machine.ExternSeen",
        "virtax.machine.EvpnSeen",
        "virtax.machine.Routes",
        "virtax.machine.Sessions",
        "virtax.machine.Network",
        "virtax.cluster.NetworkSeen",
        "virtax.cluster.NetworkFigures",
        "virtax.cluster.Usage",
        "google.protobuf.Any",
    ] {
        assert!(!listed.contains(never), "{never} is listed");
    }
    let mut met = std::collections::BTreeSet::new();
    for root in ["virtax.cluster.State", "virtax.cluster.Change"] {
        let mut stack = vec![pool.get_message_by_name(root).expect("the root")];
        while let Some(message) = stack.pop() {
            if !met.insert(message.full_name().to_owned()) {
                continue;
            }
            for field in message.fields() {
                if let prost_reflect::Kind::Message(inner) = field.kind() {
                    stack.push(inner);
                }
            }
        }
    }
    let unlisted: Vec<&String> = met
        .iter()
        .filter(|name| !listed.contains(name.as_str()))
        .collect();
    assert!(
        unlisted.is_empty(),
        "reached and not on same_state/reached.list: {unlisted:?}"
    );
    let gone: Vec<&&str> = listed.iter().filter(|name| !met.contains(**name)).collect();
    assert!(gone.is_empty(), "listed and no longer reached: {gone:?}");
    assert!(met.contains("virtax.machine.Extern"));
}
