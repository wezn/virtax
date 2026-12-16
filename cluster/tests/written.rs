#[allow(
    dead_code,
    deprecated,
    reason = "the generated logs of the same_state harness, of which this uses the long ones"
)]
#[path = "same_state/generator.rs"]
mod generator;

#[path = "same_state/canonical.rs"]
mod canonical;

use std::collections::BTreeMap;

use prost::Message;
use prost_reflect::{DynamicMessage, MapKey, MessageDescriptor, Value};
use virtax_cluster::apply::{Outcome, apply_to};
use virtax_cluster::proto;
use virtax_cluster::state::{Cost, State, cost_of};
use virtax_machine::proto as model;

const SEEDS: [u64; 2] = [1, 9];
const STEPS: usize = 1_500;
const RULES: u32 = 5;
const FILLER_ROWS: usize = 8;
const LONGER_BY: usize = 40;
const FIRST_OF_EACH_KIND: usize = 1;
const EVERY: usize = 60;
const REWRITTEN_SLACK: u64 = 1_024;
const HANDED_SLACK: u64 = 2;
const SCALE: u64 = 6;

/// A change whose writes grow with the state by design, when `when` says
/// so of the state before and after it, and why.
struct ByDesign {
    kind: &'static str,
    when: fn(&State, &State) -> bool,
    why: &'static str,
}

const NAME_SERVERS: &str = "the cluster's own name servers changed (an ingress node's listeners came or went, which is rare): every zone's answer truly changes, and each zone keeps its name servers in its own row, so every zone row is written";

/// The changes that may write more as the state grows, each only in its
/// case. A change of one of these kinds outside its case is held to the
/// same bounds as any other.
const GROWS_BY_DESIGN: &[ByDesign] = &[
    ByDesign {
        kind: "hold_addresses",
        when: names_differ,
        why: NAME_SERVERS,
    },
    ByDesign {
        kind: "leave",
        when: names_differ,
        why: NAME_SERVERS,
    },
];

/// The names the listeners answer for, as the zones' name servers hold them.
fn listener_names(state: &State) -> std::collections::BTreeSet<String> {
    state
        .table::<virtax_cluster::state::Listeners>()
        .in_order()
        .filter_map(|listener| listener.dns.as_ref())
        .map(|dns| virtax_cluster::apply::dns_name(&dns.name))
        .filter(|name| !name.is_empty())
        .collect()
}

fn names_differ(before: &State, after: &State) -> bool {
    listener_names(before) != listener_names(after)
}

fn padded(value: &mut Value, mark: &str) {
    match value {
        Value::String(text) => text.push_str(mark),
        Value::Bytes(bytes) => {
            let mut marked = bytes.to_vec();
            marked.extend_from_slice(mark.as_bytes());
            *bytes = marked.into();
        }
        Value::Message(message) => {
            for (_, field) in message.fields_mut() {
                padded(field, mark);
            }
        }
        Value::List(items) => {
            for item in items {
                padded(item, mark);
            }
        }
        Value::Map(entries) => {
            *entries = std::mem::take(entries)
                .into_iter()
                .map(|(key, mut value)| {
                    padded(&mut value, mark);
                    let key = match key {
                        MapKey::String(text) => MapKey::String(text + mark),
                        other => other,
                    };
                    (key, value)
                })
                .collect();
        }
        _ => {}
    }
}

fn lengthened(message: &mut DynamicMessage) {
    for (_, field) in message.fields_mut() {
        match field {
            Value::List(items) => {
                let last = items.last().cloned();
                for item in items.iter_mut() {
                    if let Value::Message(inner) = item {
                        lengthened(inner);
                    }
                }
                if let Some(last) = last {
                    for n in 0..LONGER_BY {
                        let mut more = last.clone();
                        padded(&mut more, &format!("!~long{n:02}"));
                        items.push(more);
                    }
                }
            }
            Value::Message(inner) => lengthened(inner),
            _ => {}
        }
    }
}

/// `state` scaled: every kind gains filler rows that refer to nothing real,
/// and every list inside a row is made long.
fn scaled(described: &MessageDescriptor, state: &State) -> State {
    let mut whole = DynamicMessage::decode(described.clone(), state.encode().as_slice())
        .expect("the state reads as itself");
    for (descriptor, field) in whole.fields_mut() {
        if descriptor.name().ends_with("_taken") {
            continue;
        }
        match field {
            Value::List(rows) => {
                for row in rows.iter_mut() {
                    if let Value::Message(row) = row {
                        lengthened(row);
                    }
                }
                let some: Vec<Value> = rows.clone();
                for n in 0..FILLER_ROWS {
                    if let Some(row) = some.get(n % some.len().max(1)) {
                        let mut filler = row.clone();
                        padded(&mut filler, &format!("!pad{n}"));
                        rows.push(filler);
                    }
                }
            }
            Value::Map(entries) => {
                let some: Vec<(MapKey, Value)> = entries
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                for n in 0..FILLER_ROWS {
                    if let Some((key, value)) = some.get(n % some.len().max(1)) {
                        let mark = format!("!pad{n}");
                        let mut value = value.clone();
                        padded(&mut value, &mark);
                        if let MapKey::String(text) = key {
                            entries.insert(MapKey::String(format!("{text}{mark}")), value);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    let mut large = State::decode(&whole.encode_to_vec()).expect("the scaled state reads");
    let settled = apply_to(
        &mut large,
        proto::Change {
            change: Some(proto::change::Change::LeaderElected(proto::LeaderElected {
                node: String::from("ctl-0"),
            })),
        },
    );
    assert!(
        matches!(settled, Outcome::Done(_)),
        "a leader's election settles the scaled state"
    );
    large
}

fn kind_of(described: &MessageDescriptor, change: &proto::Change) -> String {
    let message = DynamicMessage::decode(described.clone(), change.encode_to_vec().as_slice())
        .expect("a change reads as itself");
    message
        .fields()
        .next()
        .map(|(field, _)| field.name().to_owned())
        .unwrap_or_default()
}

fn applied(state: &State, change: &proto::Change) -> (bool, Cost) {
    let mut state = state.clone();
    let _ = state.take_touched();
    let mut done = false;
    let cost = cost_of(|| {
        done = matches!(apply_to(&mut state, change.clone()), Outcome::Done(_));
    });
    (done, cost)
}

#[derive(Default)]
struct Seen {
    samples: usize,
    differed: usize,
    small: Cost,
    large: Cost,
}

fn most(one: Cost, other: Cost) -> Cost {
    Cost {
        read: one.read.max(other.read),
        written: one.written.max(other.written),
        walks: one.walks.max(other.walks),
        walked: one.walked.max(other.walked),
        bytes: one.bytes.max(other.bytes),
        rewritten: one.rewritten.max(other.rewritten),
        handed: one.handed.max(other.handed),
        handed_bytes: one.handed_bytes.max(other.handed_bytes),
    }
}

#[test]
fn no_change_writes_a_row_again_or_is_handed_more_rows_as_the_state_grows() {
    let pool = canonical::descriptors();
    let state_described = pool
        .get_message_by_name("virtax.cluster.State")
        .expect("the agreed state");
    let change_described = pool
        .get_message_by_name("virtax.cluster.Change")
        .expect("a change");
    let mut seen: BTreeMap<String, Seen> = BTreeMap::new();
    let mut grew = Vec::new();
    for seed in SEEDS {
        let steps = if seed == 9 { 0 } else { STEPS };
        let mut state = State::decode(&generator::start(RULES, seed)).expect("the start reads");
        let mut grown = state.clone();
        let mut partners = generator::generated_scaled(seed, steps, RULES, SCALE).into_iter();
        let mut of_kind: BTreeMap<String, usize> = BTreeMap::new();
        for (at, change) in generator::generated(seed, steps, RULES)
            .into_iter()
            .enumerate()
        {
            let partner = loop {
                match partners.next() {
                    Some((extra, true)) => {
                        let _ = apply_to(&mut grown, extra);
                    }
                    Some((partner, false)) => break partner,
                    None => panic!("the scaled log of seed {seed} ends before change {at}"),
                }
            };
            let kind = kind_of(&change_described, &change);
            assert_eq!(
                kind_of(&change_described, &partner),
                kind,
                "seed {seed}, change {at}: the scaled log makes the same kinds of change"
            );
            let count = of_kind.entry(kind.clone()).or_default();
            *count += 1;
            if *count <= FIRST_OF_EACH_KIND || at % EVERY == 0 {
                let large = scaled(&state_described, &grown);
                let (small_done, small) = applied(&state, &change);
                let (large_done, larger) = applied(&large, &partner);
                let entry = seen.entry(kind.clone()).or_default();
                if small_done != large_done {
                    entry.differed += 1;
                } else {
                    entry.samples += 1;
                    entry.small = most(entry.small, small);
                    entry.large = most(entry.large, larger);
                    if larger.rewritten > small.rewritten + REWRITTEN_SLACK
                        || larger.handed > small.handed + HANDED_SLACK
                    {
                        let mut after = large.clone();
                        let _ = apply_to(&mut after, partner.clone());
                        let line = format!(
                            "seed {seed}, change {at} ({kind}): small {small:?}, large {larger:?}"
                        );
                        match GROWS_BY_DESIGN
                            .iter()
                            .find(|design| design.kind == kind && (design.when)(&large, &after))
                        {
                            Some(design) => eprintln!("by design, {line}: {}", design.why),
                            None => grew.push(line),
                        }
                    }
                }
            }
            let _ = apply_to(&mut state, change);
            let _ = apply_to(&mut grown, partner);
        }
    }
    eprintln!(
        "{:<28} {:>7} {:>8} | {:>8} {:>8} | {:>7} {:>7} | {:>9} {:>9} | {:>9} {:>9}",
        "change",
        "samples",
        "differed",
        "written",
        "large",
        "handed",
        "large",
        "bytes",
        "large",
        "rewritten",
        "large"
    );
    for (kind, seen) in &seen {
        eprintln!(
            "{:<28} {:>7} {:>8} | {:>8} {:>8} | {:>7} {:>7} | {:>9} {:>9} | {:>9} {:>9}",
            kind,
            seen.samples,
            seen.differed,
            seen.small.written,
            seen.large.written,
            seen.small.handed,
            seen.large.handed,
            seen.small.bytes,
            seen.large.bytes,
            seen.small.rewritten,
            seen.large.rewritten
        );
    }
    assert!(
        seen.len() > 50,
        "the logs make most kinds of change: {}",
        seen.len()
    );
    assert!(
        grew.is_empty(),
        "changes that write a row again, or are handed more rows, by more as the state grows ({} of them): {grew:#?}",
        grew.len()
    );
}

/// A hold that leaves the listeners' names as they were gives no zone new
/// name servers, however many zones the state holds: the one case of
/// [`GROWS_BY_DESIGN`] for holds is a change of the names. A zone over a
/// listener's name may be written again; no other zone is.
#[test]
fn a_hold_that_leaves_the_names_as_they_were_writes_no_zone_but_its_own() {
    use virtax_cluster::state::{Table, Zones};
    let pool = canonical::descriptors();
    let state_described = pool
        .get_message_by_name("virtax.cluster.State")
        .expect("the agreed state");
    let seed = SEEDS[0];
    let mut state = State::decode(&generator::start(RULES, seed)).expect("the start reads");
    let mut checked = 0;
    for change in generator::generated(seed, STEPS, RULES) {
        let hold = match &change.change {
            Some(proto::change::Change::HoldAddresses(hold)) if hold.dns.is_some() => {
                Some(change.clone())
            }
            _ => None,
        };
        let _ = apply_to(&mut state, change);
        let Some(hold) = hold else {
            continue;
        };
        let large = scaled(&state_described, &state);
        let mut again = large.clone();
        assert!(
            matches!(apply_to(&mut again, hold), Outcome::Done(_)),
            "the same hold again is taken"
        );
        assert!(!names_differ(&large, &again), "the names are as they were");
        let names = listener_names(&again);
        let zones = Table::paired(large.table::<Zones>(), again.table::<Zones>());
        assert!(zones.gone.is_empty(), "no zone goes");
        for (key, before, after) in &zones.changed {
            let before = before.expect("no zone is made");
            assert_eq!(
                before.name_servers, after.name_servers,
                "zone {key}: the name servers are as they were"
            );
            assert!(
                names
                    .iter()
                    .any(|name| virtax_cluster::apply::under(name, &after.domain)),
                "zone {key}: only a zone over a listener's name is written"
            );
        }
        assert!(
            zones.changed.len() <= names.len(),
            "at most a zone a name of {} zones",
            large.table::<Zones>().len()
        );
        checked += 1;
    }
    assert!(checked > 0, "the log holds a hold that names its listener");
}
