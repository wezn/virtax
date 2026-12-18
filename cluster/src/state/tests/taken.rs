//! The order things were taken in, kept beside them from the fifth rules:
//! the layer numbers a thing at its first put, keeps the number through a
//! put that replaces it, takes it out with the thing, and never counts
//! back.

use super::State;
use super::members::worker;
use crate::proto;
use crate::state::{Counters, Kind, Members, TakenOf as Taken};

fn at(rules: u32) -> State {
    State::from(proto::State {
        rules,
        ..Default::default()
    })
}

fn joined(state: &mut State, name: &str) {
    let Ok(_) = state.put::<Members>(worker(name));
}

fn left(state: &mut State, name: &str) {
    let _ = state.delete::<Members>(&name.to_owned());
}

fn taken(state: &State) -> Vec<String> {
    state
        .taken_order::<Members>()
        .map(<Members as Kind>::key)
        .collect()
}

fn numbers(state: &State) -> Vec<(u64, String)> {
    state
        .table::<Taken<Members>>()
        .in_order()
        .map(|row| (row.number, row.thing.clone()))
        .collect()
}

fn counter(state: &State) -> Option<u64> {
    state
        .table::<Counters>()
        .get(&String::from("members"))
        .map(|counter| counter.given)
}

#[test]
fn a_put_that_replaces_a_thing_keeps_its_number() {
    let mut state = at(5);
    for name in ["w2", "w1"] {
        joined(&mut state, name);
    }
    let mut again = worker("w2");
    again.build = Some(String::from("another build"));
    let Ok(Some(_)) = state.put::<Members>(again) else {
        panic!("w2 is replaced");
    };
    assert_eq!(numbers(&state), [(1, "w2".into()), (2, "w1".into())]);
    assert_eq!(counter(&state), Some(2));
    assert_eq!(taken(&state), ["w2", "w1"]);
}

#[test]
fn a_thing_taken_out_and_made_again_gets_a_new_number_and_stands_last() {
    let mut state = at(5);
    for name in ["w2", "w1", "w3"] {
        joined(&mut state, name);
    }
    left(&mut state, "w2");
    assert_eq!(numbers(&state), [(2, "w1".into()), (3, "w3".into())]);
    joined(&mut state, "w2");
    assert_eq!(
        numbers(&state),
        [(2, "w1".into()), (3, "w3".into()), (4, "w2".into())]
    );
    assert_eq!(taken(&state), ["w1", "w3", "w2"]);
}

#[test]
fn the_counter_never_goes_back_not_even_when_the_last_thing_goes() {
    let mut state = at(5);
    for name in ["w1", "w2"] {
        joined(&mut state, name);
    }
    left(&mut state, "w1");
    left(&mut state, "w2");
    assert!(numbers(&state).is_empty());
    assert_eq!(counter(&state), Some(2));
    joined(&mut state, "w1");
    assert_eq!(numbers(&state), [(3, "w1".into())]);
    assert_eq!(counter(&state), Some(3));
}

#[test]
fn a_state_read_back_at_the_fifth_rules_keeps_its_numbers() {
    let mut state = at(5);
    for name in ["w3", "w1", "w2"] {
        joined(&mut state, name);
    }
    left(&mut state, "w3");
    joined(&mut state, "w0");
    let again = State::decode(&state.encode()).expect("it reads back");
    assert!(again == state);
    assert_eq!(taken(&again), ["w1", "w2", "w0"]);
    assert_eq!(numbers(&again), numbers(&state));
    assert_eq!(counter(&again), Some(4));
}

/// Random joins, leaves and replacements against a plain list in arrival order: the order the members
/// are taken in is the list's after every step, and so are the numbers.
#[test]
fn the_order_kept_beside_is_a_list_in_arrival_order_whatever_the_writes() {
    let mut dice: u64 = 0x2545_f491_4f6c_dd1d;
    let mut roll = |below: u64| {
        dice ^= dice << 13;
        dice ^= dice >> 7;
        dice ^= dice << 17;
        dice % below
    };
    let mut wrong = 0;
    for run in 0..40 {
        let mut state = at(5);
        let mut model: Vec<String> = Vec::new();
        for step in 0..120 {
            let name = format!("w{}", roll(12));
            match roll(3) {
                0 => {
                    left(&mut state, &name);
                    model.retain(|there| *there != name);
                }
                1 => {
                    let mut member = worker(&name);
                    member.build = Some(format!("b{step}"));
                    let Ok(_) = state.put::<Members>(member);
                    if !model.contains(&name) {
                        model.push(name);
                    }
                }
                _ => {
                    joined(&mut state, &name);
                    if !model.contains(&name) {
                        model.push(name);
                    }
                }
            }
            if taken(&state) != model {
                wrong += 1;
                eprintln!(
                    "run {run}, step {step}: {:?} against {model:?}",
                    taken(&state)
                );
            }
            let numbers = numbers(&state);
            let things: Vec<String> = numbers.iter().map(|(_, thing)| thing.clone()).collect();
            let ascending = numbers.windows(2).all(|pair| pair[0].0 < pair[1].0);
            let counted = numbers
                .last()
                .is_none_or(|(last, _)| counter(&state).is_some_and(|given| given >= *last));
            if things != model || !ascending || !counted {
                wrong += 1;
                eprintln!("run {run}, step {step}: numbers {numbers:?} against {model:?}");
            }
        }
    }
    assert_eq!(wrong, 0);
}

/// Walks of an ordered kind whose order decides nothing, by file and the
/// function they are in, each with why: every other walk of an ordered kind
/// in control, and placement's tie-break, goes through
/// `State::taken_order` or `State::in_taken_order`. The apply's other
/// choices among equals of these kinds go by key from rules 5, as the
/// spec's rules-5 passage says, and are not read here.
const ORDER_FREE: &[(&str, &str, &str)] = &[
    (
        "control/bin/src/network.rs",
        "seen",
        "counts the sessions up and named over every worker's endpoint",
    ),
    (
        "control/bin/src/usage.rs",
        "next",
        "counts and sums the members and the machines, and puts the nodes in an order of their sizes alone",
    ),
    (
        "control/bin/src/cluster.rs",
        "totals",
        "sums the workers' processors and memory",
    ),
    (
        "control/bin/src/machines_held.rs",
        "change",
        "the tests' helper that changes the machine a test names by its place",
    ),
    (
        "control/bin/src/machines_held.rs",
        "change_each",
        "the tests' helper that changes every machine, each on its own",
    ),
    (
        "control/bin/src/issue.rs",
        "ingress_alive",
        "a set of the live ingress nodes",
    ),
    (
        "control/bin/src/health.rs",
        "check",
        "each member's health on its own",
    ),
    (
        "control/bin/src/world.rs",
        "watch",
        "the leader's look-ups of hosts and zones, each due on its own",
    ),
    (
        "control/bin/src/issue.rs",
        "obtain",
        "the leader's renewals of certificates, each on its own",
    ),
];

/// The type an ordered kind's field names: `members` is `Members`.
fn kind_of(field: &str) -> String {
    field
        .split('_')
        .map(|part| {
            let mut chars = part.chars();
            chars
                .next()
                .map(|first| first.to_ascii_uppercase().to_string() + chars.as_str())
                .unwrap_or_default()
        })
        .collect()
}

/// From rules 5 an ordered kind stands by key, so a list of control or a
/// tie-break of the apply that walks its table in order would answer or
/// choose by key: each walks `State::taken_order`, which is the order the
/// cluster took the things in at every rules, but the walks of
/// [`ORDER_FREE`].
#[test]
fn only_taken_order_walks_an_ordered_kind_for_an_answer_or_a_choice() {
    let workspace = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the workspace");
    let kinds: Vec<String> = crate::state::ORDERED
        .iter()
        .map(|field| kind_of(field))
        .collect();
    let mut walked = Vec::new();
    let mut allowed = vec![false; ORDER_FREE.len()];
    for file in super::sources(workspace) {
        let relative = file.strip_prefix(workspace).expect("under it");
        let shown = relative.display().to_string();
        let read = shown.starts_with("control/bin/src/") || shown == "cluster/src/apply/place.rs";
        if !read || shown.ends_with("_tests.rs") || shown.contains("/tests/") {
            continue;
        }
        let text = std::fs::read_to_string(&file).expect("read");
        let lines: Vec<&str> = text.lines().collect();
        let mut function = String::new();
        for (at, line) in lines.iter().enumerate() {
            if let Some((_, after)) = line.split_once("fn ") {
                function = after
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
            }
            let names_kind = kinds
                .iter()
                .any(|kind| line.contains(&format!("{kind}>()")) && line.contains("table::<"));
            if !names_kind {
                continue;
            }
            let statement: String = lines[at..lines.len().min(at + 3)].concat();
            if !(statement.contains(".in_order()") || statement.contains(".by_in_order")) {
                continue;
            }
            let around = lines[at.saturating_sub(3)..lines.len().min(at + 8)].concat();
            if around.contains("in_taken_order") {
                continue;
            }
            match ORDER_FREE
                .iter()
                .position(|(free, named, _)| *free == shown && *named == function)
            {
                Some(free) => allowed[free] = true,
                None => walked.push(format!("{shown}:{} in {function}", at + 1)),
            }
        }
    }
    assert!(
        walked.is_empty(),
        "walk these through State::taken_order, or say why their order decides nothing: {walked:#?}"
    );
    let gone: Vec<&str> = ORDER_FREE
        .iter()
        .zip(&allowed)
        .filter(|(_, seen)| !**seen)
        .map(|((_, function, _), _)| *function)
        .collect();
    assert!(
        gone.is_empty(),
        "these no longer walk an ordered kind: {gone:?}"
    );
}
