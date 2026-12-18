//! A change that makes a row whose key the store cannot keep is refused as
//! it is applied from the sixth rules, and applied as it always was below.

use super::*;

fn at(rules: u32) -> State {
    State::from(proto::State {
        rules,
        ..Default::default()
    })
}

fn network(id: String) -> proto::Change {
    proto::Change {
        change: Some(Change::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id,
            made: None,
            described: None,
            range: None,
        })),
    }
}

fn too_long() -> proto::Change {
    network("n".repeat(crate::state::LONGEST_KEY))
}

#[test]
fn from_the_sixth_rules_a_change_whose_key_is_too_long_is_refused_and_changes_nothing() {
    let mut state = at(6);
    let before = state.clone();
    let noted = apply_noting(&mut state, too_long());
    let Outcome::Refused(refusal) = &noted.outcome else {
        panic!("refused: {:?}", noted.outcome);
    };
    assert_eq!(refusal.detail_type, "virtax.cluster.KeyTooLong");
    let said: proto::KeyTooLong = refusal.decode().expect("its detail");
    assert_eq!(
        said,
        proto::KeyTooLong {
            kind: String::from("networks"),
            length: crate::state::LONGEST_KEY as u64 + 2,
            most: crate::state::LONGEST_KEY as u64,
        }
    );
    assert!(state == before, "nothing changed");
    assert_eq!(noted.collected, Collected::Nothing);
    assert!(crate::state::unkeepable_key(&state, &noted.touched).is_none());

    let mut again = before.clone();
    let outcome = apply_again(&mut again, too_long(), noted.collected);
    assert_eq!(outcome, noted.outcome, "applied again, refused again");
    assert!(again == before);

    let next = apply_noting(&mut state, network(String::from("after")));
    assert!(
        matches!(next.outcome, Outcome::Done(_)),
        "{:?}",
        next.outcome
    );
    assert!(state != before, "the next change applies");
}

#[test]
fn below_the_sixth_rules_the_same_change_applies_as_it_always_did() {
    let mut state = at(5);
    let noted = apply_noting(&mut state, too_long());
    let mut by_rules_5 = at(5);
    let outcome = applied_noting(&mut by_rules_5, too_long()).outcome;
    assert!(
        matches!(noted.outcome, Outcome::Done(_)),
        "{:?}",
        noted.outcome
    );
    assert_eq!(noted.outcome, outcome, "the same outcome");
    assert!(state == by_rules_5, "the same state");
    assert!(
        crate::state::unkeepable_key(&state, &noted.touched).is_some(),
        "the row is made, as today"
    );
}

#[test]
fn from_the_sixth_rules_a_long_change_whose_keys_fit_is_applied_as_it_always_was() {
    let mut state = at(6);
    let mut long = network(String::from("long"));
    if let Some(Change::CreateNetwork(create)) = &mut long.change {
        create.described = Some(virtax_machine::proto::Described {
            name: Some("n".repeat(crate::state::LONGEST_KEY)),
            labels: None,
            tags: None,
        });
    }
    assert!(keys_looked_at(&state, &long));
    let mut unlooked = state.clone();
    let noted = apply_noting(&mut state, long.clone());
    assert_eq!(noted.outcome, applied_noting(&mut unlooked, long).outcome);
    assert!(
        state == unlooked,
        "as it is applied when no key is looked at"
    );
}

#[test]
fn a_refused_change_first_after_a_state_taken_in_whole_keeps_its_marks() {
    let bytes = at(6).encode();
    let mut state = State::decode(&bytes).expect("it reads");
    let marks = State::decode(&bytes).expect("it reads").take_touched();
    assert!(!marks.is_empty(), "a state taken in whole marks its kinds");
    let noted = apply_noting(&mut state, too_long());
    assert!(matches!(noted.outcome, Outcome::Refused(_)));
    assert_eq!(format!("{:?}", noted.touched), format!("{marks:?}"));
}
