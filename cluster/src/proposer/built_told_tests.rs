use super::*;
use crate::state::{Members, State};

const RULES: crate::proto::Applies = crate::proto::Applies { from: 5, to: 7 };

fn worker(name: &str, build: &str) -> crate::proto::Member {
    crate::proto::Member {
        node: Some(crate::proto::Learner {
            kind: Some(crate::proto::learner::Kind::Worker(crate::proto::Worker {
                name: String::from(name),
                at: String::from("10.0.0.9"),
            })),
        }),
        build: Some(String::from(build)),
        applies: Some(RULES),
        ..Default::default()
    }
}

fn rolling() -> State {
    let mut state = State::from(crate::proto::State {
        rules: 7,
        ..Default::default()
    });
    for (name, build) in [("w-1", "old"), ("w-2", "old")] {
        let Ok(_) = state.put::<Members>(worker(name, build));
    }
    state
}

#[test]
fn a_worker_back_on_another_build_is_told_with_its_rules_while_others_run_the_old_one() {
    let state = rolling();
    let told =
        built_told(&state, "w-2", "new", Some(RULES), None).expect("a build that changed is told");
    assert_eq!(
        (told.build.as_str(), told.applies),
        ("new", Some(RULES)),
        "its rules travel with it, though w-1 still runs the old build"
    );
    assert_eq!(
        built_told(&state, "w-1", "old", Some(RULES), None),
        None,
        "the same build and rules are not told again"
    );
    assert_eq!(
        built_told(&state, "w-9", "new", Some(RULES), None),
        None,
        "nor a node that is no member"
    );
}
