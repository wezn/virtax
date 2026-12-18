use super::*;
use crate::state::members::{edit_member, with_members};
use crate::state::{ControlApplied, ControlApplies, ControlBuild, ControlBuilds, State};

fn member(name: &str, applies: Option<(u32, u32)>, alive: bool) -> proto::Member {
    let mut member = proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Worker(proto::Worker {
                name: String::from(name),
                ..Default::default()
            })),
        }),
        applies: applies.map(|(from, to)| Applies { from, to }),
        ..Default::default()
    };
    member.set_health(match alive {
        true => proto::Health::Alive,
        false => proto::Health::Dead,
    });
    member
}

/// What a leader raises a cluster at rules 5 to when every node applies
/// `newest`: those rules, never past what this build applies, and none
/// when that is no newer than 5.
fn capped(newest: u32) -> Option<u32> {
    Some(newest.min(crate::APPLIES.to)).filter(|to| *to > 5)
}

fn cluster(control: (u32, u32), members: Vec<proto::Member>) -> State {
    let mut state = with_members(
        proto::State {
            rules: 5,
            ..Default::default()
        },
        members,
    );
    let _ = state.put::<ControlApplies>(ControlApplied::new(
        String::from("ctl-0"),
        Applies {
            from: control.0,
            to: control.1,
        },
    ));
    let _ = state.put::<ControlBuilds>(ControlBuild::new(String::from("ctl-0"), String::from("b")));
    state
}

#[test]
fn a_cluster_whose_nodes_all_apply_the_agreed_rules_alone_has_nothing_to_raise() {
    let state = cluster((5, 5), vec![member("w1", Some((5, 5)), true)]);
    assert_eq!(crate::rules_of(&state), 5);
    assert_eq!(raise(&state, &[String::from("ctl-0")]), None);
    assert_eq!(raisable(&state, &[String::from("ctl-0")]), None);
}

#[test]
fn when_every_node_applies_newer_rules_they_can_be_raised_to_the_newest_all_apply() {
    let state = cluster(
        (5, 7),
        vec![
            member("w1", Some((5, 6)), true),
            member("w2", Some((6, 7)), true),
        ],
    );
    assert_eq!(
        raisable(&state, &[String::from("ctl-0")]),
        capped(6),
        "to the newest rules every node applies, never past the rules this build applies"
    );
    assert!(all_can(&state, 6), "every node can apply rules 6");
    let raise = raise(&state, &[String::from("ctl-0")]).expect("a raise to 7 waits");
    assert_eq!(raise.to, 7);
    assert_eq!(
        raise.waits_for,
        [Waiting {
            node: String::from("w1"),
            applies: Some(Applies { from: 5, to: 6 })
        }]
    );
}

#[test]
fn a_member_that_is_down_holds_the_raise_back_and_shows_nothing_it_applies() {
    let state = cluster(
        (5, 6),
        vec![
            member("w1", Some((5, 6)), true),
            member("w2", Some((5, 6)), false),
        ],
    );
    assert_eq!(raisable(&state, &[String::from("ctl-0")]), None);
    assert_eq!(
        raise(&state, &[String::from("ctl-0")]).map(|raise| raise.waits_for),
        Some(vec![Waiting {
            node: String::from("w2"),
            applies: None
        }])
    );
}

#[test]
fn a_control_node_that_has_not_said_holds_the_raise_back() {
    let mut state = cluster((5, 6), vec![member("w1", Some((5, 6)), true)]);
    state.delete::<ControlApplies>(&String::from("ctl-0"));
    assert_eq!(raisable(&state, &[String::from("ctl-0")]), None);
}

#[test]
fn rules_already_agreed_are_not_raised_to_again() {
    let mut state = cluster((5, 6), vec![member("w1", Some((5, 6)), true)]);
    state.set_rules(6);
    assert_eq!(raisable(&state, &[String::from("ctl-0")]), None);
    assert_eq!(raise(&state, &[String::from("ctl-0")]), None);
}

#[test]
fn a_node_that_no_longer_applies_the_older_rules_still_counts_for_the_newer() {
    let state = cluster((6, 7), vec![member("w1", Some((5, 7)), true)]);
    assert_eq!(
        raisable(&state, &[String::from("ctl-0")]),
        capped(7),
        "to the newest rules every node applies, never past the rules this build applies"
    );
    assert!(all_can(&state, 7), "every node can apply rules 7");
}

#[test]
fn the_leader_and_the_apply_judge_a_raise_by_the_same_nodes() {
    let mut state = cluster(
        (5, 6),
        vec![
            member("w1", Some((5, 6)), true),
            member("w2", Some((5, 6)), false),
        ],
    );
    assert_eq!(
        raisable(&state, &[String::from("ctl-0")]),
        None,
        "a member that is down holds it back for the leader"
    );
    assert!(
        !all_can(&state, 6),
        "and for every node that applies the raise"
    );
    edit_member(&mut state, 1, |member| {
        member.set_health(proto::Health::Alive)
    });
    assert_eq!(
        raisable(&state, &[String::from("ctl-0")]),
        capped(6),
        "to the newest rules every node applies, never past the rules this build applies"
    );
    assert!(all_can(&state, 6), "every node can apply rules 6");
    assert!(all_can(&state, 6));
    let _ = state.put::<ControlBuilds>(ControlBuild::new(
        String::from("ctl-1"),
        String::from("old"),
    ));
    assert_eq!(
        raisable(&state, &[String::from("ctl-0")]),
        None,
        "a control node that said its build and not what it applies"
    );
    assert!(!all_can(&state, 6));
}

#[test]
fn the_leader_raises_past_no_configured_control_node_that_has_not_said_its_build() {
    let mut state = cluster((5, 6), vec![member("w1", Some((5, 6)), true)]);
    state.delete::<ControlBuilds>(&String::from("ctl-0"));
    state.delete::<ControlApplies>(&String::from("ctl-0"));
    assert!(all_can(&state, 6), "the state alone knows no control node");
    assert_eq!(
        raisable(&state, &[String::from("ctl-0")]),
        None,
        "the leader holds back for the control node the configuration names"
    );
    assert_eq!(
        raise(&state, &[String::from("ctl-0")]).map(|raise| raise.waits_for),
        Some(vec![Waiting {
            node: String::from("ctl-0"),
            applies: None
        }])
    );
}

#[test]
fn a_raise_waits_for_control_builds_by_name_then_members_as_listed_then_unsaid_controls_as_configured()
 {
    let mut state = cluster(
        (5, 5),
        vec![
            member("w2", Some((5, 5)), true),
            member("w0", Some((5, 6)), true),
            member("w1", Some((5, 5)), true),
        ],
    );
    state.set_rules(5);
    for node in ["ctl-2", "ctl-1"] {
        let _ =
            state.put::<ControlBuilds>(ControlBuild::new(String::from(node), String::from("b")));
    }
    let _ = state.put::<ControlApplies>(ControlApplied::new(
        String::from("ctl-1"),
        Applies { from: 5, to: 5 },
    ));
    let controls = ["ctl-0", "ctl-9", "ctl-3"].map(String::from);
    let raise = raise(&state, &controls).expect("a raise to 6 waits");
    assert_eq!(raise.to, 6);
    assert_eq!(
        raise
            .waits_for
            .iter()
            .map(|waiting| waiting.node.as_str())
            .collect::<Vec<_>>(),
        ["ctl-0", "ctl-1", "ctl-2", "w1", "w2", "ctl-9", "ctl-3"],
        "the control builds in key order, the members in key order, the controls not said in the configuration's order"
    );
}

#[test]
fn a_raise_waits_for_the_same_nodes_in_the_same_order_however_the_control_builds_were_written() {
    let members = || {
        vec![
            member("w2", Some((5, 5)), true),
            member("w0", Some((5, 6)), true),
            member("w1", Some((5, 5)), true),
        ]
    };
    let written = |order: [&str; 3]| {
        let mut state = cluster((5, 5), members());
        state.set_rules(5);
        for node in order {
            let _ = state
                .put::<ControlBuilds>(ControlBuild::new(String::from(node), String::from("b")));
            let _ = state.put::<ControlApplies>(ControlApplied::new(
                String::from(node),
                Applies { from: 5, to: 5 },
            ));
        }
        state
    };
    let controls = ["ctl-0", "ctl-9", "ctl-3"].map(String::from);
    let one = raise(&written(["ctl-2", "ctl-1", "ctl-5"]), &controls).expect("a raise waits");
    let two = raise(&written(["ctl-5", "ctl-2", "ctl-1"]), &controls).expect("a raise waits");
    assert_eq!(one, two, "the same nodes, in the same order");
    assert_eq!(
        one.waits_for
            .iter()
            .map(|waiting| waiting.node.as_str())
            .collect::<Vec<_>>(),
        [
            "ctl-0", "ctl-1", "ctl-2", "ctl-5", "w1", "w2", "ctl-9", "ctl-3"
        ]
    );
}
