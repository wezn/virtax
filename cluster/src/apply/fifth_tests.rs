//! What the fifth rules decide by a machine's own disks and by key where
//! the order the volumes were listed in decided below them.

use super::*;
use crate::proto::chain_layer::Is;

fn volume(name: &str, open: Option<&str>, held: Option<&str>) -> proto::Volume {
    proto::Volume {
        name: String::from(name),
        chain: vec![proto::ChainLayer {
            layer: String::from("shared"),
            is: Is::Frozen as i32,
        }],
        open: open.map(String::from),
        held: held.map(String::from),
        ..Default::default()
    }
}

fn at(rules: u32, volumes: Vec<proto::Volume>) -> State {
    crate::apply::state_of(
        State::from(proto::State {
            rules,
            ..Default::default()
        }),
        volumes,
        Vec::new(),
    )
}

/// A machine whose boot disk d-b is open on w2 and whose other disk d-a is
/// open on w1 and held by w3, the volumes listed d-a then d-b: from the
/// fifth rules the boot disk decides.
#[test]
fn where_a_machine_goes_is_said_by_its_boot_disk_first_from_the_fifth_rules() {
    let volumes = || {
        vec![
            volume("d-a", Some("w1"), Some("w3")),
            volume("d-b", Some("w2"), Some("w2")),
        ]
    };
    let disks = ["d-b", "d-a"];
    let fifth = at(5, volumes());
    assert_eq!(place::where_open(&fifth, disks).as_deref(), Some("w2"));
    assert_eq!(
        place::where_held(&fifth, disks),
        Some((String::from("d-b"), String::from("w2")))
    );
}

fn empty_refused(mut state: State) -> String {
    let outcome = apply_to(
        &mut state,
        proto::Change {
            change: Some(Change::Reported(proto::Reported {
                reported: Some(proto::reported::Reported::Empty(String::from("shared"))),
                ..Default::default()
            })),
        },
    );
    let Outcome::Refused(refusal) = outcome else {
        panic!("refused: {outcome:?}");
    };
    proto::Malformed::decode(refusal.detail.as_slice())
        .expect("a malformed report")
        .what
}

/// Two disks stand on the layer an empty report names, d-b held by w1
/// listed before d-a open on w2: the first by key decides the refusal.
#[test]
fn an_empty_layer_is_refused_for_the_first_of_its_disks_by_key_at_the_fourth_rules_and_the_fifth() {
    let volumes = || {
        vec![
            volume("d-b", None, Some("w1")),
            volume("d-a", Some("w2"), None),
        ]
    };
    assert_eq!(
        empty_refused(at(5, volumes())),
        "a layer that no open volume has"
    );
}

/// A disk whose frozen layer `f-1` nothing was written to, held by w1 and
/// open nowhere, under its live layer: w1 lets it go.
fn let_go(rules: u32) -> State {
    let mut state = at(
        rules,
        vec![proto::Volume {
            name: String::from("d-a"),
            chain: vec![
                proto::ChainLayer {
                    layer: String::from("f-1"),
                    is: Is::Frozen as i32,
                },
                proto::ChainLayer {
                    layer: String::from("d-a-live"),
                    is: Is::Live as i32,
                },
            ],
            held: Some(String::from("w1")),
            ..Default::default()
        }],
    );
    let outcome = apply_to(
        &mut state,
        proto::Change {
            change: Some(Change::Reported(proto::Reported {
                reported: Some(proto::reported::Reported::Dropped(
                    proto::reported::Dropped {
                        node: String::from("w1"),
                        volumes: vec![String::from("d-a")],
                    },
                )),
                ..Default::default()
            })),
        },
    );
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    state
}

/// From the fifth rules a frozen layer nothing was written to is recorded
/// empty and whole when its disk is let go.
#[test]
fn a_frozen_layer_never_written_is_recorded_empty_and_whole_when_its_disk_is_let_go() {
    let whole = |state: &State| whole_layer(state, &disk_layer("f-1"));
    let fifth = let_go(5);
    assert!(whole(&fifth), "from them the layer is whole");
    assert!(
        !whole_layer(&fifth, &disk_layer("d-a-live")),
        "the live layer is not frozen and is left as it is"
    );
}

/// A frozen layer another disk still has open is not recorded when one of
/// the disks standing on it is let go.
#[test]
fn a_frozen_layer_another_disk_has_open_is_not_recorded_when_one_is_let_go() {
    let mut state = let_go(5);
    let Ok(_) = state.put::<Volumes>(proto::Volume {
        name: String::from("d-b"),
        chain: vec![proto::ChainLayer {
            layer: String::from("f-2"),
            is: Is::Frozen as i32,
        }],
        open: Some(String::from("w2")),
        ..Default::default()
    });
    edit_volume(&mut state, "d-a", |volume| {
        volume.chain.insert(
            0,
            proto::ChainLayer {
                layer: String::from("f-2"),
                is: Is::Frozen as i32,
            },
        );
        volume.held = Some(String::from("w1"));
    });
    let outcome = apply_to(
        &mut state,
        proto::Change {
            change: Some(Change::Reported(proto::Reported {
                reported: Some(proto::reported::Reported::Dropped(
                    proto::reported::Dropped {
                        node: String::from("w1"),
                        volumes: vec![String::from("d-a")],
                    },
                )),
                ..Default::default()
            })),
        },
    );
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    assert!(!whole_layer(&state, &disk_layer("f-2")), "d-b has it open");
}

/// A range that overlaps two networks' ranges, the networks made net_z
/// then net_a: from the fifth rules the refusal names the first by key.
#[test]
fn a_range_taken_by_several_networks_names_the_first_by_key_from_the_fifth_rules() {
    let network = |id: &str, range: &str| proto::KeptNetwork {
        id: String::from(id),
        range: Some(String::from(range)),
        ..Default::default()
    };
    let named = |rules: u32| -> Option<String> {
        let mut state = State::from(proto::State {
            rules,
            ..Default::default()
        });
        for made in [
            network("net_z", "10.0.0.0/16"),
            network("net_a", "10.0.0.0/24"),
        ] {
            let Ok(_) = state.put::<crate::state::Networks>(made);
        }
        range_free(&state, "10.0.0.0/20", fabric::Scope::Cluster)
            .err()
            .and_then(|refusal| refusal.decode::<model::RangeTaken>().ok())
            .and_then(|taken| taken.network)
    };
    assert_eq!(named(5).as_deref(), Some("net_a"));
}

/// Two workers with the same room, w9 joined before w1: from the fifth
/// rules the members stand by key, and a tie in placement still goes to
/// the one that joined first, by the order kept beside them.
#[test]
fn a_tie_in_placement_goes_to_the_worker_that_joined_first_from_the_fifth_rules() {
    let worker = |name: &str| proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Worker(proto::Worker {
                name: String::from(name),
                at: format!("10.0.0.{}", name.len()),
            })),
        }),
        membership: proto::Membership::Serving as i32,
        health: proto::Health::Alive as i32,
        ..Default::default()
    };
    let need = place::Need {
        cpus: 1,
        memory: 1 << 30,
        reach: place::Reach::Anywhere,
    };
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    for name in ["w9", "w1"] {
        let Ok(_) = state.put::<crate::state::Members>(worker(name));
    }
    assert_eq!(place::pick(&state, need, None).ok().as_deref(), Some("w9"));
}
