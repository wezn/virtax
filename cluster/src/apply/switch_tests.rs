#![allow(deprecated, reason = "tests build and read agreed states whole")]
use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done(outcome: Outcome) -> Answer {
    match outcome {
        Outcome::Done(answer) => answer,
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn report(by: &str, sequence: u64, reported: Reported) -> proto::Change {
    change(Change::Reported(proto::Reported {
        reported: Some(reported),
        by: String::from(by),
        incarnation: 1,
        sequence,
        made_of: None,
    }))
}

fn place(at: u64) -> proto::Segment {
    proto::Segment {
        on: String::from("pool"),
        at,
        r#use: None,
    }
}

const LIVE: &str = "d1-live";

/// A machine running on w1 with its disk d1, two places granted to the
/// disk's live layer by w1 (its reports 1 and 2), moving to w2.
fn moving() -> State {
    let mut state = State::default();
    for (name, at) in [("w1", "10.0.0.1"), ("w2", "10.0.0.2")] {
        done(apply(
            &mut state,
            change(Change::Join(proto::JoinNode {
                name: String::from(name),
                at: String::from(at),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
            })),
        ));
        done(apply(
            &mut state,
            change(Change::Health(proto::FoundHealth {
                node: String::from(name),
                found: proto::Found::Alive as i32,
            })),
        ));
    }
    done(apply(
        &mut state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: String::from("n1"),
            made: None,
            described: None,
            range: None,
        })),
    ));
    done(apply(
        &mut state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from("d1"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from(LIVE),
            base: String::from("d1-base"),
        })),
    ));
    done(apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: String::from("d1"),
                size: 0,
                says: None,
            })),
            ..Default::default()
        })),
    ));
    done(apply(
        &mut state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from("m1"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk: String::from("d1"),
                    size: Some(model::Size {
                        cpus: 2,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("n1"),
                    address: String::from("10.1.0.2"),
                    ..Default::default()
                })),
            }],
            on: String::from("w1"),
        })),
    ));
    done(apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: Phase::Running as i32,
                on: String::from("w1"),
            })),
            ..Default::default()
        })),
    ));
    for (sequence, at) in [(1, 7), (2, 9)] {
        done(apply(
            &mut state,
            report(
                "w1",
                sequence,
                Reported::Granted(proto::reported::Granted {
                    runs: Vec::new(),
                    granted: Some(place(at)),
                    to: Some(disk_layer(LIVE)),
                    by: String::from("w1"),
                    also: Vec::new(),
                }),
            ),
        ));
    }
    done(apply(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            held_still_at_most: None,
            draining: String::new(),
        })),
    ));
    state
}

fn switch(held: &[u64]) -> proto::Switch {
    proto::Switch {
        machine: String::from("m1"),
        from: String::from("w1"),
        to: String::from("w2"),
        volumes: vec![proto::switch::Volume {
            volume: String::from("d1"),
            live: String::from(LIVE),
            end: 4096,
            sequence: 12,
            held: held.iter().map(|at| place(*at)).collect(),
        }],
        incarnation: 1,
        sequence: 2,
    }
}

fn holders(state: &State) -> Vec<(u64, String)> {
    state
        .segments()
        .iter()
        .filter_map(|segment| match &segment.r#use {
            Some(proto::segment::Use::Held(held)) => Some((segment.at, held.by.clone())),
            _ => None,
        })
        .collect()
}

#[test]
fn a_switch_as_expected_places_the_machine_on_the_worker_it_moves_to_with_its_volumes_and_their_places()
 {
    let mut state = moving();
    assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w1"));
    let answer = done(apply_to(
        &mut state,
        change(Change::Switch(switch(&[7, 9]))),
    ));
    let placed: proto::Placed = answer.decode().unwrap();
    assert_eq!(placed.on.as_deref(), Some("w2"));
    assert_eq!(placed.moving, None);
    let machine = &held::machine(&state, 0);
    assert_eq!(
        (
            machine.on.as_deref(),
            machine.moving.as_deref(),
            machine.phase()
        ),
        (Some("w2"), None, Phase::Running)
    );
    let volume = crate::apply::listed_volumes(&state)[0];
    assert_eq!(
        (volume.open.as_deref(), volume.held.as_deref()),
        (Some("w2"), Some("w2"))
    );
    assert_eq!(
        volume.left,
        Some(proto::LiveLeft {
            layer: String::from(LIVE),
            end: 4096,
            sequence: 12,
        })
    );
    assert_eq!(
        holders(&state),
        [(7, String::from("w2")), (9, String::from("w2"))]
    );
    assert!(
        state
            .table::<crate::state::Regions>()
            .in_order()
            .all(|row| row.region.machine != "m1")
    );
}

#[test]
fn a_switch_the_state_is_not_as_expected_for_is_refused_and_changes_nothing() {
    let base = moving();
    let mut cases: Vec<(&str, State, proto::Switch)> = vec![
        ("a place it does not name", base.clone(), switch(&[7])),
        ("a place not held", base.clone(), switch(&[7, 9, 11])),
        (
            "a report not applied yet",
            base.clone(),
            proto::Switch {
                sequence: 3,
                ..switch(&[7, 9])
            },
        ),
        (
            "another worker it leaves",
            base.clone(),
            proto::Switch {
                from: String::from("w2"),
                to: String::from("w1"),
                ..switch(&[7, 9])
            },
        ),
        (
            "a volume twice",
            base.clone(),
            proto::Switch {
                volumes: [switch(&[7, 9]).volumes, switch(&[7, 9]).volumes].concat(),
                ..switch(&[7, 9])
            },
        ),
        (
            "no volume",
            base.clone(),
            proto::Switch {
                volumes: Vec::new(),
                ..switch(&[7, 9])
            },
        ),
    ];
    let mut frozen = base.clone();
    done(apply(
        &mut frozen,
        report(
            "w1",
            3,
            Reported::Frozen(proto::reported::Frozen {
                frozen: String::from("d1"),
                live: String::from("d1-next"),
            }),
        ),
    ));
    cases.push(("a live layer frozen since", frozen, switch(&[7, 9])));
    let mut excluded = base.clone();
    done(apply(
        &mut excluded,
        change(Change::Exclude(proto::ExcludeNode {
            node: String::from("w2"),
        })),
    ));
    cases.push(("a worker that takes no machines", excluded, switch(&[7, 9])));
    let mut not_moving = base.clone();
    held::change(&mut not_moving, 0, |machine| machine.moving = None);
    cases.push(("a machine not moving", not_moving, switch(&[7, 9])));
    for (case, start, told) in cases {
        let mut state = start.clone();
        let outcome = apply(&mut state, change(Change::Switch(told)));
        assert!(
            matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.cluster.NotSwitched"),
            "{case}: {outcome:?}"
        );
        assert!(state == start, "{case}: a refused switch changes nothing");
    }
}

#[test]
fn a_switch_that_arrives_after_its_move_was_called_off_is_refused_and_changes_nothing() {
    let mut state = moving();
    done(apply(
        &mut state,
        report(
            "w1",
            3,
            Reported::Stayed(proto::reported::Stayed {
                machine: String::from("m1"),
                why: String::from("the switch was refused: it runs on here"),
                doing: proto::Doing::Move as i32,
                ..Default::default()
            }),
        ),
    ));
    assert_eq!(held::machine(&state, 0).moving, None);
    let before = state.clone();
    let mut late = switch(&[7, 9]);
    late.incarnation = 0;
    late.sequence = 0;
    for proposed in [switch(&[7, 9]), late] {
        let outcome = apply(&mut state, change(Change::Switch(proposed)));
        let Outcome::Refused(refusal) = outcome else {
            panic!("a switch after its move was called off is agreed: {outcome:?}");
        };
        let not = proto::NotSwitched::decode(refusal.detail.as_slice()).unwrap();
        assert_eq!(not.why, "the machine is not moving to that worker");
        assert!(state == before, "a refused switch changed the state");
    }
    assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w1"));
}

#[test]
fn a_call_off_that_reaches_the_cluster_after_the_switch_was_agreed_is_refused_and_changes_nothing()
{
    let mut state = moving();
    done(apply(&mut state, change(Change::Switch(switch(&[7, 9])))));
    let switched = state.clone();
    let outcome = apply(
        &mut state,
        report(
            "w1",
            3,
            Reported::Stayed(proto::reported::Stayed {
                machine: String::from("m1"),
                why: String::from("the cluster refused its switch"),
                doing: proto::Doing::Move as i32,
                ..Default::default()
            }),
        ),
    );
    let Outcome::Refused(refusal) = outcome else {
        panic!("a late call-off from the worker the machine left is agreed: {outcome:?}");
    };
    assert_eq!(refusal.detail_type, "virtax.cluster.NotItsWorker");
    let mut without_reports = state.clone();
    crate::state::images::reported_as(&mut without_reports, &switched);
    assert!(
        without_reports == switched,
        "the machine that moved keeps its record: no call-off is written on it"
    );
    assert_eq!(held::machine(&state, 0).called_off, None);
    assert!(!state.table::<CallsOff>().get(&String::from("m1")).is_some());
}

#[test]
fn a_switch_whose_worker_has_reported_since_is_refused_under_the_second_rules_only() {
    let since = |rules: u32| {
        let mut state = moving();
        state.set_rules(rules);
        done(apply(
            &mut state,
            report(
                "w1",
                3,
                Reported::Waiting(proto::reported::Waiting {
                    machine: String::from("m1"),
                    why: Some(String::from("it waits")),
                }),
            ),
        ));
        let before = state.clone();
        let outcome = apply(&mut state, change(Change::Switch(switch(&[7, 9]))));
        (state, before, outcome)
    };
    let (second, before, outcome) = since(5);
    let Outcome::Refused(refusal) = outcome else {
        panic!("the second rules take a switch its worker has reported since: {outcome:?}");
    };
    let not = proto::NotSwitched::decode(refusal.detail.as_slice()).unwrap();
    assert_eq!(
        not.why,
        "the worker it leaves has reported since it proposed the switch"
    );
    assert!(second == before);
}

fn back() -> proto::Change {
    change(Change::BringBack(proto::BringBack {
        machine: String::from("m1"),
        ..Default::default()
    }))
}

fn switched(rules: u32) -> State {
    let mut state = moving();
    state.set_rules(rules);
    done(apply(&mut state, change(Change::Switch(switch(&[7, 9])))));
    state
}

#[test]
fn a_switched_machine_is_arriving_under_the_second_rules_only() {
    assert_eq!(
        held::machine(&switched(5), 0).arriving,
        Some(proto::Arriving {
            from: String::from("w1")
        })
    );
}

fn back_naming(from: &str, to: &str) -> proto::Change {
    change(Change::BringBack(proto::BringBack {
        machine: String::from("m1"),
        from: String::from(from),
        to: String::from(to),
    }))
}

#[test]
fn from_the_fifth_rules_a_bring_back_is_refused_unless_it_names_the_arrival() {
    for (from, to) in [
        ("", ""),
        ("w2", "w1"),
        ("w1", "w1"),
        ("w9", "w2"),
        ("w1", "w9"),
    ] {
        let mut state = switched(5);
        let before = state.clone();
        let outcome = apply(&mut state, back_naming(from, to));
        let Outcome::Refused(refusal) = outcome else {
            panic!("a bring-back naming {from} to {to} goes through: {outcome:?}");
        };
        let not = proto::NotArriving::decode(refusal.detail.as_slice()).unwrap();
        assert_eq!(not.machine, "m1");
        assert!(state == before, "{from} to {to}: nothing changes");
    }
    let mut state = switched(5);
    let placed: proto::Placed = done(apply(&mut state, back_naming("w1", "w2")))
        .decode()
        .unwrap();
    assert_eq!(placed.on.as_deref(), Some("w1"), "the arrival it names");
}

#[test]
fn an_arriving_machine_brought_back_is_on_the_worker_it_came_from_with_its_disks_and_places() {
    let mut state = switched(5);
    let placed: proto::Placed = done(apply(&mut state, back_naming("w1", "w2")))
        .decode()
        .unwrap();
    assert_eq!(placed.on.as_deref(), Some("w1"));
    let machine = &held::machine(&state, 0);
    assert_eq!(
        (
            machine.on.as_deref(),
            machine.arriving.clone(),
            machine.moving.clone()
        ),
        (Some("w1"), None, None)
    );
    let volume = crate::apply::listed_volumes(&state)[0];
    assert_eq!(
        (
            volume.open.as_deref(),
            volume.held.as_deref(),
            volume.left.clone()
        ),
        (Some("w1"), Some("w1"), None)
    );
    assert_eq!(
        holders(&state),
        [(7, String::from("w1")), (9, String::from("w1"))]
    );
}

#[test]
fn bringing_back_is_refused_under_the_first_rules_and_once_the_machine_runs_on_its_destination() {
    let mut second = switched(5);
    done(apply(
        &mut second,
        report(
            "w2",
            1,
            Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: Phase::Running as i32,
                on: String::from("w2"),
            }),
        ),
    ));
    assert_eq!(
        held::machine(&second, 0).arriving,
        None,
        "the destination's first run ends arriving"
    );
    let before = second.clone();
    let outcome = apply(&mut second, back());
    assert!(
        matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.cluster.RunsThere"),
        "{outcome:?}"
    );
    assert!(second == before);
}

#[test]
fn a_hibernation_of_an_arriving_machine_waits_and_a_back_brings_it_to_the_source_still_wanted_hibernated()
 {
    let mut state = switched(5);
    done(apply(
        &mut state,
        change(Change::HibernateMachine(proto::HibernateMachine {
            machine: String::from("m1"),
        })),
    ));
    assert_eq!(held::machine(&state, 0).wanted(), Phase::Hibernated);
    assert!(
        held::machine(&state, 0).arriving.is_some(),
        "a hibernation never ends arriving by itself"
    );
    done(apply(&mut state, back_naming("w1", "w2")));
    let machine = &held::machine(&state, 0);
    assert_eq!(
        machine.on.as_deref(),
        Some("w1"),
        "on the source, which alone holds its memory"
    );
    assert_eq!(
        machine.wanted(),
        Phase::Hibernated,
        "and still wanted hibernated, to be hibernated there"
    );
    assert_eq!(machine.arriving, None);
}

#[test]
fn a_stop_ends_arriving_and_a_start_afterwards_is_not_brought_back() {
    let mut state = switched(5);
    done(apply(
        &mut state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            ..Default::default()
        })),
    ));
    assert_eq!(
        held::machine(&state, 0).arriving,
        None,
        "the stop's own apply ends arriving"
    );
    done(apply(
        &mut state,
        report(
            "w2",
            1,
            Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: Phase::Stopped as i32,
                on: String::from("w2"),
            }),
        ),
    ));
    done(apply(
        &mut state,
        change(Change::StartMachine(proto::StartMachine {
            machine: String::from("m1"),
            on: String::from("w2"),
        })),
    ));
    assert_eq!(held::machine(&state, 0).arriving, None);
    let before = state.clone();
    let outcome = apply(&mut state, back());
    assert!(
        matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.cluster.NotArriving"),
        "a machine started anew is not arriving from before: {outcome:?}"
    );
    assert!(
        state == before,
        "nothing is opened or held on the worker it once came from"
    );
}

#[test]
fn after_the_switch_the_worker_it_left_reports_of_the_machine_no_more() {
    let mut state = moving();
    done(apply(&mut state, change(Change::Switch(switch(&[7, 9])))));
    let outcome = apply(
        &mut state,
        report(
            "w1",
            3,
            Reported::Waiting(proto::reported::Waiting {
                machine: String::from("m1"),
                why: Some(String::from("late")),
            }),
        ),
    );
    assert!(
        matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.cluster.NotItsWorker"),
        "{outcome:?}"
    );
}

#[test]
fn a_moving_machine_is_neither_plugged_nor_unplugged_until_its_move_is_over() {
    let plug = || {
        change(Change::PlugDevice(proto::PlugDevice {
            machine: String::from("m1"),
            device: Some(proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth1"),
                    network: String::from("n1"),
                    address: String::from("10.1.0.3"),
                    ..Default::default()
                })),
            }),
        }))
    };
    let unplug = || {
        change(Change::UnplugDevice(proto::UnplugDevice {
            machine: String::from("m1"),
            name: String::from("eth0"),
        }))
    };
    let mut state = moving();
    for (what, asked) in [("plug", plug()), ("unplug", unplug())] {
        let before = state.clone();
        let outcome = apply(&mut state, asked);
        assert!(
            matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.machine.WrongPhase"),
            "{what} while moving: {outcome:?}"
        );
        assert_eq!(state, before, "{what} while moving changed the state");
    }
    held::change(&mut state, 0, |machine| machine.moving = None);
    done(apply(&mut state, plug()));
    done(apply(&mut state, unplug()));
}

#[test]
fn a_block_plugged_into_a_running_machine_is_open_on_its_worker_and_moves_with_it() {
    fn plugged_of(state: &State, name: &str) -> Option<(Option<String>, Option<String>)> {
        crate::apply::listed_volumes(state)
            .into_iter()
            .find(|volume| volume.name == name)
            .map(|volume| (volume.open.clone(), volume.held.clone()))
    }
    let mut state = moving();
    held::change(&mut state, 0, |machine| machine.moving = None);
    done(apply(
        &mut state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from("d2"),
            made: None,
            size: 1 << 26,
            described: None,
            live: String::from("d2-live"),
            base: String::from("d2-base"),
        })),
    ));
    done(apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: String::from("d2"),
                size: 0,
                says: None,
            })),
            ..Default::default()
        })),
    ));
    assert_eq!(plugged_of(&state, "d2"), Some((None, None)));
    done(apply(
        &mut state,
        change(Change::PlugDevice(proto::PlugDevice {
            machine: String::from("m1"),
            device: Some(proto::NewDevice {
                kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                    name: String::from("extra"),
                    disk: String::from("d2"),
                    ..Default::default()
                })),
            }),
        })),
    ));
    let on = Some(String::from("w1"));
    assert_eq!(
        plugged_of(&state, "d2"),
        Some((on.clone(), on)),
        "open and held on the worker the machine runs on, as its transition would have set them"
    );
    done(apply(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            held_still_at_most: None,
            draining: String::new(),
        })),
    ));
    let mut both = switch(&[7, 9]);
    both.volumes.push(proto::switch::Volume {
        volume: String::from("d2"),
        live: String::from("d2-live"),
        end: 4096,
        sequence: 1,
        held: Vec::new(),
    });
    done(apply(&mut state, change(Change::Switch(both))));
    let on = Some(String::from("w2"));
    assert_eq!(
        plugged_of(&state, "d2"),
        Some((on.clone(), on)),
        "it moved with the machine"
    );
    done(apply(
        &mut state,
        change(Change::UnplugDevice(proto::UnplugDevice {
            machine: String::from("m1"),
            name: String::from("extra"),
        })),
    ));
    assert_eq!(
        plugged_of(&state, "d2").map(|(open, _)| open),
        Some(None),
        "unplugged, it is open nowhere"
    );
}

#[test]
fn a_block_plugged_into_a_stopped_machine_opens_its_volume_nowhere() {
    let mut state = moving();
    held::change(&mut state, 0, |machine| machine.moving = None);
    done(apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: Phase::Stopped as i32,
                on: String::new(),
            })),
            ..Default::default()
        })),
    ));
    done(apply(
        &mut state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from("d2"),
            made: None,
            size: 1 << 26,
            described: None,
            live: String::from("d2-live"),
            base: String::from("d2-base"),
        })),
    ));
    done(apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: String::from("d2"),
                size: 0,
                says: None,
            })),
            ..Default::default()
        })),
    ));
    done(apply(
        &mut state,
        change(Change::PlugDevice(proto::PlugDevice {
            machine: String::from("m1"),
            device: Some(proto::NewDevice {
                kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                    name: String::from("extra"),
                    disk: String::from("d2"),
                    ..Default::default()
                })),
            }),
        })),
    ));
    let volume = crate::apply::listed_volumes(&state)
        .into_iter()
        .find(|volume| volume.name == "d2")
        .expect("d2");
    assert_eq!(
        (volume.open.as_deref(), volume.held.as_deref()),
        (None, None),
        "a stopped machine's volumes are open nowhere"
    );
}

#[test]
fn a_block_another_worker_still_has_open_is_not_plugged_until_it_lets_it_go() {
    let mut state = moving();
    held::change(&mut state, 0, |machine| machine.moving = None);
    done(apply(
        &mut state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from("d2"),
            made: None,
            size: 1 << 26,
            described: None,
            live: String::from("d2-live"),
            base: String::from("d2-base"),
        })),
    ));
    done(apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: String::from("d2"),
                size: 0,
                says: None,
            })),
            ..Default::default()
        })),
    ));
    crate::apply::edit_volume(&mut state, "d2", |volume| {
        volume.held = Some(String::from("w2"));
    });
    let plug = || {
        change(Change::PlugDevice(proto::PlugDevice {
            machine: String::from("m1"),
            device: Some(proto::NewDevice {
                kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                    name: String::from("extra"),
                    disk: String::from("d2"),
                    ..Default::default()
                })),
            }),
        }))
    };
    let before = state.clone();
    let outcome = apply(&mut state, plug());
    assert!(
        matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.machine.DiskNotLetGo"),
        "{outcome:?}"
    );
    assert_eq!(state, before, "a refused plug changes nothing");
    crate::apply::edit_volume(&mut state, "d2", |volume| volume.held = None);
    done(apply(&mut state, plug()));
    assert_eq!(
        crate::apply::volume(&state, "d2").and_then(|volume| volume.held.as_deref()),
        Some("w1")
    );
}

/// The machine m1 running on w1, with the disk d2 plugged into it as block
/// "extra": open and held on w1, nothing of its live layer in the pool yet.
fn plugged() -> State {
    let mut state = moving();
    held::change(&mut state, 0, |machine| machine.moving = None);
    done(apply(
        &mut state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from("d2"),
            made: None,
            size: 1 << 26,
            described: None,
            live: String::from("d2-live"),
            base: String::from("d2-base"),
        })),
    ));
    done(apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: String::from("d2"),
                size: 0,
                says: None,
            })),
            ..Default::default()
        })),
    ));
    done(apply(&mut state, plug_d2()));
    state
}

fn plug_d2() -> proto::Change {
    change(Change::PlugDevice(proto::PlugDevice {
        machine: String::from("m1"),
        device: Some(proto::NewDevice {
            kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                name: String::from("extra"),
                disk: String::from("d2"),
                ..Default::default()
            })),
        }),
    }))
}

fn volume_of<'a>(state: &'a State, name: &str) -> &'a proto::Volume {
    crate::apply::listed_volumes(state)
        .into_iter()
        .find(|volume| volume.name == name)
        .expect("the volume")
}

fn dropped(state: &mut State, by: &str, sequence: u64, volume: &str) {
    done(apply(
        state,
        report(
            by,
            sequence,
            Reported::Dropped(proto::reported::Dropped {
                node: String::from(by),
                volumes: vec![String::from(volume)],
            }),
        ),
    ));
}

#[test]
fn an_unplugged_disk_stays_held_by_its_worker_until_it_lets_it_go_and_no_other_worker_has_it_before()
 {
    let mut state = plugged();
    done(apply(
        &mut state,
        change(Change::UnplugDevice(proto::UnplugDevice {
            machine: String::from("m1"),
            name: String::from("extra"),
        })),
    ));
    let d2 = volume_of(&state, "d2");
    assert_eq!(
        (d2.open.as_deref(), d2.held.as_deref()),
        (None, Some("w1")),
        "open goes, held stays until w1 lets it go"
    );
    done(apply(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            held_still_at_most: None,
            draining: String::new(),
        })),
    ));
    done(apply(&mut state, change(Change::Switch(switch(&[7, 9])))));
    assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w2"));
    let before = state.clone();
    let outcome = apply(&mut state, plug_d2());
    assert!(
        matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.machine.DiskNotLetGo"),
        "not plugged on w2 while w1 still has it: {outcome:?}"
    );
    assert_eq!(state, before);
    dropped(&mut state, "w1", 3, "d2");
    done(apply(&mut state, plug_d2()));
    let d2 = volume_of(&state, "d2");
    assert_eq!(
        (d2.open.as_deref(), d2.held.as_deref()),
        (Some("w2"), Some("w2"))
    );
}

fn transition(state: &mut State, sequence: u64, to: Phase) {
    done(apply(
        state,
        report(
            "w1",
            sequence,
            Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: to as i32,
                on: String::new(),
            }),
        ),
    ));
}

fn copy_of(id: &str, disk: &str) -> proto::Change {
    change(Change::CopyDisk(proto::CopyDisk {
        id: String::from(id),
        made: None,
        disk: String::from(disk),
        described: None,
        live: format!("{id}-live"),
        source_live: format!("{id}-source-live"),
    }))
}

fn chain_of(state: &State, volume: &str) -> Vec<(String, Is)> {
    volume_of(state, volume)
        .chain
        .iter()
        .map(|layer| (layer.layer.clone(), layer.is()))
        .collect()
}

fn not_let_go(outcome: &Outcome, disk: &str) {
    let Outcome::Refused(refusal) = outcome else {
        panic!("not refused: {outcome:?}");
    };
    assert_eq!(refusal.detail_type, "virtax.machine.DiskNotLetGo");
    let named: model::DiskNotLetGo = refusal.decode().expect("the failure's fields");
    assert_eq!((named.disk.as_str(), named.worker.as_str()), (disk, "w1"));
}

fn copied(outcome: Outcome) -> model::Disk {
    done(outcome).decode().expect("a disk")
}

/// The untouched data disk of a machine stopped a moment ago: its worker
/// still holds it and nothing of its live layer is in the pool, so a copy
/// is refused naming that worker, and changes nothing; once the worker lets
/// it go the same copy is made, ready at once, the live layer renamed.
#[test]
fn a_copy_of_the_untouched_disk_of_a_machine_stopped_a_moment_ago_waits_for_its_worker_to_let_it_go()
 {
    let mut state = plugged();
    transition(&mut state, 3, Phase::Stopped);
    let d2 = volume_of(&state, "d2");
    assert_eq!((d2.open.as_deref(), d2.held.as_deref()), (None, Some("w1")));
    let before = state.clone();
    let outcome = apply(&mut state, copy_of("c1", "d2"));
    not_let_go(&outcome, "d2");
    assert_eq!(state, before);
    dropped(&mut state, "w1", 4, "d2");
    let copy = copied(apply(&mut state, copy_of("c1", "d2")));
    assert!(copy.ready, "nothing is left to wait for: {copy:?}");
    let chain = chain_of(&state, "d2");
    assert!(
        !chain.iter().any(|(layer, _)| layer == "d2-live"),
        "the empty live layer is renamed, never frozen: {chain:?}"
    );
    assert_eq!(
        chain.last(),
        Some(&(String::from("c1-source-live"), Is::Live)),
        "{chain:?}"
    );
}

/// A point of a hibernated machine while its worker has not let its disks go
/// is refused naming the worker for the first disk it has not let go, as the
/// change asks what control's door asks, and changes nothing; once the
/// worker lets them go the same capture goes through.
#[test]
fn a_point_of_a_hibernated_machine_waits_for_its_worker_to_let_its_disks_go() {
    let mut state = plugged();
    done(apply(
        &mut state,
        change(Change::HibernateMachine(proto::HibernateMachine {
            machine: String::from("m1"),
        })),
    ));
    transition(&mut state, 3, Phase::Hibernated);
    let capture = || {
        change(Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("m1"),
            point: String::from("p1"),
            disks: [(BOOT_BLOCK, "p1-boot"), ("extra", "p1-extra")]
                .into_iter()
                .map(|(name, disk)| proto::CapturedDisk {
                    name: String::from(name),
                    disk: String::from(disk),
                    live: format!("{disk}-live"),
                })
                .collect(),
            ..Default::default()
        }))
    };
    let before = state.clone();
    let outcome = apply(&mut state, capture());
    not_let_go(&outcome, "d1");
    assert_eq!(state, before);
    dropped(&mut state, "w1", 4, "d1");
    dropped(&mut state, "w1", 5, "d2");
    done(apply(
        &mut state,
        report("w1", 6, Reported::Whole(disk_layer(LIVE))),
    ));
    done(apply(&mut state, capture()));
    assert!(
        state
            .table::<Points>()
            .in_order()
            .any(|point| point.id == "p1")
    );
}

/// The volumes looked at for an operator: those of a disk, or those whose
/// chain has a layer, each with who has it open and who holds it, and its
/// chain with each layer live or frozen, whole or not, and its segments.
#[test]
fn the_volumes_an_operator_looks_at_say_who_has_them_and_what_each_layer_is() {
    let mut state = plugged();
    transition(&mut state, 3, Phase::Stopped);
    use proto::volumes_request::Of;
    let looked = volumes_looked(&state, Some(&Of::Layer(String::from(LIVE))));
    assert_eq!(looked.len(), 1);
    let d1 = &looked[0];
    assert_eq!(
        (d1.name.as_str(), d1.open.as_deref(), d1.held.as_deref()),
        ("d1", None, Some("w1"))
    );
    let top = d1.chain.last().expect("a live layer");
    assert_eq!(
        (top.layer.as_str(), top.live, top.whole, top.segments),
        (LIVE, true, false, 2),
        "the live layer with the two places w1 was granted"
    );
    let by_disk = volumes_looked(&state, Some(&Of::Disk(String::from("d2"))));
    assert_eq!(by_disk.len(), 1);
    assert_eq!(by_disk[0].chain.last().map(|layer| layer.segments), Some(0));
    assert_eq!(
        volumes_looked(&state, None).len(),
        crate::apply::listed_volumes(&state).len(),
        "every volume when no disk or layer is named"
    );
}

#[test]
fn a_switch_sent_again_after_no_answer_is_refused_and_changes_nothing() {
    let mut state = switched(5);
    let before = state.clone();
    let again = apply(&mut state, change(Change::Switch(switch(&[7, 9]))));
    assert!(matches!(again, Outcome::Refused(_)), "{again:?}");
    assert!(state == before, "the switch agreed the first time stands");
}

#[test]
fn a_bring_back_sent_again_after_no_answer_is_refused_and_changes_nothing() {
    let mut state = switched(5);
    done(apply(&mut state, back_naming("w1", "w2")));
    let before = state.clone();
    let again = apply(&mut state, back_naming("w1", "w2"));
    let Outcome::Refused(refusal) = &again else {
        panic!("a second bring back is refused: {again:?}");
    };
    let runs: proto::RunsThere = refusal.decode().unwrap();
    assert_eq!(
        (refusal.detail_type.as_str(), runs.on.as_str()),
        ("virtax.cluster.RunsThere", "w1"),
        "it names the worker the machine is back on, the one that asked"
    );
    assert!(state == before, "the machine stays back where it came from");
}

fn told_phase(sequence: u64, to: Phase) -> proto::Change {
    report(
        "w2",
        sequence,
        Reported::Transition(proto::Transition {
            machine: String::from("m1"),
            to: to as i32,
            on: String::from("w2"),
        }),
    )
}

/// A machine switched to w2 in `phase`, as the fifth rules have it: still
/// arriving from w1, though w2 runs it, or holds it paused.
fn switched_in(rules: u32, phase: Phase) -> State {
    let mut state = moving();
    state.set_rules(rules);
    held::change(&mut state, 0, |machine| machine.set_phase(phase));
    held::change(&mut state, 0, |machine| machine.set_wanted(phase));
    done(apply(&mut state, change(Change::Switch(switch(&[7, 9])))));
    assert_eq!(
        (
            held::machine(&state, 0).on.as_deref(),
            held::machine(&state, 0).phase()
        ),
        (Some("w2"), phase)
    );
    state
}

#[test]
fn a_machine_switched_while_it_runs_or_is_paused_arrives_once_its_worker_tells_the_phase_it_has() {
    for rules in [5] {
        for phase in [Phase::Running, Phase::Paused] {
            let mut state = switched_in(rules, phase);
            let before = state.clone();
            assert_eq!(
                crate::apply::not_let_go(&state, "d1"),
                Some(model::DiskNotLetGo {
                    disk: String::from("d1"),
                    worker: String::from("w1"),
                }),
                "copy and capture wait while it is arriving"
            );
            let told = told_phase(1, phase);
            assert!(
                crate::proposer::changes_nothing(&state, &told).is_none(),
                "the leader proposes the phase it has, as the machine is arriving (rules {rules}, {phase:?})"
            );
            done(apply(&mut state, told));
            let mut expected = before;
            held::change(&mut expected, 0, |machine| machine.arriving = None);
            crate::state::images::reported_as(&mut expected, &state);
            assert!(
                state == expected,
                "the phase it has changes nothing but arriving (rules {rules}, {phase:?})"
            );
            assert_eq!(crate::apply::not_let_go(&state, "d1"), None);
            assert!(
                crate::proposer::changes_nothing(&state, &told_phase(2, phase)).is_some(),
                "told again once it arrived, the phase changes nothing and is not proposed"
            );
        }
    }
}

#[test]
fn a_machine_switched_while_it_runs_is_copied_and_captured_once_its_worker_tells_it_runs() {
    let mut state = switched_in(5, Phase::Running);
    done(apply(&mut state, told_phase(1, Phase::Running)));
    assert_eq!(crate::apply::not_let_go(&state, "d1"), None);
    assert_eq!(crate::apply::not_whole(&state, "d1"), None);
    done(apply(
        &mut state,
        change(Change::CopyDisk(proto::CopyDisk {
            id: String::from("d9"),
            made: None,
            disk: String::from("d1"),
            described: None,
            live: String::from("d9-live"),
            source_live: String::from("d1-live-2"),
        })),
    ));
    assert_eq!(
        held::machine(&state, 0).arriving,
        None,
        "control refuses a capture only while the machine is arriving"
    );
}

#[test]
fn a_mixed_roll_in_either_order_leaves_a_switched_machine_as_it_was() {
    let state = switched_in(5, Phase::Running);
    let mut told = state.clone();
    done(apply(&mut told, told_phase(1, Phase::Running)));
    let mut told_but_arriving = told.clone();
    held::change(&mut told_but_arriving, 0, |machine| {
        machine.arriving = held::machine(&state, 0).arriving.clone()
    });
    crate::state::images::reported_as(&mut told_but_arriving, &state);
    assert!(
        told_but_arriving == state,
        "a leader that drops the new worker's report keeps the state the report would change in arriving only"
    );
    let mut not_arriving = state.clone();
    held::change(&mut not_arriving, 0, |machine| machine.arriving = None);
    let regions = proto::Reported {
        reported: Some(Reported::Regions(proto::Regions {
            machine: String::from("m1"),
            ..Default::default()
        })),
        by: String::from("w2"),
        incarnation: 1,
        sequence: 1,
        made_of: None,
    };
    let waiting = proto::Reported {
        reported: Some(Reported::Waiting(proto::reported::Waiting {
            machine: String::from("m1"),
            why: None,
        })),
        ..regions.clone()
    };
    for (what, reported) in [("regions", regions), ("waiting", waiting)] {
        assert_eq!(
            crate::apply::unchanged::by(&state, &reported).is_some(),
            crate::apply::unchanged::by(&not_arriving, &reported).is_some(),
            "the new leader skips an old worker's {what} report as before, arriving or not"
        );
    }
}
