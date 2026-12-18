use super::*;
use crate::state::{ReportedUpTo, State};

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

const PHASES: [Phase; 4] = [
    Phase::Stopped,
    Phase::Running,
    Phase::Paused,
    Phase::Hibernated,
];

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn ok(outcome: Outcome) {
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
}

fn settled(mut state: State) -> State {
    ok(apply(
        &mut state,
        change(Change::LeaderElected(proto::LeaderElected {
            node: String::from("ctl-0"),
        })),
    ));
    state
}

fn machine(id: &str, disk: &str, address: &str) -> proto::Change {
    change(Change::CreateMachine(proto::CreateMachine {
        id: String::from(id),
        made: None,
        start: Some(model::Start {
            from: Some(model::start::From::Efi(model::FromEfi {
                disk: String::from(disk),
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
                address: String::from(address),
                ..Default::default()
            })),
        }],
        on: String::from("w1"),
    }))
}

fn base() -> State {
    let mut state = State::default();
    for (name, at) in [("w1", "10.0.0.1"), ("w2", "10.0.0.2")] {
        ok(apply(
            &mut state,
            change(Change::Join(proto::JoinNode {
                name: String::from(name),
                at: String::from(at),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
            })),
        ));
    }
    ok(apply(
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
    for disk in ["d1", "d2"] {
        ok(apply(
            &mut state,
            change(Change::CreateDisk(proto::CreateDisk {
                id: String::from(disk),
                made: None,
                size: 1 << 30,
                described: None,
                live: format!("{disk}-live"),
                base: format!("{disk}-base"),
            })),
        ));
        ok(apply(
            &mut state,
            change(Change::Reported(proto::Reported {
                reported: Some(Reported::Ready(proto::ReadyDisk {
                    disk: String::from(disk),
                    size: 0,
                    says: None,
                })),
                ..Default::default()
            })),
        ));
    }
    ok(apply(&mut state, machine("m1", "d1", "10.1.0.2")));
    ok(apply(&mut state, machine("m2", "d2", "10.1.0.3")));
    state
}

fn report(by: &str, reported: Reported) -> proto::Reported {
    proto::Reported {
        reported: Some(reported),
        by: String::from(by),
        incarnation: 1,
        sequence: 1,
        made_of: None,
    }
}

/// Whether the cheap test skips the report; whenever it does, applying the
/// report answers the same and leaves the state as it was.
fn agrees(state: &State, reported: &proto::Reported) -> bool {
    let cheap = unchanged::by(state, reported);
    let mut after = state.clone();
    let full = apply(&mut after, change(Change::Reported(reported.clone())));
    crate::state::images::reported_as(&mut after, state);
    if let Some(cheap) = &cheap {
        assert_eq!(*cheap, full, "{reported:?} on {state:?}");
        assert!(after == *state, "{reported:?} changed {state:?}");
    }
    cheap.is_some()
}

fn named(name: Option<&str>) -> Option<String> {
    name.map(String::from)
}

fn transition(by: &str, machine: &str, to: Phase, on: &str) -> proto::Reported {
    report(
        by,
        Reported::Transition(proto::Transition {
            machine: String::from(machine),
            to: to as i32,
            on: String::from(on),
        }),
    )
}

#[test]
fn a_transition_is_skipped_only_when_applying_it_changes_nothing() {
    let base = base();
    let places = [None, Some("w1"), Some("w2")];
    let (mut cases, mut skipped) = (0, 0);
    for (phase, wanted) in PHASES.into_iter().flat_map(|p| PHASES.map(|w| (p, w))) {
        for (on, moving) in places.into_iter().flat_map(|o| places.map(|m| (o, m))) {
            for (open, held) in places.into_iter().flat_map(|o| places.map(|h| (o, h))) {
                for (from, draining, arriving) in [
                    (None, false, None),
                    (Some("m1.p"), false, None),
                    (None, true, None),
                    (None, false, Some("w1")),
                    (None, false, Some("w2")),
                ] {
                    let mut state = base.clone();
                    held::change_of(&mut state, "m1", |placed| {
                        placed.set_phase(phase);
                        placed.set_wanted(wanted);
                        placed.on = named(on);
                        placed.moving = named(moving);
                        placed.from = named(from);
                        placed.arriving = arriving.map(|from| proto::Arriving {
                            from: String::from(from),
                        });
                    });
                    crate::apply::edit_volume(&mut state, "d1", |volume| {
                        volume.open = named(open);
                        volume.held = named(held);
                    });
                    if draining {
                        let mut member = worker_at(&state, "w2").unwrap().clone();
                        member.set_membership(proto::Membership::Draining);
                        let Ok(_) = state.put::<Members>(member);
                    }
                    let state = settled(state);
                    for to in PHASES {
                        for (by, told) in ["", "w1", "w2"]
                            .into_iter()
                            .flat_map(|b| ["", "w1", "w2"].map(|t| (b, t)))
                        {
                            cases += 1;
                            skipped += usize::from(agrees(&state, &transition(by, "m1", to, told)));
                        }
                    }
                    agrees(&state, &transition("w1", "nobody", Phase::Running, "w1"));
                }
            }
        }
    }
    assert!(skipped > 0 && skipped < cases, "{skipped} of {cases}");
}

#[test]
fn a_machine_that_runs_where_it_says_is_skipped_and_one_that_arrives_is_not() {
    let mut state = base();
    ok(apply(
        &mut state,
        change(Change::Reported(transition("", "m1", Phase::Running, "w1"))),
    ));
    assert!(agrees(
        &state,
        &transition("w1", "m1", Phase::Running, "w1")
    ));
    assert!(agrees(&state, &transition("w1", "m1", Phase::Running, "")));
    assert!(!agrees(
        &state,
        &transition("w1", "m1", Phase::Paused, "w1")
    ));
    assert!(!agrees(
        &state,
        &transition("w1", "m1", Phase::Running, "w2")
    ));
    held::change_of(&mut state, "m1", |machine| {
        machine.moving = Some(String::from("w1"))
    });
    assert!(!agrees(
        &state,
        &transition("w1", "m1", Phase::Running, "w1")
    ));
    held::change_of(&mut state, "m1", |machine| machine.moving = None);
    let mut member = worker_at(&state, "w2").unwrap().clone();
    member.set_membership(proto::Membership::Draining);
    let Ok(_) = state.put::<Members>(member);
    assert!(
        !agrees(&state, &transition("w1", "m1", Phase::Running, "w1")),
        "a worker that drains with nothing on it is drained by the next transition"
    );
}

#[test]
fn a_report_from_a_worker_the_machine_is_not_on_is_refused_without_the_log() {
    let mut state = base();
    ok(apply(
        &mut state,
        change(Change::Reported(transition("", "m1", Phase::Running, "w1"))),
    ));
    let told = transition("w2", "m1", Phase::Stopped, "w2");
    assert!(agrees(&state, &told));
    assert!(matches!(
        unchanged::by(&state, &told),
        Some(Outcome::Refused(refusal)) if refusal.detail_type == "virtax.cluster.NotItsWorker"
    ));
}

#[test]
fn a_report_not_newer_than_the_last_applied_is_noted() {
    let mut state = base();
    let Ok(_) = state.put::<ReportedUpTo>(proto::ReportsUpTo {
        node: String::from("w1"),
        incarnation: 1,
        sequence: 1,
    });
    let told = transition("w1", "m1", Phase::Stopped, "w1");
    assert!(agrees(&state, &told));
    let newer = proto::Reported {
        sequence: 2,
        ..told
    };
    assert!(unchanged::by(&state, &newer).is_none());
}

#[test]
fn a_reason_to_wait_is_skipped_only_when_it_is_the_one_kept() {
    let base = base();
    let whys = [None, Some(""), Some("a"), Some("b")];
    let mut skipped = 0;
    for kept in [None, Some("a")] {
        for on in [None, Some("w1")] {
            for ready in [true, false] {
                let mut state = base.clone();
                held::change_of(&mut state, "m1", |machine| machine.waiting = named(kept));
                held::change_of(&mut state, "m1", |machine| machine.on = named(on));
                let mut disk = disk_at(&state, "d1").unwrap().clone();
                disk.ready = ready;
                disk.waiting = named(kept);
                put_disk(&mut state, disk);
                let state = settled(state);
                for why in whys {
                    for by in ["", "w1", "w2"] {
                        for machine in ["m1", "nobody"] {
                            skipped += usize::from(agrees(
                                &state,
                                &report(
                                    by,
                                    Reported::Waiting(proto::reported::Waiting {
                                        machine: String::from(machine),
                                        why: named(why),
                                    }),
                                ),
                            ));
                        }
                        for disk in ["d1", "nothing"] {
                            skipped += usize::from(agrees(
                                &state,
                                &report(
                                    by,
                                    Reported::DiskWaiting(proto::reported::DiskWaiting {
                                        disk: String::from(disk),
                                        why: named(why),
                                    }),
                                ),
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(skipped > 0);
}

#[test]
fn a_memory_layer_here_or_gone_is_skipped_only_when_the_record_says_so_already() {
    let base = base();
    let mut skipped = 0;
    for kept in [None, Some(vec![]), Some(vec!["w1"]), Some(vec!["w1", "w2"])] {
        let mut state = base.clone();
        if let Some(here) = kept {
            assert!(
                state
                    .put::<crate::state::Layers>(proto::StoredLayer {
                        layer: Some(memory_layer("m1.mem")),
                        whole: false,
                        here: here.into_iter().map(String::from).collect(),
                    })
                    .is_ok_and(|before| before.is_none())
            );
        }
        let state = settled(state);
        for name in ["m1.mem", "other"] {
            for on in ["", "w1", "w2"] {
                let here = Reported::Here(proto::reported::Here {
                    here: String::from(name),
                    on: String::from(on),
                });
                let gone = Reported::Gone(proto::reported::Gone {
                    gone: String::from(name),
                    on: String::from(on),
                });
                skipped += usize::from(agrees(&state, &report("w1", here)));
                skipped += usize::from(agrees(&state, &report("w1", gone)));
            }
        }
    }
    assert!(skipped > 0);
}

#[test]
fn regions_are_skipped_only_when_they_are_already_the_last_kept() {
    let base = base();
    let region = |machine: &str, at: u64| proto::MachineRegion {
        machine: String::from(machine),
        at,
        size: 4096,
        layers: vec![format!("{machine}.mem")],
    };
    let told = |at: u64| proto::MemoryRegion {
        at,
        size: 4096,
        layers: vec![String::from("m1.mem")],
    };
    let kept = [
        vec![],
        vec![region("m1", 1)],
        vec![region("m1", 1), region("m2", 1)],
        vec![region("m2", 1), region("m1", 1)],
        vec![region("m1", 1), region("m1", 2)],
        vec![region("m2", 1), region("m1", 1), region("m1", 2)],
        vec![region("m1", 1), region("m2", 1), region("m1", 2)],
    ];
    let mut skipped = 0;
    for regions in kept {
        let mut state = base.clone();
        state.put_regions(regions);
        let state = settled(state);
        for are in [
            vec![],
            vec![told(1)],
            vec![told(1), told(2)],
            vec![told(2), told(1)],
        ] {
            for machine in ["m1", "nobody"] {
                for by in ["", "w1", "w2"] {
                    skipped += usize::from(agrees(
                        &state,
                        &report(
                            by,
                            Reported::Regions(proto::Regions {
                                machine: String::from(machine),
                                are: are.clone(),
                                ..Default::default()
                            }),
                        ),
                    ));
                }
            }
        }
    }
    assert!(skipped > 0);
}

#[test]
fn every_other_kind_is_proposed() {
    let state = base();
    for reported in [
        Reported::Kept(String::from("m1.p")),
        Reported::Ended(proto::Ended {
            machine: String::from("m1"),
            how: Some(proto::ended::How::Code(0)),
        }),
        Reported::Empty(String::from("d1-live")),
    ] {
        assert!(unchanged::by(&state, &report("", reported)).is_none());
    }
}
