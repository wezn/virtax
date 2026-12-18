#![allow(deprecated, reason = "tests build and read agreed states whole")]
use super::*;
use prost::Message;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done<M: Message + Default>(outcome: Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().unwrap(),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn report(state: &mut State, reported: Reported) -> Outcome {
    apply(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        })),
    )
}

fn transition(state: &mut State, machine: &str, to: Phase) {
    done::<proto::Placed>(report(
        state,
        Reported::Transition(proto::Transition {
            machine: String::from(machine),
            to: to as i32,
            on: String::from("w1"),
        }),
    ));
}

fn cluster() -> State {
    let mut state = State::default();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
    done::<model::Network>(apply(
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
    state
}

fn efi_machine(id: &str, disk: &str, address: &str) -> proto::Change {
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
                egress: None,
                names: Vec::new(),
                ..Default::default()
            })),
        }],
        on: String::from("w1"),
    }))
}

fn disk(state: &mut State, id: &str) {
    done::<model::Disk>(apply(
        state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from(id),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
        })),
    ));
    done::<model::Disk>(report(
        state,
        Reported::Ready(proto::ReadyDisk {
            disk: String::from(id),
            size: 0,
            says: None,
        }),
    ));
}

fn stamped(sequence: u64, reported: Reported) -> proto::Reported {
    proto::Reported {
        reported: Some(reported),
        by: String::from("w1"),
        incarnation: 7,
        sequence,
        made_of: None,
    }
}

fn batch(state: &mut State, reports: Vec<proto::Reported>) -> proto::ReportOutcomes {
    done(apply(
        state,
        change(Change::ReportedMany(proto::ReportedMany { reports })),
    ))
}

fn hibernating() -> State {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    done::<proto::Wanted>(apply(
        &mut state,
        change(Change::HibernateMachine(proto::HibernateMachine {
            machine: String::from("m1"),
        })),
    ));
    state
}

fn taken(point: &str) -> Reported {
    Reported::Taken(proto::TakenHere {
        point: String::from(point),
        of: Some(proto::Taken::default()),
        machine: String::from("m1"),
    })
}

fn granted(point: &str, at: u64) -> Reported {
    Reported::Granted(proto::reported::Granted {
        runs: Vec::new(),
        granted: Some(proto::Segment {
            on: String::from("pool-a"),
            at,
            r#use: None,
        }),
        to: Some(proto::StoredLayerName {
            name: Some(proto::stored_layer_name::Name::State(String::from(point))),
        }),
        by: String::from("w1"),
        also: Vec::new(),
    })
}

fn refused(outcome: &proto::report_outcomes::Outcome) -> Option<&str> {
    match &outcome.outcome {
        Some(proto::report_outcomes::outcome::Outcome::Refused(refused)) => {
            Some(&refused.detail_type)
        }
        _ => None,
    }
}

#[test]
fn a_worker_s_reports_in_one_change_are_applied_in_their_order_each_as_if_alone() {
    let mut state = hibernating();
    let told = batch(
        &mut state,
        vec![
            stamped(1, taken("m1.h1")),
            stamped(2, granted("m1.h1", 0)),
            stamped(3, granted("m1.h1", 0)),
            stamped(4, Reported::Kept(String::from("m1.h1"))),
        ],
    );
    assert_eq!(
        told.outcomes.len(),
        4,
        "one answer for each report, in order"
    );
    assert_eq!(refused(&told.outcomes[0]), None, "the taking");
    assert_eq!(
        refused(&told.outcomes[1]),
        None,
        "the grant of the point's state, which needs the taking before it"
    );
    assert_eq!(
        refused(&told.outcomes[2]),
        Some("virtax.cluster.SegmentTaken"),
        "the same place again is refused, and the others go on"
    );
    assert_eq!(refused(&told.outcomes[3]), None);
    assert!(
        state
            .table::<Taken>()
            .in_order()
            .any(|taken| taken.point == "m1.h1" && taken.kept)
    );
    assert_eq!(
        state
            .table::<crate::state::ReportedUpTo>()
            .in_order()
            .next()
            .unwrap()
            .sequence,
        4,
        "the last report counts as told"
    );
}

#[test]
fn a_report_in_a_batch_not_newer_than_one_applied_is_passed_over() {
    let mut state = hibernating();
    batch(&mut state, vec![stamped(5, taken("m1.h1"))]);
    let told = batch(
        &mut state,
        vec![
            stamped(4, granted("m1.h1", 0)),
            stamped(6, granted("m1.h1", 1 << 26)),
        ],
    );
    assert_eq!(told.outcomes.len(), 2);
    assert!(
        state.segments().iter().all(|segment| segment.at != 0),
        "a report older than the last applied is not applied again"
    );
    assert!(state.segments().iter().any(|segment| segment.at == 1 << 26));
}
