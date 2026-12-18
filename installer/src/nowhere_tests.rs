use virtax_cluster::proto::{Health, Learner, Member, Membership, Placement, Worker, learner};

use crate::control_api::nowhere_to_move;
use crate::failure::Failure;

fn worker(name: &str, membership: Membership, health: Health) -> Member {
    Member {
        node: Some(Learner {
            kind: Some(learner::Kind::Worker(Worker {
                name: name.to_owned(),
                at: "10.0.0.1".to_owned(),
            })),
        }),
        membership: membership as i32,
        placement: Some(Placement::Included as i32),
        health: health as i32,
        ..Default::default()
    }
}

fn machines(count: usize) -> Vec<String> {
    (0..count).map(|n| format!("mch_{n}")).collect()
}

#[test]
fn the_only_worker_that_has_to_change_and_runs_machines_is_refused_before_anything_changes() {
    let members = [worker("w", Membership::Serving, Health::Alive)];
    let refused = nowhere_to_move("w", true, &members, &machines(3)).expect("refused");
    assert_eq!(
        refused,
        Failure::NowhereToMove {
            worker: "w".to_owned(),
            machines: 3
        }
    );
    assert_eq!(refused.exit(), 4, "a conflict");
    let problem = refused.problem(false);
    assert!(
        problem.starts_with(
            "error: the cluster's only worker has to change and runs machines, which have nowhere to move\n  worker: w\n  machines: 3\n  first: stop or hibernate its machines"
        ),
        "{problem}"
    );
}

#[test]
fn a_run_that_changes_nothing_of_the_worker_is_not_refused_whatever_runs_there() {
    let members = [worker("w", Membership::Serving, Health::Alive)];
    assert_eq!(nowhere_to_move("w", false, &members, &machines(3)), None);
}

#[test]
fn a_worker_without_machines_is_changed() {
    let members = [worker("w", Membership::Serving, Health::Alive)];
    assert_eq!(nowhere_to_move("w", true, &members, &[]), None);
}

#[test]
fn machines_with_another_worker_to_move_to_are_moved_as_before() {
    let members = [
        worker("w", Membership::Serving, Health::Alive),
        worker("v", Membership::Serving, Health::Alive),
    ];
    assert_eq!(nowhere_to_move("w", true, &members, &machines(2)), None);
    for other in [
        worker("v", Membership::Drained, Health::Alive),
        worker("v", Membership::Serving, Health::Dead),
    ] {
        let members = [worker("w", Membership::Serving, Health::Alive), other];
        assert!(
            nowhere_to_move("w", true, &members, &machines(2)).is_some(),
            "a worker that takes no machines is nowhere to move to"
        );
    }
}

/// The run's steps, in the order `run` takes them: the hosts are looked at, the cluster's rules asked and the only
/// worker's machines counted, each before the first step that changes a host, the control nodes' install.
#[test]
fn a_refused_run_is_refused_before_the_first_step_that_changes_a_host() {
    let up = include_str!("up.rs");
    let run = &up[up.find("pub async fn run(").expect("run")..];
    let run = &run[..run.find("\n}\n").expect("run ends")];
    let at = |step: &str| {
        run.find(step)
            .unwrap_or_else(|| panic!("run takes the step {step}"))
    };
    let first_change = at("install_controls(");
    for check in ["preflight(", "rules_followed(", "somewhere_to_move("] {
        assert!(
            at(check) < first_change,
            "{check} comes before any host is changed"
        );
    }
    for change in [
        "ensure_operator_key(",
        "reconcile_workers(",
        "reconcile_ingress(",
    ] {
        assert!(
            at(change) > first_change,
            "{change} changes hosts after the checks"
        );
    }
}

#[test]
fn the_check_waits_for_a_leader_seconds_not_a_minute() {
    assert!(crate::up::LEADER_FOR_THE_CHECK <= std::time::Duration::from_secs(5));
}
