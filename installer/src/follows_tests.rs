//! Which release `up` lets onto a cluster that already runs, by the rules
//! the release's build applies and the rules the cluster agreed: a release
//! that cannot apply them is refused before any host is changed, and when
//! the rules cannot be asked, only a release that still applies the first
//! rules goes on.

use crate::failure::{Applies, Failure};
use crate::up::{ReleaseManifest, follows};

const TEN: Applies = Applies { from: 5, to: 5 };

fn unasked() -> Vec<(String, String)> {
    vec![
        (String::from("ctl-0"), String::from("connection refused")),
        (String::from("ctl-1"), String::from("connection refused")),
    ]
}

fn refusal(result: anyhow::Result<()>) -> String {
    let error = result.expect_err("refused");
    match error.downcast_ref::<Failure>() {
        Some(failure) => failure.problem(false),
        None => format!("{error:#}"),
    }
}

#[test]
fn a_release_that_applies_the_agreed_rules_goes_on() {
    assert!(follows(Some(TEN), Some(5), Vec::new()).is_ok());
    assert!(follows(Some(Applies { from: 1, to: 5 }), Some(4), Vec::new()).is_ok());
}

#[test]
fn a_release_that_no_longer_knows_the_agreed_rules_is_refused_with_both_and_what_comes_first() {
    let said = refusal(follows(Some(TEN), Some(4), Vec::new()));
    assert!(
        said.contains("the release's build cannot apply the rules the cluster has agreed to"),
        "{said}"
    );
    assert!(said.contains("applies: rules 5 to 5"), "{said}");
    assert!(said.contains("agreed: rules 4"), "{said}");
    assert!(said.contains("0.1.7, 0.1.8 or 0.1.9"), "{said}");
    let error = follows(Some(TEN), Some(4), Vec::new()).expect_err("refused");
    assert_eq!(
        error.downcast_ref::<Failure>(),
        Some(&Failure::CannotFollow {
            applies: TEN,
            agreed: 4
        })
    );
    assert_eq!(error.downcast_ref::<Failure>().map(Failure::exit), Some(4));
}

#[test]
fn an_older_release_than_the_agreed_rules_is_refused() {
    let said = refusal(follows(
        Some(Applies { from: 1, to: 4 }),
        Some(5),
        Vec::new(),
    ));
    assert!(said.contains("agreed: rules 5"), "{said}");
    assert!(said.contains("newer than this release knows"), "{said}");
}

#[test]
fn a_release_that_does_not_say_what_it_applies_goes_on_as_before() {
    assert!(follows(None, Some(5), Vec::new()).is_ok());
    assert!(follows(None, None, unasked()).is_ok());
}

#[test]
fn when_the_rules_cannot_be_asked_only_a_release_of_the_first_rules_goes_on() {
    assert!(follows(Some(Applies { from: 1, to: 5 }), None, unasked()).is_ok());
    let said = refusal(follows(Some(TEN), None, unasked()));
    for node in ["ctl-0", "ctl-1"] {
        assert!(
            said.contains(&format!(
                "{node}: the cluster's rules cannot be asked of it (connection refused); bring control up on its current release first"
            )),
            "{said}"
        );
    }
}

#[test]
fn a_manifest_says_what_its_release_applies_or_nothing() {
    let with: ReleaseManifest = serde_json::from_str(
        r#"{"version":"0.1.10","kernel_releases":["k"],"guest_library":"g","applies":{"from":5,"to":5}}"#,
    )
    .expect("reads");
    assert_eq!(with.applies, Some(TEN));
    let without: ReleaseManifest =
        serde_json::from_str(r#"{"version":"0.1.9","kernel_releases":["k"],"guest_library":"g"}"#)
            .expect("reads");
    assert_eq!(without.applies, None);
}

#[test]
fn control_down_and_the_release_every_running_host_runs_the_run_goes_on() {
    use crate::up::changes_release;
    let runs = |v: &str| Some(String::from(v));
    let running = [runs("0.1.10"), runs("0.1.10")];
    assert!(
        !changes_release(&running, "0.1.10"),
        "no running host changes release: the rules are not asked"
    );
    assert!(
        !changes_release(&[runs("0.1.10")], "0.1.10"),
        "a first control node replaced by a fresh host, the workers running 0.1.10"
    );
}

#[test]
fn control_down_and_another_release_wanted_the_run_is_refused_in_words() {
    use crate::up::{changes_release, follows};
    let runs = |v: &str| Some(String::from(v));
    assert!(changes_release(&[runs("0.1.10"), runs("0.1.9")], "0.1.10"));
    assert!(
        changes_release(&[None], "0.1.10"),
        "a running host whose release is not recorded"
    );
    let refused = follows(
        Some(crate::failure::Applies { from: 5, to: 6 }),
        None,
        vec![(String::from("ctl-0"), String::from("connection refused"))],
    )
    .expect_err("refused");
    assert!(
        format!("{refused:#}").contains(
            "ctl-0: the cluster's rules cannot be asked of it (connection refused); bring control up on its current release first"
        ),
        "{refused:#}"
    );
}

#[test]
fn every_control_node_is_asked_and_the_highest_rules_are_taken() {
    use crate::up::{follows, highest};
    let agreed = [4, 5, 4].into_iter().fold(None, highest);
    assert_eq!(
        agreed,
        Some(5),
        "a node that lags at 4 does not lower the cluster's 5"
    );
    assert!(
        follows(
            Some(crate::failure::Applies { from: 5, to: 6 }),
            agreed,
            Vec::new()
        )
        .is_ok(),
        "a release of 5 to 6 goes on while a lagging node answers 4"
    );
    let first = [4, 5].into_iter().fold(None, highest);
    assert_eq!(first, Some(5), "whatever the order the nodes answer in");
}

#[test]
fn the_release_a_host_runs_is_read_from_its_look() {
    use crate::up::installed_release;
    assert_eq!(
        installed_release("x sealing-key ab\ninstalled-release 0.1.10\n"),
        Some(String::from("0.1.10"))
    );
    assert_eq!(installed_release("installed-release \n"), None);
    assert_eq!(installed_release("installed-release none\n"), None);
    assert_eq!(installed_release("fresh\n"), None);
}

#[test]
fn hosts_left_by_a_first_run_that_stopped_before_the_cluster_was_whole_are_named() {
    use crate::up::first_run_left;
    assert_eq!(
        first_run_left(vec![
            "worker-0".into(),
            "ctl-0".into(),
            "ingress-0".into(),
            "ctl-0".into()
        ]),
        "virtax-install: ctl-0, ingress-0, worker-0 hold this state's keys, and the cluster has no key of whoever runs it and no worker or ingress node: a first run stopped before the cluster was whole, and this run carries it on",
        "a single node's three nodes, named once each"
    );
    assert_eq!(
        first_run_left(vec!["ctl-0".into()]),
        "virtax-install: ctl-0 holds this state's keys, and the cluster has no key of whoever runs it and no worker or ingress node: a first run stopped before the cluster was whole, and this run carries it on"
    );
}
