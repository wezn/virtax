use super::*;
use std::time::SystemTime;

fn seen(network: &str, learned: u64, announced: u64) -> proto::NetworkSeen {
    proto::NetworkSeen {
        network: String::from(network),
        learned,
        announced,
    }
}

#[test]
fn learned_is_the_most_any_worker_holds_announced_is_added_up_and_an_old_term_counts_for_nothing() {
    let fabric = Fabric::default();
    fabric.heard("w-1", 3, vec![seen("a", 10, 2), seen("b", 1, 1)]);
    fabric.heard("w-2", 3, vec![seen("a", 12, 5)]);
    fabric.heard("w-3", 2, vec![seen("a", 99, 99)]);
    let figures = fabric.figures(3, SystemTime::now(), |_| true);
    let a = figures["a"];
    assert_eq!((a.learned, a.announced), (12, 7));
    assert!(a.said.is_some());
    assert_eq!((figures["b"].learned, figures["b"].announced), (1, 1));
    assert!(
        fabric.figures(4, SystemTime::now(), |_| true).is_empty(),
        "a worker not heard since this leader began counts for nothing"
    );
    assert_eq!(
        read(answer(&figures)),
        figures,
        "the wire keeps what it says"
    );
}

#[test]
fn a_worker_that_missed_three_reports_or_is_no_alive_worker_counts_for_nothing_and_its_figures_go()
{
    let fabric = Fabric::default();
    let start = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000);
    let later = |seconds: u64| start + std::time::Duration::from_secs(seconds);
    fabric.heard_at("w-1", 3, start, vec![seen("a", 40, 1)]);
    fabric.heard_at("w-2", 3, later(25), vec![seen("a", 10, 1)]);
    let a = fabric.figures(3, later(28), |_| true)["a"];
    assert_eq!(
        (a.learned, a.announced),
        (40, 2),
        "both within three reports"
    );
    let a = fabric.figures(3, later(31), |_| true)["a"];
    assert_eq!(
        (a.learned, a.announced, a.said),
        (10, 1, Some(later(25))),
        "w-1 missed three reports: its 40 is no fresh figure under w-2's time"
    );
    assert!(
        fabric
            .figures(3, later(26), |_| true)
            .get("a")
            .is_some_and(|a| a.learned == 10),
        "and its figures are gone for good"
    );
    let a = fabric.figures(3, later(30), |worker| worker != "w-2");
    assert!(
        a.is_empty(),
        "a worker that is no alive worker of the cluster counts for nothing"
    );
}
