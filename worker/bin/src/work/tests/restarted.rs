//! A storage server started again while it was carrying out an order that is
//! not given again on a new conversation: its waiter is failed at once, and
//! the next try gives the order again.

use super::*;

fn waited(on: Awaited, seconds: u64) -> Want {
    Want::Wait { on, seconds }
}

/// A bench whose worker waits on a silent storage server as long as it does
/// in production: the shorter silences of the tests would give the cut
/// orders again on their own.
async fn bench() -> Bench {
    Bench::with_silences(Silences {
        any: Duration::from_secs(60),
        saving: Duration::from_secs(300),
    })
    .await
}

async fn until_counted(bench: &Bench, count: impl Fn(&Here) -> usize, at_least: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while count(&bench.here.lock().unwrap()) < at_least {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the order came to the storage server");
}

/// A hibernation whose save of the machine's memory the storage server's
/// restart cuts: the save is ordered again and the hibernation completes,
/// in seconds.
#[tokio::test]
async fn a_hibernation_whose_save_a_storage_restart_cuts_is_tried_again_and_completes() {
    let bench = bench().await;
    bench.create("m-saved", "10.64.0.3").await;
    want(&bench.local, phase_of("m-saved", Phase::Running)).await;
    bench.here.lock().unwrap().saving_slowly = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-saved".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    until_counted(&bench, |here| here.saves, 1).await;
    restart_storage(&bench.here);
    tokio::time::sleep(Duration::from_millis(200)).await;
    bench.here.lock().unwrap().saving_slowly = false;
    want(
        &bench.local,
        waited(
            Awaited::Phase {
                machine: "m-saved".into(),
                phase: Phase::Hibernated,
            },
            30,
        ),
    )
    .await;
    assert!(
        bench.here.lock().unwrap().saves >= 2,
        "the save was ordered again"
    );
    bench.end().await;
}

/// A point whose freeze of the machine's disk the storage server's restart
/// cuts: the freeze is ordered again on the next try and the point is
/// ready, without waiting the freeze's patience out.
#[tokio::test]
async fn a_point_whose_freeze_a_storage_restart_cuts_is_tried_again_and_is_ready() {
    let bench = bench().await;
    bench.create("m-frozen", "10.64.0.3").await;
    want(&bench.local, phase_of("m-frozen", Phase::Running)).await;
    bench.here.lock().unwrap().freezing_slowly = true;
    want(
        &bench.local,
        Want::Capture {
            machine: "m-frozen".into(),
            point: "p-frozen".into(),
        },
    )
    .await;
    until_counted(&bench, |here| here.freeze_orders, 1).await;
    restart_storage(&bench.here);
    tokio::time::sleep(Duration::from_millis(200)).await;
    bench.here.lock().unwrap().freezing_slowly = false;
    want(
        &bench.local,
        waited(
            Awaited::Ready {
                point: "p-frozen".into(),
            },
            20,
        ),
    )
    .await;
    assert!(
        bench.here.lock().unwrap().freeze_orders >= 2,
        "the freeze was ordered again"
    );
    want(&bench.local, phase_of("m-frozen", Phase::Running)).await;
    bench.end().await;
}
