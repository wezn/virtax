use std::fs;
use std::path::{Path, PathBuf};

use tokio_util::sync::CancellationToken;
use tonic::Request;
use virtax_machine::proto as machine;

use super::*;
use crate::assets::{Assets, seen};
use crate::proto::vmm_server::Vmm;
use crate::proto::{Fittings as Fitted, KernelBoot, TakeRequest, fittings};

struct Two {
    _first: tempfile::TempDir,
    _second: tempfile::TempDir,
    first: PathBuf,
    second: PathBuf,
}

fn library(root: &Path, build: &str) {
    fs::create_dir_all(root.join("init")).expect("dirs");
    fs::write(root.join("init/root"), vec![7u8; 5000]).expect("write");
    fs::write(
        root.join("init/0123abcd"),
        format!("a library, built in {build}\n").repeat(500),
    )
    .expect("write");
}

fn two() -> Two {
    let first = tempfile::tempdir().expect("a directory");
    let second = tempfile::tempdir().expect("a directory");
    library(first.path(), "/home/one/virtax");
    library(second.path(), "/home/two/virtax");
    Two {
        first: first.path().to_path_buf(),
        second: second.path().to_path_buf(),
        _first: first,
        _second: second,
    }
}

fn orders_in(cache: &Path) -> Orders {
    let storage = Storage::new(
        &cache.join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    Orders::new(storage, cache.to_path_buf(), CancellationToken::new())
}

fn state(assets: &str) -> proto::Saved {
    proto::Saved {
        bytes: crate::saved::encode(&crate::proto::saved::State {
            cpus: 1,
            memory: 1 << 30,
            assets: assets.to_owned(),
            ..Default::default()
        }),
    }
}

fn taking(from: &Path, saved: Option<proto::Saved>, seen: Option<proto::Seen>) -> TakeRequest {
    TakeRequest {
        machine: Some(machine::Machine {
            id: "virtax-carried".into(),
            cpus: 1,
            memory: 1 << 30,
            most: Some(machine::Most {
                cpus: 1,
                memory: 1 << 30,
            }),
            blocks: vec![machine::Block {
                name: "boot".into(),
                volume: "boot".into(),
            }],
            boot: Some(machine::Boot {
                by: machine::boot::By::Kernel.into(),
                block: "boot".into(),
            }),
            nets: Vec::new(),
        }),
        fittings: Some(Fitted {
            boot: Some(fittings::Boot::Kernel(KernelBoot {
                kernel: "/nowhere/bzImage".into(),
                command_line: String::new(),
                initramfs: None,
            })),
            taps: Vec::new(),
            memory: None,
            files: Vec::new(),
            state: saved,
            seen,
            assets: Some(proto::Assets {
                from: vec![from.display().to_string()],
            }),
        }),
    }
}

fn made(from: &Path, cache: &Path) -> (SeenName, PathBuf) {
    Assets {
        from: vec![from.to_path_buf()],
    }
    .shown(cache)
    .expect("shown")
    .seen(cache)
    .expect("seen")
}

async fn seen_now(orders: &Orders) -> String {
    orders
        .seen(Request::new(proto::SeenRequest {}))
        .await
        .expect("the vmm says what its machine sees")
        .into_inner()
        .assets
}

fn refusal(status: &Status) -> proto::OtherAssets {
    virtax_program::failure_detail::<proto::OtherAssets>(status, "virtax.vmm.OtherAssets")
        .unwrap_or_else(|| panic!("refused with OtherAssets, not {status:?}"))
}

#[tokio::test]
async fn two_builds_of_one_library_are_other_assets() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let (first, _) = made(&two.first, cache.path());
    let (second, _) = made(&two.second, cache.path());
    assert_ne!(first, second);
    let (again, _) = made(&two.first, cache.path());
    assert_eq!(again, first);
}

#[tokio::test]
async fn a_state_without_its_assets_at_hand_is_refused_naming_both() {
    let two = two();
    let elsewhere = tempfile::tempdir().expect("a directory");
    let (taken, _) = made(&two.first, elsewhere.path());
    let cache = tempfile::tempdir().expect("a directory");
    let (handed, _) = made(&two.second, cache.path());
    let orders = orders_in(cache.path());
    let status = orders
        .take(Request::new(taking(
            &two.second,
            Some(state(taken.as_str())),
            None,
        )))
        .await
        .expect_err("a state is not carried on over other assets");
    let other = refusal(&status);
    assert_eq!(other.taken, taken.as_str());
    assert_eq!(other.handed.as_deref(), Some(handed.as_str()));
    assert!(status.message().contains(taken.as_str()), "{status:?}");
    assert!(status.message().contains(handed.as_str()), "{status:?}");
}

#[tokio::test]
async fn a_state_is_carried_on_over_the_assets_handed_with_it() {
    let two = two();
    let elsewhere = tempfile::tempdir().expect("a directory");
    let (taken, file) = made(&two.first, elsewhere.path());
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(
            &two.second,
            Some(state(taken.as_str())),
            Some(proto::Seen {
                assets: taken.to_string(),
                file: file.display().to_string(),
            }),
        )))
        .await
        .expect("the vmm takes the machine over the assets its state names");
    assert_eq!(seen_now(&orders).await, taken.as_str());
}

#[tokio::test]
async fn a_state_is_carried_on_over_the_assets_this_worker_kept() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let (taken, _) = made(&two.first, cache.path());
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(
            &two.second,
            Some(state(taken.as_str())),
            None,
        )))
        .await
        .expect("the vmm takes the machine over the assets it kept");
    assert_eq!(seen_now(&orders).await, taken.as_str());
}

#[tokio::test]
async fn a_state_is_carried_on_over_its_own_directories_when_they_come_out_the_same() {
    let two = two();
    let elsewhere = tempfile::tempdir().expect("a directory");
    let (taken, _) = made(&two.first, elsewhere.path());
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(
            &two.first,
            Some(state(taken.as_str())),
            None,
        )))
        .await
        .expect("the vmm takes the machine over what its directories make");
    assert_eq!(seen_now(&orders).await, taken.as_str());
}

#[tokio::test]
async fn assets_handed_under_a_name_they_do_not_have_are_refused() {
    let two = two();
    let elsewhere = tempfile::tempdir().expect("a directory");
    let (taken, _) = made(&two.first, elsewhere.path());
    let (other, file) = made(&two.second, elsewhere.path());
    let named = elsewhere.path().join("named-wrongly.assets");
    fs::copy(&file, &named).expect("copied");
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    let status = orders
        .take(Request::new(taking(
            &two.second,
            Some(state(taken.as_str())),
            Some(proto::Seen {
                assets: taken.to_string(),
                file: named.display().to_string(),
            }),
        )))
        .await
        .expect_err("assets are known by their bytes, not by what they are called");
    let refused = refusal(&status);
    assert_eq!(refused.taken, taken.as_str());
    assert_eq!(refused.handed.as_deref(), Some(other.as_str()));
}

#[tokio::test]
async fn a_state_that_names_no_assets_is_refused_for_a_machine_with_assets() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    let status = orders
        .take(Request::new(taking(&two.second, Some(state("")), None)))
        .await
        .expect_err("a state that names no assets is carried on over no others");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(
        status.message().contains("names no assets"),
        "{}",
        status.message()
    );
}

#[tokio::test]
async fn a_storage_volume_has_only_one_link_even_under_another_block_name() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(&two.first, None, None)))
        .await
        .expect("taken");
    let plug = |file| {
        Request::new(proto::PlugRequest {
            plug: Some(proto::plug_request::Plug::Block(proto::PlugBlock {
                block: Some(machine::Block {
                    name: "other".into(),
                    volume: "boot".into(),
                }),
                file,
            })),
        })
    };
    let error = orders.plug(plug(None)).await.expect_err("already attached");
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("boot"));
    // A local file needs no link to the storage server.
    orders
        .plug(plug(Some("/other".into())))
        .await
        .expect("a file");
}

#[tokio::test]
async fn taking_two_blocks_of_one_storage_volume_is_refused_before_start() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    let mut request = taking(&two.first, None, None);
    request
        .machine
        .as_mut()
        .unwrap()
        .blocks
        .push(machine::Block {
            name: "other".into(),
            volume: "boot".into(),
        });
    let error = orders
        .take(Request::new(request))
        .await
        .expect_err("two links");
    assert_eq!(error.code(), Code::InvalidArgument);
    assert!(error.message().contains("boot"));
}

#[tokio::test]
async fn what_a_machine_gained_is_seen_under_a_new_name_and_carries_on() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(&two.first, None, None)))
        .await
        .expect("taken");
    let before = seen_now(&orders).await;
    let gained = two.second.join("init/0123abcd");
    orders
        .gain(Request::new(proto::GainRequest {
            file: gained.display().to_string(),
            at: "init/4567ef01".into(),
        }))
        .await
        .expect("gained");
    let after = seen_now(&orders).await;
    assert_ne!(before, after);
    assert_eq!(seen_now(&orders).await, after);
    let held_as = match &*lock(&orders.shared.holding) {
        Holding::Busy(held) => held.assets.as_ref().map(|shown| shown.name().to_string()),
        Holding::Spare => None,
    };
    assert_eq!(
        held_as.as_deref(),
        Some(after.as_str()),
        "how the vmm says its machine is built names the assets with what it gained, from the gain on"
    );

    let next = tempfile::tempdir().expect("a directory");
    let file = seen::kept(cache.path(), &after.parse().expect("a name"));
    let carried = orders_in(next.path());
    carried
        .take(Request::new(taking(
            &two.second,
            Some(state(&after)),
            Some(proto::Seen {
                assets: after.clone(),
                file: file.display().to_string(),
            }),
        )))
        .await
        .expect("the machine is carried on over what it gained");
    assert_eq!(seen_now(&carried).await, after);
    carried
        .gain(Request::new(proto::GainRequest {
            file: gained.display().to_string(),
            at: "init/89abcdef".into(),
        }))
        .await
        .expect("the carried machine gains this worker's library");
    let later = seen_now(&carried).await;
    assert_ne!(later, after);
    let opened = seen::open(&seen::kept(next.path(), &later.parse().expect("a name")))
        .expect("the gained assets open");
    assert!(opened.image.bytes() > 0);
}

fn shape() -> Shape {
    Shape {
        size: 1 << 30,
        queues: 2,
        room: Room {
            cpus: 4,
            memory: 2 << 30,
        },
        present: vec![true, true, false, true],
        reporting: true,
        blocks: vec![("data".into(), 2), ("root".into(), 1)],
    }
}

#[test]
fn a_machine_s_shape_comes_back_as_it_was_built() {
    let built = as_built(&shape());
    assert_eq!(built.present, vec![0, 1, 3]);
    assert_eq!(shape_of(&built).expect("a shape"), shape());
}

#[test]
fn a_shape_without_processors_or_queues_is_refused() {
    let mut built = as_built(&shape());
    built.room_cpus = 0;
    assert_eq!(
        shape_of(&built).err().map(|status| status.code()),
        Some(tonic::Code::InvalidArgument)
    );
    let mut built = as_built(&shape());
    built.blocks[0].queues = 0;
    assert_eq!(
        shape_of(&built).err().map(|status| status.code()),
        Some(tonic::Code::InvalidArgument)
    );
}

#[tokio::test]
async fn a_machine_taken_but_not_prepared_is_not_restored_nor_throttled() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(&two.second, None, None)))
        .await
        .expect("the machine is taken");
    let restored = orders
        .restore(Request::new(proto::RestoreRequest {
            state: Vec::new(),
            paused: None,
        }))
        .await
        .expect_err("nothing is prepared");
    assert_eq!(restored.code(), tonic::Code::FailedPrecondition);
    let throttled = orders
        .throttle(Request::new(proto::ThrottleRequest { share: 0.5 }))
        .await
        .expect_err("a machine that does not run is not throttled");
    assert_eq!(throttled.code(), tonic::Code::FailedPrecondition);
    for share in [0.0, -1.0, 1.5, f64::NAN] {
        let refused = orders
            .throttle(Request::new(proto::ThrottleRequest { share }))
            .await
            .expect_err("a share out of range is refused");
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{share}");
    }
}

fn preparing(from: &Path, assets: Option<&SeenName>) -> proto::PrepareRequest {
    let taken = taking(from, None, None);
    proto::PrepareRequest {
        machine: taken.machine,
        fittings: taken.fittings,
        built: Some(proto::AsBuilt {
            assets: assets.map(ToString::to_string),
            ..as_built(&Shape {
                blocks: vec![("boot".into(), 1)],
                ..shape()
            })
        }),
    }
}

async fn spare(orders: &Orders) -> bool {
    matches!(
        orders
            .holding(Request::new(proto::HoldingRequest {}))
            .await
            .expect("the vmm says what it holds")
            .into_inner()
            .holding,
        Some(proto::holding_answer::Holding::Spare(_))
    )
}

#[tokio::test]
async fn a_machine_is_not_prepared_over_other_assets_than_it_sees_where_it_runs() {
    let two = two();
    let elsewhere = tempfile::tempdir().expect("a directory");
    let (sees, _) = made(&two.first, elsewhere.path());
    let cache = tempfile::tempdir().expect("a directory");
    let (handed, _) = made(&two.second, cache.path());
    let orders = orders_in(cache.path());
    let status = orders
        .prepare(Request::new(preparing(&two.second, Some(&sees))))
        .await
        .expect_err("a machine is not built ahead over assets it does not see");
    let other = refusal(&status);
    assert_eq!(other.taken, sees.as_str());
    assert_eq!(other.handed.as_deref(), Some(handed.as_str()));
    assert!(spare(&orders).await, "nothing is held after the refusal");
}

#[tokio::test]
async fn a_machine_is_prepared_over_the_assets_this_worker_kept_under_the_name_it_sees() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let (sees, _) = made(&two.first, cache.path());
    let orders = orders_in(cache.path());
    let status = orders
        .prepare(Request::new(preparing(&two.second, Some(&sees))))
        .await
        .expect_err("plain memory cannot be prepared");
    assert!(
        virtax_program::failure_detail::<proto::OtherAssets>(&status, "virtax.vmm.OtherAssets")
            .is_none(),
        "the assets kept under the name it sees are the ones it is prepared over: {status:?}"
    );
    assert!(
        spare(&orders).await,
        "nothing is held after the machine is not prepared"
    );
}

/// What `end` does while it lets go of a machine's disks: it holds what the
/// vmm holds and waits, from a thread of its own, for an answer that only the
/// runtime's I/O brings. An order that looks at the vmm meanwhile must not
/// block the runtime's one worker, or that answer is never read.
#[test]
fn an_order_never_blocks_a_runtime_worker_while_what_the_vmm_holds_waits_on_the_runtime() {
    let (done, said) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("a runtime");
        let outcome = runtime.block_on(async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let cache = tempfile::tempdir().expect("a directory");
            let orders = Arc::new(orders_in(cache.path()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("a listener");
            let at = listener.local_addr().expect("an address");
            tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.expect("a caller");
                tokio::time::sleep(Duration::from_millis(300)).await;
                stream.write_all(b"x").await.expect("an answer");
            });
            let (shared, runtime) = (orders.shared.clone(), tokio::runtime::Handle::current());
            let waiting = tokio::task::spawn_blocking(move || {
                let _held = lock(&shared.holding);
                std::thread::scope(|scope| {
                    scope
                        .spawn(|| {
                            runtime.block_on(async {
                                let mut stream =
                                    tokio::net::TcpStream::connect(at).await.expect("connected");
                                let mut answer = [0u8; 1];
                                stream.read_exact(&mut answer).await.expect("the answer");
                            });
                        })
                        .join()
                        .expect("the waiting thread");
                });
            });
            tokio::time::sleep(Duration::from_millis(100)).await;
            let looking = orders.clone();
            let looked = tokio::spawn(async move {
                looking
                    .holding(Request::new(crate::proto::HoldingRequest {}))
                    .await
                    .map(|_| ())
            });
            waiting.await.expect("the holder let go");
            looked.await.expect("the look ended")
        });
        let _ = done.send(outcome.is_ok());
    });
    let answered = said
        .recv_timeout(Duration::from_secs(10))
        .expect("the vmm deadlocked: an order blocked the runtime's worker while what it holds waited on the runtime");
    assert!(answered, "the look at the vmm failed");
}

/// The window of `end`: the machine ended itself and its disks are being let
/// go. A stop or a start in it waits until `end` has said the machine is
/// stopped, never says so before; a pause, a save or a call says the machine
/// is ending.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_or_start_in_the_instant_a_machine_ends_itself_waits_until_its_disks_are_let_go() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = Arc::new(orders_in(cache.path()));
    orders
        .take(Request::new(taking(&two.first, None, None)))
        .await
        .expect("taken");
    {
        let mut holding = lock(&orders.shared.holding);
        let Holding::Busy(held) = &mut *holding else {
            panic!("the machine is taken");
        };
        held.phase = Phase::Running;
        held.run = 1;
        held.ending = true;
    }
    let stopping = orders.clone();
    let stopped = tokio::spawn(async move {
        stopping
            .stop(Request::new(crate::proto::StopRequest { grace: None }))
            .await
    });
    let starting = orders.clone();
    let started = tokio::spawn(async move {
        starting
            .start(Request::new(crate::proto::StartRequest { paused: None }))
            .await
    });
    let paused = orders
        .pause(Request::new(crate::proto::PauseRequest {}))
        .await
        .expect_err("a machine that is ending is not paused");
    assert!(
        paused.message().contains("is ending"),
        "{}",
        paused.message()
    );
    let saved = orders
        .save(Request::new(crate::proto::SaveRequest {}))
        .await
        .expect_err("a machine that is ending is not saved");
    assert!(saved.message().contains("is ending"), "{}", saved.message());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !stopped.is_finished(),
        "a stop said the machine is stopped while its disks were still being let go"
    );
    assert!(
        !started.is_finished(),
        "a start went on while the machine's disks were still being let go"
    );
    {
        let shared = orders.shared.clone();
        tokio::task::spawn_blocking(move || {
            let mut holding = lock(&shared.holding);
            if let Holding::Busy(held) = &mut *holding {
                held.ending = false;
                held.phase = Phase::Stopped;
            }
            shared.publish(&holding);
            shared.ended.notify_all();
        })
        .await
        .expect("the end is done");
    }
    let stopped = tokio::time::timeout(Duration::from_secs(5), stopped)
        .await
        .expect("the stop answers once the machine is stopped")
        .expect("the stop ended");
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .expect("the start answers once the machine is stopped")
        .expect("the start ended")
        .expect_err("this machine's kernel is nowhere, so it does not start");
    let stopped = stopped.expect_err("the machine was stopped already, by its own end");
    assert!(
        stopped.message().contains("phase it is in"),
        "{}",
        stopped.message()
    );
}

/// What `end` takes of a machine and drops, here one whose drop panics, as a
/// device's or a Lease's may.
struct PanicsOnDrop;

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        panic!("a device of the machine panics as it is let go");
    }
}

/// A panic while `end` lets go of a machine leaves it stopped, and a stop
/// that waited for the end answers instead of waiting for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_panic_while_a_machine_that_ended_itself_is_let_go_leaves_it_stopped_and_nothing_waiting()
{
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = Arc::new(orders_in(cache.path()));
    orders
        .take(Request::new(taking(&two.first, None, None)))
        .await
        .expect("taken");
    {
        let mut holding = lock(&orders.shared.holding);
        let Holding::Busy(held) = &mut *holding else {
            panic!("the machine is taken");
        };
        held.phase = Phase::Running;
        held.run = 1;
        held.ending = true;
    }
    let stopping = orders.clone();
    let stopped = tokio::spawn(async move {
        stopping
            .stop(Request::new(crate::proto::StopRequest { grace: None }))
            .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!stopped.is_finished(), "the stop waits for the end");
    let shared = orders.shared.clone();
    let panicked = tokio::task::spawn_blocking(move || {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            shared.let_go(1, PanicsOnDrop);
        }))
        .is_err()
    })
    .await
    .expect("the end ran");
    assert!(panicked, "the drop panicked");
    tokio::time::timeout(Duration::from_secs(5), stopped)
        .await
        .expect("the stop answers after the end panicked")
        .expect("the stop ended")
        .expect_err("the machine is stopped already");
    let holding = lock(&orders.shared.holding);
    let Holding::Busy(held) = &*holding else {
        panic!("the machine is still held");
    };
    assert!(!held.ending, "the machine is no longer ending");
    assert_eq!(held.phase, Phase::Stopped);
}

#[test]
#[cfg(target_arch = "x86_64")]
fn a_host_that_shows_less_than_the_machine_was_shown_refuses_it_naming_what_it_lacks() {
    let shown: crate::vm::arch::Shown = "leaf 0x7.0 Ecx 0x80, leaf 0x80000008.0 Ebx 0x100000"
        .parse()
        .expect("it reads");
    let more = "leaf 0x7.0 Ecx 0xff, leaf 0x80000008.0 Ebx 0x300000"
        .parse()
        .expect("it reads");
    assert!(shows(&shown, &more).is_ok());
    let less = "leaf 0x80000008.0 Ebx 0x100000".parse().expect("it reads");
    let refused = shows(&shown, &less).expect_err("the host lacks bit 7 of leaf 7");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    let detail: proto::CannotShow =
        virtax_program::failure_detail(&refused, "virtax.vmm.CannotShow").expect("it says what");
    assert_eq!(detail.lacks, ["leaf 0x7.0 Ecx 0x80 (bit 7)"]);
}

#[test]
#[cfg(target_arch = "aarch64")]
fn a_host_with_different_arm_feature_fields_names_the_register_it_cannot_show() {
    let shown = "aarch64-gicv3-its-v1/1/4/0/0/0/0/0/0/0/0/0/0/0/0"
        .parse()
        .expect("the saved features");
    let host = "aarch64-gicv3-its-v1/1/5/0/0/0/0/0/0/0/0/0/0/0/0"
        .parse()
        .expect("the host features");
    assert!(shows(&shown, &shown).is_ok());
    // An extra bit in a multi-bit ARM field can change its meaning.
    let refused = shows(&shown, &host).expect_err("the feature field differs");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    let detail: proto::CannotShow =
        virtax_program::failure_detail(&refused, "virtax.vmm.CannotShow").expect("a reason");
    assert_eq!(
        detail.lacks,
        ["ARM CPU register 0xc020 requires 0x4, has 0x5"]
    );
}

/// A later build may write what a machine is shown in a form this one cannot
/// read: it is not compared, and the restore decides.
#[test]
fn what_a_machine_is_shown_that_cannot_be_read_is_not_compared() {
    for later in ["leaf seven", "leaf 0x7.0 Ecx 0x80 avx512f", "cpu model 85"] {
        assert!(shows_here(later).is_ok(), "{later}");
    }
}
