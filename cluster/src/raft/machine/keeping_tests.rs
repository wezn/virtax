//! The keep off the apply step: from the raise to the fifth rules a node
//! keeps its state in its store of rows on the keeper's thread. A keeper
//! that falls behind never holds applying up, and the log is let go of only
//! up to the last keep that is durable; a node killed between applying and
//! keeping starts again from the store's position and applies the log
//! after it.

use openraft::storage::IOFlushed;

use super::logged::{applied, entries, generated, raise};
use super::*;
use crate::proto::{self, change::Change as Kind};
use keeping::Keeping;

const FIFTH: proto::Applies = proto::Applies { from: 1, to: 5 };

fn built(node: &str) -> proto::Change {
    proto::Change {
        change: Some(Kind::Built(proto::Built {
            node: String::from(node),
            build: String::from("b"),
            applies: Some(FIFTH),
            size: None,
        })),
    }
}

/// Every node's build said to apply the fifth rules, the raise to them and
/// a generated log after it: with how many changes end at the raise.
fn changes() -> (Vec<proto::Change>, usize) {
    let mut changes = vec![raise(4), built("ctl-0"), built("w1"), built("w2"), raise(5)];
    let raised = changes.len();
    changes.extend(generated());
    (changes, raised)
}

/// A log holding `changes`, none committed yet, and a machine of the fifth
/// rules opened over it at `directory`, which has applied none: a machine
/// opened over committed entries applies them as it opens.
async fn opened(directory: &Path, changes: &[proto::Change]) -> (Log, Machine) {
    let mut log = Log::open(&directory.join("log")).expect("the log opens");
    log.append(entries(changes), IOFlushed::noop())
        .await
        .expect("appended");
    let machine = Machine::open_applying(&directory.join("state.sqlite"), &mut log, FIFTH)
        .await
        .expect("the state opens");
    (log, machine)
}

async fn applying(machine: &mut Machine, entries: &[EntryOf<Types>]) {
    machine
        .apply(tokio_stream::iter(
            entries.iter().cloned().map(|entry| Ok((entry, None))),
        ))
        .await
        .expect("applied");
}

#[tokio::test]
async fn a_keeper_that_falls_behind_never_holds_applying_up_and_the_log_waits_for_its_keeps() {
    let (changes, raised) = changes();
    let all = entries(&changes);
    let directory = tempfile::tempdir().expect("a directory");
    let (log, mut machine) = opened(directory.path(), &changes).await;
    applying(&mut machine, &all[..raised]).await;
    machine.keep().expect("the raise is kept");
    let kept_at = log.kept();
    let at_the_raise = kept_at.load(Ordering::Acquire);
    assert_eq!(
        at_the_raise,
        raised as u64 + 1,
        "the log is let go of up to the raise, kept"
    );
    let keeping = machine
        .keeping
        .as_ref()
        .expect("kept by rows from the raise");
    keeping.stall();
    let mut told = machine.shared().agreed();
    for batch in all[raised..].chunks(3) {
        applying(&mut machine, batch).await;
    }
    let mut last_told = None;
    while let Ok(agreed) = told.try_recv() {
        last_told = Some(agreed.at);
    }
    assert_eq!(
        last_told,
        Some(Position(changes.len() as u64)),
        "every change was told as agreed before it was kept"
    );
    let keeping = machine.keeping.as_ref().expect("still kept by rows");
    assert!(
        keeping.holds_back(),
        "with the channel full, applying lays its hands over one another and goes on"
    );
    assert_eq!(
        kept_at.load(Ordering::Acquire),
        at_the_raise,
        "nothing after the last durable keep is let go of"
    );
    assert_eq!(
        keeping
            .durable()
            .and_then(|at| at.applied)
            .map(|id| id.index),
        Some(raised as u64),
        "the keeper wrote nothing while stalled"
    );
    assert!(
        *machine.shared().current().state == applied(&changes),
        "readers were handed every change before it was kept"
    );
    keeping.go_on();
    machine.keep().expect("kept once the keeper goes on");
    assert_eq!(
        kept_at.load(Ordering::Acquire),
        changes.len() as u64 + 1,
        "once kept, the whole log may be let go of"
    );
    let state = State::clone(&machine.kept.state);
    drop(machine);
    let store = Keeper::open(&store_place(&directory.path().join("state.sqlite")))
        .expect("the store opens");
    let (at, kept) = store.read().expect("read").expect("a position");
    assert_eq!(at.applied.map(|id| id.index), Some(changes.len() as u64));
    assert!(kept == state, "the store holds the state at its position");
}

#[tokio::test]
async fn a_node_killed_between_applying_and_keeping_starts_from_the_keep_and_applies_the_rest() {
    let (changes, raised) = changes();
    let all = entries(&changes);
    let directory = tempfile::tempdir().expect("a directory");
    let (log, mut machine) = opened(directory.path(), &changes).await;
    applying(&mut machine, &all[..raised]).await;
    machine.keep().expect("the raise is kept");
    machine
        .keeping
        .as_ref()
        .expect("kept by rows from the raise")
        .stall();
    applying(&mut machine, &all[raised..]).await;
    machine.keeping.as_mut().expect("still kept by rows").kill();
    machine.on_disk = machine.kept.applied;
    drop(machine);
    drop(log);

    let store = Keeper::open(&store_place(&directory.path().join("state.sqlite")))
        .expect("the store opens");
    let (at, _) = store.read().expect("read").expect("a position");
    assert_eq!(
        at.applied.map(|id| id.index),
        Some(raised as u64),
        "the store stands at the last keep before the kill"
    );
    drop(store);

    let mut log = Log::open(&directory.path().join("log")).expect("the log opens again");
    let last = all.last().map(|entry| entry.log_id).expect("entries");
    log.save_committed(Some(last)).await.expect("committed");
    let machine = Machine::open_applying(&directory.path().join("state.sqlite"), &mut log, FIFTH)
        .await
        .expect("the state opens again");
    assert_eq!(
        machine.kept.applied.map(|id| id.index),
        Some(changes.len() as u64),
        "it applies the log after the store's position"
    );
    assert!(
        *machine.kept.state == applied(&changes),
        "and ends where the node was"
    );
}

#[tokio::test]
async fn hands_laid_over_one_another_keep_what_the_last_left() {
    let (changes, raised) = changes();
    let all = entries(&changes);
    let directory = tempfile::tempdir().expect("a directory");
    let (_log, mut machine) = opened(directory.path(), &changes).await;
    applying(&mut machine, &all[..raised]).await;
    machine.keep().expect("the raise is kept");
    machine
        .keeping
        .as_ref()
        .expect("kept by rows from the raise")
        .stall();
    for entry in &all[raised..] {
        applying(&mut machine, std::slice::from_ref(entry)).await;
    }
    machine.keeping.as_ref().expect("kept by rows").go_on();
    machine.keep().expect("kept");
    let state = State::clone(&machine.kept.state);
    drop(machine);
    let store = Keeper::open(&store_place(&directory.path().join("state.sqlite")))
        .expect("the store opens");
    let (_, kept) = store.read().expect("read").expect("a position");
    assert!(
        kept == state,
        "every change's rows, merged by key, leave the store at the state"
    );
}

fn network(id: String) -> proto::Change {
    proto::Change {
        change: Some(Kind::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id,
            made: None,
            described: None,
            range: None,
        })),
    }
}

/// Waits, at most five seconds, until the node says it cannot keep its
/// state, and says why.
async fn unkept(machine: &Machine) -> String {
    let mut said = machine.shared().unkept.subscribe();
    tokio::time::timeout(Duration::from_secs(5), said.wait_for(Option::is_some))
        .await
        .expect("the node says it cannot keep its state")
        .expect("said")
        .clone()
        .expect("some words")
}

/// The store's position and state, read once `machine` is dropped.
fn kept_after(directory: &Path, machine: Machine) -> (u64, State) {
    drop(machine);
    let store =
        Keeper::open(&store_place(&directory.join("state.sqlite"))).expect("the store opens");
    let (at, kept) = store.read().expect("read").expect("a position");
    (at.applied.map_or(0, |id| id.index), kept)
}

#[tokio::test]
async fn a_row_whose_key_the_store_cannot_keep_is_said_and_the_node_goes_on_applying_until_it_is_deleted()
 {
    let (mut changes, raised) = changes();
    let id = "n".repeat(70_000);
    changes.push(network(id.clone()));
    let made = changes.len();
    changes.push(network(String::from("after")));
    changes.push(proto::Change {
        change: Some(Kind::RemoveNetwork(proto::RemoveNetwork {
            network: id.clone(),
        })),
    });
    let all = entries(&changes);
    let directory = tempfile::tempdir().expect("a directory");
    let (_log, mut machine) = opened(directory.path(), &changes).await;
    applying(&mut machine, &all[..raised]).await;
    machine.keep().expect("the raise is kept");
    applying(&mut machine, &all[raised..made]).await;
    assert_eq!(
        unkept(&machine).await,
        format!(
            "this node cannot keep its state: a row of networks has a key of 70002 bytes, longer than the 65535 bytes the store keeps, made by a change at or before log position {made}: delete that thing through the API, and the next keep goes through"
        ),
        "the keep fails in words, which the node says"
    );
    assert!(machine.keeping.as_ref().is_some_and(Keeping::running));
    assert_eq!(machine.shared().held(), None, "nothing holds it up");

    tokio::time::timeout(
        Duration::from_secs(5),
        applying(&mut machine, &all[made..made + 1]),
    )
    .await
    .expect("the node goes on applying");
    let networks = |machine: &Machine, id: &str| {
        machine
            .shared()
            .current()
            .state
            .table::<crate::state::Networks>()
            .get(&String::from(id))
            .is_some()
    };
    assert!(networks(&machine, "after"));
    assert_ne!(
        machine.kept_at.load(Ordering::Acquire),
        changes.len() as u64 + 1,
        "the log is not let go of past the last keep"
    );

    applying(&mut machine, &all[made + 1..]).await;
    machine
        .keep()
        .expect("once the thing is deleted the keep goes through");
    assert_eq!(
        machine.shared().unkept(),
        None,
        "and the node says nothing more"
    );
    let state = State::clone(&machine.kept.state);
    assert!(!networks(&machine, &id));
    let (at, kept) = kept_after(directory.path(), machine);
    assert_eq!(at, changes.len() as u64);
    assert!(kept == state, "the store holds everything applied");
}

#[tokio::test]
async fn a_node_whose_keeps_fail_says_so_goes_on_applying_and_keeps_everything_once_they_succeed() {
    let (changes, raised) = changes();
    let all = entries(&changes);
    let directory = tempfile::tempdir().expect("a directory");
    let (_log, mut machine) = opened(directory.path(), &changes).await;
    applying(&mut machine, &all[..raised]).await;
    machine.keep().expect("the raise is kept");
    let half = raised + (all.len() - raised) / 2;
    machine.keeping.as_ref().expect("kept by rows").fail(true);
    applying(&mut machine, &all[raised..half]).await;
    assert_eq!(
        unkept(&machine).await,
        "this node cannot keep its state: the keep fails, for a test"
    );
    tokio::time::timeout(Duration::from_secs(5), applying(&mut machine, &all[half..]))
        .await
        .expect("the node goes on applying while its keeps fail");
    assert!(*machine.shared().current().state == applied(&changes));
    assert!(
        machine.keep().is_err(),
        "a keep waited for says the keeper's words"
    );

    machine.keeping.as_ref().expect("kept by rows").fail(false);
    machine.keep().expect("kept once the keeps succeed");
    assert_eq!(machine.shared().unkept(), None);
    let state = State::clone(&machine.kept.state);
    let (at, kept) = kept_after(directory.path(), machine);
    assert_eq!(at, changes.len() as u64);
    assert!(kept == state, "everything applied is kept");
}

#[tokio::test]
async fn a_keeper_whose_store_panicked_ends_and_the_node_keeps_the_state_whole_into_the_store_opened_anew()
 {
    let (changes, raised) = changes();
    let all = entries(&changes);
    let directory = tempfile::tempdir().expect("a directory");
    let (_log, mut machine) = opened(directory.path(), &changes).await;
    applying(&mut machine, &all[..raised]).await;
    machine.keep().expect("the raise is kept");
    let half = raised + (all.len() - raised) / 2;
    machine.keeping.as_ref().expect("kept by rows").panic_next();
    applying(&mut machine, &all[raised..half]).await;
    assert_eq!(
        unkept(&machine).await,
        "this node cannot keep its state: the state's keeper ended: the store panicked in a keep: the store panics, for a test"
    );
    applying(&mut machine, &all[half..]).await;
    assert_eq!(
        machine.shared().unkept(),
        None,
        "the next apply keeps the state whole into the store opened anew"
    );
    assert!(machine.keeping.as_ref().is_some_and(Keeping::running));
    machine.keep().expect("kept");
    let state = State::clone(&machine.kept.state);
    let (at, kept) = kept_after(directory.path(), machine);
    assert_eq!(at, changes.len() as u64);
    assert!(kept == state);
}

/// The door looks at the keys of a change only from `LOOKED_AT_FROM`
/// bytes: it holds while no key a change puts is longer than twice the
/// change and a few bytes, as in every change of the generated log.
#[test]
fn no_key_a_change_of_the_generated_log_puts_is_longer_than_twice_the_change_and_a_few_bytes() {
    use prost::Message as _;
    let mut state = State::default();
    let mut longest = 0_i64;
    for change in generated() {
        let encoded = change.encoded_len();
        let noted = crate::apply::apply_noting(&mut state, change);
        crate::state::each_put_key(&state, &noted.touched, |_, key| {
            longest = longest.max(key.len() as i64 - 2 * encoded as i64);
            Ok::<(), ()>(())
        })
        .expect("looked at");
    }
    assert!(longest <= 64, "a key {longest} bytes past twice its change");
}

#[tokio::test]
async fn a_node_whose_keeps_fail_gives_its_current_snapshot_from_memory() {
    let (changes, raised) = changes();
    let all = entries(&changes);
    let directory = tempfile::tempdir().expect("a directory");
    let (_log, mut machine) = opened(directory.path(), &changes).await;
    applying(&mut machine, &all[..raised]).await;
    machine.keep().expect("the raise is kept");
    machine.keeping.as_ref().expect("kept by rows").fail(true);
    applying(&mut machine, &all[raised..]).await;
    unkept(&machine).await;
    let snapshot = machine
        .get_current_snapshot()
        .await
        .expect("a leader that cannot keep still gives its snapshot")
        .expect("a snapshot");
    assert_eq!(
        snapshot.meta.last_log_id.map(|id| id.index),
        Some(changes.len() as u64),
        "standing where the state as applied stands"
    );
    assert!(
        machine.shared().unkept().is_some(),
        "and it still says it cannot keep"
    );
}
