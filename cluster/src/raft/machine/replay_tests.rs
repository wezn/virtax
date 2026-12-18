use std::collections::BTreeSet;

use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::type_config::alias::{CommittedLeaderIdOf, MembershipOf};
use openraft::vote::RaftLeaderId;

use super::*;
use crate::proto::{self, change::Change as Kind};
use crate::raft::Proposal;

fn id(index: u64) -> LogIdOf<Types> {
    LogIdOf::<Types>::new(CommittedLeaderIdOf::<Types>::new(1, 7), index)
}

fn proposed(change: Kind) -> Proposal {
    Proposal {
        from: String::from("ctl-0"),
        change: proto::Change {
            change: Some(change),
        }
        .encode_to_vec(),
        trace: None,
    }
}

/// The entry at `index`: a worker joins, a network is made, a worker that
/// joined drains, and now and then the voters change.
fn entry(index: u64) -> EntryOf<Types> {
    if index.is_multiple_of(17) {
        let voters: BTreeSet<u64> = [1, 1 + index % 2].into_iter().collect();
        return EntryOf::<Types>::new_membership(
            id(index),
            MembershipOf::<Types>::new_with_defaults(vec![voters.clone()], voters),
        );
    }
    let change = match index % 3 {
        0 => Kind::Join(proto::JoinNode {
            name: format!("w{index}"),
            at: format!("10.0.{}.{}", index / 200, index % 200),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
        }),
        1 => Kind::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: format!("n{index}"),
            made: None,
            described: None,
            range: None,
        }),
        _ => Kind::Drain(proto::DrainNode {
            node: format!("w{}", index - 2),
        }),
    };
    EntryOf::<Types>::new_normal(id(index), proposed(change))
}

/// The state, membership and position of a node that applied the first
/// `through` entries and never stopped.
fn uncrashed(through: u64) -> (State, StoredMembershipOf<Types>, Option<LogIdOf<Types>>) {
    let mut kept = Kept {
        applied: None,
        membership: StoredMembershipOf::<Types>::default(),
        state: Box::new({
            let mut state = State::default();
            crate::rules::fifth::raised(&mut state);
            state
        }),
        touched: Default::default(),
    };
    for index in 1..=through {
        applied_one(&mut kept, &crate::told::Told::default(), entry(index)).expect("applied");
    }
    (*kept.state, kept.membership, kept.applied)
}

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % sides
    }
}

struct Node {
    directory: std::path::PathBuf,
    log: Log,
    machine: Machine,
}

impl Node {
    async fn open(directory: &std::path::Path, keeping: usize) -> Self {
        let mut log = Log::open(&directory.join("log")).expect("the log opens");
        let mut machine = Machine::open_raised(&directory.join("state.sqlite"), &mut log)
            .await
            .expect("the state opens");
        machine.keep_after_entries = keeping;
        Self {
            directory: directory.to_owned(),
            log,
            machine,
        }
    }

    /// Stops as a crash would: nothing is kept on the way out.
    async fn killed(self, keeping: usize) -> Self {
        let directory = self.directory.clone();
        let mut machine = self.machine;
        if let Some(mut keeping) = machine.keeping.take() {
            keeping.kill();
        }
        drop(machine.store.take());
        std::mem::forget(machine);
        drop(self.log);
        Self::open(&directory, keeping).await
    }

    async fn written(&mut self, from: u64, to: u64) {
        self.log
            .append((from..=to).map(entry), IOFlushed::noop())
            .await
            .expect("appended");
        self.log
            .save_committed(Some(id(to)))
            .await
            .expect("committed");
    }

    async fn applied(&mut self, from: u64, to: u64) {
        let entries = (from..=to).map(|index| Ok((entry(index), None)));
        self.machine
            .apply(tokio_stream::iter(entries))
            .await
            .expect("applied");
    }

    async fn is_as_uncrashed(&mut self, through: u64, case: &str) {
        let (state, membership, applied) = uncrashed(through);
        let (at, kept_membership) = self.machine.applied_state().await.expect("read");
        assert_eq!(at, applied, "{case}: the position");
        assert_eq!(kept_membership, membership, "{case}: the membership");
        assert!(*self.machine.kept.state == state, "{case}: the state");
        assert!(
            *self.machine.shared.current().state == state,
            "{case}: the state the node starts with is what it had applied"
        );
    }
}

#[tokio::test]
async fn a_node_killed_anywhere_between_keeps_starts_again_as_a_node_that_never_stopped() {
    const ENTRIES: u64 = 90;
    for seed in 1..=40 {
        let directory = tempfile::tempdir().expect("a directory");
        let mut dice = Dice(seed);
        let keeping = usize::try_from(2 + dice.roll(10)).expect("small");
        let mut node = Node::open(directory.path(), keeping).await;
        let mut done = 0;
        while done < ENTRIES {
            let to = (done + 1 + dice.roll(7)).min(ENTRIES);
            node.written(done + 1, to).await;
            if dice.roll(6) == 0 {
                node = node.killed(keeping).await;
                node.is_as_uncrashed(
                    to,
                    &format!("seed {seed}: killed before applying through {to}"),
                )
                .await;
                done = to;
                continue;
            }
            node.applied(done + 1, to).await;
            done = to;
            match dice.roll(8) {
                0 => {
                    let _ = node.machine.get_snapshot_builder().await;
                    node = node.killed(keeping).await;
                    node.is_as_uncrashed(
                        done,
                        &format!("seed {seed}: killed after keeping for a snapshot at {done}"),
                    )
                    .await;
                }
                1 => {
                    let _ = node.machine.get_snapshot_builder().await;
                    node.log.purge(id(done)).await.expect("purged");
                    node = node.killed(keeping).await;
                    node.is_as_uncrashed(
                        done,
                        &format!("seed {seed}: killed after a purge at {done}"),
                    )
                    .await;
                }
                2 => {
                    node.log
                        .purge(id(done))
                        .await
                        .expect("held back, not failed");
                    node = node.killed(keeping).await;
                    node.is_as_uncrashed(
                        done,
                        &format!(
                            "seed {seed}: killed after a purge asked past the kept state at {done}"
                        ),
                    )
                    .await;
                }
                3 => {
                    node = node.killed(keeping).await;
                    node.is_as_uncrashed(
                        done,
                        &format!("seed {seed}: killed after applying through {done}"),
                    )
                    .await;
                }
                _ => {}
            }
        }
        node = node.killed(keeping).await;
        node.is_as_uncrashed(ENTRIES, &format!("seed {seed}: at the end"))
            .await;
    }
}

#[tokio::test]
async fn an_entry_is_applied_only_once_it_is_on_disk() {
    let directory = tempfile::tempdir().expect("a directory");
    let Node {
        mut log,
        mut machine,
        ..
    } = Node::open(directory.path(), 500).await;
    let applying = tokio::spawn(async move {
        machine
            .apply(tokio_stream::iter([Ok((entry(1), None))]))
            .await
            .expect("applied");
        machine
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !applying.is_finished(),
        "a learner told an entry is committed before its own copy is written waits for it"
    );
    log.append([entry(1)], IOFlushed::noop())
        .await
        .expect("appended");
    let machine = tokio::time::timeout(Duration::from_secs(5), applying)
        .await
        .expect("applied once written")
        .expect("the task");
    assert_eq!(machine.kept.applied, Some(id(1)));
    std::mem::forget(machine);
}

#[tokio::test]
async fn a_node_whose_commit_was_told_ahead_of_its_log_starts_from_what_its_log_holds() {
    let directory = tempfile::tempdir().expect("a directory");
    let mut node = Node::open(directory.path(), 500).await;
    node.written(1, 5).await;
    node.log
        .save_committed(Some(id(9)))
        .await
        .expect("committed");
    let mut node = node.killed(500).await;
    node.is_as_uncrashed(5, "a commit told past the log").await;
}

#[tokio::test]
async fn a_node_that_stops_keeps_its_state_and_needs_no_log_to_start_again() {
    let directory = tempfile::tempdir().expect("a directory");
    let mut node = Node::open(directory.path(), 500).await;
    node.written(1, 40).await;
    node.applied(1, 40).await;
    let shared = node.machine.shared();
    drop(node.machine);
    assert!(
        shared.stopped(Duration::from_secs(1)).await,
        "the machine says it stopped"
    );
    drop(node.log);
    std::fs::remove_dir_all(directory.path().join("log")).expect("the log is gone");
    let mut node = Node::open(directory.path(), 500).await;
    node.is_as_uncrashed(40, "stopped, then started without its log")
        .await;
}
