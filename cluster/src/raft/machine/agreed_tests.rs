use std::sync::Arc;

use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::type_config::alias::CommittedLeaderIdOf;
use openraft::vote::RaftLeaderId;
use tokio_stream::StreamExt;

use super::*;
use crate::agreed::MOST_BYTES;
use crate::proto::{self, change::Change as Kind};
use crate::raft::Proposal;
use crate::repository::{Behind, Repository};

fn id(index: u64) -> LogIdOf<Types> {
    LogIdOf::<Types>::new(CommittedLeaderIdOf::<Types>::new(1, 7), index)
}

/// The entry at `index`: a network is made, described by a name `bytes`
/// long; a name past the cluster's limit is refused, but the change is agreed
/// and told all the same.
fn entry(index: u64, bytes: usize) -> EntryOf<Types> {
    let change = proto::Change {
        change: Some(Kind::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: format!("n{index}"),
            made: None,
            described: (bytes > 0).then(|| virtax_machine::proto::Described {
                name: Some("n".repeat(bytes)),
                labels: None,
                tags: None,
            }),
            range: None,
        })),
    };
    EntryOf::<Types>::new_normal(
        id(index),
        Proposal {
            from: String::from("ctl-0"),
            change: change.encode_to_vec(),
            trace: None,
        },
    )
}

async fn applied(log: &mut Log, machine: &mut Machine, from: u64, to: u64, bytes: usize) {
    log.append(
        (from..=to).map(|index| entry(index, bytes)),
        IOFlushed::noop(),
    )
    .await
    .expect("appended");
    log.save_committed(Some(id(to))).await.expect("committed");
    for index in from..=to {
        machine
            .apply(tokio_stream::iter([Ok((entry(index, bytes), None))]))
            .await
            .expect("applied");
    }
}

#[tokio::test]
async fn a_follower_too_slow_for_large_changes_is_told_it_is_behind_and_reads_the_state_again() {
    const LARGE: usize = crate::LARGEST_CHANGE - 64;
    const COUNT: u64 = 40;
    let directory = tempfile::tempdir().expect("a directory");
    let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
    let mut machine = Machine::open_raised(&directory.path().join("state.sqlite"), &mut log)
        .await
        .expect("the state opens");
    log.rules()
        .store(crate::raft::entry::COMPACT_RULES, Ordering::Release);
    let repository = Repository::new(Some(Arc::clone(&machine.shared)), "ctl-0");
    let mut slow = repository.changes();
    applied(&mut log, &mut machine, 1, COUNT - 1, LARGE).await;
    applied(&mut log, &mut machine, COUNT, COUNT, 0).await;
    let (held, bytes) = machine.shared.agreed.holding();
    assert!(
        bytes <= MOST_BYTES,
        "{held} changes of {bytes} bytes held, past {MOST_BYTES}"
    );
    let missed = COUNT - held as u64;
    assert!(missed > 0, "every change is still held");
    let Some(Err(Behind(behind))) = slow.next().await else {
        panic!("the slow follower is not told it is behind");
    };
    assert_eq!(behind, missed);
    let (at, state) = repository.agreed();
    assert_eq!(at, Position(COUNT), "the state read again is the newest");
    assert!(
        state
            .table::<crate::state::Networks>()
            .get(&format!("n{COUNT}"))
            .is_some(),
        "the state read again holds the newest change"
    );
    let mut heard = Vec::new();
    applied(&mut log, &mut machine, COUNT + 1, COUNT + 1, 0).await;
    while let Some(Ok(agreed)) = slow.next().await {
        heard.push(agreed.at.0);
        if agreed.at.0 == COUNT + 1 {
            break;
        }
    }
    assert_eq!(
        heard,
        (missed + 1..=COUNT + 1).collect::<Vec<_>>(),
        "after it is told it is behind, the follower hears every change still held and what comes after, in order"
    );
}
