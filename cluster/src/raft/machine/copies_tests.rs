#![allow(deprecated, reason = "tests build and read agreed states whole")]
use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::type_config::alias::CommittedLeaderIdOf;
use openraft::vote::RaftLeaderId;

use super::*;
use crate::proto::{self, change::Change as Kind};
use crate::raft::Proposal;
use crate::state::Carried;

fn id(index: u64) -> LogIdOf<Types> {
    LogIdOf::<Types>::new(CommittedLeaderIdOf::<Types>::new(1, 7), index)
}

fn entry(index: u64, change: Kind) -> EntryOf<Types> {
    EntryOf::<Types>::new_normal(
        id(index),
        Proposal {
            from: String::from("ctl-0"),
            change: proto::Change {
                change: Some(change),
            }
            .encode_to_vec(),
            trace: None,
        },
    )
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

/// The change at `index` of a run cast by `dice`: workers join and drain,
/// networks are made, renamed and removed, some of them refused.
fn change(index: u64, dice: &mut Dice) -> Kind {
    let earlier = |dice: &mut Dice| index.saturating_sub(1 + dice.roll(20));
    match dice.roll(5) {
        0 => Kind::Join(proto::JoinNode {
            name: format!("w{index}"),
            at: format!("10.0.{}.{}", index / 200, index % 200),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
        }),
        1 => Kind::Drain(proto::DrainNode {
            node: format!("w{}", earlier(dice)),
        }),
        2 => Kind::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: format!("n{index}"),
            made: None,
            described: None,
            range: None,
        }),
        3 => Kind::UpdateNetwork(proto::UpdateNetwork {
            extern_: None,
            network: format!("n{}", earlier(dice)),
            described: Some(virtax_machine::proto::Described {
                name: Some(format!("named at {index}")),
                labels: None,
                tags: None,
            }),
        }),
        _ => Kind::RemoveNetwork(proto::RemoveNetwork {
            network: format!("n{}", earlier(dice)),
        }),
    }
}

/// What applying entries makes, apart from any machine: the reference the
/// readers' state and the machine's own are compared with.
struct Reference(Kept);

impl Reference {
    fn new() -> Self {
        Self(Kept {
            applied: None,
            membership: StoredMembershipOf::<Types>::default(),
            state: Box::new({
                let mut state = State::default();
                crate::rules::fifth::raised(&mut state);
                state
            }),
            touched: Default::default(),
        })
    }

    fn apply(&mut self, entry: EntryOf<Types>) {
        applied_one(&mut self.0, &crate::told::Told::default(), entry).expect("applied");
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot::Version(Arc::new(State::clone(&self.0.state)))
    }
}

async fn open(directory: &std::path::Path) -> (Log, Machine) {
    let mut log = Log::open(&directory.join("log")).expect("the log opens");
    let machine = Machine::open_raised(&directory.join("state.sqlite"), &mut log)
        .await
        .expect("the state opens");
    (log, machine)
}

async fn applied(log: &mut Log, machine: &mut Machine, entries: Vec<EntryOf<Types>>) {
    let last = entries.last().map(|entry| entry.log_id).expect("entries");
    log.append(entries.clone(), IOFlushed::noop())
        .await
        .expect("appended");
    log.save_committed(Some(last)).await.expect("committed");
    machine
        .apply(tokio_stream::iter(
            entries.into_iter().map(|entry| Ok((entry, None))),
        ))
        .await
        .expect("applied");
}

/// What readers have and what the machine applied, against `reference`,
/// compared as states: their maps may encode in different orders.
fn same(machine: &Machine, reference: &Reference, case: &str) {
    let current = machine.shared().current();
    assert_eq!(
        current.at.0,
        reference.0.applied.map_or(0, |id| id.index),
        "{case}: the position"
    );
    assert!(
        *current.state == *reference.0.state,
        "{case}: what readers have is the state as applied"
    );
    assert!(
        machine.kept.state == reference.0.state,
        "{case}: the machine's own state is the state as applied"
    );
}

/// A run of changes as a cluster sees them: workers join, machines are made
/// with disks, volumes and held places, run, pause, hibernate (taking a
/// hidden point and its place), wake, are captured into points (a hibernated
/// one carrying its hidden point on), stop and are removed; networks are made
/// and removed. Some changes are refused, as some are in a cluster.
struct Story {
    machines: Vec<(u64, Life)>,
    place: u64,
    hidden: u64,
}

#[derive(Clone, Copy, PartialEq)]
enum Life {
    Running,
    Paused,
    Hibernated,
    Stopped,
}

fn reported(what: proto::reported::Reported) -> Kind {
    Kind::Reported(proto::Reported {
        reported: Some(what),
        ..Default::default()
    })
}

fn transition(machine: u64, to: virtax_machine::proto::Phase) -> Kind {
    reported(proto::reported::Reported::Transition(proto::Transition {
        machine: format!("m{machine}"),
        to: to as i32,
        on: String::from("w1"),
    }))
}

impl Story {
    fn new() -> Self {
        Self {
            machines: Vec::new(),
            place: 0,
            hidden: 0,
        }
    }

    fn start() -> Vec<Kind> {
        vec![
            Kind::Join(proto::JoinNode {
                name: String::from("w1"),
                at: String::from("10.0.0.1"),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(crate::APPLIES),
            }),
            Kind::Capacity(proto::Capacity {
                node: String::from("w1"),
                cpus: 100_000,
                memory_total: 1 << 50,
                ..Default::default()
            }),
            Kind::CreateNetwork(proto::CreateNetwork {
                extern_: None,
                own: None,
                id: String::from("n1"),
                made: None,
                described: None,
                range: None,
            }),
        ]
    }

    fn held(&mut self, layer: proto::stored_layer_name::Name) -> Kind {
        self.place += 1;
        reported(proto::reported::Reported::Granted(
            proto::reported::Granted {
                runs: Vec::new(),
                granted: Some(proto::Segment {
                    on: String::from("pool-a"),
                    at: self.place << 26,
                    r#use: None,
                }),
                to: Some(proto::StoredLayerName { name: Some(layer) }),
                by: String::from("w1"),
                also: Vec::new(),
            },
        ))
    }

    /// The changes of the next step, at `index`.
    fn step(&mut self, index: u64, dice: &mut Dice) -> Vec<Kind> {
        use virtax_machine::proto::Phase;
        let some = self
            .machines
            .get(usize::try_from(dice.roll(self.machines.len().max(1) as u64)).expect("small"))
            .copied();
        match (dice.roll(9), some) {
            (0..=2, _) | (_, None) => {
                let disk = format!("d{index}");
                let made = vec![
                    Kind::CreateDisk(proto::CreateDisk {
                        id: disk.clone(),
                        made: None,
                        size: 1 << 30,
                        described: None,
                        live: format!("{disk}-live"),
                        base: format!("{disk}-base"),
                    }),
                    reported(proto::reported::Reported::Ready(proto::ReadyDisk {
                        disk: disk.clone(),
                        size: 0,
                        says: None,
                    })),
                    Kind::CreateMachine(proto::CreateMachine {
                        id: format!("m{index}"),
                        made: None,
                        start: Some(virtax_machine::proto::Start {
                            from: Some(virtax_machine::proto::start::From::Efi(
                                virtax_machine::proto::FromEfi {
                                    disk: disk.clone(),
                                    size: Some(virtax_machine::proto::Size {
                                        cpus: 1,
                                        memory: 1 << 20,
                                        most: None,
                                    }),
                                },
                            )),
                        }),
                        described: None,
                        devices: vec![proto::NewDevice {
                            kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                                name: String::from("eth0"),
                                network: String::from("n1"),
                                address: format!("10.1.{}.{}", index / 200, 2 + index % 200),
                                ..Default::default()
                            })),
                        }],
                        on: String::from("w1"),
                    }),
                    transition(index, Phase::Running),
                    self.held(proto::stored_layer_name::Name::Disk(format!("{disk}-live"))),
                ];
                self.machines.push((index, Life::Running));
                made
            }
            (3, Some((machine, Life::Running))) => {
                self.set(machine, Life::Paused);
                vec![transition(machine, Phase::Paused)]
            }
            (3, Some((machine, Life::Paused))) => {
                self.set(machine, Life::Running);
                vec![transition(machine, Phase::Running)]
            }
            (4, Some((machine, Life::Running))) => {
                self.hidden += 1;
                let hidden = format!("m{machine}.h{}", self.hidden);
                self.set(machine, Life::Hibernated);
                vec![
                    Kind::HibernateMachine(proto::HibernateMachine {
                        machine: format!("m{machine}"),
                    }),
                    reported(proto::reported::Reported::Taken(proto::TakenHere {
                        point: hidden.clone(),
                        of: Some(proto::Taken::default()),
                        machine: format!("m{machine}"),
                    })),
                    self.held(proto::stored_layer_name::Name::State(hidden.clone())),
                    reported(proto::reported::Reported::Kept(hidden)),
                    transition(machine, Phase::Hibernated),
                    reported(proto::reported::Reported::Dropped(
                        proto::reported::Dropped {
                            node: String::from("w1"),
                            volumes: vec![format!("d{machine}")],
                        },
                    )),
                ]
            }
            (5, Some((machine, Life::Hibernated))) => {
                self.set(machine, Life::Running);
                vec![
                    Kind::WakeMachine(proto::WakeMachine {
                        machine: format!("m{machine}"),
                        on: String::new(),
                    }),
                    transition(machine, Phase::Running),
                ]
            }
            (5 | 6, Some((machine, Life::Running | Life::Hibernated))) => {
                vec![Kind::CaptureMachine(proto::CaptureMachine {
                    machine: format!("m{machine}"),
                    point: format!("p{index}"),
                    made: None,
                    described: None,
                    disks: vec![proto::CapturedDisk {
                        name: String::from(crate::apply::BOOT_BLOCK),
                        disk: format!("p{index}-disk"),
                        live: format!("p{index}-live"),
                    }],
                })]
            }
            (7, Some((machine, Life::Running | Life::Paused))) => {
                self.set(machine, Life::Stopped);
                vec![
                    Kind::StopMachine(proto::StopMachine {
                        machine: format!("m{machine}"),
                        force: true,
                        grace: 0,
                    }),
                    transition(machine, Phase::Stopped),
                ]
            }
            (7 | 8, Some((machine, Life::Stopped | Life::Hibernated))) => {
                self.machines.retain(|(known, _)| *known != machine);
                vec![Kind::RemoveMachine(proto::RemoveMachine {
                    machine: format!("m{machine}"),
                })]
            }
            _ => vec![change(index, dice)],
        }
    }

    fn set(&mut self, machine: u64, life: Life) {
        if let Some(known) = self
            .machines
            .iter_mut()
            .find(|(known, _)| *known == machine)
        {
            known.1 = life;
        }
    }
}

#[tokio::test]
async fn what_readers_have_is_the_state_as_applied_after_every_batch_of_a_long_random_run() {
    for seed in 1..=4 {
        let directory = tempfile::tempdir().expect("a directory");
        let (mut log, mut machine) = open(directory.path()).await;
        let mut reference = Reference::new();
        let mut reached = [false; 4];
        let mut dice = Dice(seed);
        let mut held: Vec<(Current, State, u64)> = Vec::new();
        let mut story = Story::new();
        let mut next = 1;
        let mut snapshot_at = 150 + dice.roll(100);
        for batch in 0..300u64 {
            let case = format!("seed {seed}, batch {batch}");
            if next > snapshot_at {
                snapshot_at = u64::MAX;
                let ahead = 1 + dice.roll(40);
                let skipped: Vec<EntryOf<Types>> = (next..next + ahead)
                    .map(|index| entry(index, change(index, &mut dice)))
                    .collect();
                log.append(skipped.clone(), IOFlushed::noop())
                    .await
                    .expect("appended");
                for one in skipped {
                    reference.apply(one);
                }
                next += ahead;
                let meta = SnapshotMetaOf::<Types> {
                    last_log_id: reference.0.applied,
                    last_membership: reference.0.membership.clone(),
                };
                machine
                    .install_snapshot(&meta, reference.snapshot())
                    .await
                    .expect("the snapshot is installed");
                same(&machine, &reference, &format!("{case}: after a snapshot"));
            }
            let size = 1 + dice.roll(4);
            let mut entries: Vec<EntryOf<Types>> = Vec::new();
            if next == 1 {
                entries.extend(
                    Story::start()
                        .into_iter()
                        .enumerate()
                        .map(|(n, kind)| entry(1 + n as u64, kind)),
                );
            }
            for _ in 0..size {
                for kind in story.step(next + entries.len() as u64, &mut dice) {
                    entries.push(entry(next + entries.len() as u64, kind));
                }
            }
            let size = entries.len() as u64;
            next += size;
            for one in entries.clone() {
                reference.apply(one);
            }
            applied(&mut log, &mut machine, entries).await;
            same(&machine, &reference, &case);
            let state = &reference.0.state;
            for (seen, there) in reached.iter_mut().zip([
                !state.table::<crate::state::Points>().is_empty(),
                !state.table::<Carried>().is_empty(),
                !state.segments().is_empty(),
                !state.table::<crate::state::Volumes>().is_empty(),
            ]) {
                *seen |= there;
            }
            for (copy, was, _) in &held {
                assert!(
                    *copy.state == *was,
                    "{case}: a copy a reader holds never changes"
                );
            }
            held.retain(|(_, _, until)| *until > batch);
            if dice.roll(4) == 0 {
                let copy = machine.shared().current();
                let was = copy.state.as_ref().clone();
                held.push((copy, was, batch + 1 + dice.roll(6)));
            }
        }
        assert_eq!(
            snapshot_at,
            u64::MAX,
            "seed {seed}: a snapshot was installed"
        );
    }
}

#[tokio::test]
async fn a_snapshot_installed_while_a_reader_holds_a_copy_replaces_both_copies() {
    let directory = tempfile::tempdir().expect("a directory");
    let (mut log, mut machine) = open(directory.path()).await;
    let mut reference = Reference::new();
    let mut dice = Dice(7);
    let first: Vec<EntryOf<Types>> = (1..=5)
        .map(|index| entry(index, change(index, &mut dice)))
        .collect();
    for one in first.clone() {
        reference.apply(one);
    }
    applied(&mut log, &mut machine, first).await;
    let holding = machine.shared().current();
    let held = holding.state.encode_to_vec();
    let skipped: Vec<EntryOf<Types>> = (6..=20)
        .map(|index| entry(index, change(index, &mut dice)))
        .collect();
    log.append(skipped.clone(), IOFlushed::noop())
        .await
        .expect("appended");
    for one in skipped {
        reference.apply(one);
    }
    let meta = SnapshotMetaOf::<Types> {
        last_log_id: reference.0.applied,
        last_membership: reference.0.membership.clone(),
    };
    machine
        .install_snapshot(&meta, reference.snapshot())
        .await
        .expect("installed");
    same(&machine, &reference, "after the snapshot");
    let after: Vec<EntryOf<Types>> = (21..=24)
        .map(|index| entry(index, change(index, &mut dice)))
        .collect();
    for one in after.clone() {
        reference.apply(one);
    }
    applied(&mut log, &mut machine, after).await;
    same(&machine, &reference, "a batch after the snapshot");
    assert!(
        holding.state.encode_to_vec() == held,
        "the reader's copy is untouched"
    );
}

#[tokio::test]
async fn a_state_kept_and_opened_again_is_both_copies() {
    let directory = tempfile::tempdir().expect("a directory");
    let mut reference = Reference::new();
    let mut dice = Dice(11);
    {
        let (mut log, mut machine) = open(directory.path()).await;
        machine.keep_after_entries = 1;
        for start in [1, 5, 9] {
            let entries: Vec<EntryOf<Types>> = (start..start + 4)
                .map(|index| entry(index, change(index, &mut dice)))
                .collect();
            for one in entries.clone() {
                reference.apply(one);
            }
            applied(&mut log, &mut machine, entries).await;
        }
        same(&machine, &reference, "before it stops");
    }
    let (mut log, mut machine) = open(directory.path()).await;
    same(&machine, &reference, "opened again");
    let entries: Vec<EntryOf<Types>> = (13..=16)
        .map(|index| entry(index, change(index, &mut dice)))
        .collect();
    for one in entries.clone() {
        reference.apply(one);
    }
    applied(&mut log, &mut machine, entries).await;
    same(&machine, &reference, "a batch after it opened again");
}

#[tokio::test]
async fn a_raise_of_the_rules_is_in_both_copies() {
    let directory = tempfile::tempdir().expect("a directory");
    let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
    let mut machine = Machine::open_raised_applying(
        &directory.path().join("state.sqlite"),
        &mut log,
        proto::Applies { from: 5, to: 6 },
    )
    .await
    .expect("the state opens");
    let mut reference = Reference::new();
    let entries = vec![
        entry(
            1,
            Kind::Join(proto::JoinNode {
                name: String::from("w1"),
                at: String::from("10.0.0.1"),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(crate::APPLIES),
            }),
        ),
        entry(
            2,
            Kind::Built(proto::Built {
                node: String::from("w1"),
                build: String::from("b"),
                applies: Some(proto::Applies { from: 5, to: 6 }),
                size: None,
            }),
        ),
        entry(3, Kind::RaiseRules(proto::RaiseRules { to: 6 })),
    ];
    for one in entries.clone() {
        reference.apply(one);
    }
    applied(&mut log, &mut machine, entries).await;
    same(&machine, &reference, "the raise");
    assert_eq!(crate::rules_of(&machine.shared().current().state), 6);
    assert_eq!(crate::rules_of(&machine.kept.state), 6);
    let after = vec![entry(
        4,
        Kind::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: String::from("n4"),
            made: None,
            described: None,
            range: None,
        }),
    )];
    for one in after.clone() {
        reference.apply(one);
    }
    applied(&mut log, &mut machine, after).await;
    same(&machine, &reference, "a batch under the raised rules");
    assert_eq!(crate::rules_of(&machine.kept.state), 6);
}

#[tokio::test]
async fn a_snapshot_set_aside_leaves_both_copies_as_they_were() {
    let directory = tempfile::tempdir().expect("a directory");
    let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
    let mut machine = Machine::open_raised_applying(
        &directory.path().join("state.sqlite"),
        &mut log,
        proto::Applies { from: 5, to: 5 },
    )
    .await
    .expect("the state opens");
    let mut reference = Reference::new();
    let mut dice = Dice(13);
    let first: Vec<EntryOf<Types>> = (1..=4)
        .map(|index| entry(index, change(index, &mut dice)))
        .collect();
    for one in first.clone() {
        reference.apply(one);
    }
    applied(&mut log, &mut machine, first).await;
    let newer = State::from(proto::State {
        rules: 6,
        ..Default::default()
    });
    let meta = SnapshotMetaOf::<Types> {
        last_log_id: Some(id(30)),
        last_membership: StoredMembershipOf::<Types>::default(),
    };
    machine
        .install_snapshot(&meta, Snapshot::Version(Arc::new(newer)))
        .await
        .expect("set aside");
    assert!(machine.shared().held().is_some(), "the node is held up");
    let current = machine.shared().current();
    assert!(
        current.state.encode_to_vec() == reference.0.state.encode_to_vec(),
        "readers keep the state as it was"
    );
    assert!(
        machine.kept.state.encode_to_vec() == reference.0.state.encode_to_vec(),
        "so does the machine"
    );
}

#[tokio::test]
#[should_panic(expected = "applying a batch again ends where it did the first time")]
async fn a_copy_that_ends_elsewhere_is_never_silent() {
    let directory = tempfile::tempdir().expect("a directory");
    let (mut log, mut machine) = open(directory.path()).await;
    let mut dice = Dice(17);
    let first: Vec<EntryOf<Types>> = (1..=3)
        .map(|index| entry(index, change(index, &mut dice)))
        .collect();
    applied(&mut log, &mut machine, first).await;
    let next: Vec<EntryOf<Types>> = (4..=5)
        .map(|index| entry(index, change(index, &mut dice)))
        .collect();
    let reader = machine.shared().current();
    applied(&mut log, &mut machine, next).await;
    drop(reader);
    assert!(
        !machine.spares.is_empty(),
        "the copy the reader had is kept"
    );
    machine
        .spares
        .iter_mut()
        .for_each(|(_, spare)| Arc::make_mut(spare).set_rules(99));
    machine.behind = true;
    machine.ready();
}

#[tokio::test]
async fn a_change_applied_before_an_error_is_in_what_readers_get_after_the_next_batch() {
    let directory = tempfile::tempdir().expect("a directory");
    let (mut log, mut machine) = open(directory.path()).await;
    let mut reference = Reference::new();
    let mut dice = Dice(19);
    let first: Vec<EntryOf<Types>> = (1..=3)
        .map(|index| entry(index, change(index, &mut dice)))
        .collect();
    for one in first.clone() {
        reference.apply(one);
    }
    applied(&mut log, &mut machine, first).await;
    let reader = machine.shared().current();
    let (fourth, fifth) = (
        entry(
            4,
            Kind::CreateNetwork(proto::CreateNetwork {
                extern_: None,
                own: None,
                id: String::from("n-four"),
                made: None,
                described: None,
                range: None,
            }),
        ),
        entry(
            5,
            Kind::CreateNetwork(proto::CreateNetwork {
                extern_: None,
                own: None,
                id: String::from("n-five"),
                made: None,
                described: None,
                range: None,
            }),
        ),
    );
    log.append(vec![fourth.clone(), fifth.clone()], IOFlushed::noop())
        .await
        .expect("appended");
    log.save_committed(Some(id(5))).await.expect("committed");
    let failed = machine
        .apply(tokio_stream::iter(vec![
            Ok((fourth.clone(), None)),
            Err(io::Error::other("the stream breaks")),
        ]))
        .await;
    assert!(failed.is_err(), "the error ends the apply");
    drop(reader);
    reference.apply(fourth);
    reference.apply(fifth.clone());
    machine
        .apply(tokio_stream::iter(vec![Ok((fifth, None))]))
        .await
        .expect("applied");
    same(&machine, &reference, "the batch after the error");
    assert!(
        machine
            .shared()
            .current()
            .state
            .table::<crate::state::Networks>()
            .get(&String::from("n-four"))
            .is_some(),
        "readers have the change applied before the error"
    );
    let next = vec![entry(6, change(6, &mut dice))];
    reference.apply(next[0].clone());
    applied(&mut log, &mut machine, next).await;
    same(
        &machine,
        &reference,
        "a batch after that, from a copy brought up",
    );
}

#[tokio::test]
async fn an_entry_the_build_cannot_apply_in_a_batch_leaves_both_copies_before_it() {
    let directory = tempfile::tempdir().expect("a directory");
    let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
    let mut machine = Machine::open_raised(&directory.path().join("state.sqlite"), &mut log)
        .await
        .expect("the state opens");
    let mut reference = Reference::new();
    let mut dice = Dice(23);
    let known = entry(1, change(1, &mut dice));
    let unknown = EntryOf::<Types>::new_normal(
        id(2),
        Proposal {
            from: String::from("ctl-0"),
            change: vec![0xb8, 0x3e, 0x01],
            trace: None,
        },
    );
    let after = entry(3, change(3, &mut dice));
    reference.apply(known.clone());
    applied(&mut log, &mut machine, vec![known, unknown, after]).await;
    assert!(machine.shared().held().is_some(), "the node is held up");
    same(&machine, &reference, "held in the middle of a batch");
}

#[tokio::test]
async fn batches_of_blank_and_membership_entries_leave_both_copies_as_they_were() {
    let directory = tempfile::tempdir().expect("a directory");
    let (mut log, mut machine) = open(directory.path()).await;
    let mut reference = Reference::new();
    let mut dice = Dice(29);
    let first = vec![entry(1, change(1, &mut dice))];
    reference.apply(first[0].clone());
    applied(&mut log, &mut machine, first).await;
    let voters: std::collections::BTreeSet<u64> = [1].into_iter().collect();
    let quiet = vec![
        EntryOf::<Types>::new_blank(id(2)),
        EntryOf::<Types>::new_membership(
            id(3),
            openraft::type_config::alias::MembershipOf::<Types>::new_with_defaults(
                vec![voters.clone()],
                voters,
            ),
        ),
    ];
    for one in quiet.clone() {
        reference.apply(one);
    }
    applied(&mut log, &mut machine, quiet).await;
    same(&machine, &reference, "a batch with no change");
    applied(
        &mut log,
        &mut machine,
        vec![EntryOf::<Types>::new_blank(id(4))],
    )
    .await;
    reference.apply(EntryOf::<Types>::new_blank(id(4)));
    same(&machine, &reference, "another");
    let next = vec![entry(5, change(5, &mut dice))];
    reference.apply(next[0].clone());
    applied(&mut log, &mut machine, next).await;
    same(&machine, &reference, "a change after them");
}

#[tokio::test]
async fn when_readers_hold_every_copy_the_state_is_copied_whole() {
    let directory = tempfile::tempdir().expect("a directory");
    let (mut log, mut machine) = open(directory.path()).await;
    let mut reference = Reference::new();
    let mut dice = Dice(31);
    let mut readers = Vec::new();
    for start in [1, 3, 5, 7, 9] {
        let entries: Vec<EntryOf<Types>> = (start..start + 2)
            .map(|index| entry(index, change(index, &mut dice)))
            .collect();
        for one in entries.clone() {
            reference.apply(one);
        }
        readers.push(machine.shared().current());
        let copied = machine.copied;
        applied(&mut log, &mut machine, entries).await;
        assert_eq!(machine.copied, copied + 1, "batch at {start}: copied whole");
        same(&machine, &reference, &format!("batch at {start}"));
    }
    assert_eq!(machine.brought_up, 0, "no copy was free to bring up");
}

#[test]
fn a_release_build_compares_every_copy_of_a_small_state_and_a_large_one_once_a_second() {
    let second = Duration::from_secs(1);
    assert!(
        compares(true, 50 << 20, Some(Duration::ZERO)),
        "a debug build always"
    );
    assert!(
        compares(false, 100 << 10, Some(Duration::ZERO)),
        "a small state always"
    );
    assert!(compares(false, (1 << 20) - 1, Some(Duration::ZERO)));
    assert!(compares(false, 2 << 20, None), "a large one the first time");
    assert!(
        !compares(false, 2 << 20, Some(second / 2)),
        "not again within a second"
    );
    assert!(compares(false, 2 << 20, Some(second)), "again after one");
}

#[tokio::test]
async fn a_node_that_found_a_copy_different_copies_the_state_whole_from_then_on() {
    let directory = tempfile::tempdir().expect("a directory");
    let (mut log, mut machine) = open(directory.path()).await;
    let mut reference = Reference::new();
    let mut dice = Dice(37);
    machine.bringing_up = false;
    for start in [1, 4, 7] {
        let entries: Vec<EntryOf<Types>> = (start..start + 3)
            .map(|index| entry(index, change(index, &mut dice)))
            .collect();
        for one in entries.clone() {
            reference.apply(one);
        }
        applied(&mut log, &mut machine, entries).await;
        same(&machine, &reference, &format!("batch at {start}"));
    }
    assert_eq!(machine.brought_up, 0, "no copy is brought up again");
    assert_eq!(machine.copied, 3, "each is copied whole");
}

/// The changes that make machine `m1`, running on `w1`, with a memory layer
/// `mem-a` that its region refers to and whose place is sealed.
fn machine_with_a_sealed_region() -> Vec<Kind> {
    use virtax_machine::proto::Phase;
    let mut story = Story::new();
    let memory = |name: &str| proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Memory(String::from(name))),
    };
    let mut changes = Story::start();
    changes.extend([
        Kind::CreateDisk(proto::CreateDisk {
            id: String::from("d1"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from("d1-live"),
            base: String::from("d1-base"),
        }),
        reported(proto::reported::Reported::Ready(proto::ReadyDisk {
            disk: String::from("d1"),
            size: 0,
            says: None,
        })),
        Kind::CreateMachine(proto::CreateMachine {
            id: String::from("m1"),
            made: None,
            start: Some(virtax_machine::proto::Start {
                from: Some(virtax_machine::proto::start::From::Efi(
                    virtax_machine::proto::FromEfi {
                        disk: String::from("d1"),
                        size: Some(virtax_machine::proto::Size {
                            cpus: 1,
                            memory: 1 << 20,
                            most: None,
                        }),
                    },
                )),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from("w1"),
        }),
        transition(1, Phase::Running),
        story.held(proto::stored_layer_name::Name::Memory(String::from(
            "mem-a",
        ))),
        regions("mem-a"),
        reported(proto::reported::Reported::Whole(memory("mem-a"))),
    ]);
    changes
}

/// `m1`'s region, now made of `layer` alone.
fn regions(layer: &str) -> Kind {
    reported(proto::reported::Reported::Regions(proto::Regions {
        machine: String::from("m1"),
        are: vec![proto::MemoryRegion {
            at: 0,
            size: 1 << 20,
            layers: vec![String::from(layer)],
        }],
        ..Default::default()
    }))
}

fn network(id: &str) -> Kind {
    Kind::CreateNetwork(proto::CreateNetwork {
        extern_: None,
        own: None,
        id: String::from(id),
        made: None,
        described: None,
        range: None,
    })
}

/// Entries for `changes`, from `first` on.
fn entries(first: u64, changes: Vec<Kind>) -> Vec<EntryOf<Types>> {
    changes
        .into_iter()
        .zip(first..)
        .map(|(change, index)| entry(index, change))
        .collect()
}

/// Stops `machine`'s keeper, and keeps it from starting again in the test:
/// a keeper holds the version it is handed while it writes it, and so takes
/// a spare from the copies brought up.
fn unkeeping(machine: &mut Machine) {
    if let Some(mut keeping) = machine.keeping.take() {
        keeping.stop();
    }
    machine.keep_after_entries = usize::MAX;
    machine.kept_when = Instant::now() + Duration::from_secs(3600);
}

/// What the machine noted of each change of the batch that ended at `ended`.
fn noted(machine: &Machine, ended: u64) -> Vec<apply::Collected> {
    machine
        .batches
        .iter()
        .find(|(at, _)| *at == ended)
        .map(|(_, batch)| batch.iter().map(|(_, collected)| *collected).collect())
        .expect("the batch is kept")
}

/// A copy two batches behind is brought up through a batch in which only the
/// middle change's collection changed anything: it skips the other
/// collections, runs that one, and ends where the state as applied is.
#[tokio::test]
async fn a_copy_brought_up_runs_only_the_collections_that_changed_something() {
    use apply::Collected::{Nothing, Something};
    let directory = tempfile::tempdir().expect("a directory");
    let (mut log, mut machine) = open(directory.path()).await;
    unkeeping(&mut machine);
    let mut reference = Reference::new();
    let mut next = 1;
    let mut batch =
        async |changes: Vec<Kind>, machine: &mut Machine, reference: &mut Reference| -> u64 {
            let batch = entries(next, changes);
            next += u64::try_from(batch.len()).expect("small");
            for one in batch.clone() {
                reference.apply(one);
            }
            applied(&mut log, machine, batch).await;
            next - 1
        };
    batch(machine_with_a_sealed_region(), &mut machine, &mut reference).await;
    batch(vec![network("n2")], &mut machine, &mut reference).await;
    let holding = machine.shared().current();
    let copied = machine.copied;
    batch(vec![network("n3")], &mut machine, &mut reference).await;
    assert_eq!(
        machine.copied,
        copied + 1,
        "with the only spare held, the state is copied whole"
    );
    drop(holding);
    let holding = machine.shared().current();
    let brought_up = machine.brought_up;
    let ended = batch(
        vec![network("n4"), regions("mem-b"), network("n5")],
        &mut machine,
        &mut reference,
    )
    .await;
    assert_eq!(
        machine.brought_up,
        brought_up + 1,
        "the copy from before the held one is brought up, through two batches"
    );
    assert_eq!(
        holding.at.0,
        ended - 3,
        "the reader holds the copy one batch behind"
    );
    assert_eq!(
        noted(&machine, ended),
        vec![Nothing, Something, Nothing],
        "only the change that leaves mem-a unreferenced had its collection change anything"
    );
    assert!(
        reference
            .0
            .state
            .segments()
            .iter()
            .all(|segment| matches!(segment.r#use, Some(proto::segment::Use::Free(_)))),
        "mem-a's place is free again in the state as applied"
    );
    same(
        &machine,
        &reference,
        "after a copy two batches behind is brought up",
    );
    drop(holding);
    batch(vec![network("n6")], &mut machine, &mut reference).await;
    same(&machine, &reference, "a batch after it");
}

/// A snapshot installed after a batch whose collection changed something,
/// with a reader holding a copy, drops the batches and what was noted of
/// them: no copy is ever brought up across the snapshot.
#[tokio::test]
async fn a_snapshot_drops_the_batches_and_what_was_noted_of_them() {
    let directory = tempfile::tempdir().expect("a directory");
    let (mut log, mut machine) = open(directory.path()).await;
    let mut reference = Reference::new();
    let made = entries(1, machine_with_a_sealed_region());
    let next = u64::try_from(made.len()).expect("small") + 1;
    for batch in [made, entries(next, vec![regions("mem-b")])] {
        for one in batch.clone() {
            reference.apply(one);
        }
        applied(&mut log, &mut machine, batch).await;
    }
    assert_eq!(noted(&machine, next), vec![apply::Collected::Something]);
    let _holding = machine.shared().current();
    let skipped = entries(next + 1, vec![network("n2"), regions("mem-c")]);
    log.append(skipped.clone(), IOFlushed::noop())
        .await
        .expect("appended");
    for one in skipped {
        reference.apply(one);
    }
    let meta = SnapshotMetaOf::<Types> {
        last_log_id: reference.0.applied,
        last_membership: reference.0.membership.clone(),
    };
    machine
        .install_snapshot(&meta, reference.snapshot())
        .await
        .expect("installed");
    assert!(
        machine.batches.is_empty() && machine.unpublished.is_empty(),
        "no batch from before the snapshot is kept"
    );
    same(&machine, &reference, "after the snapshot");
    let after = entries(next + 3, vec![network("n3"), regions("mem-d")]);
    for one in after.clone() {
        reference.apply(one);
    }
    applied(&mut log, &mut machine, after).await;
    assert!(
        machine.batches.iter().all(|(ended, _)| *ended > next + 2),
        "only batches after the snapshot are kept"
    );
    same(&machine, &reference, "a batch after the snapshot");
}
