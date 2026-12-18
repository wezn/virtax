use tokio::sync::broadcast::error::{RecvError, TryRecvError};

use super::{MOST_BYTES, MOST_CHANGES, Sender};
use crate::proto::{self, change::Change as Kind};
use crate::{Agreed, LARGEST_CHANGE, Position};

/// A change agreed at `at` that is `bytes` long, as the cluster writes it.
fn change(at: u64, bytes: usize) -> Agreed {
    let named = |name: String| proto::Change {
        change: Some(Kind::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: format!("net-{at}"),
            made: None,
            described: Some(virtax_machine::proto::Described {
                name: Some(name),
                labels: None,
                tags: None,
            }),
            range: None,
        })),
    };
    let mut name = bytes.saturating_sub(prost::Message::encoded_len(&named(String::new())));
    let mut change = named("n".repeat(name));
    while prost::Message::encoded_len(&change) > bytes && name > 0 {
        name -= 1;
        change = named("n".repeat(name));
    }
    Agreed {
        change,
        at: Position(at),
        trace: None,
    }
}

fn at(agreed: Result<Agreed, RecvError>) -> u64 {
    agreed.expect("a change").at.0
}

#[tokio::test]
async fn the_changes_held_stay_within_their_bytes_when_each_is_the_largest() {
    let told = Sender::new();
    let mut slow = told.subscribe();
    let mut keeping_up = told.subscribe();
    let count = 40;
    for index in 1..=count {
        told.send(change(index, LARGEST_CHANGE));
        let (changes, bytes) = told.holding();
        assert!(
            bytes <= MOST_BYTES,
            "{changes} changes of {bytes} bytes held after {index}"
        );
        assert_eq!(at(keeping_up.recv().await), index);
    }
    let (held, _) = told.holding();
    assert!(held > 0);
    assert_eq!(held, MOST_BYTES / LARGEST_CHANGE);
    let missed = count - held as u64;
    assert_eq!(slow.recv().await, Err(RecvError::Lagged(missed)));
    for index in missed + 1..=count {
        assert_eq!(at(slow.recv().await), index);
    }
    assert_eq!(slow.try_recv(), Err(TryRecvError::Empty));
    drop(told);
    assert_eq!(slow.recv().await, Err(RecvError::Closed));
    assert_eq!(keeping_up.recv().await, Err(RecvError::Closed));
}

#[tokio::test]
async fn small_changes_are_held_up_to_their_number() {
    let told = Sender::new();
    let mut slow = told.subscribe();
    let count = MOST_CHANGES as u64 + 100;
    for index in 1..=count {
        told.send(change(index, 64));
    }
    assert_eq!(told.holding().0, MOST_CHANGES);
    assert_eq!(slow.recv().await, Err(RecvError::Lagged(100)));
    assert_eq!(at(slow.recv().await), 101);
}

#[tokio::test]
async fn a_follower_hears_only_what_is_told_after_it_follows_and_waits_for_it() {
    let told = Sender::new();
    told.send(change(1, 64));
    let mut follower = told.subscribe();
    let waiting = tokio::spawn(async move { at(follower.recv().await) });
    tokio::task::yield_now().await;
    told.send(change(2, 64));
    assert_eq!(waiting.await.expect("heard"), 2);
}

#[tokio::test]
async fn a_change_larger_than_every_bound_is_still_told() {
    let told = Sender::new();
    let mut follower = told.subscribe();
    told.send(change(1, MOST_BYTES + 1));
    assert_eq!(told.holding().0, 1);
    assert_eq!(at(follower.recv().await), 1);
}

#[tokio::test]
async fn a_change_every_follower_heard_is_let_go() {
    let told = Sender::new();
    let mut first = told.subscribe();
    let mut second = told.subscribe();
    for index in 1..=3 {
        told.send(change(index, LARGEST_CHANGE));
    }
    assert_eq!(told.holding().0, 3);
    for index in 1..=3 {
        assert_eq!(at(first.recv().await), index);
    }
    assert_eq!(told.holding().0, 3, "the second follower has heard none");
    assert_eq!(at(second.recv().await), 1);
    assert_eq!(told.holding().0, 2);
    drop(second);
    assert_eq!(told.holding(), (0, 0));
}

#[tokio::test]
async fn nothing_is_held_while_no_one_follows() {
    let told = Sender::new();
    told.send(change(1, LARGEST_CHANGE));
    assert_eq!(told.holding(), (0, 0));
    let mut follower = told.subscribe();
    told.send(change(2, 64));
    assert_eq!(at(follower.recv().await), 2);
    assert_eq!(told.holding(), (0, 0));
}

/// Rolls the same numbers from the same seed.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % below
    }
}

/// What one follower heard since it last followed: each change the one after
/// the last, or after a `Lagged` of exactly the changes it skips.
struct Heard {
    next: Option<u64>,
    lagged: u64,
}

impl Heard {
    fn change(&mut self, at: u64, told_before: u64) {
        match self.next {
            None => assert!(
                at > told_before,
                "a new follower heard {at}, told before it followed ({told_before})"
            ),
            Some(next) => assert_eq!(at, next, "heard {at} where {next} was next"),
        }
        self.next = Some(at + 1);
    }

    fn lagged(&mut self, missed: u64) {
        assert!(missed > 0, "a lag of nothing");
        self.lagged += 1;
        if let Some(next) = self.next.as_mut() {
            *next += missed;
        }
    }
}

const STRESSED: u64 = 6_000;

/// How a follower reads.
#[derive(Clone, Copy)]
enum Reads {
    /// `recv` as fast as it can.
    Waiting,
    /// `recv`, with a pause now and then.
    Slowly,
    /// `try_recv` only, yielding while there is nothing.
    Trying,
    /// `recv` given up at random, and the follower dropped and followed again.
    GivingUp,
}

/// Follows until the node is gone; answers how many `Lagged` it heard.
async fn follows(
    told: std::sync::Weak<Sender>,
    sent: std::sync::Arc<std::sync::atomic::AtomicU64>,
    reads: Reads,
    seed: u64,
) -> u64 {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    let mut dice = Dice(seed | 1);
    let mut lagged = 0;
    'following: loop {
        let told_before = sent.load(Ordering::SeqCst);
        let Some(sender) = told.upgrade() else {
            return lagged;
        };
        let mut follower = sender.subscribe();
        drop(sender);
        let mut heard = Heard {
            next: None,
            lagged: 0,
        };
        loop {
            let next = match reads {
                Reads::Waiting => follower.recv().await,
                Reads::Slowly => {
                    if dice.roll(20) == 0 {
                        tokio::time::sleep(Duration::from_micros(dice.roll(3_000))).await;
                    }
                    follower.recv().await
                }
                Reads::Trying => loop {
                    match follower.try_recv() {
                        Ok(agreed) => break Ok(agreed),
                        Err(TryRecvError::Lagged(missed)) => break Err(RecvError::Lagged(missed)),
                        Err(TryRecvError::Closed) => break Err(RecvError::Closed),
                        Err(TryRecvError::Empty) => tokio::task::yield_now().await,
                    }
                },
                Reads::GivingUp => {
                    if dice.roll(500) == 0 {
                        lagged += heard.lagged;
                        drop(follower);
                        continue 'following;
                    }
                    tokio::select! {
                        next = follower.recv() => next,
                        () = tokio::time::sleep(Duration::from_micros(dice.roll(200))) => continue,
                    }
                }
            };
            match next {
                Ok(agreed) => heard.change(agreed.at.0, told_before),
                Err(RecvError::Lagged(missed)) => heard.lagged(missed),
                Err(RecvError::Closed) => {
                    if let Some(next) = heard.next {
                        assert_eq!(
                            next,
                            STRESSED + 1,
                            "closed before the last change was heard"
                        );
                    }
                    return lagged + heard.lagged;
                }
            }
        }
    }
}

/// Follows from before the first change and reads nothing until every change
/// is told, so that it MUST fall behind past the bound: it hears `Lagged` of
/// exactly the changes let go, then every change still held, in order, then
/// `Closed`.
async fn asleep_until_all_told(mut asleep: super::Receiver, held: usize) {
    let missed = STRESSED - held as u64;
    assert_eq!(
        asleep.recv().await.map(|agreed| agreed.at.0),
        Err(RecvError::Lagged(missed)),
        "a follower that read nothing hears exactly how many were let go"
    );
    for index in missed + 1..=STRESSED {
        assert_eq!(asleep.recv().await.map(|agreed| agreed.at.0), Ok(index));
    }
    assert_eq!(
        asleep.recv().await.map(|agreed| agreed.at.0),
        Err(RecvError::Closed)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn followers_of_every_kind_hear_every_change_in_order_or_exactly_how_many_they_missed() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    let kinds = [
        Reads::Waiting,
        Reads::Slowly,
        Reads::Trying,
        Reads::GivingUp,
    ];
    // Round 0 tells small changes only, so the bound by count lets go; the
    // others tell some of the largest, so the bound by bytes does.
    for round in 0..3 {
        let told = Arc::new(Sender::new());
        let sent = Arc::new(AtomicU64::new(0));
        let asleep = told.subscribe();
        let followers: Vec<_> = (0..12u64)
            .map(|follower| {
                tokio::spawn(follows(
                    Arc::downgrade(&told),
                    Arc::clone(&sent),
                    kinds[follower as usize % kinds.len()],
                    round * 100 + follower + 7,
                ))
            })
            .collect();
        let mut dice = Dice(round + 99);
        for index in 1..=STRESSED {
            let bytes = match (round, dice.roll(50)) {
                (0, _) => 200,
                (_, 0) => LARGEST_CHANGE,
                (_, 1..=5) => 256 << 10,
                _ => 200,
            };
            told.send(change(index, bytes));
            sent.store(index, Ordering::SeqCst);
            assert!(told.holding().0 <= MOST_CHANGES);
            assert!(told.holding().1 <= MOST_BYTES.max(LARGEST_CHANGE));
            if dice.roll(8) == 0 {
                tokio::task::yield_now().await;
            }
        }
        // The follower asleep since the first change holds every change from
        // its place on, so only the bounds have let any go.
        let (held, bytes) = told.holding();
        match round {
            0 => assert_eq!(held, MOST_CHANGES, "round 0 is held to the bound by count"),
            _ => assert!(
                held < MOST_CHANGES && bytes <= MOST_BYTES.max(LARGEST_CHANGE),
                "round {round} is held to the bound by bytes: {held} changes of {bytes} bytes"
            ),
        }
        drop(told);
        asleep_until_all_told(asleep, held).await;
        for follower in followers {
            follower.await.expect("a follower ends well");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_change_wakes_a_waiting_follower_with_nothing_told_after_it() {
    use std::time::Duration;

    let mut dice = Dice(41);
    for round in 0..500u64 {
        let told = Sender::new();
        let mut follower = told.subscribe();
        let waiting = tokio::spawn(async move { follower.recv().await.map(|agreed| agreed.at.0) });
        for _ in 0..dice.roll(3) {
            tokio::task::yield_now().await;
        }
        told.send(change(round + 1, 200));
        let heard = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap_or_else(|_| panic!("round {round}: the follower was not woken"))
            .expect("the follower ends well");
        assert_eq!(heard, Ok(round + 1));
        drop(told);
    }
}

/// A follower that finds nothing for it and then sees the node gone must not
/// have missed a change told in between: `Closed` comes only once every
/// change told is heard. Many short rounds, the sender on a thread of its own
/// telling a few changes and going at once, the follower polling.
#[test]
fn closed_is_never_said_while_a_change_told_before_it_is_unheard() {
    for round in 0..20_000u64 {
        let told = Sender::new();
        let mut follower = told.subscribe();
        let telling = std::thread::spawn(move || {
            for index in 1..=3 {
                told.send(change(index, 64));
            }
        });
        let mut heard = 0;
        loop {
            match follower.try_recv() {
                Ok(_) => heard += 1,
                Err(TryRecvError::Empty) => std::hint::spin_loop(),
                Err(TryRecvError::Closed) => break,
                Err(TryRecvError::Lagged(missed)) => panic!("round {round}: lagged {missed}"),
            }
        }
        telling.join().expect("the sender ends well");
        assert_eq!(heard, 3, "round {round}: closed after {heard} of 3 changes");
    }
}
