use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use virtax_cluster::Cluster;
use virtax_cluster::repository::Repository;
use virtax_control_api::cluster::event::What;
use virtax_control_api::cluster::{Event, LeaderElected};

use crate::api::now;

const KEPT: usize = 50_000;

#[derive(Default)]
struct Kept {
    events: VecDeque<(u64, Event)>,
    upto: u64,
    next: u64,
}

pub struct Log {
    kept: Mutex<Kept>,
    latest: watch::Sender<u64>,
}

impl Default for Log {
    fn default() -> Self {
        Self {
            kept: Mutex::default(),
            latest: watch::Sender::new(0),
        }
    }
}

impl Log {
    pub fn first(&self, after: Option<u64>) -> u64 {
        let Ok(kept) = self.kept.lock() else {
            return 0;
        };
        match after {
            None => kept.next,
            Some(after) => kept
                .events
                .iter()
                .find(|(_, event)| after == 0 || event.at > after)
                .map_or(kept.next, |(sequence, _)| *sequence),
        }
    }

    /// How many events are kept for callers that follow them.
    pub fn kept(&self) -> usize {
        self.kept.lock().map_or(0, |kept| kept.events.len())
    }

    pub fn since(&self, from: u64) -> (Vec<Event>, u64) {
        let Ok(kept) = self.kept.lock() else {
            return (Vec::new(), from);
        };
        let start = kept
            .events
            .partition_point(|(sequence, _)| *sequence < from);
        let events = kept
            .events
            .range(start..)
            .map(|(_, event)| event.clone())
            .collect();
        (events, kept.next.max(from))
    }

    pub fn watch(&self) -> watch::Receiver<u64> {
        self.latest.subscribe()
    }

    fn add(&self, at: Option<u64>, events: Vec<Event>) {
        let next = match self.kept.lock() {
            Ok(mut kept) => {
                for mut event in events {
                    if at.is_none() {
                        event.at = kept.upto;
                    }
                    let sequence = kept.next;
                    kept.events.push_back((sequence, event));
                    kept.next += 1;
                }
                let over = kept.events.len().saturating_sub(KEPT);
                kept.events.drain(..over);
                if let Some(at) = at {
                    kept.upto = at;
                }
                kept.next
            }
            Err(_) => return,
        };
        self.latest.send_replace(next);
    }

    pub async fn leaders(self: Arc<Self>, cluster: Arc<Cluster>, stop: CancellationToken) {
        let mut leading = cluster.leading();
        let mut told = None;
        loop {
            let leader = *leading.borrow_and_update();
            if leader.is_some() && leader != told {
                told = leader;
                if let Some(control) = leader.and_then(|id| cluster.control_of(id)) {
                    self.add(
                        None,
                        vec![Event {
                            at: 0,
                            time: Some(now()),
                            what: Some(What::LeaderElected(LeaderElected {
                                node: control.name.to_string(),
                            })),
                        }],
                    );
                }
            }
            tokio::select! {
                () = stop.cancelled() => return,
                changed = leading.changed() => if changed.is_err() { return },
            }
        }
    }

    pub async fn record(self: Arc<Self>, repository: Arc<Repository>, stop: CancellationToken) {
        let (mut position, mut before, mut version) = {
            let (at, state, lineage) = repository.agreed_followed();
            (at, state, lineage.version)
        };
        self.add(Some(position.0), Vec::new());
        loop {
            let found = tokio::select! {
                () = stop.cancelled() => return,
                found = repository.until(|_| {
                    let (at, state, lineage) = repository.agreed_followed();
                    (at > position).then_some((at, state, lineage))
                }) => found,
            };
            let Some((at, after, lineage)) = found else {
                return;
            };
            let time = now();
            let since = lineage.since(version);
            version = lineage.version;
            let events = crate::cluster::differences_since(&before, &after, since.as_ref())
                .into_iter()
                .map(|what| Event {
                    at: at.0,
                    time: Some(time),
                    what: Some(what),
                })
                .collect();
            self.add(Some(at.0), events);
            position = at;
            before = after;
        }
    }
}

#[cfg(test)]
mod tests;
