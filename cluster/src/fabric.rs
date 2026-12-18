//! What the workers say of the networks connected to a fabric, with their
//! usage: never agreed, never in the log. The leader keeps each worker's
//! last report with the term it came in; a control node that does not lead
//! asks the leader, and keeps what it was last told.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::SystemTime;

use crate::proto;

/// What one worker last said, and when, in the term of the leader that
/// heard it.
#[derive(Debug, Clone)]
struct Heard {
    term: u64,
    said: SystemTime,
    networks: Vec<proto::NetworkSeen>,
}

/// What the cluster's hosts last said of one connected network: the routes
/// learned on the host that holds the most, the routes announced added up,
/// and when the newest of those reports was made.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Figures {
    pub learned: u64,
    pub announced: u64,
    pub said: Option<SystemTime>,
}

/// How long a worker's figures count after its last report: three of its
/// reports, which come every ten seconds.
pub const STALE: std::time::Duration = std::time::Duration::from_secs(30);

/// Whether `worker` is an alive worker of the cluster in `state`: only its
/// figures count.
pub fn alive_worker(state: &crate::state::State, worker: &str) -> bool {
    state
        .table::<crate::state::Members>()
        .get(&String::from(worker))
        .is_some_and(is_alive_worker)
}

/// Whether `member` is an alive worker: only its figures and its sessions
/// count.
pub fn is_alive_worker(member: &crate::proto::Member) -> bool {
    crate::state::is_worker(member) && member.health() == crate::proto::Health::Alive
}

#[derive(Debug, Default)]
pub struct Fabric {
    heard: Mutex<BTreeMap<String, Heard>>,
    told: Mutex<BTreeMap<String, Figures>>,
}

impl Fabric {
    /// Keeps what `worker` said of the connected networks, heard in `term`.
    pub fn heard(&self, worker: &str, term: u64, networks: Vec<proto::NetworkSeen>) {
        self.heard_at(worker, term, SystemTime::now(), networks);
    }

    /// [`Fabric::heard`] at `said`.
    pub fn heard_at(
        &self,
        worker: &str,
        term: u64,
        said: SystemTime,
        networks: Vec<proto::NetworkSeen>,
    ) {
        let heard = Heard {
            term,
            said,
            networks,
        };
        self.heard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(String::from(worker), heard);
    }

    /// The figures of every connected network a worker spoke of in `term`,
    /// at `now`: a worker not heard since this leader began to lead counts
    /// for nothing yet, nor one that has missed three of its reports, nor one
    /// `alive` does not say is an alive worker of the cluster; their last
    /// figures are dropped.
    pub fn figures(
        &self,
        term: u64,
        now: SystemTime,
        alive: impl Fn(&str) -> bool,
    ) -> BTreeMap<String, Figures> {
        let mut heard = self
            .heard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        heard.retain(|worker, said| {
            said.term == term
                && now
                    .duration_since(said.said)
                    .is_ok_and(|since| since < STALE)
                && alive(worker)
        });
        let heard: Vec<Heard> = heard.values().cloned().collect();
        let mut figures: BTreeMap<String, Figures> = BTreeMap::new();
        for heard in heard {
            for network in heard.networks {
                let figure = figures.entry(network.network).or_default();
                figure.learned = figure.learned.max(network.learned);
                figure.announced = figure.announced.saturating_add(network.announced);
                figure.said = figure.said.max(Some(heard.said));
            }
        }
        figures
    }

    /// Keeps what the leader told, to answer with when it cannot be asked.
    pub fn told(&self, figures: BTreeMap<String, Figures>) {
        *self
            .told
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = figures;
    }

    /// What the leader last told, however old.
    pub fn last_told(&self) -> BTreeMap<String, Figures> {
        self.told
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// `figures` on the wire, for a control node that asks the leader.
pub fn answer(figures: &BTreeMap<String, Figures>) -> proto::SeenAnswer {
    proto::SeenAnswer {
        networks: figures
            .iter()
            .map(|(network, figure)| proto::NetworkFigures {
                network: network.clone(),
                learned: figure.learned,
                announced: figure.announced,
                said_ns: figure.said.and_then(|said| {
                    said.duration_since(std::time::UNIX_EPOCH)
                        .ok()
                        .and_then(|since| u64::try_from(since.as_nanos()).ok())
                }),
            })
            .collect(),
    }
}

/// What a leader's answer says.
pub fn read(answer: proto::SeenAnswer) -> BTreeMap<String, Figures> {
    answer
        .networks
        .into_iter()
        .map(|figure| {
            (
                figure.network,
                Figures {
                    learned: figure.learned,
                    announced: figure.announced,
                    said: figure
                        .said_ns
                        .map(|ns| std::time::UNIX_EPOCH + std::time::Duration::from_nanos(ns)),
                },
            )
        })
        .collect()
}

#[cfg(test)]
mod tests;
