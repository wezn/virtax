use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use tokio_util::sync::CancellationToken;
use virtax_cluster::Cluster;
use virtax_cluster::proto::{Built, Noted, RaiseRules, change::Change};
use virtax_cluster::state::{ControlApplies, ControlBuilds};

use crate::api::Api;

const EVERY: Duration = Duration::from_secs(10);

pub async fn tell(api: Api, stop: CancellationToken) {
    let own = api.cluster.node().name().to_string();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(EVERY) => {}
        }
        let state = api.state();
        let row = state.table::<ControlBuilds>().get(&own);
        let recorded = row.map(|row| row.build.clone());
        let said = row.map(|row| (row.cpus, row.memory_total));
        let size = virtax_cluster::host_size().filter(|size| {
            virtax_cluster::rules::sixth(&state)
                && said != Some((Some(size.cpus), Some(size.memory_total)))
        });
        let applies = state
            .table::<ControlApplies>()
            .get(&own)
            .map(|row| *row.applies());
        let told = Some(virtax_cluster::APPLIES);
        if recorded.as_deref() == Some(virtax_cluster::BUILD) && applies == told && size.is_none() {
            continue;
        }
        let change = Change::Built(Built {
            node: own.clone(),
            build: String::from(virtax_cluster::BUILD),
            applies: told,
            size,
        });
        if let Err(status) = api.propose::<Noted>(change).await {
            tracing::debug!(%status, "this control node's build is not recorded yet");
        }
    }
}

/// How often the leader looks whether the rules can be raised.
const LOOK_EVERY: Duration = Duration::from_secs(1);

/// Since when every node has been able to apply rules `to` without a break,
/// as this control node has watched it while it led: in memory only, so that
/// a leader that starts again, or another control node that becomes the
/// leader, starts the time again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Watched {
    pub to: u32,
    pub since: Instant,
    pub wall: SystemTime,
}

#[derive(Debug, Default)]
pub struct Watch(Mutex<Option<Watched>>);

impl Watch {
    /// When the raise to `to` is due, as this node, leading, answers it: from
    /// its watch, which starts at `now` and `wall` when it watches nothing for
    /// `to` yet, so that what it answers is always what it then keeps and
    /// raises by. `said` hears the due time while the watch is held, as the
    /// leader's own look says it, so that what another control node is told
    /// never goes back to an older answer.
    pub fn due_or_begin(
        &self,
        to: u32,
        after: Duration,
        now: Instant,
        wall: SystemTime,
        said: impl FnOnce(u32, SystemTime),
    ) -> SystemTime {
        let mut watched = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let kept = match *watched {
            Some(kept) if kept.to == to => kept,
            _ => {
                let begun = Watched {
                    to,
                    since: now,
                    wall,
                };
                *watched = Some(begun);
                begins(to, after);
                begun
            }
        };
        let due = kept.wall + after;
        said(to, due);
        due
    }
}

/// One look of the leader: what it watches from now on, and whether to raise
/// now. `to` is the newest rules every node can apply when newer than the
/// agreed ones. The time starts again when this node does not lead, when no
/// newer rules can be applied by all (a node said it applies less, or one
/// that cannot joined), and when the rules all can apply change.
pub fn looked(
    watched: Option<Watched>,
    leading: bool,
    to: Option<u32>,
    now: Instant,
    wall: SystemTime,
    after: Duration,
) -> (Option<Watched>, bool) {
    let (true, Some(to)) = (leading, to) else {
        return (None, false);
    };
    let watched = match watched {
        Some(watched) if watched.to == to => watched,
        _ => Watched {
            to,
            since: now,
            wall,
        },
    };
    (Some(watched), now.duration_since(watched.since) >= after)
}

/// One look of the leader's loop, as [`looked`], from what it read at `read`
/// of whether it leads and which rules can be raised: a watch a question
/// began after that reading is kept as it is, for the next look to judge,
/// since a reading older than the watch cannot.
pub fn looked_after(
    watched: Option<Watched>,
    read: Instant,
    leading: bool,
    to: Option<u32>,
    now: Instant,
    wall: SystemTime,
    after: Duration,
) -> (Option<Watched>, bool) {
    match watched.filter(|watched| watched.since >= read) {
        Some(begun) => (Some(begun), false),
        None => looked(watched, leading, to, now, wall, after),
    }
}

/// Says that the leader watches newer rules every node can apply.
fn begins(to: u32, after: Duration) {
    tracing::info!(
        to,
        after_s = after.as_secs(),
        "every node can apply newer rules: the leader raises them once that has lasted"
    );
}

/// When `cluster`, leading, raises the rules: the newest rules every node can
/// apply, and the time its watch `raise` says, which this starts when it
/// watches nothing for them yet. Nothing when it does not lead, or when no
/// newer rules can be raised.
pub fn due_here(cluster: &Cluster, raise: &Watch) -> Option<(u32, SystemTime)> {
    if !cluster.is_leader() {
        return None;
    }
    let state = cluster.repository().merged();
    let controls: Vec<String> = cluster
        .controls()
        .iter()
        .map(|control| control.name.to_string())
        .collect();
    let to = virtax_cluster::rules::raisable(&state, &controls)?;
    let after = Duration::from_secs(cluster.common().raise_after.0);
    let due = raise.due_or_begin(to, after, Instant::now(), SystemTime::now(), |to, due| {
        cluster.say_raise_due(Some((to, due)));
    });
    Some((to, due))
}

/// Has `cluster`, when it leads, answer another control node's question when
/// the raise is due as it answers a caller: from its watch `raise`, started
/// by the question when it watches nothing yet.
pub fn answer_raise_due(cluster: &Arc<Cluster>, raise: &Arc<Watch>) {
    let (cluster_of, raise) = (Arc::downgrade(cluster), Arc::clone(raise));
    cluster.answer_raise_due_with(Box::new(move || -> Option<(u32, SystemTime)> {
        let cluster = cluster_of.upgrade()?;
        due_here(&cluster, &raise)
    }));
}

/// The leader raises the cluster's rules, by itself, to the newest rules
/// every control node and every member can apply, once all of them have been
/// able to apply them without a break for the configuration's `raise_after`.
/// A new cluster has nothing to go back to: its leader raises it at once to
/// the newest rules its own build applies.
pub async fn raise(api: Api, stop: CancellationToken) {
    let after = Duration::from_secs(api.cluster.common().raise_after.0);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(LOOK_EVERY) => {}
        }
        let read = Instant::now();
        let leading = api.cluster.is_leader();
        let state = api.state();
        if leading && virtax_cluster::rules::founding(&state) {
            let to = virtax_cluster::APPLIES.to;
            match api
                .propose::<Noted>(Change::RaiseRules(RaiseRules { to }))
                .await
            {
                Ok(_) => tracing::info!(
                    to,
                    "a new cluster is raised to the rules of its first leader's build"
                ),
                Err(_) if !virtax_cluster::rules::founding(&api.state()) => {
                    tracing::debug!(to, "a new cluster was raised by another change first");
                }
                Err(status) => tracing::warn!(%status, to, "a new cluster is not raised yet"),
            }
            continue;
        }
        let controls: Vec<String> = api
            .cluster
            .controls()
            .iter()
            .map(|control| control.name.to_string())
            .collect();
        let to = leading
            .then(|| virtax_cluster::rules::raisable(&state, &controls))
            .flatten();
        let now = {
            let mut watched = api.raise.0.lock().unwrap_or_else(PoisonError::into_inner);
            let before = *watched;
            let (next, now) = looked_after(
                before,
                read,
                leading,
                to,
                Instant::now(),
                SystemTime::now(),
                after,
            );
            if let Some(next) = next
                && before.is_none_or(|before| before.since != next.since)
            {
                begins(next.to, after);
            }
            if before.is_some() && next.is_none() {
                tracing::info!("the time before a raise of the rules starts again");
            }
            *watched = next;
            api.cluster
                .say_raise_due(next.map(|next| (next.to, next.wall + after)));
            now
        };
        let Some(to) = to.filter(|_| now) else {
            continue;
        };
        let agreed = virtax_cluster::rules_of(&state);
        match api
            .propose::<Noted>(Change::RaiseRules(RaiseRules { to }))
            .await
        {
            Ok(_) => tracing::info!(from = agreed, to, "the cluster's rules are raised"),
            Err(status) => tracing::warn!(%status, to, "the cluster's rules are not raised yet"),
        }
    }
}

#[cfg(test)]
#[path = "build_tests.rs"]
mod tests;
