//! One line of sizes at info once a minute, each in bytes or as a count as
//! its name says, read off the runtime's workers: what the allocator holds
//! in use in its arenas, in mappings apart from them, and free; the state's
//! rows, their size written and the states alive; the events kept; and what
//! the rows' store and the log hold in write buffers and journal. It
//! changes nothing; it says where control's memory is.

use std::time::Duration;

use tokio_util::sync::CancellationToken;
use virtax_cluster::figures::{Figures, Store};
use virtax_program::allocated::Allocated;

use crate::api::Api;

/// How often the line is said.
const EVERY: Duration = Duration::from_secs(60);

/// What the line says, each figure under its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sizes {
    pub allocated: Option<Allocated>,
    pub figures: Figures,
    pub events: u64,
}

impl Sizes {
    /// The figures now.
    pub fn now(api: &Api) -> Self {
        Self {
            allocated: virtax_program::allocated::allocated(),
            figures: api.cluster.repository().figures(),
            events: u64::try_from(api.events.kept()).unwrap_or(u64::MAX),
        }
    }

    /// Says the line, at info.
    pub fn say(&self) {
        let allocated = |pick: fn(&Allocated) -> u64| self.allocated.as_ref().map(pick);
        let store = |store: Option<Store>, pick: fn(&Store) -> u64| store.as_ref().map(pick);
        tracing::info!(
            allocated_in_arenas_bytes = allocated(|it| it.in_arenas),
            allocated_mapped_bytes = allocated(|it| it.mapped),
            allocated_free_bytes = allocated(|it| it.free),
            state_rows = self.figures.rows,
            state_bytes = self.figures.bytes,
            state_versions = self.figures.versions,
            events_kept = self.events,
            rows_store_buffers_bytes = store(self.figures.rows_store, |it| it.buffers),
            rows_store_journal_bytes = store(self.figures.rows_store, |it| it.journal),
            log_buffers_bytes = store(self.figures.log, |it| it.buffers),
            log_journal_bytes = store(self.figures.log, |it| it.journal),
            "sizes"
        );
    }
}

/// Says the line once a minute until `stop`.
pub async fn say(api: Api, stop: CancellationToken) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(EVERY) => {}
        }
        let reading = api.clone();
        match tokio::task::spawn_blocking(move || Sizes::now(&reading)).await {
            Ok(sizes) => sizes.say(),
            Err(error) => tracing::warn!(%error, "the sizes were not read"),
        }
    }
}

#[cfg(test)]
mod tests;
