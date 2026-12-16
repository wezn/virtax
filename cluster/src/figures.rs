//! What a node holds, in figures: the state's rows, their size written and
//! how many versions of the state are alive, and what each of its stores,
//! the rows' and the log's, holds in write buffers and journal. Read once a
//! minute for a line of the node's log, never on a hot path.

/// What one store holds, as fjall counts it: its write buffers in memory,
/// sealed or not, by the bytes written to them, and its journal on disk.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Store {
    pub buffers: u64,
    pub journal: u64,
}

impl Store {
    pub(crate) fn of(database: &fjall::Database) -> Self {
        Self {
            buffers: database.write_buffer_size(),
            journal: database.journal_disk_space().unwrap_or(0),
        }
    }
}

/// What a node holds, in figures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Figures {
    /// The rows of the kinds held as tables, together.
    pub rows: u64,
    /// The state written: see [`crate::state::State::bytes`].
    pub bytes: u64,
    /// The states the process holds, every version and copy.
    pub versions: u64,
    /// The rows' store, as its keeper last said it; none before a keep.
    pub rows_store: Option<Store>,
    /// The log's store; none on a node that keeps no log.
    pub log: Option<Store>,
}

#[cfg(test)]
mod tests;
