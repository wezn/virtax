//! The identity of a storage server's local store: kept in the store, so
//! that a server knows the store it starts with from one it never had.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use serde::{Deserialize, Serialize};
use virtax_machine::VolumeName;

use crate::engine::LayerName;

const FILE: &str = "store";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Kept {
    id: String,
    /// The store is new to this server, as one it made rather than had, until
    /// a worker orders it known.
    fresh: bool,
    /// The live layers refused for being not in this store,
    /// by layer, each with its volume: refused until the volume is dropped.
    behind: BTreeMap<String, String>,
}

/// How the store came to this server as it started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Came {
    /// The store it had, named by its identity.
    Had,
    /// A store a build before kept, which had no identity: it is the one it
    /// had, and is named now.
    Adopted,
    /// A new store, or an emptied one: fresh until a worker orders it known.
    New,
}

#[derive(Debug)]
pub struct Identity {
    path: PathBuf,
    kept: Mutex<Kept>,
}

impl Identity {
    /// The identity of the store at `local`, made when it has none: a store
    /// that holds what a build before kept (its layers or its memory) is
    /// adopted; one that holds neither is new.
    ///
    /// A `local` that is not there is refused, never made: a disk that is
    /// to be mounted there and is not would make it look new.
    pub fn open(local: &Path) -> io::Result<(Self, Came)> {
        if !local.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "the local store {} is not there: the storage server makes no store of its own, so that a disk not mounted there does not look like a new one; mount the disk, or make the directory if this worker is new",
                    local.display()
                ),
            ));
        }
        let path = local.join(FILE);
        match fs::read(&path) {
            Ok(bytes) => {
                let kept: Kept = std::str::from_utf8(&bytes)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
                    .and_then(|text| {
                        toml::from_str(text)
                            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
                    })?;
                Ok((Self::kept(path, kept), Came::Had))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let had = ["layers", "memory"]
                    .iter()
                    .any(|part| local.join(part).exists());
                let came = match had {
                    true => Came::Adopted,
                    false => Came::New,
                };
                let identity = Self::kept(
                    path,
                    Kept {
                        id: fresh_id()?,
                        fresh: came == Came::New,
                        behind: BTreeMap::new(),
                    },
                );
                identity.write(&identity.kept_now())?;
                Ok((identity, came))
            }
            Err(error) => Err(error),
        }
    }

    fn kept(path: PathBuf, kept: Kept) -> Self {
        Self {
            path,
            kept: Mutex::new(kept),
        }
    }

    fn kept_mut(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn kept_now(&self) -> Kept {
        self.kept_mut().clone()
    }

    pub fn id(&self) -> String {
        self.kept_mut().id.clone()
    }

    pub fn fresh(&self) -> bool {
        self.kept_mut().fresh
    }

    /// Whether `layer` was refused and stays so.
    pub fn is_behind(&self, layer: &LayerName) -> bool {
        self.kept_mut().behind.contains_key(layer.as_str())
    }

    /// The live layers refused, with their volumes.
    pub fn behind(&self) -> Vec<(VolumeName, LayerName)> {
        self.kept_mut()
            .behind
            .iter()
            .map(|(layer, volume)| {
                (
                    VolumeName::from(volume.as_str()),
                    LayerName::from(layer.as_str()),
                )
            })
            .collect()
    }

    /// Keeps `layer` of `volume` refused, through any restart, until the
    /// volume is dropped.
    pub fn refuse(&self, volume: &VolumeName, layer: &LayerName) -> io::Result<()> {
        self.change(|kept| {
            kept.behind
                .insert(layer.as_str().to_owned(), volume.as_str().to_owned())
                .is_none()
        })
    }

    /// `volume` is dropped here: what of it was refused no longer is.
    pub fn dropped(&self, volume: &VolumeName) -> io::Result<()> {
        self.change(|kept| {
            let before = kept.behind.len();
            kept.behind.retain(|_, of| of != volume.as_str());
            kept.behind.len() != before
        })
    }

    /// A worker ordered the store named `id` known: it is no longer new.
    /// Answers whether `id` is this store's.
    pub fn known(&self, id: &str) -> io::Result<bool> {
        let mut ours = false;
        self.change(|kept| {
            ours = kept.id == id;
            let was = kept.fresh;
            if ours {
                kept.fresh = false;
            }
            was && ours
        })?;
        Ok(ours)
    }

    /// Changes what is kept with `change`, and writes it when it answers
    /// that it changed anything.
    fn change(&self, change: impl FnOnce(&mut Kept) -> bool) -> io::Result<()> {
        let mut kept = self.kept_mut();
        let mut next = kept.clone();
        if !change(&mut next) {
            return Ok(());
        }
        self.write(&next)?;
        *kept = next;
        Ok(())
    }

    fn write(&self, kept: &Kept) -> io::Result<()> {
        let bytes = toml::to_string(kept)
            .map_err(io::Error::other)?
            .into_bytes();
        let temporary = self.path.with_extension("next");
        {
            let mut file = fs::File::create(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        fs::rename(&temporary, &self.path)?;
        if let Some(directory) = self.path.parent() {
            fs::File::open(directory)?.sync_all()?;
        }
        Ok(())
    }
}

fn fresh_id() -> io::Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_is_new_adopted_or_had_and_keeps_what_it_refused_until_dropped() {
        let directory = tempfile::tempdir().unwrap();
        let local = directory.path().join("local");
        assert_eq!(
            Identity::open(&local).unwrap_err().kind(),
            io::ErrorKind::NotFound,
            "a local store that is not there is never made"
        );
        assert!(!local.exists());
        fs::create_dir_all(&local).unwrap();
        let (identity, came) = Identity::open(&local).unwrap();
        assert_eq!(came, Came::New);
        assert!(identity.fresh());
        let id = identity.id();
        let (volume, layer) = (VolumeName::from("v"), LayerName::from("v.1"));
        identity.refuse(&volume, &layer).unwrap();
        drop(identity);

        let (identity, came) = Identity::open(&local).unwrap();
        assert_eq!(came, Came::Had);
        assert_eq!(identity.id(), id);
        assert!(identity.fresh(), "fresh until a worker orders it known");
        assert!(identity.is_behind(&layer));
        assert!(!identity.known("another").unwrap());
        assert!(identity.fresh());
        assert!(identity.known(&id).unwrap());
        assert!(!identity.fresh());
        assert!(identity.is_behind(&layer), "known keeps what was refused");
        identity.dropped(&volume).unwrap();
        assert!(!identity.is_behind(&layer));

        let before = directory.path().join("before");
        fs::create_dir_all(before.join("layers")).unwrap();
        let (identity, came) = Identity::open(&before).unwrap();
        assert_eq!(came, Came::Adopted);
        assert!(!identity.fresh());
    }
}
