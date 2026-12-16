use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use vm_memory::mmap::MmapRegion;
use vm_memory::{FileOffset, VolatileMemory};

use super::Unmade;
use super::erofs::{Addition, BLOCK, Image, Refused, Store, Unwritable};
use super::seen::{self, Opened, SeenName, Unseen};
use super::tree::{Content, Node, Special, Unreadable, io as unread};

const NAME_MAX: usize = 255;

pub struct Mapping(MmapRegion);

impl Mapping {
    pub(crate) fn private(file: &File, at: u64, bytes: u64) -> io::Result<Self> {
        let size = usize::try_from(bytes).map_err(io::Error::other)?;
        let region = MmapRegion::build(
            Some(FileOffset::new(file.try_clone()?, at)),
            size,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_NORESERVE,
        )
        .map_err(io::Error::other)?;
        Ok(Self(region))
    }

    pub fn address(&self) -> *mut u8 {
        self.0.as_ptr()
    }

    pub fn bytes(&self) -> u64 {
        self.0.size() as u64
    }

    fn read_at(&self, at: u64, into: &mut [u8]) -> io::Result<()> {
        let at = usize::try_from(at).map_err(io::Error::other)?;
        self.0
            .get_slice(at, into.len())
            .map_err(io::Error::other)?
            .copy_to(into);
        Ok(())
    }
}

impl Store for Mapping {
    fn write_at(&self, bytes: &[u8], at: u64) -> io::Result<()> {
        let at = usize::try_from(at).map_err(io::Error::other)?;
        self.0
            .get_slice(at, bytes.len())
            .map_err(io::Error::other)?
            .copy_from(bytes);
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Within(PathBuf);

#[derive(Debug, thiserror::Error)]
#[error("{0:?} is not a path inside the assets")]
pub struct Outside(pub String);

impl FromStr for Within {
    type Err = Outside;

    fn from_str(at: &str) -> Result<Self, Outside> {
        let fits = !at.is_empty()
            && at.split('/').all(|part| {
                !part.is_empty()
                    && part != "."
                    && part != ".."
                    && part.len() <= NAME_MAX
                    && !part.contains('\0')
            });
        if fits {
            Ok(Self(PathBuf::from(at)))
        } else {
            Err(Outside(at.to_owned()))
        }
    }
}

impl Within {
    pub fn as_path(&self) -> &Path {
        &self.0
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Ungained {
    #[error("the machine's assets have a file there already")]
    AlreadyThere,
    #[error("the machine's assets have no room left for {0}")]
    Full(PathBuf),
    #[error(transparent)]
    Unreadable(#[from] Unreadable),
    #[error("{file} is {kind}, which the assets cannot hold")]
    Special { file: PathBuf, kind: Special },
    #[error(transparent)]
    Unwritable(Unwritable),
}

fn needs(node: &Node, path: &Path) -> Result<u64, Ungained> {
    match &node.content {
        Content::Regular { size, .. } => Ok(size.div_ceil(BLOCK) * BLOCK),
        Content::Symlink(target) => Ok((target.len() as u64).div_ceil(BLOCK) * BLOCK),
        Content::Directory(children) => children.iter().try_fold(0, |sum, (name, child)| {
            Ok(sum + needs(child, &path.join(name))?)
        }),
        Content::Special(kind, _) => Err(Ungained::Special {
            file: path.to_path_buf(),
            kind: *kind,
        }),
    }
}

fn addition(node: Node, path: &Path) -> Result<Addition, Ungained> {
    let Node { meta, content } = node;
    match content {
        Content::Regular { source, .. } => {
            let mut contents = Vec::new();
            File::open(&source)
                .and_then(|mut file| file.read_to_end(&mut contents))
                .map_err(unread(&source))?;
            Ok(Addition::Regular { meta, contents })
        }
        Content::Symlink(target) => Ok(Addition::Symlink { meta, target }),
        Content::Directory(children) => Ok(Addition::Directory {
            meta,
            children: children
                .into_iter()
                .map(|(name, child)| {
                    let child = addition(child, &path.join(&name))?;
                    Ok((name, child))
                })
                .collect::<Result<_, Ungained>>()?,
        }),
        Content::Special(kind, _) => Err(Ungained::Special {
            file: path.to_path_buf(),
            kind,
        }),
    }
}

pub struct Shown {
    mapping: Arc<Mapping>,
    image: Image,
    name: SeenName,
    file: PathBuf,
    gained: bool,
}

impl Shown {
    pub(super) fn new(path: &Path, name: SeenName, opened: Opened) -> io::Result<Self> {
        let Opened { file, image, at } = opened;
        let mapping = Mapping::private(&file, at, image.bytes())?;
        Ok(Self {
            mapping: Arc::new(mapping),
            image,
            name,
            file: path.to_path_buf(),
            gained: false,
        })
    }

    /// The assets in `path`, which must be the very ones named `name`.
    pub fn open_as(path: &Path, name: &SeenName) -> Result<Self, Unmade> {
        let opened = seen::opened_as(path, name)?;
        Self::new(path, name.clone(), opened).map_err(|error| Unmade::Unmappable {
            path: path.to_path_buf(),
            error,
        })
    }

    /// The assets kept under `cache` as `name`, when this worker has them.
    pub fn kept(cache: &Path, name: &SeenName) -> Option<Result<Self, Unmade>> {
        let path = seen::kept(cache, name);
        path.exists().then(|| Self::open_as(&path, name))
    }

    pub fn mapping(&self) -> Arc<Mapping> {
        self.mapping.clone()
    }

    /// The name of the assets as they were shown, before any gain since.
    pub fn name(&self) -> &SeenName {
        &self.name
    }

    /// The assets as the machine sees them now, as one file under `cache`
    /// with their name. Only after a gain is a new file written.
    pub fn seen(&mut self, cache: &Path) -> Result<(SeenName, PathBuf), Unseen> {
        if self.gained {
            let header = seen::header(&self.image);
            let mapping = self.mapping.clone();
            let read = move |at: u64, into: &mut [u8]| mapping.read_at(at, into);
            let (name, file) = seen::write(cache, &header, self.image.bytes(), &read)?;
            tracing::info!(assets = %name, from = %self.name, "the assets with what the machine gained are kept");
            self.name = name;
            self.file = file;
            self.gained = false;
        }
        Ok((self.name.clone(), self.file.clone()))
    }

    pub fn gain(&mut self, file: &Path, at: &Within) -> Result<(), Ungained> {
        let node = Node::at(file)?;
        let bytes = needs(&node, file)?;
        if bytes > self.image.left() {
            return Err(Ungained::Full(at.0.clone()));
        }
        let addition = addition(node, file)?;
        let added = self.image.add(&*self.mapping, at.as_path(), &addition);
        match added {
            Ok(()) => {
                self.gained = true;
                tracing::info!(at = %at.0.display(), bytes, "the machine's assets gained a file");
                Ok(())
            }
            Err(Refused::Exists(_) | Refused::NotADirectory(_)) => Err(Ungained::AlreadyThere),
            Err(Refused::Full(_)) => Err(Ungained::Full(at.0.clone())),
            Err(Refused::Path(path)) => Err(Ungained::Unwritable(Unwritable::Name(path.into()))),
            Err(Refused::Unwritable(error)) => Err(Ungained::Unwritable(error)),
        }
    }
}

#[cfg(test)]
mod tests;
