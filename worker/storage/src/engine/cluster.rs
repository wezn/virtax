use std::fmt;

pub use virtax_host_module::MemoryLayerName;
pub use virtax_machine::VolumeName;

macro_rules! name {
    ($($name:ident),*) => {$(
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(name: String) -> Self {
                Self(name)
            }
        }

        impl From<&str> for $name {
            fn from(name: &str) -> Self {
                Self(name.to_owned())
            }
        }

        impl From<$name> for String {
            fn from(name: $name) -> Self {
                name.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    )*};
}

name!(LayerName, NodeName, PoolName, PointId);

/// An oci machine's assets exactly as it saw them, as one file on this
/// worker, with their name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeenFile {
    pub assets: String,
    pub file: std::path::PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AnyLayer {
    Disk(LayerName),
    Memory(MemoryLayerName),
    State(PointId),
}

impl AnyLayer {
    pub fn as_str(&self) -> &str {
        match self {
            AnyLayer::Disk(layer) => layer.as_str(),
            AnyLayer::Memory(layer) => layer.as_str(),
            AnyLayer::State(point) => point.as_str(),
        }
    }
}

impl fmt::Display for AnyLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AnyLayer::Disk(layer) => write!(f, "disk layer {layer}"),
            AnyLayer::Memory(layer) => write!(f, "memory layer {layer}"),
            AnyLayer::State(point) => write!(f, "the state of point {point}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum LocalLayer {
    Disk(LayerName),
    Memory(MemoryLayerName),
}

impl From<LocalLayer> for AnyLayer {
    fn from(layer: LocalLayer) -> Self {
        match layer {
            LocalLayer::Disk(name) => Self::Disk(name),
            LocalLayer::Memory(name) => Self::Memory(name),
        }
    }
}

impl fmt::Display for LocalLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LocalLayer::Disk(layer) => write!(f, "disk layer {layer}"),
            LocalLayer::Memory(layer) => write!(f, "memory layer {layer}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chain {
    pub frozen: Vec<LayerName>,
    pub live: Option<LayerName>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Volume {
    pub name: VolumeName,
    pub size: u64,
    pub chain: Chain,
    pub open: Option<NodeName>,
    /// Where the live layer was left when the volume was last handed to
    /// another worker at a switch.
    pub left: Option<LiveLeft>,
}

/// A live layer as the worker that had it left it at a switch: the end of
/// its log, and the sequence of the batch after that end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveLeft {
    pub layer: LayerName,
    pub end: u64,
    pub sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Use {
    Free,
    Held { by: NodeName, layer: AnyLayer },
    Sealed { layer: AnyLayer },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    pub on: PoolName,
    pub at: u64,
    pub usage: Use,
}

impl Segment {
    pub fn layer(&self) -> Option<&AnyLayer> {
        match &self.usage {
            Use::Free => None,
            Use::Held { layer, .. } | Use::Sealed { layer } => Some(layer),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Told {
    /// The volume is warm here, and the layer its writes go to; `held` while
    /// it was taken over to be held released until it is resumed.
    Warm {
        volume: VolumeName,
        live: Option<LayerName>,
        held: bool,
    },
    Frozen {
        volume: VolumeName,
        live: LayerName,
    },
    Pushed {
        layer: LayerName,
        through: u64,
        /// The end of the layer's log here when it was pushed through
        /// `through`.
        end: u64,
    },
    /// A volume let go for a switch, its live layer still live.
    Released(super::engine::Released),
    /// A released volume taken back: it goes on here.
    Resumed(VolumeName),
    /// How far a volume open on another worker is followed here.
    Followed {
        volume: VolumeName,
        followed: super::engine::Followed,
    },
    /// A layer whole in the pool, with every place it is made of when this
    /// storage server knows them all, and none at all when it does not.
    Whole {
        layer: AnyLayer,
        of: Option<Vec<(PoolName, u64)>>,
    },
    Here(MemoryLayerName),
    /// A point's state in the pool, with every place it is made of when this
    /// storage server knows them all, and none at all when it does not.
    Kept {
        point: PointId,
        of: Option<Vec<(PoolName, u64)>>,
    },
    Fetched {
        point: PointId,
        state: Vec<u8>,
        seen: Option<SeenFile>,
    },
    Dropped(VolumeName),
    /// The volume is not served here: its live layer, open on this worker,
    /// is not in the local store, which is new to the server.
    Behind {
        volume: VolumeName,
        live: LayerName,
    },
    /// Every layer this worker keeps or is putting into the pool: the
    /// cluster frees the places of a memory or state layer it holds that is
    /// not among them.
    Local(Vec<AnyLayer>),
    /// Places of a layer that it does not use: segments of a live layer's
    /// log that nothing reads any more, or places granted to a layer that it
    /// never wrote. The cluster may hand them out again.
    GivenBack {
        layer: AnyLayer,
        segments: Vec<(PoolName, u64)>,
    },
    Disk(DiskUsage),
    /// The volumes a machine's write has waited more than a second on, for
    /// their logs to come within their bound in the pool; all of them, each
    /// time the set changes.
    Waiting(Vec<VolumeName>),
    /// How far a save of a layer of memory has come: `saved` of its `of`
    /// bytes are in the pool.
    Saving {
        layer: MemoryLayerName,
        saved: u64,
        of: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DiskUsage {
    pub size: u64,
    pub used: u64,
    pub unpushed: u64,
    pub cached: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no such volume {volume}")]
pub struct NoSuchVolume {
    pub volume: VolumeName,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the pool has no free segment")]
pub struct PoolFull;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no such layer of memory {layer}")]
pub struct NoSuchLayer {
    pub layer: MemoryLayerName,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no such point {point}")]
pub struct NoSuchPoint {
    pub point: PointId,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Asking<E> {
    #[error(transparent)]
    No(E),
    #[error("the worker did not answer: {0}")]
    Unanswered(String),
}

pub trait Cluster: Send + Sync {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>>;
    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>>;
    /// Lends live layer `layer`, at a short pool, `count` segments out of
    /// what the worker keeps for what is new, to be given back by the
    /// `returns` it holds that its map no longer reaches: those granted,
    /// which the caller gives back unless they are all it asked for.
    fn lend(&self, _layer: AnyLayer, _count: u32, _returns: u32) -> Vec<Segment> {
        Vec::new()
    }
    /// The worker's room for live layers: its free segments, and those it
    /// keeps for what is new; none when it does not say.
    fn room(&self) -> Option<(u64, u64)> {
        None
    }
    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>>;
    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>>;
    /// As [`Cluster::layer`], for a save of the layer: answered from a view
    /// that has caught up with everything agreed before the worker started.
    fn layer_to_write(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.layer(layer)
    }
    /// As [`Cluster::state`], for a write of the point's state.
    fn state_to_write(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.state(point)
    }
    fn tell(&self, told: Told);
}
