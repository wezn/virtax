use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use virtax_storage as wire;

use crate::names::*;

/// The least of a worker's pool kept for what is new.
const RESERVE: u64 = 64 << 30;
/// The room the cluster hands a worker at a time, aligned to it from the start
/// of a pool volume.
pub const PIECE: u64 = 64 << 30;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stretch {
    pub on: PoolVolumeName,
    pub from: u64,
    pub to: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Placed {
    pub on: PoolVolumeName,
    pub at: u64,
    pub by: NodeName,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LayerIs {
    Live { pushed: u64 },
    Frozen { whole: bool },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Layer {
    pub is: LayerIs,
    pub segments: Vec<Placed>,
}

impl Layer {
    pub fn is_whole(&self) -> bool {
        matches!(self.is, LayerIs::Frozen { whole: true })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Volume {
    pub size: u64,
    pub frozen: Vec<LayerName>,
    pub live: Option<LayerName>,
    pub open: Option<NodeName>,
    /// The worker that still has the volume, until it says it let it go.
    #[serde(default)]
    pub held: Option<NodeName>,
    /// Where the live layer was left when the volume was last handed to
    /// another worker at a switch.
    #[serde(default)]
    pub left: Option<LiveLeft>,
}

/// A live layer as the worker that had it left it at a switch: the end of
/// its log and the sequence of the batch after it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveLeft {
    pub layer: LayerName,
    pub end: u64,
    pub sequence: u64,
}

impl Volume {
    pub fn chain(&self) -> impl Iterator<Item = &LayerName> {
        self.frozen.iter().chain(&self.live)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryLayer {
    pub size: u64,
    pub segments: Vec<Placed>,
    pub whole: bool,
    pub here: BTreeSet<NodeName>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Disk {
    pub name: BlockName,
    pub volume: VolumeName,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Net {
    pub name: NetName,
    pub address: String,
    /// The routed network the net's address is in, by its number; none for
    /// the cluster's own. Given with the net and never changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<u32>,
}

impl Net {
    /// Whether `other` is this net: the same name and address. Its scope,
    /// given with the net and never changed, is not asked, since what a vmm
    /// says it runs does not carry it.
    pub fn is(&self, other: &Self) -> bool {
        self.name == other.name && self.address == other.address
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shape {
    pub cpus: u32,
    pub memory: u64,
    pub boot: BlockName,
    pub nets: Vec<Net>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Boot {
    Kernel {
        kernel: PathBuf,
        command_line: String,
        #[serde(default)]
        assets: Option<PathBuf>,
    },
    Firmware {
        firmware: PathBuf,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Saved(#[serde(with = "hex")] pub Vec<u8>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Stopped,
    Running,
    Paused,
    Hibernated,
}

impl std::fmt::Display for Phase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Stopped => "stopped",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Hibernated => "hibernated",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kept {
    ForCallers,
    ForTheMachineAlone,
    /// A point a move took of a running machine, which carries it on
    /// elsewhere; never one to hibernate into or to capture.
    WhileMoving,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Region {
    pub at: u64,
    pub size: u64,
    pub layers: Vec<MemoryLayerName>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Taken {
    pub on: NodeName,
    pub state: Saved,
    pub memory: Vec<Region>,
    pub disks: Vec<Disk>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Point {
    pub of: MachineId,
    pub kept: Kept,
    pub shape: Shape,
    pub boot: Boot,
    pub taken: Option<Taken>,
    #[serde(default)]
    pub kept_in_pool: bool,
    #[serde(default)]
    pub segments: Vec<Placed>,
    #[serde(default)]
    pub disks: Vec<Disk>,
    #[serde(default)]
    pub ready: bool,
    /// The cluster failed the point: nothing can finish it any more, so it is
    /// never taken.
    #[serde(default)]
    pub failed: bool,
}

impl Point {
    pub fn memory(&self) -> impl Iterator<Item = &MemoryLayerName> {
        self.taken
            .iter()
            .flat_map(|taken| &taken.memory)
            .flat_map(|region| &region.layers)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Most {
    pub cpus: u32,
    pub memory: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Machine {
    pub shape: Shape,
    #[serde(default)]
    pub most: Option<Most>,
    pub boot: Boot,
    pub disks: Vec<Disk>,
    pub on: Option<NodeName>,
    pub phase: Phase,
    pub wanted: Phase,
    pub from: Option<PointId>,
    #[serde(default)]
    pub regions: Vec<Region>,
    #[serde(default)]
    pub begin: Option<Vec<u8>>,
    #[serde(default)]
    pub moving: Option<NodeName>,
    #[serde(default)]
    pub gently: Option<std::time::Duration>,
    /// The longest the machine may be held still for the switch of the move
    /// under way, when the move asked for a span of its own.
    #[serde(default)]
    pub held_still_at_most: Option<std::time::Duration>,
    /// The worker the machine came from, while it is on its way between two
    /// workers: moved here, not yet run or paused on the worker it is on.
    #[serde(default)]
    pub arriving: Option<NodeName>,
}

impl Machine {
    pub fn most(&self) -> Most {
        self.most.unwrap_or(Most {
            cpus: self.shape.cpus,
            memory: self.shape.memory,
        })
    }
}

/// Places of the pool, by pool.
#[derive(Debug, Clone, Default)]
pub struct Places(pub BTreeMap<PoolVolumeName, BTreeSet<u64>>);

impl Places {
    pub fn holds(&self, on: &PoolVolumeName, at: u64) -> bool {
        self.0.get(on).is_some_and(|ats| ats.contains(&at))
    }

    pub fn insert(&mut self, on: PoolVolumeName, at: u64) {
        self.0.entry(on).or_default().insert(at);
    }

    /// Keeps only the places `keep` says to keep.
    pub fn retain(&mut self, keep: impl Fn(&PoolVolumeName, u64) -> bool) {
        for (on, ats) in &mut self.0 {
            ats.retain(|at| keep(on, *at));
        }
        self.0.retain(|_, ats| !ats.is_empty());
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    pub segment: u64,
    pub pools: Vec<Stretch>,
    pub counter: u64,
    pub volumes: BTreeMap<VolumeName, Volume>,
    pub layers: BTreeMap<LayerName, Layer>,
    pub memory: BTreeMap<MemoryLayerName, MemoryLayer>,
    #[serde(default)]
    pub points: BTreeMap<PointId, Point>,
    #[serde(default)]
    pub machines: BTreeMap<MachineId, Machine>,
    #[serde(default)]
    pub making: BTreeMap<VolumeName, Making>,
    #[serde(default)]
    pub failed: BTreeMap<VolumeName, String>,
    #[serde(default)]
    pub disks_waiting: BTreeMap<VolumeName, String>,
    #[serde(default)]
    pub images: BTreeSet<LayerName>,
    #[serde(default)]
    pub occupied: BTreeSet<(PoolVolumeName, u64)>,
    /// The pieces of the pool the cluster has handed each worker.
    #[serde(default)]
    pub handed: BTreeMap<NodeName, Vec<Stretch>>,
    /// How large each pool volume is, as the workers have seen it.
    #[serde(default)]
    pub sizes: BTreeMap<PoolVolumeName, u64>,
    /// The points whose state has a place held or sealed for it in the
    /// cluster's state, whether the cluster still knows the point or not.
    #[serde(default)]
    pub stated: BTreeSet<PointId>,
    /// The layers of memory that have a place held or sealed for them in the
    /// cluster's state, whether the cluster stores the layer or not.
    #[serde(default)]
    pub memory_placed: BTreeSet<MemoryLayerName>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Image {
    pub image: String,
    pub size: u64,
    #[serde(default)]
    pub credentials: Option<Credentials>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Wanted {
    Empty { size: u64 },
    Image(Image),
    Url { url: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Empty { size: u64 },
    Image { image: Image, digest: ImageDigest },
    Url { url: String },
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Credentials {
    pub username: String,
    pub password: String,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Making {
    pub on: NodeName,
    pub step: Step,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    Resolve(Image),
    Wait,
    Fail(String),
    Make {
        source: Source,
        layer: LayerName,
        before: Before,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Before {
    Nothing,
    Whole { size: u64, says: Option<Vec<u8>> },
    Half,
    Unsized,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum AnyLayer {
    Disk(LayerName),
    Memory(MemoryLayerName),
    State(PointId),
}

impl std::fmt::Display for AnyLayer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disk(layer) => write!(f, "disk layer {layer}"),
            Self::Memory(layer) => write!(f, "memory layer {layer}"),
            Self::State(point) => write!(f, "the state of point {point}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("no such volume {0}")]
    NoSuchVolume(VolumeName),
    #[error("no such layer {0}")]
    NoSuchLayer(LayerName),
    #[error("no such layer of memory {0}")]
    NoSuchMemoryLayer(MemoryLayerName),
    #[error("no such machine {0}")]
    NoSuchMachine(MachineId),
    #[error("no such point {0}")]
    NoSuchPoint(PointId),
    #[error("{0} exists already")]
    Exists(String),
    #[error("the pool has no free segment")]
    PoolFull,
    #[error(
        "the pool has {free} segments free and keeps {kept} for what is new: a disk that exists already waits for room"
    )]
    Reserved { free: u64, kept: u64 },
    #[error(
        "a loan of {count} segments to a layer that would give back {returns} is not lent: a layer is lent at most what it gives back"
    )]
    NotLent { count: u32, returns: u32 },
    #[error("{0}")]
    Wrong(String),
}

/// What a worker was doing for a machine when it called it off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Doing {
    Move,
    Hibernation,
}

/// One disk of a moving machine as the worker it leaves let it go at the
/// switch: its live layer still live, everything of it up to `sequence` in
/// the pool, at the places `held`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Released {
    pub volume: VolumeName,
    pub live: LayerName,
    pub end: u64,
    pub sequence: u64,
    pub held: Vec<(PoolVolumeName, u64)>,
    /// The slot and log position of the checkpoint last written whole, which
    /// the worker that writes the layer next leaves as it is.
    pub newest: Option<(u32, u64)>,
}

/// How far a volume open on another worker is followed here, as the storage
/// server last told it: its live layer's log read up to `at`, whose next
/// batch is `sequence`, and whether every frozen layer of it is open here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Followed {
    pub at: u64,
    pub sequence: u64,
    pub ready: bool,
}

/// The switch of a moving machine: from this change on it is on `to`, each
/// of its volumes open there with its live layer carried on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Switch {
    pub machine: MachineId,
    pub from: NodeName,
    pub to: NodeName,
    pub volumes: Vec<Released>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    Transition {
        machine: MachineId,
        to: Phase,
        on: NodeName,
    },
    Taken {
        point: PointId,
        machine: MachineId,
        taken: Taken,
    },
    /// A point's state in the pool, with every place it is made of when the
    /// storage server knows them all.
    Kept {
        point: PointId,
        of: Option<Vec<(PoolVolumeName, u64)>>,
    },
    Regions {
        machine: MachineId,
        regions: Vec<Region>,
    },
    Frozen {
        volume: VolumeName,
        live: LayerName,
    },
    Pushed {
        layer: LayerName,
        through: u64,
    },
    GivenBack {
        layer: AnyLayer,
        segments: Vec<(PoolVolumeName, u64)>,
        by: NodeName,
    },
    /// The layers this worker's storage keeps, as it tells them after it
    /// started: a memory or state layer it holds places for that nothing
    /// refers to and it does not keep will never be finished. `agreed` is
    /// where this worker's reports stood, agreed, when its storage told it:
    /// a place granted after that is not judged by it.
    Local {
        kept: Vec<AnyLayer>,
        agreed: (u64, u64),
    },
    Dropped {
        volumes: Vec<VolumeName>,
        by: NodeName,
    },
    /// A layer whole in the pool, with every place it is made of when the
    /// storage server knows them all.
    Whole {
        layer: AnyLayer,
        of: Option<Vec<(PoolVolumeName, u64)>>,
    },
    Here {
        layer: MemoryLayerName,
        on: NodeName,
    },
    Gone {
        layer: MemoryLayerName,
        on: NodeName,
    },
    DiskReady {
        disk: VolumeName,
        size: u64,
        says: Option<virtax_machine::proto::ImageSays>,
    },
    DiskFailed {
        disk: VolumeName,
        why: String,
    },
    /// Why a disk being made waits, in words; none once it no longer does.
    DiskWaiting {
        disk: VolumeName,
        why: Option<String>,
    },
    Resolved {
        disk: VolumeName,
        digest: ImageDigest,
    },
    Unreadable {
        layer: LayerName,
        why: String,
    },
    Moved {
        machine: MachineId,
        to: NodeName,
        from: PointId,
    },
    /// A move or a hibernation of the machine is called off, and why; a
    /// hibernation is named by its point.
    Stayed {
        machine: MachineId,
        why: String,
        doing: Doing,
        point: Option<PointId>,
    },
    Waiting {
        machine: MachineId,
        why: Option<String>,
    },
}

impl State {
    /// Applies `switch` as the cluster does: the machine is on the worker
    /// it moves to, as it was there, and each of its volumes is open there.
    pub fn switch(&mut self, switch: &Switch) -> Result<(), Refused> {
        let found = self
            .machines
            .get(&switch.machine)
            .ok_or_else(|| Refused::NoSuchMachine(switch.machine.clone()))?;
        if found.on.as_ref() != Some(&switch.from) || found.moving.as_ref() != Some(&switch.to) {
            return Err(Refused::Wrong(String::from(
                "the machine is not moving from that worker to that one",
            )));
        }
        if !matches!(found.phase, Phase::Running | Phase::Paused) {
            return Err(Refused::Wrong(String::from(
                "the machine neither runs nor is paused",
            )));
        }
        for released in &switch.volumes {
            let volume = self
                .volumes
                .get(&released.volume)
                .ok_or_else(|| Refused::NoSuchVolume(released.volume.clone()))?;
            if volume.live.as_ref() != Some(&released.live)
                || volume.open.as_ref() != Some(&switch.from)
            {
                return Err(Refused::Wrong(String::from(
                    "a volume is not as the switch names it",
                )));
            }
        }
        for released in &switch.volumes {
            if let Some(volume) = self.volumes.get_mut(&released.volume) {
                volume.open = Some(switch.to.clone());
                volume.held = Some(switch.to.clone());
            }
        }
        if let Some(found) = self.machines.get_mut(&switch.machine) {
            found.on = Some(switch.to.clone());
            found.moving = None;
            found.from = None;
            found.arriving = Some(switch.from.clone());
            found.regions.clear();
        }
        self.forget_unreferenced_memory();
        Ok(())
    }

    pub fn new(segment: u64, pools: Vec<Stretch>) -> Self {
        Self {
            segment,
            pools,
            counter: 0,
            volumes: BTreeMap::new(),
            layers: BTreeMap::new(),
            memory: BTreeMap::new(),
            points: BTreeMap::new(),
            machines: BTreeMap::new(),
            making: BTreeMap::new(),
            failed: BTreeMap::new(),
            disks_waiting: BTreeMap::new(),
            images: BTreeSet::new(),
            occupied: BTreeSet::new(),
            handed: BTreeMap::new(),
            sizes: BTreeMap::new(),
            stated: BTreeSet::new(),
            memory_placed: BTreeSet::new(),
        }
    }

    pub fn fresh_layer(&mut self, of: &str) -> LayerName {
        self.counter += 1;
        LayerName(format!("{of}.{}", self.counter))
    }

    pub fn make(&mut self, disk: VolumeName, wanted: Wanted, on: NodeName) -> Result<(), Refused> {
        if self.volumes.contains_key(&disk) || self.making.contains_key(&disk) {
            return Err(Refused::Exists(format!("volume {disk}")));
        }
        let step = match wanted {
            Wanted::Image(image) => Step::Resolve(image),
            Wanted::Empty { size } => self.made_from(&disk, Source::Empty { size }),
            Wanted::Url { url } => self.made_from(&disk, Source::Url { url }),
        };
        self.failed.remove(&disk);
        self.making.insert(disk, Making { on, step });
        Ok(())
    }

    fn made_from(&mut self, disk: &VolumeName, source: Source) -> Step {
        let layer = self.fresh_layer(&disk.0);
        self.layers.insert(
            layer.clone(),
            Layer {
                is: LayerIs::Frozen { whole: false },
                segments: Vec::new(),
            },
        );
        Step::Make {
            source,
            layer,
            before: Before::Nothing,
        }
    }

    pub fn add_volume(
        &mut self,
        name: VolumeName,
        size: u64,
        over: &[LayerName],
    ) -> Result<LayerName, Refused> {
        if self.volumes.contains_key(&name) {
            return Err(Refused::Exists(format!("volume {name}")));
        }
        if let Some(missing) = over.iter().find(|layer| !self.layers.contains_key(*layer)) {
            return Err(Refused::NoSuchLayer(missing.clone()));
        }
        let live = self.fresh_layer(&name.0);
        self.layers.insert(
            live.clone(),
            Layer {
                is: LayerIs::Live { pushed: 0 },
                segments: Vec::new(),
            },
        );
        self.volumes.insert(
            name,
            Volume {
                size,
                frozen: over.to_vec(),
                live: Some(live.clone()),
                open: None,
                held: None,
                left: None,
            },
        );
        Ok(live)
    }

    pub fn copied(&mut self, from: &VolumeName, as_: VolumeName) -> Result<LayerName, Refused> {
        let source = self
            .volumes
            .get(from)
            .ok_or_else(|| Refused::NoSuchVolume(from.clone()))?;
        if source.live.is_some() {
            return Err(Refused::Wrong(format!(
                "{from} has a live layer: only a frozen disk is copied"
            )));
        }
        let (size, over) = (source.size, source.frozen.clone());
        self.add_volume(as_, size, &over)
    }

    fn frozen_disk(&mut self, of: &VolumeName, as_: VolumeName) -> Result<(), Refused> {
        let source = self
            .volumes
            .get(of)
            .ok_or_else(|| Refused::NoSuchVolume(of.clone()))?;
        let disk = Volume {
            size: source.size,
            frozen: source.frozen.clone(),
            live: None,
            open: None,
            held: None,
            left: None,
        };
        match self.volumes.contains_key(&as_) {
            true => Err(Refused::Exists(format!("volume {as_}"))),
            false => {
                self.volumes.insert(as_, disk);
                Ok(())
            }
        }
    }

    fn used(&self) -> BTreeSet<(&PoolVolumeName, u64)> {
        self.layers
            .values()
            .flat_map(|layer| &layer.segments)
            .chain(self.memory.values().flat_map(|layer| &layer.segments))
            .chain(self.points.values().flat_map(|point| &point.segments))
            .map(|placed| (&placed.on, placed.at))
            .chain(self.occupied.iter().map(|(on, at)| (on, *at)))
            .collect()
    }

    /// Every place of the pool this state has a layer, a memory layer, a
    /// point or anything else in, by pool, to look up without building it
    /// again for each grant.
    pub fn places_used(&self) -> Places {
        let mut places = Places::default();
        for (on, at) in self.used() {
            places.0.entry(on.clone()).or_default().insert(at);
        }
        places
    }

    /// The places of `node`'s pieces, lowest first, with their positions.
    fn places_of<'a>(
        &'a self,
        node: &NodeName,
    ) -> impl Iterator<Item = (usize, (&'a PoolVolumeName, u64))> + 'a {
        self.pieces_of(node)
            .iter()
            .flat_map(|stretch| self.segments_in(stretch).map(move |at| (&stretch.on, at)))
            .enumerate()
    }

    /// How many places of `node`'s pieces `taken` does not hold.
    pub fn free_places(
        &self,
        node: &NodeName,
        taken: &dyn Fn(&PoolVolumeName, u64) -> bool,
    ) -> u64 {
        self.places_of(node)
            .filter(|(_, (on, at))| !taken(on, *at))
            .count() as u64
    }

    /// The lowest place of `node`'s pieces for `layer` that `taken` does not
    /// hold, at or above position `from`, which every place below is known
    /// to be taken, and its position. `free` is how many places `taken` does
    /// not hold: the writes of a disk that exists already are refused while
    /// they are down to what is kept for what is new. Nothing in the state
    /// changes. `lending`, a place lent to a live layer at a short pool (see
    /// [`may_lend`]), may come out of what is kept for what is new.
    pub fn place_for(
        &self,
        layer: &AnyLayer,
        node: &NodeName,
        from: usize,
        free: u64,
        taken: &dyn Fn(&PoolVolumeName, u64) -> bool,
        lending: bool,
    ) -> Result<((PoolVolumeName, u64), usize), Refused> {
        if self.writes_of_an_existing_disk(layer) && !lending {
            let (free, kept) = (free + self.unhanded(), self.kept(node));
            if free <= kept {
                return Err(Refused::Reserved { free, kept });
            }
        }
        self.places_of(node)
            .skip(from)
            .find(|(_, (on, at))| !taken(on, *at))
            .map(|(position, (on, at))| ((on.clone(), at), position))
            .ok_or(Refused::PoolFull)
    }

    /// The pieces of the pool `node` grants segments in: those the cluster has
    /// handed it, or, before the cluster records any, those it was started with.
    pub fn pieces_of(&self, node: &NodeName) -> &[Stretch] {
        self.handed
            .get(node)
            .map_or(self.pools.as_slice(), Vec::as_slice)
    }

    fn segments_in(&self, stretch: &Stretch) -> impl Iterator<Item = u64> + use<> {
        let segment = self.segment;
        let first = stretch.from.next_multiple_of(segment);
        let to = stretch.to;
        (0..)
            .map(move |index| first + index * segment)
            .take_while(move |at| at + segment <= to)
    }

    fn free(
        &self,
        also: &BTreeSet<(PoolVolumeName, u64)>,
        node: &NodeName,
    ) -> Option<(PoolVolumeName, u64)> {
        let mut used = self.used();
        used.extend(also.iter().map(|(on, at)| (on, *at)));
        self.pieces_of(node).iter().find_map(|stretch| {
            self.segments_in(stretch)
                .find(|at| !used.contains(&(&stretch.on, *at)))
                .map(|at| (stretch.on.clone(), at))
        })
    }

    /// The segments of the pool that no worker has been handed yet.
    pub fn unhanded(&self) -> u64 {
        self.sizes
            .iter()
            .map(|(pool, size)| {
                let handed: u64 = self
                    .handed
                    .values()
                    .flatten()
                    .filter(|stretch| &stretch.on == pool)
                    .map(|stretch| stretch.to.min(*size).saturating_sub(stretch.from))
                    .sum();
                size.saturating_sub(handed) / self.segment
            })
            .sum()
    }

    fn handed_segments(&self, node: &NodeName) -> u64 {
        self.pieces_of(node)
            .iter()
            .map(|stretch| self.segments_in(stretch).count() as u64)
            .sum()
    }

    /// How many segments are kept for what is new, over what `node` has been
    /// handed and what the cluster has still to hand out: 5% of them, and at
    /// least 64 GiB of them, but never more than half of them.
    pub fn kept(&self, node: &NodeName) -> u64 {
        let segments = self.handed_segments(node) + self.unhanded();
        (segments / 20)
            .max(RESERVE.div_ceil(self.segment))
            .min(segments / 2)
    }

    fn free_in_pieces(&self, also: &BTreeSet<(PoolVolumeName, u64)>, node: &NodeName) -> u64 {
        let mut used = self.used();
        used.extend(also.iter().map(|(on, at)| (on, *at)));
        self.pieces_of(node)
            .iter()
            .map(|stretch| {
                self.segments_in(stretch)
                    .filter(|at| !used.contains(&(&stretch.on, *at)))
                    .count() as u64
            })
            .sum()
    }

    fn free_count(&self, also: &BTreeSet<(PoolVolumeName, u64)>, node: &NodeName) -> u64 {
        self.free_in_pieces(also, node) + self.unhanded()
    }

    /// Under how many free segments `node` asks for more room: a piece's worth,
    /// or a quarter of what it has, whichever is less.
    fn mark(&self, node: &NodeName) -> u64 {
        (PIECE / self.segment).min(self.handed_segments(node) / 4)
    }

    /// Whether `node` should ask the cluster for room now, before it runs dry.
    #[cfg(test)]
    pub fn room_wanted(&self, node: &NodeName) -> bool {
        self.room_wanted_beside(node, &Places::default())
    }

    /// Whether `node` should ask the cluster for room now, counting as used
    /// the places it granted that this state does not hold yet.
    pub fn room_wanted_beside(&self, node: &NodeName, granted: &Places) -> bool {
        self.pieces_of(node).is_empty() || self.free_beside(node, granted) < self.mark(node).max(1)
    }

    fn free_beside(&self, node: &NodeName, granted: &Places) -> u64 {
        let used = self.used();
        self.pieces_of(node)
            .iter()
            .map(|stretch| {
                self.segments_in(stretch)
                    .filter(|at| {
                        !used.contains(&(&stretch.on, *at)) && !granted.holds(&stretch.on, *at)
                    })
                    .count() as u64
            })
            .sum()
    }

    /// A piece the cluster handed `node` that holds none of the pool's
    /// segments in use, when `node` has more than it needs without it; the
    /// highest such piece, so that what a worker keeps stays low.
    #[cfg(test)]
    pub fn spare(&self, node: &NodeName) -> Option<Stretch> {
        self.spare_beside(node, &Places::default())
    }

    /// A piece `node` may give back, as [`State::spare`] says, that holds none
    /// of the places it granted either: a place granted and not yet held by
    /// this state is in use all the same.
    pub fn spare_beside(&self, node: &NodeName, granted: &Places) -> Option<Stretch> {
        let pieces = self.handed.get(node)?;
        let used = self.used();
        let free = self.free_beside(node, granted);
        let mark = self.mark(node).max(1);
        let mut candidates: Vec<Stretch> = pieces
            .iter()
            .flat_map(|stretch| {
                let first = stretch.from.next_multiple_of(PIECE);
                (0..)
                    .map(move |index| first + index * PIECE)
                    .take_while(|at| at + PIECE <= stretch.to)
                    .map(|at| Stretch {
                        on: stretch.on.clone(),
                        from: at,
                        to: at + PIECE,
                    })
            })
            .collect();
        candidates.sort_by(|one, other| (&other.on, other.from).cmp(&(&one.on, one.from)));
        candidates.into_iter().find(|piece| {
            let segments: Vec<u64> = self.segments_in(piece).collect();
            segments
                .iter()
                .all(|at| !used.contains(&(&piece.on, *at)) && !granted.holds(&piece.on, *at))
                && free.saturating_sub(segments.len() as u64) >= 2 * mark
        })
    }

    /// The cluster's side, as a stand-in keeps it: hands `node` the lowest free
    /// piece of the pool volume with the most room left.
    pub fn hand_out(&mut self, node: &NodeName) -> Result<Stretch, Refused> {
        let mut volumes: Vec<(&PoolVolumeName, u64)> = self
            .sizes
            .iter()
            .map(|(pool, size)| (pool, *size))
            .collect();
        volumes.sort_by_key(|(pool, size)| {
            let handed: u64 = self
                .handed
                .values()
                .flatten()
                .filter(|stretch| &stretch.on == *pool)
                .map(|stretch| stretch.to.min(*size).saturating_sub(stretch.from))
                .sum();
            std::cmp::Reverse(size.saturating_sub(handed))
        });
        let piece = volumes.iter().find_map(|(pool, size)| {
            (0..)
                .map(|index| index * PIECE)
                .take_while(|at| at + PIECE <= *size)
                .find(|at| {
                    !self.handed.values().flatten().any(|stretch| {
                        &stretch.on == *pool && stretch.from < at + PIECE && *at < stretch.to
                    })
                })
                .map(|at| Stretch {
                    on: (*pool).clone(),
                    from: at,
                    to: at + PIECE,
                })
        });
        let piece = piece.ok_or(Refused::PoolFull)?;
        self.handed
            .entry(node.clone())
            .or_default()
            .push(piece.clone());
        Ok(piece)
    }

    /// The cluster's side, as a stand-in keeps it: takes `piece` back from
    /// `node`, unless a segment in it is in use.
    pub fn take_back(&mut self, node: &NodeName, piece: &Stretch) -> Result<(), Refused> {
        let used = self.used();
        if self
            .segments_in(piece)
            .any(|at| used.contains(&(&piece.on, at)))
        {
            return Err(Refused::Wrong(format!(
                "{}:{}:{} holds segments in use",
                piece.on.0, piece.from, piece.to
            )));
        }
        let pieces = self.handed.entry(node.clone()).or_default();
        *pieces = pieces
            .iter()
            .flat_map(|stretch| {
                if stretch.on != piece.on || stretch.to <= piece.from || piece.to <= stretch.from {
                    return vec![stretch.clone()];
                }
                [(stretch.from, piece.from), (piece.to, stretch.to)]
                    .into_iter()
                    .filter(|(from, to)| from < to)
                    .map(|(from, to)| Stretch {
                        on: stretch.on.clone(),
                        from,
                        to,
                    })
                    .collect()
            })
            .collect();
        Ok(())
    }

    /// Whether a layer is what a disk that exists already writes to: its writes
    /// wait while the pool is down to what is kept for what is new.
    pub fn writes_of_an_existing_disk(&self, layer: &AnyLayer) -> bool {
        let AnyLayer::Disk(name) = layer else {
            return false;
        };
        let made = self
            .making
            .values()
            .any(|making| matches!(&making.step, Step::Make { layer: made, .. } if made == name));
        !made
            && !self.images.contains(name)
            && self
                .volumes
                .values()
                .any(|volume| volume.live.as_ref() == Some(name))
    }

    pub fn grant(&mut self, layer: &AnyLayer, by: &NodeName) -> Result<Placed, Refused> {
        self.grant_avoiding(layer, by, &BTreeSet::new())
    }

    /// Lends live layer `layer`, at a short pool, `count` places out of what
    /// is kept for what is new, as [`may_lend`] allows: all of them, or none.
    pub fn lend(
        &mut self,
        layer: &AnyLayer,
        by: &NodeName,
        count: u32,
        returns: u32,
    ) -> Result<Vec<Placed>, Refused> {
        if !may_lend(self.writes_of_an_existing_disk(layer), count, returns) {
            return Err(Refused::NotLent { count, returns });
        }
        let free = self.free_count(&BTreeSet::new(), by);
        if free < u64::from(count) {
            return Err(Refused::PoolFull);
        }
        let mut lent = Vec::new();
        for _ in 0..count {
            lent.push(self.grant_as(layer, by, &BTreeSet::new(), true)?);
        }
        Ok(lent)
    }

    pub fn grant_avoiding(
        &mut self,
        layer: &AnyLayer,
        by: &NodeName,
        also: &BTreeSet<(PoolVolumeName, u64)>,
    ) -> Result<Placed, Refused> {
        self.grant_as(layer, by, also, false)
    }

    fn grant_as(
        &mut self,
        layer: &AnyLayer,
        by: &NodeName,
        also: &BTreeSet<(PoolVolumeName, u64)>,
        lending: bool,
    ) -> Result<Placed, Refused> {
        if self.writes_of_an_existing_disk(layer) && !lending {
            let (free, kept) = (self.free_count(also, by), self.kept(by));
            if free <= kept {
                return Err(Refused::Reserved { free, kept });
            }
        }
        let (on, at) = self.free(also, by).ok_or(Refused::PoolFull)?;
        let placed = Placed {
            on,
            at,
            by: by.clone(),
        };
        let segments = match layer {
            AnyLayer::Disk(name) => {
                &mut self
                    .layers
                    .get_mut(name)
                    .ok_or_else(|| Refused::NoSuchLayer(name.clone()))?
                    .segments
            }
            AnyLayer::Memory(name) => {
                &mut self
                    .memory
                    .get_mut(name)
                    .ok_or_else(|| Refused::NoSuchMemoryLayer(name.clone()))?
                    .segments
            }
            AnyLayer::State(point) => {
                &mut self
                    .points
                    .get_mut(point)
                    .ok_or_else(|| Refused::NoSuchPoint(point.clone()))?
                    .segments
            }
        };
        segments.push(placed.clone());
        Ok(placed)
    }

    /// The volume as its storage server reads it: its chain, with a frozen
    /// layer the cluster knows whole and empty, nothing of it in the pool,
    /// left out, since reads go through it to the layers below and the
    /// storage server opens a frozen layer only from what is in the pool.
    pub fn volume(&self, name: &VolumeName) -> Result<(wire::Volume, Vec<wire::Segment>), Refused> {
        let volume = self
            .volumes
            .get(name)
            .ok_or_else(|| Refused::NoSuchVolume(name.clone()))?;
        let chain = volume
            .frozen
            .iter()
            .filter(|layer| {
                !self
                    .layers
                    .get(*layer)
                    .is_some_and(|found| found.is_whole() && found.segments.is_empty())
            })
            .map(|layer| wire::Layer {
                layer: layer.0.clone(),
                is: wire::layer::Is::Frozen.into(),
            })
            .chain(volume.live.iter().map(|layer| wire::Layer {
                layer: layer.0.clone(),
                is: wire::layer::Is::Live.into(),
            }))
            .collect();
        let mut seen = BTreeSet::new();
        let segments = volume
            .chain()
            .filter_map(|name| self.layers.get(name).map(|layer| (name, layer)))
            .flat_map(|(name, layer)| {
                layer
                    .segments
                    .iter()
                    .map(move |placed| (placed, name, layer.is_whole()))
            })
            .filter(|(placed, _, _)| seen.insert((placed.on.clone(), placed.at)))
            .map(|(placed, name, whole)| segment(placed, wire_disk(name), whole))
            .collect();
        Ok((
            wire::Volume {
                name: name.0.clone(),
                size: volume.size,
                chain,
                open: volume
                    .held
                    .as_ref()
                    .or(volume.open.as_ref())
                    .map(|node| node.0.clone()),
                left: volume.left.as_ref().map(|left| wire::LiveLeft {
                    layer: left.layer.0.clone(),
                    end: left.end,
                    sequence: left.sequence,
                }),
            },
            segments,
        ))
    }

    pub fn memory_layer(&self, name: &MemoryLayerName) -> Result<Vec<wire::Segment>, Refused> {
        let layer = self
            .memory
            .get(name)
            .ok_or_else(|| Refused::NoSuchMemoryLayer(name.clone()))?;
        let mut seen = BTreeSet::new();
        Ok(layer
            .segments
            .iter()
            .filter(|placed| seen.insert((placed.on.clone(), placed.at)))
            .map(|placed| segment(placed, wire_memory(name), layer.whole))
            .collect())
    }

    pub fn state_segments(&self, point: &PointId) -> Result<Vec<wire::Segment>, Refused> {
        let found = self
            .points
            .get(point)
            .ok_or_else(|| Refused::NoSuchPoint(point.clone()))?;
        Ok(found
            .segments
            .iter()
            .map(|placed| segment(placed, wire_state(point), found.kept_in_pool))
            .collect())
    }

    pub fn apply(&mut self, change: &Change) -> Result<(), Refused> {
        self.applied(change)?;
        let ready: Vec<PointId> = self
            .points
            .iter()
            .filter(|(_, point)| !point.ready && point.kept_in_pool && self.is_whole(point))
            .map(|(id, _)| id.clone())
            .collect();
        for id in ready {
            if let Some(point) = self.points.get_mut(&id) {
                point.ready = true;
            }
        }
        Ok(())
    }

    fn applied(&mut self, change: &Change) -> Result<(), Refused> {
        match change {
            Change::Transition { machine, to, on } => self.transition(machine, *to, on),
            Change::Taken { point, taken, .. } => self.taken(point, taken),
            Change::Kept { point, .. }
            | Change::Whole {
                layer: AnyLayer::State(point),
                ..
            } => match self.points.get_mut(point) {
                Some(known) => {
                    known.kept_in_pool = true;
                    Ok(())
                }
                None if self.stated.remove(point) => Ok(()),
                None => Err(Refused::NoSuchPoint(point.clone())),
            },
            Change::Regions { machine, regions } => {
                self.machines
                    .get_mut(machine)
                    .ok_or_else(|| Refused::NoSuchMachine(machine.clone()))?
                    .regions
                    .clone_from(regions);
                for region in regions {
                    for layer in &region.layers {
                        self.memory
                            .entry(layer.clone())
                            .or_insert_with(|| MemoryLayer {
                                size: region.size,
                                segments: Vec::new(),
                                whole: false,
                                here: BTreeSet::new(),
                            });
                    }
                }
                Ok(())
            }
            Change::Frozen { volume, live } => {
                let found = self
                    .volumes
                    .get_mut(volume)
                    .ok_or_else(|| Refused::NoSuchVolume(volume.clone()))?;
                if found.chain().any(|known| known == live) {
                    return Ok(());
                }
                let old = found
                    .live
                    .replace(live.clone())
                    .ok_or_else(|| Refused::Wrong(format!("{volume} had no live layer")))?;
                found.frozen.push(old.clone());
                if let Some(layer) = self.layers.get_mut(&old) {
                    layer.is = LayerIs::Frozen { whole: false };
                }
                self.layers.entry(live.clone()).or_insert_with(|| Layer {
                    is: LayerIs::Live { pushed: 0 },
                    segments: Vec::new(),
                });
                Ok(())
            }
            Change::Dropped { volumes, by } => {
                for name in volumes {
                    if let Some(volume) = self.volumes.get_mut(name)
                        && volume.held.as_ref() == Some(by)
                    {
                        volume.held = None;
                    }
                }
                Ok(())
            }
            Change::GivenBack {
                layer,
                segments,
                by,
            } => {
                let found = match layer {
                    AnyLayer::Disk(name) => {
                        self.layers.get_mut(name).map(|found| &mut found.segments)
                    }
                    AnyLayer::Memory(name) => {
                        self.memory.get_mut(name).map(|found| &mut found.segments)
                    }
                    AnyLayer::State(point) => {
                        self.points.get_mut(point).map(|found| &mut found.segments)
                    }
                };
                if let Some(found) = found {
                    found.retain(|placed| {
                        placed.by != *by
                            || !segments
                                .iter()
                                .any(|(on, at)| *on == placed.on && *at == placed.at)
                    });
                }
                Ok(())
            }
            Change::Local { .. } => Ok(()),
            Change::Pushed { layer, through } => {
                let found = self
                    .layers
                    .get_mut(layer)
                    .ok_or_else(|| Refused::NoSuchLayer(layer.clone()))?;
                if let LayerIs::Live { pushed } = &mut found.is {
                    *pushed = (*pushed).max(*through);
                }
                Ok(())
            }
            Change::Whole {
                layer: AnyLayer::Disk(layer),
                ..
            } => {
                self.layers
                    .get_mut(layer)
                    .ok_or_else(|| Refused::NoSuchLayer(layer.clone()))?
                    .is = LayerIs::Frozen { whole: true };
                Ok(())
            }
            Change::Whole {
                layer: AnyLayer::Memory(layer),
                ..
            } => {
                self.memory
                    .get_mut(layer)
                    .ok_or_else(|| Refused::NoSuchMemoryLayer(layer.clone()))?
                    .whole = true;
                Ok(())
            }
            Change::Here { layer, on } => {
                self.memory
                    .entry(layer.clone())
                    .or_insert_with(|| MemoryLayer {
                        size: 0,
                        segments: Vec::new(),
                        whole: false,
                        here: BTreeSet::new(),
                    })
                    .here
                    .insert(on.clone());
                Ok(())
            }
            Change::Gone { layer, on } => {
                if let Some(found) = self.memory.get_mut(layer) {
                    found.here.remove(on);
                }
                Ok(())
            }
            Change::DiskReady { disk, size, .. } => {
                let layer = self.made_into(disk)?;
                self.making.remove(disk);
                self.add_volume(disk.clone(), *size, &[layer])?;
                Ok(())
            }
            Change::DiskFailed { disk, why } => {
                let making = self
                    .making
                    .remove(disk)
                    .ok_or_else(|| Refused::NoSuchVolume(disk.clone()))?;
                if let Step::Make { layer, .. } = making.step {
                    self.layers.remove(&layer);
                }
                self.failed.insert(disk.clone(), why.clone());
                Ok(())
            }
            Change::Resolved { disk, digest } => {
                let making = self
                    .making
                    .get(disk)
                    .ok_or_else(|| Refused::NoSuchVolume(disk.clone()))?;
                let Step::Resolve(image) = &making.step else {
                    return Err(Refused::Wrong(format!(
                        "volume {disk} is not waiting for its image to be resolved"
                    )));
                };
                let source = Source::Image {
                    image: image.clone(),
                    digest: digest.clone(),
                };
                let step = self.made_from(disk, source);
                if let Some(making) = self.making.get_mut(disk) {
                    making.step = step;
                }
                Ok(())
            }
            Change::Unreadable { .. } => Ok(()),
            Change::DiskWaiting { disk, why } => {
                match why {
                    Some(why) => self.disks_waiting.insert(disk.clone(), why.clone()),
                    None => self.disks_waiting.remove(disk),
                };
                Ok(())
            }
            Change::Moved { machine, to, from } => {
                let found = self
                    .machines
                    .get_mut(machine)
                    .ok_or_else(|| Refused::NoSuchMachine(machine.clone()))?;
                found.on = Some(to.clone());
                found.from = Some(from.clone());
                found.moving = None;
                found.phase = Phase::Stopped;
                Ok(())
            }
            Change::Stayed {
                machine,
                doing: Doing::Move,
                ..
            } => {
                self.machines
                    .get_mut(machine)
                    .ok_or_else(|| Refused::NoSuchMachine(machine.clone()))?
                    .moving = None;
                Ok(())
            }
            Change::Stayed {
                machine,
                doing: Doing::Hibernation,
                point,
                ..
            } => {
                let found = self
                    .machines
                    .get_mut(machine)
                    .ok_or_else(|| Refused::NoSuchMachine(machine.clone()))?;
                if point.is_none() || found.from != *point {
                    return Ok(());
                }
                if found.wanted == Phase::Hibernated
                    && matches!(found.phase, Phase::Running | Phase::Paused)
                {
                    found.wanted = found.phase;
                }
                let own = found.from.take();
                let gone: Vec<PointId> = self
                    .points
                    .iter()
                    .filter(|(id, point)| {
                        point.of == *machine
                            && point.kept == Kept::ForTheMachineAlone
                            && own.as_ref().is_none_or(|own| own == *id)
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                for point in gone {
                    if let Some(gone) = self.points.remove(&point) {
                        for disk in gone.taken.into_iter().flat_map(|taken| taken.disks) {
                            self.volumes.remove(&disk.volume);
                        }
                    }
                }
                Ok(())
            }
            Change::Waiting { machine, .. } => self
                .machines
                .get(machine)
                .map(|_| ())
                .ok_or_else(|| Refused::NoSuchMachine(machine.clone())),
        }
    }

    fn made_into(&self, disk: &VolumeName) -> Result<LayerName, Refused> {
        match self.making.get(disk).map(|making| &making.step) {
            Some(Step::Make { layer, .. }) => Ok(layer.clone()),
            Some(Step::Resolve(_) | Step::Wait | Step::Fail(_)) => Err(Refused::Wrong(format!(
                "volume {disk} has no layer being made yet"
            ))),
            None => Err(Refused::NoSuchVolume(disk.clone())),
        }
    }

    fn transition(&mut self, id: &MachineId, to: Phase, on: &NodeName) -> Result<(), Refused> {
        let machine = self
            .machines
            .get_mut(id)
            .ok_or_else(|| Refused::NoSuchMachine(id.clone()))?;
        let was = machine.phase;
        machine.phase = to;
        if matches!(to, Phase::Running | Phase::Paused | Phase::Stopped) {
            machine.arriving = None;
        }
        let disks = machine.disks.clone();
        let mut forgotten = None;
        let open = match to {
            Phase::Running | Phase::Paused => {
                if was == Phase::Hibernated {
                    forgotten = machine.from.take();
                }
                machine.on = Some(on.clone());
                Some(on.clone())
            }
            Phase::Stopped => {
                machine.regions.clear();
                machine.wanted = Phase::Stopped;
                machine.on = None;
                None
            }
            Phase::Hibernated => {
                machine.regions.clear();
                machine.on = None;
                None
            }
        };
        for disk in &disks {
            if let Some(volume) = self.volumes.get_mut(&disk.volume) {
                volume.open = open.clone();
            }
        }
        if let Some(point) = forgotten
            && let Some(gone) = self.points.remove(&point)
        {
            for disk in gone.taken.into_iter().flat_map(|taken| taken.disks) {
                self.volumes.remove(&disk.volume);
            }
        }
        if matches!(to, Phase::Stopped | Phase::Hibernated) {
            self.forget_unreferenced_memory();
        }
        Ok(())
    }

    /// Forgets every layer of memory that no machine's region and no point
    /// names any more, as the cluster's collection does in the same change
    /// that lets go of the last thing naming it.
    fn forget_unreferenced_memory(&mut self) {
        let named: BTreeSet<MemoryLayerName> = self
            .machines
            .values()
            .flat_map(|machine| &machine.regions)
            .flat_map(|region| &region.layers)
            .chain(self.points.values().flat_map(Point::memory))
            .cloned()
            .collect();
        self.memory.retain(|layer, _| named.contains(layer));
    }

    fn taken(&mut self, id: &PointId, taken: &Taken) -> Result<(), Refused> {
        if !self.points.contains_key(id)
            && let Some((of, moving)) = self
                .machines
                .iter()
                .find(|(_, machine)| machine.moving.is_some())
        {
            let point = Point {
                of: of.clone(),
                kept: Kept::ForTheMachineAlone,
                shape: moving.shape.clone(),
                boot: moving.boot.clone(),
                taken: None,
                kept_in_pool: false,
                segments: Vec::new(),
                disks: Vec::new(),
                ready: false,
                failed: false,
            };
            self.points.insert(id.clone(), point);
        }
        let point = self
            .points
            .get(id)
            .ok_or_else(|| Refused::NoSuchPoint(id.clone()))?;
        if point.taken.is_some() {
            return Ok(());
        }
        let (kept, of) = (point.kept.clone(), point.of.clone());
        let source = self
            .machines
            .get(&of)
            .ok_or_else(|| Refused::NoSuchMachine(of.clone()))?
            .disks
            .clone();
        for (disk, frozen) in source.iter().zip(&taken.disks) {
            self.frozen_disk(&disk.volume, frozen.volume.clone())?;
        }
        for region in &taken.memory {
            for layer in &region.layers {
                self.memory
                    .entry(layer.clone())
                    .or_insert_with(|| MemoryLayer {
                        size: region.size,
                        segments: Vec::new(),
                        whole: false,
                        here: BTreeSet::new(),
                    });
            }
        }
        if let Some(point) = self.points.get_mut(id) {
            point.taken = Some(taken.clone());
        }
        if kept == Kept::ForTheMachineAlone
            && let Some(machine) = self.machines.get_mut(&of)
        {
            machine.from = Some(id.clone());
        }
        Ok(())
    }

    pub fn is_whole(&self, point: &Point) -> bool {
        let Some(taken) = &point.taken else {
            return false;
        };
        let memory = point
            .memory()
            .all(|layer| self.memory.get(layer).is_some_and(|layer| layer.whole));
        let disks = taken.disks.iter().all(|disk| {
            self.volumes.get(&disk.volume).is_some_and(|volume| {
                volume
                    .chain()
                    .all(|layer| self.layers.get(layer).is_some_and(Layer::is_whole))
            })
        });
        memory && disks
    }

    pub fn has_disk_layer(&self, layer: &LayerName) -> bool {
        self.layers.contains_key(layer)
            || self.images.contains(layer)
            || self
                .volumes
                .values()
                .any(|volume| volume.chain().any(|held| held == layer))
            || self.making.values().any(
                |making| matches!(&making.step, Step::Make { layer: made, .. } if made == layer),
            )
    }

    pub fn in_points(&self, layer: &MemoryLayerName) -> bool {
        self.points
            .values()
            .any(|point| point.memory().any(|held| held == layer))
    }

    pub fn here<'a>(
        &'a self,
        node: &'a NodeName,
    ) -> impl Iterator<Item = (&'a MachineId, &'a Machine)> {
        self.machines
            .iter()
            .filter(move |(_, machine)| machine.on.as_ref() == Some(node))
    }
}

fn wire_disk(name: &LayerName) -> wire::AnyLayer {
    wire::AnyLayer {
        kind: Some(wire::any_layer::Kind::Disk(name.0.clone())),
    }
}

fn wire_memory(name: &MemoryLayerName) -> wire::AnyLayer {
    wire::AnyLayer {
        kind: Some(wire::any_layer::Kind::Memory(name.0.clone())),
    }
}

fn wire_state(point: &PointId) -> wire::AnyLayer {
    wire::AnyLayer {
        kind: Some(wire::any_layer::Kind::State(point.0.clone())),
    }
}

pub fn wire_layer(layer: &AnyLayer) -> wire::AnyLayer {
    match layer {
        AnyLayer::Disk(name) => wire_disk(name),
        AnyLayer::Memory(name) => wire_memory(name),
        AnyLayer::State(point) => wire_state(point),
    }
}

pub fn segment(placed: &Placed, layer: wire::AnyLayer, sealed: bool) -> wire::Segment {
    wire::Segment {
        on: placed.on.0.clone(),
        at: placed.at,
        r#use: Some(match sealed {
            true => wire::segment::Use::Sealed(wire::Sealed { layer: Some(layer) }),
            false => wire::segment::Use::Held(wire::Held {
                by: placed.by.0.clone(),
                layer: Some(layer),
            }),
        }),
    }
}

mod hex {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        let text: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        serializer.serialize_str(&text)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(deserializer)?;
        (0..text.len())
            .step_by(2)
            .map(|at| {
                text.get(at..at + 2)
                    .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                    .ok_or_else(|| serde::de::Error::custom("not hexadecimal"))
            })
            .collect()
    }
}

/// Whether a live layer of a disk that exists already may be lent `count`
/// segments out of what its worker keeps for what is new: the segments its
/// log lacks up to its end, at most as many as the `returns` it holds that
/// its map no longer reaches, which go back once they are pushed and a
/// checkpoint follows. So a loan never leaves the worker with less kept than
/// before it, once repaid; a layer that only grows holds nothing it would
/// give back, and is lent nothing.
pub fn may_lend(existing_disk: bool, count: u32, returns: u32) -> bool {
    existing_disk && count > 0 && count <= returns
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;

    /// At the reserve a live layer of a disk that exists is lent at most what
    /// it gives back, all of a loan or none, out of what is kept; a layer that
    /// gives back nothing, or another kind of layer, is lent nothing.
    #[test]
    fn a_live_layer_at_the_reserve_is_lent_at_most_what_it_gives_back_and_all_or_none() {
        let mut state = State::new(
            GIB,
            vec![Stretch {
                on: "pool".into(),
                from: 0,
                to: 200 * GIB,
            }],
        );
        let live = LayerName::from("lyr_live");
        state.volumes.insert(
            VolumeName::from("dsk_old"),
            Volume {
                size: 10 * GIB,
                frozen: Vec::new(),
                live: Some(live.clone()),
                open: None,
                held: None,
                left: None,
            },
        );
        state.layers.insert(
            live.clone(),
            Layer {
                is: LayerIs::Live { pushed: 0 },
                segments: Vec::new(),
            },
        );
        let existing = AnyLayer::Disk(live);
        while state.grant(&existing, &node()).is_ok() {}
        assert_eq!(
            state.grant(&existing, &node()),
            Err(Refused::Reserved { free: 64, kept: 64 })
        );
        assert_eq!(
            state.lend(&existing, &node(), 3, 2),
            Err(Refused::NotLent {
                count: 3,
                returns: 2
            }),
            "lent no more than it gives back"
        );
        assert!(
            state.lend(&existing, &node(), 1, 0).is_err(),
            "a layer that only grows"
        );
        let lent = state.lend(&existing, &node(), 3, 5).expect("a loan");
        assert_eq!(lent.len(), 3, "all of it");
        assert_eq!(state.free_count(&BTreeSet::new(), &node()), 61);
        assert_eq!(
            state.lend(&existing, &node(), 62, 62),
            Err(Refused::PoolFull),
            "none of a loan the pool cannot give all of"
        );
        assert_eq!(state.free_count(&BTreeSet::new(), &node()), 61);
        let other = AnyLayer::Disk(LayerName::from("lyr_other"));
        assert!(
            state.lend(&other, &node(), 1, 1).is_err(),
            "only a live layer of a disk that exists"
        );
    }

    #[test]
    fn an_existing_disk_s_writes_stop_taking_the_pool_at_what_is_kept_for_what_is_new() {
        let mut state = State::new(
            GIB,
            vec![Stretch {
                on: "pool".into(),
                from: 0,
                to: 200 * GIB,
            }],
        );
        assert_eq!(state.kept(&node()), 64, "64 GiB, more than 5% of 200 GiB");
        let live = LayerName::from("lyr_live");
        state.volumes.insert(
            VolumeName::from("dsk_old"),
            Volume {
                size: 10 * GIB,
                frozen: Vec::new(),
                live: Some(live.clone()),
                open: None,
                held: None,
                left: None,
            },
        );
        state.layers.insert(
            live.clone(),
            Layer {
                is: LayerIs::Live { pushed: 0 },
                segments: Vec::new(),
            },
        );
        let existing = AnyLayer::Disk(live.clone());
        let mut granted = 0;
        let refused = loop {
            match state.grant(&existing, &node()) {
                Ok(_) => granted += 1,
                Err(refused) => break refused,
            }
        };
        assert_eq!(granted, 136);
        assert_eq!(refused, Refused::Reserved { free: 64, kept: 64 });

        let made = LayerName::from("lyr_made");
        state.making.insert(
            VolumeName::from("dsk_new"),
            Making {
                on: node(),
                step: Step::Make {
                    source: Source::Empty { size: GIB },
                    layer: made.clone(),
                    before: Before::Nothing,
                },
            },
        );
        state.layers.insert(
            made.clone(),
            Layer {
                is: LayerIs::Live { pushed: 0 },
                segments: Vec::new(),
            },
        );
        assert!(state.grant(&AnyLayer::Disk(made), &node()).is_ok());
        let memory = MemoryLayerName::from("mem_put_away");
        state.memory.insert(
            memory.clone(),
            MemoryLayer {
                size: GIB,
                segments: Vec::new(),
                whole: false,
                here: BTreeSet::new(),
            },
        );
        assert!(state.grant(&AnyLayer::Memory(memory), &node()).is_ok());
        assert!(matches!(
            state.grant(&existing, &node()),
            Err(Refused::Reserved { free: 62, kept: 64 })
        ));

        state.layers.get_mut(&live).unwrap().segments.truncate(100);
        assert!(state.grant(&existing, &node()).is_ok(), "room is back");
    }

    fn pooled(size: u64) -> State {
        let mut state = State::new(GIB, Vec::new());
        state.sizes.insert("pool".into(), size);
        state
    }

    fn worker(name: &str) -> NodeName {
        name.into()
    }

    fn fill(state: &mut State, piece: &Stretch, segments: u64) {
        for index in 0..segments {
            state
                .occupied
                .insert((piece.on.clone(), piece.from + index * GIB));
        }
    }

    #[test]
    fn a_worker_asks_for_room_before_it_runs_dry_and_two_workers_are_never_handed_the_same_place() {
        let mut state = pooled(4 * PIECE);
        let (a, b) = (worker("worker-a"), worker("worker-b"));
        assert!(state.room_wanted(&a), "a worker with no piece asks for one");
        let first = state.hand_out(&a).unwrap();
        assert_eq!((first.from, first.to), (0, PIECE));
        assert!(!state.room_wanted(&a));
        fill(&mut state, &first, 48);
        assert!(!state.room_wanted(&a), "16 free of 64 is the mark");
        fill(&mut state, &first, 49);
        assert!(state.room_wanted(&a), "under the mark, before it runs dry");
        let second = state.hand_out(&a).unwrap();
        let other = state.hand_out(&b).unwrap();
        let last = state.hand_out(&b).unwrap();
        assert_eq!(state.hand_out(&a), Err(Refused::PoolFull));
        let mut all = vec![first, second, other, last];
        all.sort_by_key(|piece| piece.from);
        assert!(
            all.windows(2).all(|pair| pair[0].to <= pair[1].from),
            "no place is handed twice: {all:?}"
        );
        assert_eq!(state.unhanded(), 0);
        let placed = state.free(&BTreeSet::new(), &b).unwrap();
        assert!(
            state
                .pieces_of(&b)
                .iter()
                .any(|piece| piece.from <= placed.1 && placed.1 < piece.to)
        );
    }

    #[test]
    fn a_piece_nothing_is_in_goes_back_only_while_the_worker_has_more_than_it_needs() {
        let mut state = pooled(4 * PIECE);
        let b = worker("worker-b");
        let first = state.hand_out(&b).unwrap();
        assert_eq!(state.spare(&b), None, "its only piece stays");
        let second = state.hand_out(&b).unwrap();
        let third = state.hand_out(&b).unwrap();
        fill(&mut state, &first, 1);
        let spare = state
            .spare(&b)
            .expect("three pieces, nearly empty, is more than it needs");
        assert_eq!(spare, third, "the highest piece goes first");
        state.take_back(&b, &spare).unwrap();
        assert_eq!(
            state.spare(&b),
            None,
            "two pieces keep it over twice its mark"
        );
        assert!(
            state.take_back(&b, &first).is_err(),
            "a piece with a segment in use is not taken back"
        );
        assert_eq!(state.pieces_of(&b), [first, second]);
        assert_eq!(state.unhanded(), 2 * PIECE / GIB);
    }

    #[test]
    fn a_worker_started_with_a_whole_volume_gives_back_its_pieces_but_one_or_two() {
        let mut state = pooled(4 * PIECE);
        let a = worker("worker-a");
        state.handed.insert(
            a.clone(),
            vec![Stretch {
                on: "pool".into(),
                from: 0,
                to: 4 * PIECE,
            }],
        );
        fill(
            &mut state,
            &Stretch {
                on: "pool".into(),
                from: 0,
                to: PIECE,
            },
            3,
        );
        while let Some(spare) = state.spare(&a) {
            state.take_back(&a, &spare).unwrap();
        }
        let left: u64 = state
            .pieces_of(&a)
            .iter()
            .map(|piece| piece.to - piece.from)
            .sum();
        assert_eq!(
            left,
            2 * PIECE,
            "it keeps the piece it uses and one for headroom"
        );
        assert_eq!(state.unhanded(), 2 * PIECE / GIB);
    }

    #[test]
    fn the_reserve_counts_over_what_a_worker_was_handed_and_what_the_cluster_still_has() {
        let mut state = pooled(40 * PIECE);
        let a = worker("worker-a");
        state.hand_out(&a).unwrap();
        assert_eq!(state.unhanded(), 39 * PIECE / GIB);
        assert_eq!(
            state.kept(&a),
            40 * PIECE / GIB / 20,
            "5% of the whole pool"
        );
        assert_eq!(state.free_count(&BTreeSet::new(), &a), 40 * PIECE / GIB);
    }

    #[test]
    fn a_small_pool_keeps_no_more_than_half_of_itself() {
        let state = State::new(
            GIB,
            vec![Stretch {
                on: "pool".into(),
                from: 0,
                to: 20 * GIB,
            }],
        );
        assert_eq!(state.kept(&node()), 10);
    }

    fn state() -> State {
        State::new(
            64 * MIB,
            vec![
                Stretch {
                    on: "one".into(),
                    from: 0,
                    to: 128 * MIB,
                },
                Stretch {
                    on: "two".into(),
                    from: 10,
                    to: 200 * MIB,
                },
            ],
        )
    }

    fn node() -> NodeName {
        "worker".into()
    }

    fn machine(disks: Vec<Disk>) -> Machine {
        Machine {
            most: None,
            shape: Shape {
                cpus: 1,
                memory: MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks,
            on: Some(node()),
            phase: Phase::Running,
            wanted: Phase::Running,
            from: None,
            regions: Vec::new(),
            moving: None,
            gently: None,
            held_still_at_most: None,
            arriving: None,
            begin: None,
        }
    }

    fn frozen_base(state: &mut State) {
        state.layers.insert(
            "base".into(),
            Layer {
                is: LayerIs::Frozen { whole: false },
                segments: Vec::new(),
            },
        );
    }

    /// A frozen layer the cluster knows whole with nothing of it in the
    /// pool (one an operator recorded empty) is left out of the volume as its
    /// storage server reads it; a whole layer with segments, and one not
    /// whole yet, stay.
    #[test]
    fn a_whole_frozen_layer_with_nothing_in_the_pool_is_left_out_of_the_volume_a_storage_server_reads()
     {
        let mut state = state();
        let layer = |whole: bool, segments: Vec<Placed>| Layer {
            is: LayerIs::Frozen { whole },
            segments,
        };
        let placed = Placed {
            on: "storage-1".into(),
            at: 0,
            by: "worker-0".into(),
        };
        state
            .layers
            .insert("written".into(), layer(true, vec![placed]));
        state.layers.insert("empty".into(), layer(true, Vec::new()));
        state
            .layers
            .insert("pushing".into(), layer(false, Vec::new()));
        let name = VolumeName::from("m.root");
        let live = state
            .add_volume(
                name.clone(),
                MIB,
                &["written".into(), "empty".into(), "pushing".into()],
            )
            .unwrap();
        let chain: Vec<String> = state
            .volume(&name)
            .unwrap()
            .0
            .chain
            .into_iter()
            .map(|layer| layer.layer)
            .collect();
        assert_eq!(
            chain,
            vec!["written".to_owned(), "pushing".to_owned(), live.0],
            "only the whole layer with nothing in the pool is left out"
        );
    }

    #[test]
    fn a_volume_held_by_a_worker_is_answered_open_there_until_that_worker_lets_it_go() {
        let mut state = state();
        frozen_base(&mut state);
        let name = VolumeName::from("m.root");
        state
            .add_volume(name.clone(), MIB, &["base".into()])
            .unwrap();
        state.volumes.get_mut(&name).unwrap().held = Some("worker-1".into());
        let open = |state: &State| state.volume(&name).unwrap().0.open;
        assert_eq!(open(&state), Some("worker-1".to_owned()));
        state
            .apply(&Change::Dropped {
                volumes: vec![name.clone()],
                by: "worker-2".into(),
            })
            .unwrap();
        assert_eq!(
            open(&state),
            Some("worker-1".to_owned()),
            "another worker's Dropped changes nothing"
        );
        state
            .apply(&Change::Dropped {
                volumes: vec![name.clone()],
                by: "worker-1".into(),
            })
            .unwrap();
        assert_eq!(open(&state), None);
    }

    #[test]
    fn segments_are_granted_in_order_until_the_pool_is_full() {
        let mut state = state();
        frozen_base(&mut state);
        let layer = AnyLayer::Disk("base".into());
        let granted: Vec<_> = (0..5)
            .map(|_| {
                state
                    .grant(&layer, &node())
                    .map(|placed| (placed.on.0, placed.at))
            })
            .collect();
        assert_eq!(
            granted,
            vec![
                Ok(("one".into(), 0)),
                Ok(("one".into(), 64 * MIB)),
                Ok(("two".into(), 64 * MIB)),
                Ok(("two".into(), 128 * MIB)),
                Err(Refused::PoolFull),
            ]
        );
    }

    #[test]
    fn segments_given_back_are_no_longer_the_layers_and_are_granted_again() {
        let mut state = state();
        frozen_base(&mut state);
        let layer = AnyLayer::Disk("base".into());
        let first = state.grant(&layer, &node()).unwrap();
        let second = state.grant(&layer, &node()).unwrap();
        let given = Change::GivenBack {
            layer: AnyLayer::Disk("base".into()),
            segments: vec![(first.on.clone(), first.at)],
            by: node(),
        };
        state.apply(&given).unwrap();
        state.apply(&given).unwrap();
        state
            .apply(&Change::GivenBack {
                layer: AnyLayer::Disk("base".into()),
                segments: vec![(second.on.clone(), second.at)],
                by: "another-worker".into(),
            })
            .unwrap();
        let held: Vec<_> = state.layers[&LayerName::from("base")]
            .segments
            .iter()
            .map(|placed| (placed.on.clone(), placed.at))
            .collect();
        assert_eq!(held, vec![(second.on.clone(), second.at)]);
        let again = state.grant(&layer, &node()).unwrap();
        assert_eq!((again.on, again.at), (first.on, first.at));
    }

    #[test]
    fn a_capture_makes_frozen_disks_and_memory_and_a_point_is_whole_once_the_pool_has_them() {
        let mut state = state();
        frozen_base(&mut state);
        let first = state
            .add_volume("m.root".into(), MIB, &["base".into()])
            .unwrap();
        state.machines.insert(
            "m".into(),
            machine(vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }]),
        );
        state.points.insert(
            "p".into(),
            Point {
                of: "m".into(),
                kept: Kept::ForCallers,
                shape: state.machines[&MachineId::from("m")].shape.clone(),
                boot: state.machines[&MachineId::from("m")].boot.clone(),
                taken: None,
                kept_in_pool: false,
                segments: Vec::new(),
                disks: Vec::new(),
                ready: false,
                failed: false,
            },
        );
        state
            .apply(&Change::Frozen {
                volume: "m.root".into(),
                live: "m.root.next".into(),
            })
            .unwrap();
        let taken = Taken {
            on: node(),
            state: Saved(vec![1, 2, 255]),
            memory: vec![Region {
                at: 0,
                size: MIB,
                layers: vec!["m.1".into()],
            }],
            disks: vec![Disk {
                name: "root".into(),
                volume: "p.root".into(),
            }],
        };
        state
            .apply(&Change::Taken {
                point: "p".into(),
                machine: "m".into(),
                taken: taken.clone(),
            })
            .unwrap();
        let disk = &state.volumes[&VolumeName::from("p.root")];
        assert_eq!(disk.frozen, vec![LayerName::from("base"), first.clone()]);
        assert_eq!(disk.live, None);
        let point = state.points[&PointId::from("p")].clone();
        assert!(!state.is_whole(&point));
        for change in [
            Change::Whole {
                layer: AnyLayer::Memory("m.1".into()),
                of: None,
            },
            Change::Whole {
                layer: AnyLayer::Disk("base".into()),
                of: None,
            },
            Change::Whole {
                layer: AnyLayer::Disk(first),
                of: None,
            },
        ] {
            state.apply(&change).unwrap();
        }
        assert!(state.is_whole(&point));
        let copy = state.copied(&"p.root".into(), "n.root".into()).unwrap();
        assert_eq!(state.volumes[&VolumeName::from("n.root")].live, Some(copy));
        assert!(state.copied(&"m.root".into(), "again".into()).is_err());
        let text = serde_json::to_string(&taken).unwrap();
        assert!(text.contains("\"0102ff\""));
        assert_eq!(serde_json::from_str::<Taken>(&text).unwrap(), taken);
    }

    #[test]
    fn a_module_holding_a_layer_of_memory_the_state_does_not_have_makes_its_entry() {
        let mut state = state();
        let layer = MemoryLayerName::from("m.unknown");
        state
            .apply(&Change::Here {
                layer: layer.clone(),
                on: node(),
            })
            .unwrap();
        assert!(state.memory[&layer].here.contains(&node()));
        state
            .apply(&Change::Here {
                layer: layer.clone(),
                on: node(),
            })
            .unwrap();
        assert_eq!(state.memory[&layer].here.len(), 1, "said twice, held once");
    }

    #[test]
    fn a_late_keep_of_a_point_gone_is_taken_while_a_place_is_held_for_it_and_refused_after() {
        let mut state = state();
        let point = PointId::from("p.gone");
        state.stated.insert(point.clone());
        let kept = Change::Kept {
            point: point.clone(),
            of: None,
        };
        state.apply(&kept).unwrap();
        assert!(
            !state.stated.contains(&point),
            "its places are let go with the report"
        );
        assert!(
            matches!(state.apply(&kept), Err(Refused::NoSuchPoint(_))),
            "a point with neither a record nor a place is refused, as the cluster refuses it"
        );
        let whole = Change::Whole {
            layer: AnyLayer::State(point.clone()),
            of: None,
        };
        state.stated.insert(point.clone());
        state.apply(&whole).unwrap();
        assert!(!state.stated.contains(&point));
    }

    #[test]
    fn a_late_freeze_whose_live_layer_the_volume_has_already_changes_nothing() {
        let mut state = state();
        state.add_volume("m.root".into(), MIB, &[]).unwrap();
        let freeze = |live: &str| Change::Frozen {
            volume: "m.root".into(),
            live: live.into(),
        };
        state.apply(&freeze("m.root.heard")).unwrap();
        state.apply(&freeze("m.root.later")).unwrap();
        let before = state.volumes[&VolumeName::from("m.root")].clone();
        state.apply(&freeze("m.root.heard")).unwrap();
        let after = &state.volumes[&VolumeName::from("m.root")];
        assert_eq!(after.live, Some(LayerName::from("m.root.later")));
        assert_eq!(after.frozen, before.frozen);
        assert_eq!(
            after
                .frozen
                .iter()
                .filter(|layer| **layer == LayerName::from("m.root.heard"))
                .count(),
            1
        );
    }

    #[test]
    fn a_hibernated_machine_keeps_its_point_until_it_runs_again() {
        let mut state = state();
        state.add_volume("m.root".into(), MIB, &[]).unwrap();
        state.machines.insert(
            "m".into(),
            machine(vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }]),
        );
        state.points.insert(
            "m.sleep".into(),
            Point {
                of: "m".into(),
                kept: Kept::ForTheMachineAlone,
                shape: state.machines[&MachineId::from("m")].shape.clone(),
                boot: state.machines[&MachineId::from("m")].boot.clone(),
                taken: None,
                kept_in_pool: false,
                segments: Vec::new(),
                disks: Vec::new(),
                ready: false,
                failed: false,
            },
        );
        state
            .apply(&Change::Frozen {
                volume: "m.root".into(),
                live: "m.root.2".into(),
            })
            .unwrap();
        state
            .apply(&Change::Taken {
                point: "m.sleep".into(),
                machine: "m".into(),
                taken: Taken {
                    on: node(),
                    state: Saved(Vec::new()),
                    memory: Vec::new(),
                    disks: vec![Disk {
                        name: "root".into(),
                        volume: "m.sleep.root".into(),
                    }],
                },
            })
            .unwrap();
        let to = |phase| Change::Transition {
            machine: "m".into(),
            to: phase,
            on: node(),
        };
        state.apply(&to(Phase::Hibernated)).unwrap();
        let slept = &state.machines[&MachineId::from("m")];
        assert_eq!(slept.on, None);
        assert_eq!(slept.from, Some("m.sleep".into()));
        assert_eq!(state.volumes[&VolumeName::from("m.root")].open, None);
        state.apply(&to(Phase::Running)).unwrap();
        assert!(state.points.is_empty());
        assert!(
            !state
                .volumes
                .contains_key(&VolumeName::from("m.sleep.root"))
        );
        assert_eq!(
            state.volumes[&VolumeName::from("m.root")].open,
            Some(node())
        );
    }
}
