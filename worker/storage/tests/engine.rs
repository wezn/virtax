use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use virtax_machine::Bytes;
use virtax_storage::engine::{
    AnyLayer, Asking, Chain, Cluster, Disk, DiskError, DropFor, Engine, EngineConfig, EngineError,
    FilePool, InUse, LOG_BOUND_PERCENT, LayerName, LocalLayer, MemoryLayerName, NoSuchLayer,
    NoSuchPoint, NoSuchVolume, NodeName, PageSink, PageSource, Pages, PointId, PoolFailure,
    PoolFull, PoolIo, PoolName, ReadDone, Readability, Refused, RoomKept, Segment, Told, Use,
    Volume, VolumeName, WriteDone, readability,
};

const MIB: u64 = 1 << 20;

struct State {
    volumes: HashMap<VolumeName, Volume>,
    segments: Vec<Segment>,
    told: Vec<(NodeName, Told)>,
    volume_asks: u64,
    /// Records the cluster agrees, one each time a freeze is told: as a
    /// capture agreed while a freeze is under way would.
    agreed_at_freeze: std::collections::VecDeque<Volume>,
    /// The free segments kept for what is new, as a worker keeps them: a
    /// live layer of a volume that exists is granted none while the free
    /// ones are at or under this, and may be lent as a worker lends.
    kept: usize,
}

impl State {
    fn free(&self) -> usize {
        self.segments
            .iter()
            .filter(|segment| segment.usage == Use::Free)
            .count()
    }

    /// Whether `layer` is the live layer of a volume that exists, as a
    /// worker's state has it: not once a freeze to another live layer was
    /// told for its volume, which a worker's state would agree.
    fn writes_of_an_existing_disk(&self, layer: &AnyLayer) -> bool {
        let AnyLayer::Disk(name) = layer else {
            return false;
        };
        self.volumes.iter().any(|(volume, found)| {
            found.chain.live.as_ref() == Some(name)
                && !self.told.iter().any(|(_, told)| {
                    matches!(told, Told::Frozen { volume: frozen, live } if frozen == volume && live != name)
                })
        })
    }

    fn grant(&mut self, node: &NodeName, layer: AnyLayer) -> Option<Segment> {
        let free = self
            .segments
            .iter_mut()
            .find(|segment| segment.usage == Use::Free)?;
        free.usage = Use::Held {
            by: node.clone(),
            layer,
        };
        Some(free.clone())
    }
}

#[derive(Clone)]
struct Record {
    state: Arc<Mutex<State>>,
}

impl Record {
    fn new(pool: &str, size: u64, segment: u64) -> Self {
        Self::range(pool, 0, size, segment)
    }

    fn range(pool: &str, from: u64, to: u64, segment: u64) -> Self {
        let segments = (from / segment..to / segment)
            .map(|index| Segment {
                on: PoolName::from(pool),
                at: index * segment,
                usage: Use::Free,
            })
            .collect();
        Self {
            state: Arc::new(Mutex::new(State {
                volumes: HashMap::new(),
                segments,
                told: Vec::new(),
                volume_asks: 0,
                agreed_at_freeze: std::collections::VecDeque::new(),
                kept: 0,
            })),
        }
    }

    fn view(&self, node: &str) -> Arc<View> {
        Arc::new(View {
            node: NodeName::from(node),
            record: self.clone(),
        })
    }

    fn put(&self, name: &str, size: u64, frozen: &[&str], live: Option<&str>, open: Option<&str>) {
        let volume = Volume {
            name: VolumeName::from(name),
            size,
            chain: Chain {
                frozen: frozen.iter().map(|layer| LayerName::from(*layer)).collect(),
                live: live.map(LayerName::from),
            },
            open: open.map(NodeName::from),
            left: None,
        };
        self.state
            .lock()
            .expect("record")
            .volumes
            .insert(volume.name.clone(), volume);
    }

    /// As [`Self::put`], keeping where the volume's live layer was left.
    fn put_left_kept(
        &self,
        name: &str,
        size: u64,
        frozen: &[&str],
        live: Option<&str>,
        open: Option<&str>,
    ) {
        let left = self
            .state
            .lock()
            .expect("record")
            .volumes
            .get(&VolumeName::from(name))
            .and_then(|volume| volume.left.clone());
        self.put(name, size, frozen, live, open);
        if let Some(volume) = self
            .state
            .lock()
            .expect("record")
            .volumes
            .get_mut(&VolumeName::from(name))
        {
            volume.left = left;
        }
    }

    fn free(&self, pool: &str, from: u64, to: u64, segment: u64) {
        let mut state = self.state.lock().expect("record");
        state
            .segments
            .extend((from / segment..to / segment).map(|index| Segment {
                on: PoolName::from(pool),
                at: index * segment,
                usage: Use::Free,
            }));
    }

    fn told(&self) -> Vec<Told> {
        let state = self.state.lock().expect("record");
        state.told.iter().map(|(_, told)| told.clone()).collect()
    }

    fn whole(&self, layer: &AnyLayer) -> bool {
        self.told()
            .iter()
            .any(|told| matches!(told, Told::Whole { layer: whole, .. } if whole == layer))
    }

    /// The places each whole told of `layer` names, in order: none for a
    /// whole that names none.
    fn wholes_of(&self, layer: &AnyLayer) -> Vec<Option<BTreeSet<(PoolName, u64)>>> {
        self.told()
            .into_iter()
            .filter_map(|told| match told {
                Told::Whole { layer: whole, of } if whole == *layer => {
                    Some(of.map(|of| of.into_iter().collect()))
                }
                _ => None,
            })
            .collect()
    }

    /// The places the record has for `layer`, held or sealed.
    fn places_of(&self, layer: &AnyLayer) -> BTreeSet<(PoolName, u64)> {
        let state = self.state.lock().expect("record");
        state
            .segments
            .iter()
            .filter(|segment| segment.layer() == Some(layer))
            .map(|segment| (segment.on.clone(), segment.at))
            .collect()
    }

    fn sealed(&self, layer: &AnyLayer) -> usize {
        let state = self.state.lock().expect("record");
        state
            .segments
            .iter()
            .filter(
                |segment| matches!(&segment.usage, Use::Sealed { layer: held } if held == layer),
            )
            .count()
    }
}

struct View {
    node: NodeName,
    record: Record,
}

impl Cluster for View {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        let mut state = self.record.state.lock().expect("record");
        state.volume_asks += 1;
        let found = state
            .volumes
            .get(volume)
            .cloned()
            .ok_or(Asking::No(NoSuchVolume {
                volume: volume.clone(),
            }))?;
        let segments = state
            .segments
            .iter()
            .filter(|segment| segment.usage != Use::Free)
            .cloned()
            .collect();
        Ok((found, segments))
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        let mut state = self.record.state.lock().expect("record");
        if state.writes_of_an_existing_disk(&layer) && state.free() <= state.kept {
            return Err(Asking::No(PoolFull));
        }
        state.grant(&self.node, layer).ok_or(Asking::No(PoolFull))
    }

    fn room(&self) -> Option<(u64, u64)> {
        let state = self.record.state.lock().expect("record");
        Some((state.free() as u64, state.kept as u64))
    }

    fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        let mut state = self.record.state.lock().expect("record");
        let lendable = state.writes_of_an_existing_disk(&layer) && count > 0 && count <= returns;
        if !lendable || state.free() < count as usize {
            return Vec::new();
        }
        (0..count)
            .filter_map(|_| state.grant(&self.node, layer.clone()))
            .collect()
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        let state = self.record.state.lock().expect("record");
        let wanted = AnyLayer::Memory(layer.clone());
        let segments: Vec<Segment> = state
            .segments
            .iter()
            .filter(|segment| segment.layer() == Some(&wanted))
            .cloned()
            .collect();
        if segments.is_empty() {
            return Err(Asking::No(NoSuchLayer {
                layer: layer.clone(),
            }));
        }
        Ok(segments)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        let state = self.record.state.lock().expect("record");
        let wanted = AnyLayer::State(point.clone());
        Ok(state
            .segments
            .iter()
            .filter(|segment| segment.layer() == Some(&wanted))
            .cloned()
            .collect())
    }

    fn tell(&self, told: Told) {
        let mut state = self.record.state.lock().expect("record");
        let sealing = match &told {
            Told::Whole { layer, .. } => Some(layer.clone()),
            Told::Kept { point, .. } => Some(AnyLayer::State(point.clone())),
            _ => None,
        };
        if let Some(layer) = &sealing {
            for segment in &mut state.segments {
                if segment.layer() == Some(layer) {
                    segment.usage = Use::Sealed {
                        layer: layer.clone(),
                    };
                }
            }
        }
        if let Told::GivenBack { layer, segments } = &told {
            for segment in &mut state.segments {
                let named = segments
                    .iter()
                    .any(|(on, at)| *on == segment.on && *at == segment.at);
                let held = matches!(&segment.usage, Use::Held { by, layer: held } if *by == self.node && held == layer);
                if named && held {
                    segment.usage = Use::Free;
                }
            }
        }
        if matches!(told, Told::Frozen { .. })
            && let Some(agreed) = state.agreed_at_freeze.pop_front()
        {
            state.volumes.insert(agreed.name.clone(), agreed);
        }
        state.told.push((self.node.clone(), told));
    }
}

struct Place {
    dir: tempfile::TempDir,
    pool: Arc<FilePool>,
    record: Record,
    segment: u64,
    chunk: u64,
}

impl Place {
    fn new(pool_size: u64, segment: u64, chunk: u64) -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let pool = Arc::new(
            FilePool::create(&dir.path().join("pool"), pool_size, 512).expect("a file pool"),
        );
        Self {
            record: Record::new("pool-a", pool_size, segment),
            dir,
            pool,
            segment,
            chunk,
        }
    }

    fn small() -> Self {
        Self::new(512 * MIB, 4 * MIB, 2 * MIB)
    }

    fn worker(&self, node: &str) -> Arc<Engine> {
        self.worker_on(node, Arc::clone(&self.pool) as Arc<dyn PoolIo>)
    }

    fn worker_on(&self, node: &str, pool: Arc<dyn PoolIo>) -> Arc<Engine> {
        self.worker_with(node, pool, virtax_storage::engine::PIECES)
    }

    fn worker_with(&self, node: &str, pool: Arc<dyn PoolIo>, pieces: usize) -> Arc<Engine> {
        let pools: HashMap<PoolName, Arc<dyn PoolIo>> =
            HashMap::from([(PoolName::from("pool-a"), pool)]);
        Engine::new(EngineConfig {
            node: NodeName::from(node),
            local: self.dir.path().join(node),
            pools,
            chunk: self.chunk,
            segment: self.segment,
            cluster: self.record.view(node),
            pieces,
        })
        .expect("an engine")
    }
}

type Held = Box<dyn FnOnce() + Send>;

struct Gated {
    pool: Arc<FilePool>,
    gate: Mutex<Option<(bool, Vec<Held>)>>,
}

impl Gated {
    fn new(pool: Arc<FilePool>) -> Self {
        Self {
            pool,
            gate: Mutex::new(None),
        }
    }

    fn hold_all_but_the_next(&self) {
        *self.gate.lock().expect("gate") = Some((false, Vec::new()));
    }

    fn held(&self) -> usize {
        self.gate
            .lock()
            .expect("gate")
            .as_ref()
            .map_or(0, |(_, held)| held.len())
    }

    fn release(&self) {
        let held = self.gate.lock().expect("gate").take();
        for command in held.into_iter().flat_map(|(_, held)| held) {
            command();
        }
    }
}

impl PoolIo for Gated {
    fn size(&self) -> u64 {
        self.pool.size()
    }

    fn block(&self) -> u32 {
        self.pool.block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.pool.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.pool.write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        let mut gate = self.gate.lock().expect("gate");
        match gate.as_mut() {
            Some((passed, held)) if *passed => {
                let pool = Arc::clone(&self.pool);
                held.push(Box::new(move || pool.read_then(at, len, done)));
            }
            Some((passed, _)) => {
                *passed = true;
                drop(gate);
                self.pool.read_then(at, len, done);
            }
            None => {
                drop(gate);
                self.pool.read_then(at, len, done);
            }
        }
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.pool.write_then(at, data, done);
    }
}

/// A write the pool holds: where, what, and whom to answer.
type HeldWrite = (u64, Arc<[u8]>, WriteDone);

/// A pool whose queued writes, those the push makes, are held until they
/// are let go, or failed: nothing written reaches it, though it has room.
struct WritesHeld {
    pool: Arc<FilePool>,
    held: Mutex<Option<Vec<HeldWrite>>>,
    failing: AtomicBool,
}

impl WritesHeld {
    fn new(pool: Arc<FilePool>) -> Self {
        Self {
            pool,
            held: Mutex::new(Some(Vec::new())),
            failing: AtomicBool::new(false),
        }
    }

    fn hold(&self) {
        let mut held = self.held.lock().expect("held");
        if held.is_none() {
            *held = Some(Vec::new());
        }
    }

    /// How many writes it holds now.
    fn holds(&self) -> usize {
        self.held.lock().expect("held").as_ref().map_or(0, Vec::len)
    }

    fn let_go(&self) {
        let held = self.held.lock().expect("held").take();
        for (at, data, done) in held.into_iter().flatten() {
            self.pool.write_then(at, data, done);
        }
    }

    /// Fails every write held and every write from now on, as a pool gone
    /// silent and then refusing does: a push waiting on one gives up, and
    /// waits, as it does on any failed write, until the engine stops.
    fn fail(&self) {
        self.failing.store(true, Ordering::SeqCst);
        let held = self
            .held
            .lock()
            .expect("held")
            .replace(Vec::new())
            .unwrap_or_default();
        for (_, _, done) in held {
            done(Err(PoolFailure(String::from("the pool fails every write"))));
        }
    }
}

impl PoolIo for WritesHeld {
    fn size(&self) -> u64 {
        self.pool.size()
    }
    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.pool.refresh()
    }
    fn block(&self) -> u32 {
        self.pool.block()
    }
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.pool.read(at, into)
    }
    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(PoolFailure(String::from("the pool fails every write")));
        }
        self.pool.write(at, data)
    }
    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(PoolFailure(String::from("the pool fails every write")));
        }
        self.pool.write_zeroes(at, len)
    }
    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }
    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.pool.read_then(at, len, done);
    }
    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        if self.failing.load(Ordering::SeqCst) {
            done(Err(PoolFailure(String::from("the pool fails every write"))));
            return;
        }
        let mut held = self.held.lock().expect("held");
        match held.as_mut() {
            Some(held) => {
                held.push((at, data, done));
            }
            None => {
                drop(held);
                self.pool.write_then(at, data, done);
            }
        }
    }
}

/// Fails the run, with every watched layer's state and the pool's, when a
/// test has not ended by its limit: a stall shows what waits on what.
struct Watch {
    done: Arc<AtomicBool>,
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.done.store(true, Ordering::SeqCst);
    }
}

fn watch(what: &str, limit: Duration, place: &Place, layers: &[(&Arc<Engine>, &str)]) -> Watch {
    let done = Arc::new(AtomicBool::new(false));
    let watched: Vec<(Arc<Engine>, String)> = layers
        .iter()
        .map(|(engine, layer)| (Arc::clone(engine), (*layer).to_owned()))
        .collect();
    let record = Arc::clone(&place.record.state);
    let (what, ended) = (what.to_owned(), Arc::clone(&done));
    thread::spawn(move || {
        let since = Instant::now();
        while since.elapsed() < limit {
            if ended.load(Ordering::SeqCst) {
                return;
            }
            thread::sleep(Duration::from_millis(100));
        }
        let (free, kept) = {
            let state = record
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (state.free(), state.kept)
        };
        // Past the harness's capture of what a test says: it exits next.
        use std::io::Write;
        let mut err = std::io::stderr();
        let _ = writeln!(
            err,
            "WATCH {what}: not ended within {limit:?}; the pool: {free} free, {kept} kept"
        );
        for (engine, layer) in &watched {
            let _ = writeln!(
                err,
                "WATCH {what}: {layer}: room seen {:?}; {:?}",
                engine.last_room(),
                engine.log_stats(&LayerName::from(layer.as_str()))
            );
        }
        std::process::exit(101);
    });
    Watch { done }
}

struct Model {
    bytes: Vec<u8>,
}

impl Model {
    fn new(size: u64) -> Self {
        Self {
            bytes: vec![0; size as usize],
        }
    }

    fn write(&mut self, disk: &Disk, at: u64, data: &[u8]) {
        disk.write(at, data).expect("a write");
        self.bytes[at as usize..at as usize + data.len()].copy_from_slice(data);
    }

    fn zero(&mut self, disk: &Disk, at: u64, len: u64) {
        disk.write_zeroes(at, len).expect("write zeroes");
        self.bytes[at as usize..(at + len) as usize].fill(0);
    }

    fn check(&self, disk: &Disk) {
        let mut seed = 99;
        let size = self.bytes.len() as u64;
        let mut whole = vec![0; size as usize];
        disk.read(0, &mut whole).expect("a read of the whole disk");
        assert!(whole == self.bytes, "the whole disk differs from the model");
        for _ in 0..200 {
            seed = next(seed);
            let at = (seed >> 11) % (size / 512) * 512;
            let len = ((seed >> 40) % 64 + 1) * 512;
            let len = len.min(size - at);
            let mut read = vec![0; len as usize];
            disk.read(at, &mut read).expect("a read");
            assert!(
                read[..] == self.bytes[at as usize..(at + len) as usize],
                "{len} bytes at {at} differ"
            );
        }
    }
}

fn next(seed: u64) -> u64 {
    seed.wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407)
}

fn pattern(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed | 1;
    (0..len)
        .map(|_| {
            state = next(state);
            (state >> 56) as u8
        })
        .collect()
}

fn scribble(model: &mut Model, disk: &Disk, seed: u64, writes: usize) {
    let size = model.bytes.len() as u64;
    let mut state = seed;
    for index in 0..writes {
        state = next(state);
        let sectors = match index % 4 {
            0 => 1,
            1 => 8,
            2 => 8 * ((state >> 50) % 64 + 1),
            _ => (state >> 30) % 4000 + 1,
        };
        let len = (sectors * 512).min(size);
        let at = (state >> 9) % ((size - len) / 512 + 1) * 512;
        if index % 17 == 16 {
            model.zero(disk, at, len);
        } else {
            model.write(disk, at, &pattern(state, len as usize));
        }
    }
}

fn settle(engine: &Engine) {
    assert!(
        engine.settle(Duration::from_secs(60)),
        "the engine did not settle"
    );
}

#[test]
fn writes_read_back_from_the_live_layer() {
    let place = Place::small();
    place.record.put("v", 64 * MIB, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    assert!(Arc::ptr_eq(
        &disk,
        &engine.warm(&VolumeName::from("v")).expect("warm again")
    ));
    let mut model = Model::new(64 * MIB);
    scribble(&mut model, &disk, 1, 600);
    model.check(&disk);
    disk.flush().expect("a flush");
    settle(&engine);
    let told = place.record.told();
    assert!(told.iter().any(|told| matches!(told, Told::Pushed { .. })));
    let mut buffer = [0; 100];
    assert!(matches!(
        disk.read(1, &mut buffer),
        Err(DiskError::Unaligned { .. })
    ));
    let mut buffer = [0; 1024];
    assert!(matches!(
        disk.read(64 * MIB - 512, &mut buffer),
        Err(DiskError::OutOfRange { .. })
    ));
}

#[test]
fn a_chain_four_deep_reads_the_same_on_another_worker() {
    let place = Place::small();
    let size = 48 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(size);
    let mut layers = Vec::new();
    for round in 0..4u64 {
        scribble(&mut model, &disk, 100 + round, 300);
        model.write(
            &disk,
            round * 7 * MIB + 3 * 512,
            &pattern(round, (5 * MIB) as usize),
        );
        let next = format!("v-{}", round + 1);
        first
            .freeze(&VolumeName::from("v"), LayerName::from(next.as_str()))
            .expect("freeze");
        layers.push(format!("v-{round}"));
        model.check(&disk);
    }
    settle(&first);
    for layer in &layers {
        assert!(
            place
                .record
                .whole(&AnyLayer::Disk(LayerName::from(layer.as_str())))
        );
        assert!(
            place
                .record
                .sealed(&AnyLayer::Disk(LayerName::from(layer.as_str())))
                >= 2
        );
    }
    let frozen: Vec<&str> = layers.iter().map(String::as_str).collect();
    place
        .record
        .put("copy", size, &frozen, Some("copy-0"), Some("worker-1"));
    let second = place.worker("worker-1");
    let copy = second
        .warm(&VolumeName::from("copy"))
        .expect("warm the copy");
    let read_before = place.pool.read_bytes();
    model.check(&copy);
    assert!(
        place.pool.read_bytes() > read_before,
        "the copy read nothing from the pool"
    );
    let read_once = place.pool.read_bytes();
    model.check(&copy);
    assert_eq!(
        place.pool.read_bytes(),
        read_once,
        "kept chunks were read from the pool again"
    );
    let mut copy_model = Model {
        bytes: model.bytes.clone(),
    };
    scribble(&mut copy_model, &copy, 555, 200);
    copy_model.check(&copy);
    model.check(&disk);
    place
        .record
        .put("same", size, &frozen, Some("same-0"), None);
    let same = second
        .warm(&VolumeName::from("same"))
        .expect("warm a second copy");
    let read_twice = place.pool.read_bytes();
    model.check(&same);
    assert_eq!(
        place.pool.read_bytes(),
        read_twice,
        "a second volume did not share kept chunks"
    );
    let fetched: u64 = copy.chunks().iter().map(|chunks| chunks.fetched).sum();
    let pool_bytes: u64 = copy.chunks().iter().map(|chunks| chunks.pool_bytes).sum();
    assert!(fetched > 0 && pool_bytes == fetched * place.chunk);
    let shared = same.chunks();
    assert!(
        shared
            .iter()
            .all(|chunks| chunks.fetched == 0 && chunks.pool_bytes == 0)
    );
    assert_eq!(
        shared.iter().map(|chunks| chunks.found).sum::<u64>(),
        fetched,
        "the second volume found every chunk the first fetched"
    );
    same.log_chunks();
}

#[test]
fn a_freeze_while_writing_splits_the_writes_at_the_order() {
    let place = Place::small();
    let blocks = 2048u64;
    let size = blocks * 4096;
    place.record.put("v", size, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let started = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(0));
    let threads = 4u64;
    let mut handles = Vec::new();
    for thread_index in 0..threads {
        let disk = Arc::clone(&disk);
        let (started, done, stop) = (Arc::clone(&started), Arc::clone(&done), Arc::clone(&stop));
        let written = Arc::clone(&written);
        handles.push(thread::spawn(move || {
            let mut log = Vec::new();
            let mut stamp = 0u64;
            while !stop.load(Ordering::SeqCst) {
                let block = thread_index + (stamp % (blocks / threads)) * threads;
                let after_done = done.load(Ordering::SeqCst);
                let mut data = vec![0u8; 4096];
                data[..8].copy_from_slice(&(stamp + 1).to_le_bytes());
                data[8..16].copy_from_slice(&block.to_le_bytes());
                disk.write(block * 4096, &data).expect("a write");
                let before_start = !started.load(Ordering::SeqCst);
                log.push((block, stamp, before_start, after_done));
                written.fetch_add(1, Ordering::SeqCst);
                stamp += 1;
            }
            log
        }));
    }
    let more_writes = |than: u64| {
        while written.load(Ordering::SeqCst) < than + 2 * blocks {
            thread::yield_now();
        }
    };
    more_writes(0);
    started.store(true, Ordering::SeqCst);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    done.store(true, Ordering::SeqCst);
    more_writes(written.load(Ordering::SeqCst));
    stop.store(true, Ordering::SeqCst);
    let logs: Vec<_> = handles
        .into_iter()
        .flat_map(|handle| handle.join().expect("a writer"))
        .collect();
    settle(&engine);
    place.record.put("frozen", size, &["v-0"], None, None);
    let other = place.worker("worker-1");
    let frozen = other
        .warm(&VolumeName::from("frozen"))
        .expect("warm the frozen volume");
    assert!(matches!(
        frozen.write(0, &[0; 512]),
        Err(DiskError::ReadOnly(_))
    ));
    let mut seen_before = 0;
    let mut seen_after = 0;
    for block in 0..blocks {
        let mine: Vec<_> = logs.iter().filter(|entry| entry.0 == block).collect();
        let floor = mine
            .iter()
            .filter(|entry| entry.2)
            .map(|entry| entry.1)
            .max();
        let ceiling = mine
            .iter()
            .filter(|entry| entry.3)
            .map(|entry| entry.1)
            .min();
        let mut data = vec![0; 4096];
        frozen.read(block * 4096, &mut data).expect("a read");
        let stamp = u64::from_le_bytes(data[..8].try_into().expect("8 bytes")).wrapping_sub(1);
        if data.iter().all(|byte| *byte == 0) {
            assert!(
                floor.is_none(),
                "block {block} lost a write made before the freeze"
            );
            continue;
        }
        assert_eq!(
            u64::from_le_bytes(data[8..16].try_into().expect("8 bytes")),
            block
        );
        if let Some(floor) = floor {
            assert!(
                stamp >= floor,
                "block {block}: {stamp} is older than {floor}"
            );
            seen_before += 1;
        }
        if let Some(ceiling) = ceiling {
            assert!(
                stamp < ceiling,
                "block {block}: {stamp} was written after the freeze"
            );
            seen_after += 1;
        }
    }
    assert!(seen_before > 0 && seen_after > 0);
    assert!(place.record.told().contains(&Told::Frozen {
        volume: VolumeName::from("v"),
        live: LayerName::from("v-1"),
    }));
}

#[test]
fn readers_of_one_chunk_share_one_fetch_and_the_first_bytes_come_first() {
    let place = Place::new(512 * MIB, 64 * MIB, 16 * MIB);
    let size = 64 * MIB;
    place.record.put("v", size, &[], Some("v-0"), None);
    let writer = place.worker("worker-0");
    let disk = writer.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(size);
    model.write(&disk, 0, &pattern(5, (40 * MIB) as usize));
    writer
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&writer);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let gate = Arc::new(Gated::new(Arc::clone(&place.pool)));
    let reader = place.worker_on("worker-1", Arc::clone(&gate) as Arc<dyn PoolIo>);
    let copy = reader.warm(&VolumeName::from("copy")).expect("warm");
    place.pool.set_delay(Duration::from_millis(25));
    let mut readers = Vec::new();
    for index in 0..12u64 {
        let copy = Arc::clone(&copy);
        let expected = model.bytes[(index * 1_300_000 / 4096 * 4096) as usize..][..4096].to_vec();
        readers.push(thread::spawn(move || {
            let at = index * 1_300_000 / 4096 * 4096;
            let mut data = vec![0; 4096];
            copy.read(at, &mut data).expect("a read");
            assert!(data == expected, "4 KiB at {at} differ");
        }));
    }
    for reader in readers {
        reader.join().expect("a reader");
    }
    let chunks = copy.chunks();
    assert_eq!(
        chunks.iter().map(|chunks| chunks.fetched).sum::<u64>(),
        1,
        "the readers of one chunk did not share one fetch"
    );
    place.pool.set_delay(Duration::ZERO);

    gate.hold_all_but_the_next();
    let at = 16 * MIB + 9 * MIB;
    let expected = model.bytes[at as usize..][..4096].to_vec();
    let (answered, answer) = std::sync::mpsc::channel();
    thread::spawn({
        let copy = Arc::clone(&copy);
        move || {
            let mut data = vec![0; 4096];
            copy.read(at, &mut data).expect("a read");
            let _ = answered.send(data);
        }
    });
    let first = answer
        .recv_timeout(Duration::from_secs(60))
        .expect("the first 4 KiB are answered while the rest of their chunk is held back");
    assert!(first == expected, "the first 4 KiB differ");
    assert!(
        gate.held() > 0,
        "the rest of the chunk was not left to follow"
    );
    gate.release();
    let mut chunk = vec![0; (16 * MIB) as usize];
    copy.read(32 * MIB, &mut chunk).expect("a whole chunk");
    assert!(chunk[..] == model.bytes[(32 * MIB) as usize..(48 * MIB) as usize]);
    model.check(&copy);
}

#[test]
fn a_live_log_comes_back_after_the_storage_server_stops() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 7, 300);
        disk.flush().expect("a flush");
        settle(&engine);
        place.pool.set_delay(Duration::from_millis(200));
        scribble(&mut model, &disk, 8, 300);
        disk.flush().expect("a flush");
        engine.stop();
        place.pool.set_delay(Duration::ZERO);
    }
    let local = place.dir.path().join("worker-0/layers/v-0");
    let last = std::fs::read_dir(&local)
        .expect("the layer's files")
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok())
        .max()
        .expect("a log file");
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(local.join(last.to_string()))
        .expect("the last log file");
    let torn = pattern(1, 4096);
    use std::os::unix::fs::FileExt;
    let mut probe = vec![0; 4096];
    let mut at = 4096;
    while at + 4096 <= place.segment {
        std::fs::File::open(local.join(last.to_string()))
            .expect("the log")
            .read_exact_at(&mut probe, at)
            .expect("a probe");
        if probe.iter().all(|byte| *byte == 0) {
            break;
        }
        at += 4096;
    }
    file.write_all_at(&torn, at).expect("a torn tail");
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    model.check(&disk);
    scribble(&mut model, &disk, 9, 200);
    model.check(&disk);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&engine);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let other = place.worker("worker-1");
    model.check(
        &other
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

fn stats(engine: &Engine, layer: &str) -> virtax_storage::engine::LogStats {
    engine
        .log_stats(&LayerName::from(layer))
        .expect("the engine has the layer")
}

fn overwrite(model: &mut Model, disk: &Disk, rounds: u64, region: u64) {
    for round in 0..rounds {
        let data = pattern(round + 1, region as usize);
        model.write(disk, 0, &data);
    }
}

#[test]
fn a_segment_counts_only_the_bytes_a_read_can_still_reach() {
    let place = Place::small();
    let size = 8 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    overwrite(&mut model, &disk, 60, MIB);
    model.write(&disk, 4 * MIB, &pattern(99, (2 * MIB) as usize));
    model.zero(&disk, 5 * MIB, MIB);
    let found = stats(&engine, "v-0");
    let live: u64 = found.live.values().sum();
    assert_eq!(live, 2 * MIB, "{found:?}");
    assert!(found.end > 60 * MIB, "{found:?}");
    model.check(&disk);
}

#[test]
fn a_live_log_is_read_back_from_its_newest_checkpoint_after_a_restart() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let checkpoint = {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 41, 600);
        disk.flush().expect("a flush");
        settle(&engine);
        scribble(&mut model, &disk, 42, 50);
        disk.flush().expect("a flush");
        settle(&engine);
        engine.stop();
        let found = stats(&engine, "v-0");
        assert!(
            found.checkpoint > 4096,
            "no checkpoint was written: {found:?}"
        );
        found.checkpoint
    };
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    let found = stats(&engine, "v-0");
    assert_eq!(found.replayed_from, checkpoint, "{found:?}");
    model.check(&disk);
    scribble(&mut model, &disk, 43, 200);
    model.check(&disk);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&engine);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let other = place.worker("worker-1");
    model.check(
        &other
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

/// A worker started again under a running machine orders its volume warm
/// again; the storage server, which has it open, answers at once and asks the
/// worker nothing about it: only an open asks, and only an open waits for
/// the worker's view.
#[test]
fn a_volume_warmed_again_while_it_is_open_is_not_asked_for_again() {
    let place = Place::small();
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    engine.warm(&VolumeName::from("v")).expect("warm");
    let asks = place.record.state.lock().expect("record").volume_asks;
    assert_eq!(asks, 1, "the open asked once");
    for _ in 0..3 {
        engine.warm(&VolumeName::from("v")).expect("warm again");
    }
    assert_eq!(
        place.record.state.lock().expect("record").volume_asks,
        asks,
        "warming an open volume again asks nothing"
    );
}

#[test]
fn a_live_layer_opens_on_another_worker_from_its_checkpoint_in_the_pool() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 51, 700);
        disk.flush().expect("a flush");
        settle(&engine);
        assert!(stats(&engine, "v-0").checkpoint > 4096);
        engine.stop();
    }
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("warm on another worker");
    let found = stats(&other, "v-0");
    assert!(found.replayed_from > 4096, "{found:?}");
    model.check(&disk);
    scribble(&mut model, &disk, 52, 700);
    disk.flush().expect("a flush");
    settle(&other);
    model.check(&disk);
    other.stop();
    let later = stats(&other, "v-0");
    assert!(later.checkpoint > found.replayed_from, "{later:?}");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-2"));
    let third = place.worker("worker-2");
    let disk = third
        .warm(&VolumeName::from("v"))
        .expect("warm on a third worker");
    assert_eq!(stats(&third, "v-0").replayed_from, later.checkpoint);
    model.check(&disk);
}

#[test]
fn a_live_log_without_a_checkpoint_is_read_back_from_its_start() {
    let place = Place::small();
    let size = 8 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 61, 20);
        disk.flush().expect("a flush");
        settle(&engine);
        assert_eq!(stats(&engine, "v-0").checkpoint, 0);
        engine.stop();
    }
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    assert_eq!(stats(&engine, "v-0").replayed_from, 4096);
    model.check(&disk);
    drop(engine);
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&VolumeName::from("v")).expect("warm elsewhere");
    assert_eq!(stats(&other, "v-0").replayed_from, 4096);
    model.check(&disk);
}

fn held(record: &Record, layer: &str) -> usize {
    segments_of(record, &AnyLayer::Disk(LayerName::from(layer)))
}

fn local_files(place: &Place, node: &str, layer: &str) -> usize {
    std::fs::read_dir(place.dir.path().join(node).join("layers").join(layer))
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok())
                .count()
        })
        .unwrap_or(0)
}

#[test]
fn a_region_written_over_and_over_keeps_the_log_near_what_its_map_reaches() {
    let place = Place::small();
    let size = 64 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.write(&disk, 16 * MIB, &pattern(3, (8 * MIB) as usize));
    let mut most = 0;
    for round in 0..300u64 {
        let at = (round * 37 % 16) * 256 * 1024;
        model.write(&disk, at, &pattern(round + 10, 256 * 1024));
        if round % 50 == 49 {
            disk.flush().expect("a flush");
            settle(&engine);
            most = most.max(held(&place.record, "v-0"));
        }
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let found = stats(&engine, "v-0");
    let reached: u64 = found.live.values().sum();
    assert!(!found.given_back.is_empty(), "{found:?}");
    let in_the_pool = held(&place.record, "v-0") as u64 * 4 * MIB;
    assert!(
        in_the_pool <= reached / 100 * LOG_BOUND_PERCENT + 12 * 4 * MIB,
        "the pool holds {in_the_pool} bytes of the log for {reached} a read reaches; {found:?}"
    );
    assert!(
        (most as u64) * 4 * MIB < 160 * MIB,
        "the log reached {most} segments, for 75 MiB written"
    );
    assert!(local_files(&place, "worker-0", "v-0") <= held(&place.record, "v-0"));
    model.check(&disk);
    engine.stop();
    drop(disk);
    drop(engine);
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    model.check(&disk);
    engine.stop();
    drop(disk);
    drop(engine);
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("warm on another worker");
    model.check(&disk);
    for round in 0..100u64 {
        model.write(
            &disk,
            (round % 8) * MIB,
            &pattern(round + 500, MIB as usize),
        );
    }
    model.check(&disk);
    other
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&other);
    model.check(&disk);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let third = place.worker("worker-2");
    model.check(
        &third
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

#[test]
fn a_full_disk_written_over_at_random_keeps_its_log_within_its_bound_over_what_it_holds() {
    let place = Place::new(1024 * MIB, 4 * MIB, 2 * MIB);
    let size = 64 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    for at in (0..size).step_by(MIB as usize) {
        model.write(&disk, at, &pattern(at + 1, MIB as usize));
    }
    let mut state = 77u64;
    let mut most = 0;
    for round in 0..4000u64 {
        state = next(state);
        let len = [65536u64, 262_144, 16384][(round % 3) as usize];
        let at = (state >> 11) % (size / len) * len;
        model.write(&disk, at, &pattern(state, len as usize));
        if round % 500 == 499 {
            disk.flush().expect("a flush");
            settle(&engine);
            let found = stats(&engine, "v-0");
            let reached: u64 = found.live.values().sum();
            let in_the_pool = held(&place.record, "v-0") as u64 * 4 * MIB;
            most = most.max(in_the_pool);
            let holding = found.live.len() as u64 * 4 * MIB;
            assert!(
                holding <= reached / 100 * LOG_BOUND_PERCENT + 5 * 4 * MIB,
                "after {round} writes the log's segments that a read reaches come to {} MiB for {} MiB it reaches",
                holding / MIB,
                reached / MIB
            );
            assert!(
                in_the_pool <= holding + 12 * 4 * MIB,
                "after {round} writes the pool holds {} MiB of the log, {} MiB of it in segments not given back yet",
                in_the_pool / MIB,
                (in_the_pool - holding) / MIB
            );
        }
    }
    model.check(&disk);
    eprintln!(
        "the pool held at most {} MiB of the log of a 64 MiB disk",
        most / MIB
    );
}

/// The most the pool holds of a live layer's log whose map reaches `reached`
/// bytes, as the engine bounds it: segments holding what a read reaches, at
/// most its bound over it and 4 more; dead ones waiting out two checkpoints of
/// at least 4 segments each before they are given back; two checkpoints of a
/// segment each; the segment being written and the one being pushed.
fn most_a_log_holds(reached: u64, segment: u64) -> u64 {
    reached / 100 * LOG_BOUND_PERCENT + (4 + 2 * 4 + 2 + 2) * segment
}

#[test]
fn a_log_cleaned_while_it_is_written_and_stopped_in_the_middle_reads_the_same_everywhere() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let mut given_back = false;
    for cycle in 0..8u64 {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        model.check(&disk);
        scribble(&mut model, &disk, 700 + cycle, 400);
        disk.flush().expect("a flush");
        if cycle % 2 == 1 {
            settle(&engine);
            given_back |= !stats(&engine, "v-0").given_back.is_empty();
        } else {
            thread::sleep(Duration::from_millis(30 * cycle));
        }
        model.check(&disk);
        engine.stop();
    }
    assert!(given_back, "no segment was ever given back");
    let in_the_pool = held(&place.record, "v-0") as u64 * 4 * MIB;
    assert!(
        in_the_pool <= most_a_log_holds(size, 4 * MIB),
        "the pool holds {in_the_pool} bytes of the log of a {size}-byte disk"
    );
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
    scribble(&mut model, &disk, 990, 200);
    let mut at_freeze = Model::new(size);
    at_freeze.bytes.clone_from(&model.bytes);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    scribble(&mut model, &disk, 991, 100);
    settle(&engine);
    model.check(&disk);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let other = place.worker("worker-1");
    at_freeze.check(
        &other
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

/// Opens volume "v" on `node`, checks it against `model`, writes `region`
/// MiB at `at` MiB and flushes it while the pool takes no writes, so that
/// the write is on this worker's disk alone, and stops.
fn write_kept_locally(place: &Place, node: &str, model: &mut Model, at: u64, seed: u64) {
    let engine = place.worker(node);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
    place.pool.set_broken(true);
    model.write(&disk, at * MIB, &pattern(seed, MIB as usize));
    disk.flush().expect("a flush, kept on this worker's disk");
    engine.stop();
    place.pool.set_broken(false);
}

fn open_on(place: &Place, node: &str) {
    place.record.put("v", 8 * MIB, &[], Some("v-0"), Some(node));
}

fn pushed_on(place: &Place, node: &str, model: &mut Model, at: u64, seed: u64) {
    let engine = place.worker(node);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
    model.write(&disk, at * MIB, &pattern(seed, MIB as usize));
    disk.flush().expect("a flush");
    settle(&engine);
    engine.stop();
}

#[test]
fn a_flushed_write_survives_a_restart_on_the_worker_a_live_layer_moved_to() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 0, 1);
    open_on(&place, "worker-1");
    write_kept_locally(&place, "worker-1", &mut model, 2, 2);
    let engine = place.worker("worker-1");
    model.check(
        &engine
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-1 after a restart"),
    );
}

#[test]
fn a_live_layer_that_comes_back_to_a_worker_is_not_read_from_what_that_worker_kept_before() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 0, 11);
    open_on(&place, "worker-1");
    pushed_on(&place, "worker-1", &mut model, 1, 12);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 3, 13);
    write_kept_locally(&place, "worker-0", &mut model, 4, 14);
    let engine = place.worker("worker-0");
    model.check(
        &engine
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-0 after a restart"),
    );
    settle(&engine);
    engine.stop();
    open_on(&place, "worker-2");
    let third = place.worker("worker-2");
    model.check(
        &third
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-2"),
    );
}

#[test]
fn a_worker_that_restarts_before_it_writes_to_a_layer_it_took_over_goes_on_in_its_own_segments() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 0, 21);
    open_on(&place, "worker-1");
    {
        let engine = place.worker("worker-1");
        model.check(&engine.warm(&VolumeName::from("v")).expect("warm"));
        engine.stop();
    }
    pushed_on(&place, "worker-1", &mut model, 5, 22);
    write_kept_locally(&place, "worker-1", &mut model, 6, 23);
    pushed_on(&place, "worker-1", &mut model, 7, 24);
    open_on(&place, "worker-2");
    let third = place.worker("worker-2");
    model.check(
        &third
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-2"),
    );
}

#[test]
fn a_drop_on_a_worker_the_volume_is_no_longer_open_on_touches_none_of_its_layers() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 0, 31);
    open_on(&place, "worker-1");
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("warm on worker-1");
    model.check(&disk);
    model.write(&disk, 2 * MIB, &pattern(32, MIB as usize));
    disk.flush().expect("a flush");
    let told_before = place.record.told().len();
    place.record.put("v", 8 * MIB, &[], Some("v-0"), None);
    let first = place.worker("worker-0");
    first
        .drop_volume(&VolumeName::from("v"))
        .expect("a drop where the volume is not open");
    open_on(&place, "worker-1");
    let told: Vec<Told> = {
        let state = place.record.state.lock().expect("record");
        state.told[told_before..]
            .iter()
            .filter(|(node, _)| node.as_str() == "worker-0")
            .map(|(_, told)| told.clone())
            .collect()
    };
    assert_eq!(
        told,
        vec![Told::Dropped(VolumeName::from("v"))],
        "the worker the volume is not open on only says it let the volume go"
    );
    assert!(
        first.log_stats(&LayerName::from("v-0")).is_none(),
        "it opened nothing"
    );
    model.write(&disk, 3 * MIB, &pattern(33, MIB as usize));
    disk.flush().expect("a flush");
    settle(&other);
    model.check(&disk);
    other
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&other);
    place
        .record
        .put("copy", 8 * MIB, &["v-0"], Some("copy-0"), None);
    let third = place.worker("worker-2");
    model.check(
        &third
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

#[test]
fn a_warm_right_behind_a_drop_on_one_storage_server_opens_the_volume_whole_again() {
    let place = Place::small();
    let size = 8 * MIB;
    let mut model = Model::new(size);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    scribble(&mut model, &disk, 41, 200);
    disk.flush().expect("a flush");
    place.pool.set_delay(Duration::from_millis(100));
    let told_before = place.record.told().len();
    let started = std::time::Instant::now();
    engine
        .drop_volume(&VolumeName::from("v"))
        .expect("the drop");
    let held = started.elapsed();
    place.pool.set_delay(Duration::ZERO);
    let live = place.record.told()[told_before..]
        .iter()
        .find_map(|told| match told {
            Told::Frozen { live, .. } => Some(live.clone()),
            _ => None,
        })
        .expect("the drop froze the live layer under a new one");
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "the frozen layer is whole in the pool once the drop is done"
    );
    place
        .record
        .put("v", size, &["v-0"], Some(live.as_str()), Some("worker-0"));
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm right after the drop");
    model.check(&disk);
    scribble(&mut model, &disk, 42, 50);
    model.check(&disk);
    assert!(held > Duration::from_millis(300), "the drop took {held:?}");
}

#[test]
fn a_storage_server_told_to_stop_pushes_what_was_written_first() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        place.pool.set_delay(Duration::from_millis(50));
        scribble(&mut model, &disk, 51, 300);
        disk.flush().expect("a flush");
        assert!(
            stats(&engine, "v-0").pushed < stats(&engine, "v-0").end,
            "something is still to be pushed when the stop comes"
        );
        assert!(
            engine.push_then_stop(Duration::from_secs(60)),
            "everything is pushed before it stops"
        );
        place.pool.set_delay(Duration::ZERO);
    }
    std::fs::remove_dir_all(place.dir.path().join("worker-0")).expect("worker-0's disk is gone");
    open_on(&place, "worker-1");
    let other = place.worker("worker-1");
    model.check(
        &other
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-1"),
    );
}

/// The kind a segment's header gives a layer's map, at byte 6.
const MAP_KIND: u8 = 2;

#[test]
fn a_sealed_segment_that_holds_another_layer_is_said_given_twice_naming_both() {
    let place = Place::small();
    let size = 8 * MIB;
    for (volume, live, next) in [("v", "v-0", "v-1"), ("w", "w-0", "w-1")] {
        place
            .record
            .put(volume, size, &[], Some(live), Some("worker-0"));
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from(volume)).expect("warm");
        let mut model = Model::new(size);
        scribble(&mut model, &disk, 61, 100);
        engine
            .freeze(&VolumeName::from(volume), LayerName::from(next))
            .expect("freeze");
        settle(&engine);
        engine.stop();
    }
    let map_at = |layer: &str| {
        let sealed: Vec<u64> = {
            let state = place.record.state.lock().expect("record");
            state
                .segments
                .iter()
                .filter(|segment| {
                    matches!(&segment.usage, Use::Sealed { layer: held } if *held == AnyLayer::Disk(LayerName::from(layer)))
                })
                .map(|segment| segment.at)
                .collect()
        };
        sealed
            .into_iter()
            .find(|at| {
                let mut header = vec![0; 4096];
                place.pool.read(*at, &mut header).expect("a header");
                header[..4] == *b"VXSG" && header[6] == MAP_KIND
            })
            .expect("the sealed segment of the layer's map")
    };
    let (ours, theirs) = (map_at("v-0"), map_at("w-0"));
    let mut header = vec![0; 4096];
    place.pool.read(theirs, &mut header).expect("w-0's header");
    place
        .pool
        .write(ours, &header)
        .expect("w-0's header over v-0's segment");
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let other = place.worker("worker-1");
    let refused = other
        .warm(&VolumeName::from("copy"))
        .err()
        .expect("a layer overwritten in the pool is not opened")
        .to_string();
    assert!(
        refused.contains("v-0") && refused.contains("w-0") && refused.contains("given twice"),
        "{refused}"
    );
}

#[test]
fn a_frozen_layer_left_unfinished_is_finished_after_a_restart() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 21, 400);
        place.pool.set_broken(true);
        scribble(&mut model, &disk, 22, 100);
        engine
            .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
            .expect("freeze");
        thread::sleep(Duration::from_millis(100));
        engine.stop();
        place.pool.set_broken(false);
    }
    assert!(!place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))));
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    assert!(matches!(
        other.warm(&VolumeName::from("copy")),
        Err(EngineError::NotWhole(_))
    ));
    place
        .record
        .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    model.check(&disk);
    settle(&engine);
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "{:?}",
        place.record.told()
    );
    assert_eq!(
        place
            .record
            .wholes_of(&AnyLayer::Disk(LayerName::from("v-0"))),
        [None],
        "a layer finished by a storage server started again after its writing names no place: it does not know them all"
    );
    place
        .record
        .put("copy-2", size, &["v-0"], Some("copy-2-0"), Some("worker-1"));
    model.check(
        &other
            .warm(&VolumeName::from("copy-2"))
            .expect("warm the copy"),
    );
}

#[test]
fn a_live_layer_opens_on_another_worker_from_the_pool() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 31, 500);
        disk.flush().expect("a flush");
        settle(&engine);
    }
    let elsewhere = place.worker("worker-2");
    assert!(matches!(
        elsewhere.warm(&VolumeName::from("v")),
        Err(EngineError::OpenElsewhere { .. })
    ));
    drop(elsewhere);
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("warm on another worker");
    model.check(&disk);
    scribble(&mut model, &disk, 32, 300);
    model.check(&disk);
    other
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&other);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let third = place.worker("worker-3");
    model.check(
        &third
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

#[test]
fn a_flush_is_answered_while_nothing_has_reached_the_pool() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let pool = Arc::new(FilePool::create(&dir.path().join("pool"), 64 * MIB, 512).expect("a pool"));
    // The pool has room and holds what is written to it: nothing reaches it
    // while the flush is answered.
    let gated = Arc::new(WritesHeld::new(Arc::clone(&pool)));
    let record = Record::range("pool-a", 0, 64 * MIB, 4 * MIB);
    record.put("v", 8 * MIB, &[], Some("v-0"), None);
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: dir.path().join("worker-0"),
        pools: HashMap::from([(
            PoolName::from("pool-a"),
            Arc::clone(&gated) as Arc<dyn PoolIo>,
        )]),
        chunk: 2 * MIB,
        segment: 4 * MIB,
        cluster: record.view("worker-0"),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(8 * MIB);
    scribble(&mut model, &disk, 41, 12);
    disk.flush().expect("a flush");
    model.check(&disk);
    assert!(
        !record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Pushed { .. }))
    );
    assert_eq!(engine.left_to_push(), vec![LayerName::from("v-0")]);
    gated.let_go();
}

#[test]
fn a_dropped_volume_is_pushed_and_given_up_and_warms_again_from_the_pool() {
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    place.record.put("w", size, &[], Some("w-0"), None);
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    engine.warm(&VolumeName::from("w")).expect("warm another");
    scribble(&mut model, &disk, 51, 300);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place.record.put("v", size, &["v-0"], Some("v-1"), None);
    scribble(&mut model, &disk, 52, 300);
    let layers = place.dir.path().join("worker-0").join("layers");
    assert!(layers.join("v-0").exists() && layers.join("v-1").exists());

    engine.drop_volume(&volume).expect("drop");
    assert_eq!(
        place.record.told().last(),
        Some(&Told::Dropped(volume.clone()))
    );
    let fresh = place
        .record
        .told()
        .iter()
        .find_map(|told| match told {
            Told::Frozen {
                volume: frozen,
                live,
            } if *frozen == volume && live.as_str() != "v-1" => Some(live.clone()),
            _ => None,
        })
        .expect("the written live layer is frozen when the volume is dropped");
    assert!(place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))));
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-1"))),
        "what was written to the live layer is whole in the pool once the volume is dropped"
    );
    assert!(engine.disk(&volume).is_none());
    assert!(!layers.join("v-0").exists() && !layers.join("v-1").exists());
    place
        .record
        .put("v", size, &["v-0", "v-1"], Some(fresh.as_str()), None);
    assert!(layers.join("w-0").exists());
    assert!(engine.settle(Duration::from_secs(1)));

    engine.drop_volume(&volume).expect("drop again");
    assert_eq!(
        place.record.told().last(),
        Some(&Told::Dropped(volume.clone()))
    );
    engine
        .drop_volume(&VolumeName::from("nothing"))
        .expect("drop what is not there");

    model.check(&engine.warm(&volume).expect("warm again on this worker"));
    let frozen_before = place.record.told().len();
    engine.drop_volume(&volume).expect("drop");
    assert!(
        !place.record.told()[frozen_before..]
            .iter()
            .any(|told| matches!(told, Told::Frozen { .. })),
        "a live layer nothing was written to is left as it is"
    );
    place.record.put(
        "v",
        size,
        &["v-0", "v-1"],
        Some(fresh.as_str()),
        Some("worker-1"),
    );
    let other = place.worker("worker-1");
    model.check(&other.warm(&volume).expect("warm on another worker"));
}

#[test]
fn a_kept_state_is_fetched_whole_on_another_worker_and_kept_only_once() {
    let place = Place::small();
    let point = PointId::from("p1");
    let state = pattern(61, 9 * MIB as usize + 77);
    let engine = place.worker("worker-0");
    engine.keep_state(&point, &state).expect("keep");
    assert!(
        place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Kept { point: kept, .. } if *kept == point))
    );
    assert_eq!(place.record.sealed(&AnyLayer::State(point.clone())), 3);
    engine
        .keep_state(&point, &state)
        .expect("keep the same again");
    assert_eq!(place.record.sealed(&AnyLayer::State(point.clone())), 3);
    assert!(matches!(
        engine.keep_state(&point, b"another"),
        Err(EngineError::Invalid(_))
    ));

    let other = place.worker("worker-1");
    assert_eq!(other.fetch_state(&point).expect("fetch"), state);
    assert!(place.record.told().contains(&Told::Fetched {
        point: point.clone(),
        state: state.clone(),
        seen: None,
    }));
    assert!(matches!(
        other.fetch_state(&PointId::from("p2")),
        Err(EngineError::NotWhole(_))
    ));
}

struct Source {
    pages: Vec<Pages>,
    memory: Vec<u8>,
    fail_after: Option<u64>,
    reads: AtomicU64,
}

impl PageSource for Source {
    fn pages(&self) -> Vec<Pages> {
        self.pages.clone()
    }

    fn read(&self, from: u64, into: &mut [u8]) -> std::io::Result<()> {
        let count = self.reads.fetch_add(into.len() as u64, Ordering::SeqCst);
        if self.fail_after.is_some_and(|limit| count >= limit) {
            return Err(std::io::Error::other("the module went away"));
        }
        into.copy_from_slice(&self.memory[from as usize..from as usize + into.len()]);
        Ok(())
    }
}

struct Sink {
    memory: Mutex<Vec<u8>>,
    written: Mutex<Vec<(u64, u64)>>,
    finished: AtomicBool,
}

impl PageSink for Sink {
    fn write(&self, from: u64, data: &[u8]) -> std::io::Result<()> {
        self.memory.lock().expect("sink")[from as usize..from as usize + data.len()]
            .copy_from_slice(data);
        self.written
            .lock()
            .expect("sink")
            .push((from, data.len() as u64));
        Ok(())
    }

    fn finish(&self) -> std::io::Result<()> {
        self.finished.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn layers_of_memory_saved_one_after_another_through_the_same_pieces_come_back_whole() {
    let place = Place::small();
    let size = 32 * MIB;
    let memory = pattern(53, size as usize);
    let pieces = 4;
    let saver = place.worker_with(
        "worker-0",
        Arc::clone(&place.pool) as Arc<dyn PoolIo>,
        pieces,
    );
    let bringer = place.worker_with(
        "worker-1",
        Arc::clone(&place.pool) as Arc<dyn PoolIo>,
        pieces,
    );
    for (round, length) in [(1, 3 * MIB + 7 * 4096), (2, 9 * MIB + 4096), (3, 6 * MIB)] {
        let pages = vec![Pages {
            from: Bytes(round * MIB),
            size: Bytes(length),
        }];
        let layer = MemoryLayerName::try_from(format!("point-{round}").as_str()).expect("a name");
        let source = Source {
            pages: pages.clone(),
            memory: memory.clone(),
            fail_after: None,
            reads: AtomicU64::new(0),
        };
        saver
            .save_memory(&layer, &source)
            .unwrap_or_else(|error| panic!("save {round}: {error}"));
        let sink = Sink {
            memory: Mutex::new(vec![0; size as usize]),
            written: Mutex::new(Vec::new()),
            finished: AtomicBool::new(false),
        };
        bringer
            .bring_memory(&layer, &sink)
            .unwrap_or_else(|error| panic!("bring {round}: {error}"));
        let brought = sink.memory.lock().expect("sink");
        let (from, to) = ((round * MIB) as usize, (round * MIB + length) as usize);
        assert!(
            brought[from..to] == memory[from..to],
            "layer {round} came back whole"
        );
    }
    let (made, most_out) = saver.pieces();
    assert!(made <= pieces && most_out <= pieces);
}

#[test]
fn memory_far_larger_than_the_pieces_an_engine_holds_is_saved_and_brought_back_whole_through_them()
{
    let place = Place::small();
    let size = 96 * MIB;
    let memory = pattern(31, size as usize);
    let pages = vec![
        Pages {
            from: Bytes(0),
            size: Bytes(3 * 4096),
        },
        Pages {
            from: Bytes(MIB + 4096),
            size: Bytes(90 * MIB),
        },
    ];
    let layer = MemoryLayerName::try_from("point-burst").expect("a name");
    let pieces = 4;
    let saver = place.worker_with(
        "worker-0",
        Arc::clone(&place.pool) as Arc<dyn PoolIo>,
        pieces,
    );
    let source = Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    saver.save_memory(&layer, &source).expect("save");
    let (made, most_out) = saver.pieces();
    assert!(
        made <= pieces && most_out <= pieces,
        "saving 90 MiB made {made} pieces, {most_out} out at once, for a pool of {pieces}"
    );
    let bringer = place.worker_with(
        "worker-1",
        Arc::clone(&place.pool) as Arc<dyn PoolIo>,
        pieces,
    );
    let sink = Sink {
        memory: Mutex::new(vec![0; size as usize]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    bringer.bring_memory(&layer, &sink).expect("bring");
    assert!(sink.finished.load(Ordering::SeqCst));
    let (made, most_out) = bringer.pieces();
    assert!(
        made <= pieces && most_out <= pieces,
        "bringing 90 MiB made {made} pieces, {most_out} out at once, for a pool of {pieces}"
    );
    let brought = sink.memory.lock().expect("sink");
    for run in &pages {
        let (from, to) = (run.from.0 as usize, (run.from.0 + run.size.0) as usize);
        assert!(
            brought[from..to] == memory[from..to],
            "the run at {from} came back whole"
        );
    }
}

/// A sink that refuses the write covering byte `refused`, as a module write
/// that cannot lay its pages does, and hands every other to `inner`.
struct Refusing {
    inner: Sink,
    refused: u64,
    /// Whether the write was refused, and how many writes came after.
    refusing: AtomicBool,
    after: AtomicU64,
}

impl PageSink for Refusing {
    fn write(&self, from: u64, data: &[u8]) -> std::io::Result<()> {
        if (from..from + data.len() as u64).contains(&self.refused) {
            self.refusing.store(true, Ordering::SeqCst);
            return Err(std::io::Error::other("the module refuses the write"));
        }
        if self.refusing.load(Ordering::SeqCst) {
            self.after.fetch_add(1, Ordering::SeqCst);
            // Held long enough that the refusing writer has set the bring's
            // stop flag before this writer can start another write.
            std::thread::sleep(Duration::from_millis(100));
        }
        self.inner.write(from, data)
    }

    fn finish(&self) -> std::io::Result<()> {
        self.inner.finish()
    }
}

/// One write of a bring failing, whichever of its writers makes it, fails
/// the bring whole: it says so, the other writers write nothing more, and
/// the layer is never finished, so no region is made over it.
#[test]
fn a_bring_one_of_whose_writes_fails_fails_whole_and_never_finishes_its_layer() {
    let place = Place::small();
    let size = 96 * MIB;
    let memory = pattern(41, size as usize);
    let layer = MemoryLayerName::try_from("point-refused").expect("a name");
    let saver = place.worker_with("worker-0", Arc::clone(&place.pool) as Arc<dyn PoolIo>, 4);
    let source = Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }],
        memory,
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    saver.save_memory(&layer, &source).expect("save");
    let bringer = place.worker_with("worker-1", Arc::clone(&place.pool) as Arc<dyn PoolIo>, 4);
    let sink = Refusing {
        inner: Sink {
            memory: Mutex::new(vec![0; size as usize]),
            written: Mutex::new(Vec::new()),
            finished: AtomicBool::new(false),
        },
        refused: 5,
        refusing: AtomicBool::new(false),
        after: AtomicU64::new(0),
    };
    assert!(
        bringer.bring_memory(&layer, &sink).is_err(),
        "a bring one of whose writes failed fails"
    );
    assert!(
        !sink.inner.finished.load(Ordering::SeqCst),
        "and never finishes its layer"
    );
    // A write that starts after the refusal passed the stop flag before the
    // refusing writer set it, a few instructions after its write returned;
    // each such write is held 100 ms, so each of the seven other writers can
    // start at most one, unless that writer is kept off the processor for
    // 100 ms between two adjacent statements.
    assert!(
        sink.after.load(Ordering::SeqCst) <= 7,
        "the other writers write nothing more once one write failed, but for one each that passed the flag before it was set: {} writes came after",
        sink.after.load(Ordering::SeqCst)
    );
}

fn segments_of(record: &Record, layer: &AnyLayer) -> usize {
    let state = record.state.lock().expect("record");
    state
        .segments
        .iter()
        .filter(|segment| segment.layer() == Some(layer))
        .count()
}

fn brought_whole(engine: &Engine, layer: &MemoryLayerName, memory: &[u8]) {
    let sink = Sink {
        memory: Mutex::new(vec![0; memory.len()]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    engine.bring_memory(layer, &sink).expect("bring");
    assert!(sink.finished.load(Ordering::SeqCst));
    assert!(
        *sink.memory.lock().expect("sink") == memory,
        "{layer} differs"
    );
}

#[test]
fn a_layer_of_memory_saved_twice_one_after_the_other_or_at_once_is_in_the_pool_once() {
    let place = Place::small();
    let size = 24 * MIB;
    let memory = pattern(5, size as usize);
    let pages = vec![Pages {
        from: Bytes(0),
        size: Bytes(size),
    }];
    let source = || Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    let engine = place.worker("worker-0");
    let once = MemoryLayerName::try_from("once").expect("a name");
    engine.save_memory(&once, &source()).expect("save once");
    let segments = segments_of(&place.record, &AnyLayer::Memory(once.clone()));
    assert!(segments > 1);

    let after = MemoryLayerName::try_from("one-after-the-other").expect("a name");
    engine
        .save_memory(&after, &source())
        .expect("the first save");
    let again = source();
    engine.save_memory(&after, &again).expect("the second save");
    assert_eq!(
        again.reads.load(Ordering::SeqCst),
        0,
        "the second save read the memory again"
    );
    assert_eq!(
        segments_of(&place.record, &AnyLayer::Memory(after.clone())),
        segments
    );

    let together = MemoryLayerName::try_from("at-once").expect("a name");
    let (first, second) = (source(), source());
    thread::scope(|scope| {
        let one = scope.spawn(|| engine.save_memory(&together, &first));
        let two = scope.spawn(|| engine.save_memory(&together, &second));
        one.join().expect("a save").expect("one save");
        two.join().expect("a save").expect("the other save");
    });
    assert_eq!(
        segments_of(&place.record, &AnyLayer::Memory(together.clone())),
        segments
    );

    let other = place.worker("worker-1");
    for layer in [&once, &after, &together] {
        brought_whole(&other, layer, &memory);
    }
}

#[test]
fn a_layer_of_memory_goes_into_the_pool_and_comes_back_whole() {
    let place = Place::small();
    let size = 160 * MIB;
    let memory = pattern(77, size as usize);
    let pages = vec![
        Pages {
            from: Bytes(0),
            size: Bytes(4096),
        },
        Pages {
            from: Bytes(3 * 4096),
            size: Bytes(5 * MIB + 8192),
        },
        Pages {
            from: Bytes(20 * MIB),
            size: Bytes(100 * MIB),
        },
        Pages {
            from: Bytes(size - 4096),
            size: Bytes(4096),
        },
    ];
    let layer = MemoryLayerName::try_from("point-1").expect("a name");
    let engine = place.worker("worker-0");
    let failing = Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: Some(80 * MIB),
        reads: AtomicU64::new(0),
    };
    assert!(engine.save_memory(&layer, &failing).is_err());
    assert!(!place.record.whole(&AnyLayer::Memory(layer.clone())));
    let source = Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    engine.save_memory(&layer, &source).expect("save");
    let total: u64 = pages.iter().map(|run| run.size.0).sum();
    let read = source.reads.load(Ordering::SeqCst);
    assert!(
        read < total,
        "the second save read {read} of {total} bytes: it did not carry on"
    );
    assert!(place.record.whole(&AnyLayer::Memory(layer.clone())));
    let other = place.worker("worker-1");
    let sink = Sink {
        memory: Mutex::new(vec![0; size as usize]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    other.bring_memory(&layer, &sink).expect("bring");
    assert!(sink.finished.load(Ordering::SeqCst));
    let brought = sink.memory.lock().expect("sink");
    for run in &pages {
        let range = run.from.0 as usize..(run.from.0 + run.size.0) as usize;
        assert!(brought[range.clone()] == memory[range], "a run differs");
    }
    let written: u64 = sink
        .written
        .lock()
        .expect("sink")
        .iter()
        .map(|(_, len)| len)
        .sum();
    assert_eq!(written, total);
    assert!(brought[4096..3 * 4096].iter().all(|byte| *byte == 0));
    let missing = MemoryLayerName::try_from("nothing").expect("a name");
    assert!(matches!(
        other.bring_memory(&missing, &sink),
        Err(EngineError::NoSuchLayer(_))
    ));
}

#[test]
fn an_imported_file_is_a_base_layer() {
    let place = Place::small();
    let size = 24 * MIB;
    let image = place.dir.path().join("image.ext4");
    let mut content = vec![0u8; size as usize];
    for (at, len) in [
        (0u64, 8192usize),
        (MIB + 512, 3 * 4096),
        (10 * MIB, 2 * MIB as usize),
    ] {
        content[at as usize..at as usize + len].copy_from_slice(&pattern(at, len));
    }
    std::fs::write(&image, &content).expect("an image");
    let engine = place.worker("worker-0");
    let imported = engine
        .import(&LayerName::from("image"), Path::new(&image))
        .expect("import");
    assert_eq!(imported.size, size);
    assert!(imported.data < 3 * MIB);
    assert!(
        place
            .record
            .whole(&AnyLayer::Disk(LayerName::from("image")))
    );
    place.record.put("v", size, &["image"], Some("v-0"), None);
    let other = place.worker("worker-1");
    let disk = other.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model { bytes: content };
    model.check(&disk);
    scribble(&mut model, &disk, 3, 100);
    model.check(&disk);
    place.record.put("w", size, &["image"], Some("w-0"), None);
    let local = engine
        .warm(&VolumeName::from("w"))
        .expect("warm where it was imported");
    let read_before = place.pool.read_bytes();
    let mut whole = vec![0; size as usize];
    local.read(0, &mut whole).expect("a read");
    assert_eq!(
        place.pool.read_bytes(),
        read_before,
        "the importing worker read the pool"
    );
}

#[test]
fn a_layer_imported_twice_is_unreadable_for_good_and_once_is_readable() {
    let place = Place::small();
    let size = 8 * MIB;
    let image = place.dir.path().join("image.ext4");
    std::fs::write(&image, pattern(1, size as usize)).expect("an image");
    let layer = AnyLayer::Disk(LayerName::from("image"));
    let readability = |of: &AnyLayer| {
        let segments = place.record.state.lock().expect("record").segments.clone();
        readability(
            NodeName::from("worker-2"),
            place.segment,
            HashMap::from([(
                PoolName::from("pool-a"),
                Arc::clone(&place.pool) as Arc<dyn PoolIo>,
            )]),
            of,
            &segments,
        )
        .expect("the headers are read")
    };
    place
        .worker("worker-0")
        .import(&LayerName::from("image"), &image)
        .expect("the first import");
    assert_eq!(readability(&layer), Readability::Readable);

    place
        .worker("worker-1")
        .import(&LayerName::from("image"), &image)
        .expect("the second import");

    let twice = readability(&layer);
    assert!(
        matches!(&twice, Readability::Unreadable { why } if why.starts_with("two segments are its")),
        "{twice:?}"
    );
    place.record.put("v", size, &["image"], Some("v-0"), None);
    assert!(matches!(
        place.worker("worker-2").warm(&VolumeName::from("v")),
        Err(EngineError::Corrupt(unreadable, _)) if unreadable == layer
    ));
    assert_eq!(
        readability(&AnyLayer::Disk(LayerName::from("other"))),
        Readability::Readable
    );
}

fn counted(seed: u64, len: usize) -> Vec<u8> {
    let mut data = Vec::with_capacity(len);
    let mut value = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    while data.len() < len {
        value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
        data.extend_from_slice(&value.to_le_bytes());
    }
    data.truncate(len);
    data
}

fn uuid(text: &str) -> [u8; 16] {
    let hex: String = text.chars().filter(|c| *c != '-').collect();
    let mut out = [0; 16];
    for (index, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).expect("a uuid");
    }
    out
}

fn spread(mut times: Vec<Duration>) -> String {
    times.sort();
    format!(
        "min {:?} median {:?} max {:?} of {}",
        times[0],
        times[times.len() / 2],
        times[times.len() - 1],
        times.len()
    )
}

const LIMIT_BYTES: u64 = 16 << 30;
const LIMIT_TIME: Duration = Duration::from_secs(10);

struct Limited {
    pool: virtax_pool::PoolVolume,
    over_the_limit: bool,
    moved: AtomicU64,
    first: std::sync::OnceLock<Instant>,
    passed: AtomicBool,
}

impl Limited {
    fn admit(&self, bytes: u64) -> Result<(), virtax_storage::engine::PoolFailure> {
        let first = *self.first.get_or_init(Instant::now);
        let moved = self.moved.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let within = moved <= LIMIT_BYTES && first.elapsed() <= LIMIT_TIME;
        if within || self.over_the_limit {
            return Ok(());
        }
        self.passed.store(true, Ordering::Relaxed);
        Err(virtax_storage::engine::PoolFailure(format!(
            "the run passed its limit of {LIMIT_BYTES} bytes and {LIMIT_TIME:?} on the pool"
        )))
    }
}

impl PoolIo for Limited {
    fn size(&self) -> u64 {
        PoolIo::size(&self.pool)
    }

    fn block(&self) -> u32 {
        PoolIo::block(&self.pool)
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), virtax_storage::engine::PoolFailure> {
        self.admit(into.len() as u64)?;
        PoolIo::read(&self.pool, at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), virtax_storage::engine::PoolFailure> {
        self.admit(data.len() as u64)?;
        PoolIo::write(&self.pool, at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), virtax_storage::engine::PoolFailure> {
        self.admit(len)?;
        PoolIo::write_zeroes(&self.pool, at, len)
    }

    fn flush(&self) -> Result<(), virtax_storage::engine::PoolFailure> {
        self.admit(0)?;
        PoolIo::flush(&self.pool)
    }

    fn read_then(&self, at: u64, len: usize, done: virtax_storage::engine::ReadDone) {
        match self.admit(len as u64) {
            Ok(()) => PoolIo::read_then(&self.pool, at, len, done),
            Err(failure) => done(Err(failure)),
        }
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: virtax_storage::engine::WriteDone) {
        match self.admit(data.len() as u64) {
            Ok(()) => PoolIo::write_then(&self.pool, at, data, done),
            Err(failure) => done(Err(failure)),
        }
    }
}

#[test]
#[ignore = "needs the pool: run by worker/storage/try/engine-on-worker"]
fn on_the_pool() {
    let host_id = std::env::var("VIRTAX_ENGINE_HOST_ID").expect("VIRTAX_ENGINE_HOST_ID");
    let local = std::path::PathBuf::from(
        std::env::var("VIRTAX_ENGINE_LOCAL")
            .unwrap_or_else(|_| "/var/tmp/virtax-engine".to_owned()),
    );
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("a clock")
        .as_secs();
    let gib = 1u64 << 30;
    let target = virtax_pool::Target {
        paths: (180..196)
            .map(|last| std::net::SocketAddr::from(([10, 248, 213, last], 4420)))
            .collect(),
        subsystem: "nqn.2024-08.com.vastdata:67d8742a-30d3-5c08-80df-405e43fae9a3:storage-test-32715:storage-test-32715-block".to_owned(),
        host_nqn: "nqn.2014-08.sh.latitude:id:sv-ogXka9ZxM0JdB".to_owned(),
        host_id: uuid(&host_id),
    };
    let volume = virtax_pool::PoolVolume::connect(&virtax_pool::Config {
        target,
        nguid: uuid("91cfa70d-b9f2-45d5-8c87-26d8c80e4e54"),
        connections: 8,
        timeout: Duration::from_secs(10),
    })
    .expect("storage-2");
    assert!(
        volume.size() >= 192 * gib,
        "storage-2 is {} bytes",
        volume.size()
    );
    println!(
        "storage-2: {} bytes in blocks of {}",
        volume.size(),
        volume.block()
    );
    let limited = Arc::new(Limited {
        pool: volume,
        over_the_limit: std::env::var("VIRTAX_ENGINE_OVER_THE_LIMIT")
            .is_ok_and(|over| over == "yes"),
        moved: AtomicU64::new(0),
        first: std::sync::OnceLock::new(),
        passed: AtomicBool::new(false),
    });
    let pool: Arc<dyn PoolIo> = Arc::clone(&limited) as Arc<dyn PoolIo>;
    let record = Record::range("storage-2", 64 * gib, 192 * gib, 64 * MIB);
    let worker = |node: &str| {
        Engine::new(EngineConfig {
            node: NodeName::from(node),
            local: local.join(node),
            pools: HashMap::from([(PoolName::from("storage-2"), Arc::clone(&pool))]),
            chunk: 16 * MIB,
            segment: 64 * MIB,
            cluster: record.view(node),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let name = |what: &str| format!("try-{run}-{what}");
    let size = 8 * gib;
    let written = 1536 * MIB;
    record.put(&name("v"), size, &[], Some(&name("v-0")), None);
    let first = worker("worker-0");
    let disk = first.warm(&VolumeName::from(name("v"))).expect("warm");
    let started = Instant::now();
    for index in 0..written / MIB {
        disk.write(index * MIB, &counted(index, MIB as usize))
            .expect("a write");
    }
    let wrote = started.elapsed();
    disk.flush().expect("a flush");
    settle(&first);
    let pushed = started.elapsed();
    println!(
        "push: {} MiB written locally in {wrote:?}, all in the pool after {pushed:?}: {:.0} MiB/s",
        written / MIB,
        (written / MIB) as f64 / pushed.as_secs_f64()
    );
    let mut seed = run;
    let mut small = HashMap::new();
    let started = Instant::now();
    for _ in 0..20_000 {
        seed = next(seed);
        let at = (seed >> 20) % (written / 4096) * 4096;
        let data = counted(seed, 4096);
        disk.write(at, &data).expect("a write");
        small.insert(at, data);
    }
    settle(&first);
    println!(
        "push: 20000 writes of 4 KiB in the pool after {:?}",
        started.elapsed()
    );
    let started = Instant::now();
    first
        .freeze(&VolumeName::from(name("v")), LayerName::from(name("v-1")))
        .expect("freeze");
    let froze = started.elapsed();
    settle(&first);
    println!(
        "freeze: {froze:?}; the frozen layer whole in the pool after {:?}",
        started.elapsed()
    );
    record.put(&name("c"), size, &[&name("v-0")], Some(&name("c-0")), None);
    let second = worker("worker-1");
    let started = Instant::now();
    let copy = second
        .warm(&VolumeName::from(name("c")))
        .expect("warm the copy");
    println!("warm: the copy's whole map in {:?}", started.elapsed());
    let expect = |at: u64, len: usize| -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        let mut mib = at / MIB;
        while (out.len() as u64) < (at % MIB) + len as u64 {
            let mut data = counted(mib, MIB as usize);
            for block in (0..MIB).step_by(4096) {
                if let Some(small) = small.get(&(mib * MIB + block)) {
                    data[block as usize..block as usize + 4096].copy_from_slice(small);
                }
            }
            out.extend_from_slice(&data);
            mib += 1;
        }
        out.drain(..(at % MIB) as usize);
        out.truncate(len);
        out
    };
    let chunks = written / (16 * MIB);
    let mut firsts = Vec::new();
    let mut wholes = Vec::new();
    assert!(chunks >= 62, "the samples need 62 chunks written");
    for sample in 0..20u64 {
        seed = next(seed);
        let chunk = 2 + sample * 3;
        if sample % 2 == 0 {
            let at = chunk * 16 * MIB + (seed >> 24) % (16 * MIB / 4096) * 4096;
            let mut data = vec![0; 4096];
            let started = Instant::now();
            copy.read(at, &mut data).expect("a read");
            firsts.push(started.elapsed());
            assert!(data == expect(at, 4096), "4 KiB at {at} differ");
        } else {
            let at = chunk * 16 * MIB;
            let mut data = vec![0; (16 * MIB) as usize];
            let started = Instant::now();
            copy.read(at, &mut data).expect("a read");
            wholes.push(started.elapsed());
            assert!(data == expect(at, data.len()), "the chunk at {at} differs");
        }
    }
    println!(
        "read: the first 4 KiB of an unfetched chunk: {}",
        spread(firsts)
    );
    println!("read: a whole chunk of 16 MiB: {}", spread(wholes));
    let started = Instant::now();
    let mut data = vec![0; (256 * MIB) as usize];
    copy.read(gib, &mut data).expect("a read");
    let took = started.elapsed();
    assert!(data == expect(gib, data.len()));
    println!(
        "read: 256 MiB in order in {took:?}: {:.0} MiB/s",
        256.0 / took.as_secs_f64()
    );
    let memory_size = 256 * MIB;
    let memory = counted(run, memory_size as usize);
    let pages = vec![
        Pages {
            from: Bytes(0),
            size: Bytes(64 * MIB),
        },
        Pages {
            from: Bytes(100 * MIB),
            size: Bytes(memory_size - 100 * MIB),
        },
    ];
    let layer = MemoryLayerName::try_from(name("m").as_str()).expect("a name");
    let source = Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    let started = Instant::now();
    first.save_memory(&layer, &source).expect("save");
    let saved = started.elapsed();
    let sink = Sink {
        memory: Mutex::new(vec![0; memory_size as usize]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    let started = Instant::now();
    second.bring_memory(&layer, &sink).expect("bring");
    let brought = started.elapsed();
    let total = memory_size - 36 * MIB;
    assert!(
        !limited.passed.load(Ordering::Relaxed),
        "the run passed its limit on the pool"
    );
    println!(
        "memory: {} MiB saved in {saved:?} ({:.0} MiB/s), brought in {brought:?} ({:.0} MiB/s)",
        total / MIB,
        (total / MIB) as f64 / saved.as_secs_f64(),
        (total / MIB) as f64 / brought.as_secs_f64()
    );
    let held = sink.memory.lock().expect("sink");
    for run in &pages {
        let range = run.from.0 as usize..(run.from.0 + run.size.0) as usize;
        assert!(held[range.clone()] == memory[range]);
    }
    drop(held);
    first.stop();
    second.stop();
    drop((first, second));
    std::fs::remove_dir_all(&local).expect("the local directory removed");
    println!(
        "on the pool: done, {} MiB moved in {:?}",
        limited.moved.load(Ordering::Relaxed) / MIB,
        limited
            .first
            .get()
            .map(Instant::elapsed)
            .unwrap_or_default()
    );
}

fn word(seed: u64, index: u64) -> u64 {
    let mut value = seed ^ index.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn fill(seed: u64, from: u64, into: &mut [u8]) {
    for (index, bytes) in into.chunks_mut(8).enumerate() {
        let value = word(seed, from / 8 + index as u64).to_le_bytes();
        bytes.copy_from_slice(&value[..bytes.len()]);
    }
}

struct Made {
    seed: u64,
    pages: Vec<Pages>,
}

impl PageSource for Made {
    fn pages(&self) -> Vec<Pages> {
        self.pages.clone()
    }

    fn read(&self, from: u64, into: &mut [u8]) -> std::io::Result<()> {
        fill(self.seed, from, into);
        Ok(())
    }
}

struct Nowhere;

impl PageSink for Nowhere {
    fn write(&self, _: u64, data: &[u8]) -> std::io::Result<()> {
        std::hint::black_box(data);
        Ok(())
    }

    fn finish(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn every(extent: u64, run: u64, stride: u64) -> Vec<Pages> {
    (0..extent / stride)
        .map(|index| Pages {
            from: Bytes(index * stride),
            size: Bytes(run),
        })
        .collect()
}

fn rate(bytes: u64, took: Duration) -> String {
    format!("{:.2} GB/s", bytes as f64 / took.as_secs_f64() / 1e9)
}

#[test]
#[ignore = "needs the pool and the host module: run by worker/storage/try/bring-on-worker"]
fn bring_on_the_pool() {
    let host_id = std::env::var("VIRTAX_ENGINE_HOST_ID").expect("VIRTAX_ENGINE_HOST_ID");
    let local = std::path::PathBuf::from(
        std::env::var("VIRTAX_ENGINE_LOCAL")
            .unwrap_or_else(|_| "/var/tmp/virtax-engine".to_owned()),
    );
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("a clock")
        .as_secs();
    let gib = 1u64 << 30;
    let connections = std::env::var("VIRTAX_ENGINE_CONNECTIONS")
        .ok()
        .and_then(|count| count.parse().ok())
        .unwrap_or(8);
    let volume = virtax_pool::PoolVolume::connect(&virtax_pool::Config {
        target: virtax_pool::Target {
            paths: (180..196)
                .map(|last| std::net::SocketAddr::from(([10, 248, 213, last], 4420)))
                .collect(),
            subsystem: "nqn.2024-08.com.vastdata:67d8742a-30d3-5c08-80df-405e43fae9a3:storage-test-32715:storage-test-32715-block".to_owned(),
            host_nqn: "nqn.2014-08.sh.latitude:id:sv-ogXka9ZxM0JdB".to_owned(),
            host_id: uuid(&host_id),
        },
        nguid: uuid("91cfa70d-b9f2-45d5-8c87-26d8c80e4e54"),
        connections,
        timeout: Duration::from_secs(10),
    })
    .expect("storage-2");
    let limited = Arc::new(Limited {
        pool: volume.clone(),
        over_the_limit: std::env::var("VIRTAX_ENGINE_OVER_THE_LIMIT")
            .is_ok_and(|over| over == "yes"),
        moved: AtomicU64::new(0),
        first: std::sync::OnceLock::new(),
        passed: AtomicBool::new(false),
    });
    let pool: Arc<dyn PoolIo> = Arc::clone(&limited) as Arc<dyn PoolIo>;
    let record = Record::range("storage-2", 64 * gib, 192 * gib, 64 * MIB);
    let worker = |node: &str| {
        Engine::new(EngineConfig {
            node: NodeName::from(node),
            local: local.join(node),
            pools: HashMap::from([(PoolName::from("storage-2"), Arc::clone(&pool))]),
            chunk: 16 * MIB,
            segment: 64 * MIB,
            cluster: record.view(node),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let extent = 2 * gib;
    let chain = [
        ("base", every(extent, MIB, MIB + 256 * 1024)),
        ("one", every(extent, 64 * 1024, 320 * 1024)),
        ("two", every(extent, 16 * 1024, 128 * 1024)),
        ("three", every(extent, 4096, 64 * 1024)),
    ];
    let layers: Vec<(MemoryLayerName, Made, u64)> = chain
        .iter()
        .enumerate()
        .map(|(index, (what, pages))| {
            let name =
                MemoryLayerName::try_from(format!("try-{run}-{what}").as_str()).expect("a name");
            let bytes = pages.iter().map(|run| run.size.0).sum();
            let made = Made {
                seed: run + index as u64,
                pages: pages.clone(),
            };
            (name, made, bytes)
        })
        .collect();
    let total: u64 = layers.iter().map(|layer| layer.2).sum();
    for (name, made, bytes) in &layers {
        println!(
            "layer {name}: {} runs, {} MiB",
            made.pages.len(),
            bytes / MIB
        );
    }
    let saver = worker("saver");
    let started = Instant::now();
    thread::scope(|scope| {
        for (name, made, _) in &layers {
            let saver = &saver;
            scope.spawn(move || saver.save_memory(name, made).expect("save"));
        }
    });
    println!(
        "save: {} MiB of 4 layers at once in {:?}: {}",
        total / MIB,
        started.elapsed(),
        rate(total, started.elapsed())
    );
    let bringer = worker("bringer");
    let control = virtax_host_module::Control::open().expect("the module's control device");
    let module = virtax_storage::memory::module();
    let into_module = |suffix: &str| -> Duration {
        let names: Vec<MemoryLayerName> = layers
            .iter()
            .map(|(name, _, _)| {
                let received =
                    MemoryLayerName::try_from(format!("{name}{suffix}").as_str()).expect("a name");
                control
                    .receive(&received, Bytes(extent))
                    .expect("receive")
                    .expect("a new layer");
                received
            })
            .collect();
        let started = Instant::now();
        thread::scope(|scope| {
            for ((name, _, _), received) in layers.iter().zip(&names) {
                let (bringer, module) = (&bringer, &module);
                scope.spawn(move || {
                    let sink = module.incoming(received).expect("incoming");
                    bringer.bring_memory(name, sink.as_ref()).expect("bring");
                });
            }
        });
        let took = started.elapsed();
        let storage = virtax_host_module::Storage::open().expect("the module's storage device");
        for ((_, made, _), received) in layers.iter().zip(&names) {
            let outgoing = storage
                .outgoing(received)
                .expect("outgoing")
                .expect("a layer");
            let mut seed = made.seed;
            for _ in 0..32 {
                seed = next(seed);
                let run = made.pages[(seed >> 20) as usize % made.pages.len()];
                let mut held = vec![0; run.size.0.min(256 * 1024) as usize];
                outgoing.read(run.from.0, &mut held).expect("a read out");
                let mut expected = vec![0; held.len()];
                fill(made.seed, run.from.0, &mut expected);
                assert!(held == expected, "{received} differs at {}", run.from.0);
            }
        }
        for received in &names {
            control
                .forget(received)
                .expect("forget")
                .expect("forgotten");
        }
        took
    };
    let took = into_module("-a");
    println!(
        "bring: 4 layers into the module, {} MiB in {took:?}: {}",
        total / MIB,
        rate(total, took)
    );
    let started = Instant::now();
    thread::scope(|scope| {
        for (name, _, _) in &layers {
            let bringer = &bringer;
            scope.spawn(move || bringer.bring_memory(name, &Nowhere).expect("bring"));
        }
    });
    let took = started.elapsed();
    println!(
        "bring: 4 layers into nothing (no copy), {} MiB in {took:?}: {}",
        total / MIB,
        rate(total, took)
    );
    for (name, _, bytes) in &layers {
        let started = Instant::now();
        bringer.bring_memory(name, &Nowhere).expect("bring");
        let took = started.elapsed();
        println!(
            "bring: {name} alone into nothing, {} MiB in {took:?}: {}",
            bytes / MIB,
            rate(*bytes, took)
        );
    }
    let segments: Vec<(u64, u64)> = {
        let state = record.state.lock().expect("record");
        state
            .segments
            .iter()
            .filter(|segment| matches!(segment.layer(), Some(AnyLayer::Memory(_))))
            .map(|segment| (segment.at + 4096, 64 * MIB - 4096))
            .collect()
    };
    let read_bytes: u64 = segments.iter().map(|(_, len)| len).sum();
    let started = Instant::now();
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut commands = segments.iter().flat_map(|&(at, len)| {
        (0..len)
            .step_by(MIB as usize)
            .map(move |offset| (at + offset, (len - offset).min(MIB)))
    });
    let mut in_flight = 0;
    loop {
        while in_flight < 1024 {
            let Some((at, len)) = commands.next() else {
                break;
            };
            let sender = sender.clone();
            volume.read_then(at, len as usize, move |read| {
                let _ = sender.send(read.map(|data| data.len()));
            });
            in_flight += 1;
        }
        if in_flight == 0 {
            break;
        }
        receiver.recv().expect("a read").expect("read");
        in_flight -= 1;
    }
    let took = started.elapsed();
    println!(
        "pool: the layers' {} segments read whole with virtax-pool, 1024 MiB in flight, {} MiB in {took:?}: {}",
        segments.len(),
        read_bytes / MIB,
        rate(read_bytes, took)
    );
    for writers in [1usize, 8] {
        let names: Vec<MemoryLayerName> = layers
            .iter()
            .map(|(name, _, _)| {
                let received = MemoryLayerName::try_from(format!("{name}-w{writers}").as_str())
                    .expect("a name");
                control
                    .receive(&received, Bytes(extent))
                    .expect("receive")
                    .expect("a new layer");
                received
            })
            .collect();
        let piece = vec![0x5au8; MIB as usize];
        let sinks: Vec<Box<dyn PageSink>> = names
            .iter()
            .map(|received| module.incoming(received).expect("incoming"))
            .collect();
        let started = Instant::now();
        thread::scope(|scope| {
            for ((_, made, _), sink) in layers.iter().zip(&sinks) {
                let next_run = Arc::new(AtomicU64::new(0));
                for _ in 0..writers {
                    let (sink, next_run, piece, made) =
                        (sink.as_ref(), Arc::clone(&next_run), &piece, made);
                    scope.spawn(move || {
                        loop {
                            let index = next_run.fetch_add(64, Ordering::Relaxed) as usize;
                            if index >= made.pages.len() {
                                return;
                            }
                            for run in &made.pages[index..(index + 64).min(made.pages.len())] {
                                let mut done = 0;
                                while done < run.size.0 {
                                    let len = (run.size.0 - done).min(MIB);
                                    sink.write(run.from.0 + done, &piece[..len as usize])
                                        .expect("a write");
                                    done += len;
                                }
                            }
                        }
                    });
                }
            }
        });
        let took = started.elapsed();
        println!(
            "copy: the same pages written into the module alone, {writers} writer(s) a layer, {} MiB in {took:?}: {}",
            total / MIB,
            rate(total, took)
        );
        drop(sinks);
        for received in &names {
            control
                .forget(received)
                .expect("forget")
                .expect("forgotten");
        }
    }
    let took = into_module("-b");
    println!(
        "bring: 4 layers into the module again, {} MiB in {took:?}: {}",
        total / MIB,
        rate(total, took)
    );
    assert!(
        !limited.passed.load(Ordering::Relaxed),
        "the run passed its limit on the pool"
    );
    saver.stop();
    bringer.stop();
    drop((saver, bringer));
    std::fs::remove_dir_all(&local).expect("the local directory removed");
    println!(
        "bring on the pool: done, {} MiB moved",
        limited.moved.load(Ordering::Relaxed) / MIB
    );
}

#[test]
fn the_layers_kept_here_are_listed_and_forgotten_unless_a_warm_volume_uses_them() {
    let place = Place::small();
    let size = 16 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    place
        .record
        .put("w", size, &[], Some("w-0"), Some("worker-0"));
    let memory = MemoryLayerName::try_from("m-1").expect("a name");
    {
        let engine = place.worker("worker-0");
        assert_eq!(engine.local_layers().expect("the local layers"), vec![]);
        for volume in ["v", "w"] {
            let disk = engine.warm(&VolumeName::from(volume)).expect("warm");
            disk.write(0, &pattern(3, 8192)).expect("a write");
            disk.flush().expect("a flush");
        }
        let failing = Source {
            pages: vec![Pages {
                from: Bytes(0),
                size: Bytes(8 * MIB),
            }],
            memory: vec![0; 8 * MIB as usize],
            fail_after: Some(0),
            reads: AtomicU64::new(0),
        };
        assert!(engine.save_memory(&memory, &failing).is_err());
        settle(&engine);
        engine.stop();
    }
    let engine = place.worker("worker-0");
    let (v, w) = (LayerName::from("v-0"), LayerName::from("w-0"));
    let all = vec![
        LocalLayer::Disk(v.clone()),
        LocalLayer::Disk(w.clone()),
        LocalLayer::Memory(memory.clone()),
    ];
    assert_eq!(engine.local_layers().expect("the local layers"), all);

    engine.warm(&VolumeName::from("v")).expect("warm");
    assert_eq!(
        engine.forget(&all).expect("forget"),
        vec![Refused {
            layer: LocalLayer::Disk(v.clone()),
            by: InUse::Served,
        }]
    );
    let local = place.dir.path().join("worker-0");
    assert!(local.join("layers/v-0").exists());
    assert!(!local.join("layers/w-0").exists());
    assert!(!local.join("memory/m-1").exists());
    assert_eq!(
        engine.local_layers().expect("the local layers"),
        vec![LocalLayer::Disk(v)]
    );
    assert_eq!(
        engine.forget(&all[1..]).expect("forget what is gone"),
        vec![]
    );
}

#[test]
fn a_pool_volume_made_larger_while_in_use_takes_segments_in_its_new_room() {
    let place = Place::small();
    let path = place.dir.path().join("growing");
    let pool = Arc::new(FilePool::create(&path, 8 * MIB, 512).expect("a small pool"));
    assert_eq!(pool.size(), 8 * MIB);
    place.record.put("v", 64 * MIB, &[], Some("v-0"), None);
    let engine = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("the pool's file")
        .set_len(512 * MIB)
        .expect("made larger");
    assert_eq!(pool.size(), 8 * MIB, "not known until it is read again");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(64 * MIB);
    scribble(&mut model, &disk, 7, 600);
    disk.flush().expect("a flush");
    settle(&engine);
    assert_eq!(
        pool.size(),
        512 * MIB,
        "read again once a segment lay past it"
    );
    model.check(&disk);

    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("the pool's file")
        .set_len(256 * MIB)
        .expect("made smaller");
    assert_eq!(
        pool.refresh().expect("read again"),
        512 * MIB,
        "never smaller"
    );
}

struct Counted {
    pool: Arc<FilePool>,
    refreshed: std::sync::atomic::AtomicUsize,
}

impl PoolIo for Counted {
    fn size(&self) -> u64 {
        self.pool.size()
    }

    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.refreshed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.pool.refresh()
    }

    fn block(&self) -> u32 {
        self.pool.block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.pool.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.pool.write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.pool.read_then(at, len, done);
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.pool.write_then(at, data, done);
    }
}

#[test]
fn a_place_past_a_pool_volume_that_did_not_grow_asks_its_size_once_however_often_it_is_tried() {
    let place = Place::small();
    let counted = Arc::new(Counted {
        pool: Arc::new(
            FilePool::create(&place.dir.path().join("short"), 8 * MIB, 512).expect("a small pool"),
        ),
        refreshed: std::sync::atomic::AtomicUsize::new(0),
    });
    place.record.put("v", 64 * MIB, &[], Some("v-0"), None);
    let engine = place.worker_on("worker-0", Arc::clone(&counted) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(64 * MIB);
    scribble(&mut model, &disk, 11, 600);
    disk.flush().expect("a flush");
    assert!(
        !engine.settle(Duration::from_secs(3)),
        "the pushes cannot all reach a pool that is too short"
    );
    assert_eq!(
        counted.refreshed.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the size is asked once, not on every try"
    );
    model.check(&disk);
}

#[test]
fn a_worker_s_disk_counts_what_is_not_in_the_pool_yet_and_what_is_kept_only_to_be_read_fast() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let pool =
        Arc::new(FilePool::create(&dir.path().join("pool"), 512 * MIB, 512).expect("a pool"));
    let record = Record::range("pool-a", 0, 512 * MIB, 4 * MIB);
    record.put("v", 16 * MIB, &[], Some("v-0"), None);
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: dir.path().join("worker-0"),
        pools: HashMap::from([(
            PoolName::from("pool-a"),
            Arc::clone(&pool) as Arc<dyn PoolIo>,
        )]),
        chunk: 2 * MIB,
        segment: 4 * MIB,
        cluster: record.view("worker-0"),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    let empty = engine.disk_usage();
    assert!(
        empty.size > 0 && empty.used > 0 && empty.used <= empty.size,
        "{empty:?}"
    );
    assert_eq!(empty.unpushed, 0, "{empty:?}");

    let mut model = Model::new(16 * MIB);
    // The pool answers late: what is written waits on this worker's disk.
    pool.set_delay(Duration::from_secs(1));
    scribble(&mut model, &disk, 71, 100);
    disk.flush().expect("a flush");
    let written = engine.disk_usage();
    assert!(
        written.unpushed >= 4 * MIB,
        "what was written and is not in the pool yet is unpushed: {written:?}"
    );

    pool.set_delay(Duration::ZERO);
    let pushed = usage_once_pushed(&engine);
    assert_eq!(pushed.unpushed, 0, "{pushed:?}");
    let reached: u64 = stats(&engine, "v-0").live.values().sum();
    assert!(
        reached > 0 && pushed.cached * 4 >= reached * 3,
        "once in the pool what the volume reads is kept only to be read fast, though what was written over may be given back: {written:?} then {pushed:?}, {reached} bytes reached"
    );

    engine.drop_volume(&volume).expect("drop");
    let gone = engine.disk_usage();
    assert_eq!(gone.unpushed, 0, "{gone:?}");
    assert!(
        gone.cached + 4 * MIB <= pushed.cached,
        "a volume given up leaves nothing to keep: {pushed:?} then {gone:?}"
    );
}

/// The engine's use of its disk once nothing waits to be pushed. The cleaner
/// may append what it moves right after the engine settled, so a reading
/// that finds some of that unpushed is taken again after settling again.
fn usage_once_pushed(engine: &Engine) -> virtax_storage::engine::DiskUsage {
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        settle(engine);
        let usage = engine.disk_usage();
        if usage.unpushed == 0 || Instant::now() >= until {
            return usage;
        }
    }
}

fn on_disk(path: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => std::fs::read_dir(path)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| on_disk(&entry.path()))
                    .sum()
            })
            .unwrap_or(0),
        Ok(metadata) => metadata.blocks() * 512,
        Err(_) => 0,
    }
}

#[test]
fn local_copies_of_what_is_in_the_pool_are_dropped_while_reads_go_on_and_read_back_from_the_pool() {
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(size);
    scribble(&mut model, &disk, 81, 200);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place.record.put("v", size, &["v-0"], Some("v-1"), None);
    scribble(&mut model, &disk, 82, 200);
    disk.flush().expect("a flush");
    settle(&engine);
    let layers = place.dir.path().join("worker-0").join("layers");
    let before = on_disk(&layers);
    let total = 64 << 30;
    engine.room_seen(3 << 29, 0, total);

    let stop = AtomicBool::new(false);
    let freed = thread::scope(|scope| {
        let readers: Vec<_> = (0..3)
            .map(|_| {
                scope.spawn(|| {
                    let mut rounds = 0;
                    while !stop.load(Ordering::Acquire) || rounds == 0 {
                        model.check(&disk);
                        rounds += 1;
                    }
                })
            })
            .collect();
        let freed = engine.make_room(u64::MAX);
        stop.store(true, Ordering::Release);
        for reader in readers {
            reader.join().expect("every read in flight reads right");
        }
        freed
    });
    let after = on_disk(&layers);
    engine.room_seen(total, 0, total);
    assert!(freed > 0, "something was dropped");
    assert!(
        after + freed / 2 <= before,
        "the local copies are gone from the disk: {before} bytes before, {after} after, {freed} said freed"
    );
    model.check(&disk);
    settle(&engine);
    model.check(&disk);
    scribble(&mut model, &disk, 83, 50);
    disk.flush().expect("a flush");
    settle(&engine);
    model.check(&disk);

    place
        .record
        .put("v", size, &["v-0", "v-1"], None, Some("worker-1"));
    drop(disk);
    engine.drop_volume(&volume).expect("drop");
    let other = place.worker("worker-1");
    let read = other.warm(&volume).expect("warm on another worker");
    model.check(&read);
    drop(read);
    other.stop();
    drop(other);
    let theirs = place.dir.path().join("worker-1").join("layers");
    let cached = on_disk(&theirs);
    assert!(cached > 0, "what another worker read is kept there");
    let again = place.worker("worker-1");
    let freed = again.make_room(u64::MAX);
    assert!(
        freed > 0 && on_disk(&theirs) < cached,
        "layers nothing uses are dropped whole"
    );
    model.check(&again.warm(&volume).expect("warm again from the pool"));
}

#[test]
fn a_disk_short_of_room_has_its_cache_dropped_and_what_reads_fetch_is_not_kept_until_there_is_room()
{
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(size);
    scribble(&mut model, &disk, 91, 200);
    disk.flush().expect("a flush");
    drop(disk);
    engine.drop_volume(&volume).expect("drop");
    let frozen = place
        .record
        .told()
        .iter()
        .find_map(|told| match told {
            Told::Frozen { live, .. } => Some(live.clone()),
            _ => None,
        })
        .expect("the written layer is frozen when the volume is dropped");
    place
        .record
        .put("v", size, &["v-0"], Some(frozen.as_str()), Some("worker-1"));

    let other = place.worker("worker-1");
    let theirs = place.dir.path().join("worker-1").join("layers");
    let read = other.warm(&volume).expect("warm on another worker");
    model.check(&read);
    let cached = on_disk(&theirs);
    assert!(cached >= 4 * MIB, "what was read is kept: {cached}");

    let total = 1 << 40;
    other.room_seen(0, 0, total);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while on_disk(&theirs) * 2 > cached {
        assert!(std::time::Instant::now() < deadline, "room is made");
        thread::sleep(Duration::from_millis(20));
    }
    let short = on_disk(&theirs);
    for _ in 0..3 {
        model.check(&read);
    }
    assert!(
        on_disk(&theirs) <= short + MIB,
        "while the disk is short what reads fetch is not kept: {short} then {}",
        on_disk(&theirs)
    );

    other.room_seen(total, 0, total);
    model.check(&read);
    other.settle(Duration::from_secs(1));
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while on_disk(&theirs) < cached / 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "with room again what is read is kept"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_live_layer_whose_local_copies_are_dropped_while_reads_go_on_reads_back_whole_after_a_restart()
{
    let place = Place::small();
    let size = 64 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        for round in 0..6 {
            scribble(&mut model, &disk, 90 + round, 300);
            disk.flush().expect("a flush");
            settle(&engine);
            let stop = AtomicBool::new(false);
            thread::scope(|scope| {
                let readers: Vec<_> = (0..3)
                    .map(|reader| {
                        let (stop, model, disk) = (&stop, &model, &disk);
                        scope.spawn(move || {
                            let mut seed = reader + 7;
                            let mut rounds = 0;
                            while !stop.load(Ordering::Acquire) || rounds < 20 {
                                seed = next(seed);
                                let at = (seed >> 11) % (size / MIB) * MIB;
                                let mut read = vec![0; MIB as usize];
                                disk.read(at, &mut read).expect("a read");
                                assert!(
                                    read[..] == model.bytes[at as usize..(at + MIB) as usize],
                                    "a read while local copies are dropped differs at {at}"
                                );
                                rounds += 1;
                            }
                        })
                    })
                    .collect();
                for _ in 0..4 {
                    engine.make_room(8 * MIB);
                    thread::sleep(Duration::from_millis(2));
                }
                stop.store(true, Ordering::Release);
                for reader in readers {
                    reader.join().expect("every read in flight reads right");
                }
            });
        }
        model.check(&disk);
        engine.stop();
    }
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm after a restart");
    model.check(&disk);
}

#[path = "engine/stress.rs"]
mod stress;

#[path = "engine/priority.rs"]
mod priority;

#[path = "engine/grouped.rs"]
mod grouped;

#[path = "engine/starved.rs"]
mod starved;

#[path = "engine/shared_layer.rs"]
mod shared_layer;

#[path = "engine/follow.rs"]
mod follow;

#[path = "engine/warm_ahead.rs"]
mod warm_ahead;

#[path = "engine/short_pool.rs"]
mod short_pool;

struct LosingGivenBack {
    inner: Arc<View>,
    losing: Arc<AtomicBool>,
    lost: Arc<AtomicU64>,
}

impl Cluster for LosingGivenBack {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }

    fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        self.inner.lend(layer, count, returns)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn tell(&self, told: Told) {
        if matches!(told, Told::GivenBack { .. }) && self.losing.load(Ordering::Acquire) {
            self.lost.fetch_add(1, Ordering::AcqRel);
            return;
        }
        self.inner.tell(told);
    }
}

#[test]
fn a_segment_given_back_whose_tell_was_lost_is_given_back_again_after_a_restart() {
    let place = Place::new(2048 * MIB, 4 * MIB, 2 * MIB);
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let losing = Arc::new(AtomicBool::new(true));
    let lost = Arc::new(AtomicU64::new(0));
    let engine_with = |losing: &Arc<AtomicBool>| {
        Engine::new(EngineConfig {
            node: NodeName::from("worker-0"),
            local: place.dir.path().join("worker-0"),
            pools: HashMap::from([(
                PoolName::from("pool-a"),
                Arc::clone(&place.pool) as Arc<dyn PoolIo>,
            )]),
            chunk: place.chunk,
            segment: place.segment,
            cluster: Arc::new(LosingGivenBack {
                inner: place.record.view("worker-0"),
                losing: Arc::clone(losing),
                lost: Arc::clone(&lost),
            }),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let mut model = Model::new(size);
    let held_before = {
        let engine = engine_with(&losing);
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        for round in 0..240u64 {
            model.write(&disk, (round % 4) * MIB, &pattern(round + 1, MIB as usize));
            if round % 50 == 49 {
                disk.flush().expect("a flush");
                settle(&engine);
            }
        }
        disk.flush().expect("a flush");
        settle(&engine);
        assert!(
            lost.load(Ordering::Acquire) > 0,
            "segments were given back and their tells lost"
        );
        engine.stop();
        held(&place.record, "v-0")
    };
    losing.store(false, Ordering::Release);
    let engine = engine_with(&losing);
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    model.check(&disk);
    for round in 0..120u64 {
        model.write(
            &disk,
            8 * MIB + (round % 2) * MIB,
            &pattern(round + 900, MIB as usize),
        );
        if round % 30 == 29 {
            disk.flush().expect("a flush");
            settle(&engine);
        }
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let found = stats(&engine, "v-0");
    let reached: u64 = found.live.values().sum();
    let in_the_pool = held(&place.record, "v-0") as u64 * 4 * MIB;
    assert!(
        in_the_pool <= reached / 100 * LOG_BOUND_PERCENT + 16 * 4 * MIB,
        "the pool holds {} MiB of the log after the restart (it held {} MiB before) for {} MiB the map reaches",
        in_the_pool / MIB,
        held_before as u64 * 4,
        reached / MIB
    );
    model.check(&disk);
}

#[path = "engine/bound.rs"]
mod bound;
struct CrashingAtFrozen {
    inner: Arc<View>,
    armed: Arc<AtomicBool>,
    crashed: Arc<AtomicBool>,
    record: Record,
    node: NodeName,
}

impl Cluster for CrashingAtFrozen {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn tell(&self, told: Told) {
        if matches!(told, Told::Frozen { .. }) && self.armed.swap(false, Ordering::AcqRel) {
            self.crashed.store(true, Ordering::Release);
        }
        if self.crashed.load(Ordering::Acquire) {
            return;
        }
        {
            let mut state = self.record.state.lock().expect("record");
            match &told {
                Told::Frozen { volume, live } => {
                    if let Some(found) = state.volumes.get_mut(volume)
                        && let Some(top) = found.chain.live.clone()
                        && top != *live
                    {
                        found.chain.frozen.push(top);
                        found.chain.live = Some(live.clone());
                    }
                }
                Told::Dropped(volume) => {
                    if let Some(found) = state.volumes.get_mut(volume)
                        && found.open.as_ref() == Some(&self.node)
                    {
                        found.open = None;
                    }
                }
                _ => {}
            }
        }
        self.inner.tell(told);
    }
}

#[test]
fn a_live_layer_frozen_by_a_drop_whose_frozen_tell_was_lost_is_never_written_live_again_and_the_dropping_worker_tells_it_again()
 {
    let place = Place::small();
    let size = 32 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let armed = Arc::new(AtomicBool::new(false));
    let crashed = Arc::new(AtomicBool::new(false));
    let engine_on = |node: &str| {
        Engine::new(EngineConfig {
            node: NodeName::from(node),
            local: place.dir.path().join(node),
            pools: HashMap::from([(
                PoolName::from("pool-a"),
                Arc::clone(&place.pool) as Arc<dyn PoolIo>,
            )]),
            chunk: place.chunk,
            segment: place.segment,
            cluster: Arc::new(CrashingAtFrozen {
                inner: place.record.view(node),
                armed: Arc::clone(&armed),
                crashed: Arc::clone(&crashed),
                record: place.record.clone(),
                node: NodeName::from(node),
            }),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let mut model = Model::new(size);
    {
        let engine = engine_on("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        scribble(&mut model, &disk, 140, 300);
        disk.flush().expect("a flush");
        armed.store(true, Ordering::Release);
        drop(disk);
        engine
            .drop_volume(&volume)
            .expect("the drop goes on though nothing it tells arrives");
        engine.stop();
    }
    assert!(crashed.load(Ordering::Acquire), "the drop told Frozen");
    crashed.store(false, Ordering::Release);
    let record = |place: &Place| {
        place
            .record
            .state
            .lock()
            .expect("record")
            .volumes
            .get(&volume)
            .cloned()
            .expect("the volume")
    };
    assert_eq!(
        record(&place).chain.live,
        Some(LayerName::from("v-0")),
        "the cluster did not hear that the live layer was frozen"
    );
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = engine_on("worker-1");
    match other.warm(&volume) {
        Err(error @ EngineError::FrozenInPool { .. }) => {
            let said = error.to_string();
            assert!(
                said.contains("v-0") && said.contains("worker-0"),
                "the refusal names the layer and the worker that froze it: {said}"
            );
        }
        Err(error) => panic!("the warm is refused for another reason: {error}"),
        Ok(_) => panic!("a layer whole in the pool is opened live on another worker"),
    }
    let again = engine_on("worker-0");
    again
        .drop_volume(&volume)
        .expect("the dropping worker, back, tells what the cluster missed");
    again.stop();
    let after = record(&place);
    assert_eq!(after.chain.frozen, vec![LayerName::from("v-0")]);
    assert_ne!(after.chain.live, Some(LayerName::from("v-0")));
    let disk = other.warm(&volume).expect("the warm tried again goes on");
    model.check(&disk);
    scribble(&mut model, &disk, 141, 100);
    disk.flush().expect("a flush");
    settle(&other);
    model.check(&disk);
    other.stop();
    drop(disk);
    drop(other);
    place.record.put(
        "v",
        size,
        &after
            .chain
            .frozen
            .iter()
            .map(LayerName::as_str)
            .collect::<Vec<_>>(),
        after.chain.live.as_ref().map(LayerName::as_str),
        Some("worker-2"),
    );
    let third = engine_on("worker-2");
    model.check(&third.warm(&volume).expect("warm on a third worker"));
}

#[test]
fn a_volume_whose_frozen_tell_was_lost_warms_again_on_the_worker_that_froze_it_and_says_it_again() {
    let place = Place::small();
    let size = 32 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let armed = Arc::new(AtomicBool::new(false));
    let crashed = Arc::new(AtomicBool::new(false));
    let engine = || {
        Engine::new(EngineConfig {
            node: NodeName::from("worker-0"),
            local: place.dir.path().join("worker-0"),
            pools: HashMap::from([(
                PoolName::from("pool-a"),
                Arc::clone(&place.pool) as Arc<dyn PoolIo>,
            )]),
            chunk: place.chunk,
            segment: place.segment,
            cluster: Arc::new(CrashingAtFrozen {
                inner: place.record.view("worker-0"),
                armed: Arc::clone(&armed),
                crashed: Arc::clone(&crashed),
                record: place.record.clone(),
                node: NodeName::from("worker-0"),
            }),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let mut model = Model::new(size);
    {
        let first = engine();
        let disk = first.warm(&volume).expect("warm");
        scribble(&mut model, &disk, 142, 300);
        disk.flush().expect("a flush");
        armed.store(true, Ordering::Release);
        drop(disk);
        first.drop_volume(&volume).expect("the drop");
        first.stop();
    }
    crashed.store(false, Ordering::Release);
    let again = engine();
    let disk = again
        .warm(&volume)
        .expect("the worker that froze the layer warms the volume again");
    model.check(&disk);
    let chain = place
        .record
        .state
        .lock()
        .expect("record")
        .volumes
        .get(&volume)
        .expect("the volume")
        .chain
        .clone();
    assert_eq!(
        chain.frozen,
        vec![LayerName::from("v-0")],
        "Frozen is told again"
    );
    scribble(&mut model, &disk, 143, 100);
    disk.flush().expect("a flush");
    settle(&again);
    model.check(&disk);
}

struct HeaderCrash {
    pool: Arc<FilePool>,
    segment: u64,
    armed: Arc<AtomicBool>,
    crashed: Arc<AtomicBool>,
}

impl PoolIo for HeaderCrash {
    fn size(&self) -> u64 {
        self.pool.size()
    }

    fn block(&self) -> u32 {
        self.pool.block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.pool.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if at.is_multiple_of(self.segment) && self.armed.swap(false, Ordering::AcqRel) {
            self.crashed.store(true, Ordering::Release);
        }
        match self.crashed.load(Ordering::Acquire) {
            true => Err(PoolFailure("the worker crashed".to_owned())),
            false => self.pool.write(at, data),
        }
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        match self.crashed.load(Ordering::Acquire) {
            true => Err(PoolFailure("the worker crashed".to_owned())),
            false => self.pool.flush(),
        }
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.pool.read_then(at, len, done);
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        match self.crashed.load(Ordering::Acquire) {
            true => done(Err(PoolFailure("the worker crashed".to_owned()))),
            false => self.pool.write_then(at, data, done),
        }
    }
}

struct SilentAfterCrash {
    inner: Arc<View>,
    crashed: Arc<AtomicBool>,
}

impl Cluster for SilentAfterCrash {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn tell(&self, told: Told) {
        if !self.crashed.load(Ordering::Acquire) {
            self.inner.tell(told);
        }
    }
}

#[test]
fn a_place_granted_to_a_layer_whose_header_was_never_written_is_given_back_and_never_sealed_for_it()
{
    let place = Place::small();
    let size = 16 * MIB;
    let image = place.dir.path().join("old.img");
    std::fs::write(&image, pattern(5, (96 * MIB) as usize)).expect("an image");
    place
        .worker("worker-9")
        .import(&LayerName::from("old"), &image)
        .expect("an old layer fills places with its headers");
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            segment.usage = Use::Free;
        }
    }
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let armed = Arc::new(AtomicBool::new(false));
    let crashed = Arc::new(AtomicBool::new(false));
    let engine_on = |node: &str| {
        Engine::new(EngineConfig {
            node: NodeName::from(node),
            local: place.dir.path().join(node),
            pools: HashMap::from([(
                PoolName::from("pool-a"),
                Arc::new(HeaderCrash {
                    pool: Arc::clone(&place.pool),
                    segment: place.segment,
                    armed: Arc::clone(&armed),
                    crashed: Arc::clone(&crashed),
                }) as Arc<dyn PoolIo>,
            )]),
            chunk: place.chunk,
            segment: place.segment,
            cluster: Arc::new(SilentAfterCrash {
                inner: place.record.view(node),
                crashed: Arc::clone(&crashed),
            }),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let mut model = Model::new(size);
    {
        let engine = engine_on("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        scribble(&mut model, &disk, 15, 100);
        disk.flush().expect("a flush");
        settle(&engine);
        armed.store(true, Ordering::Release);
        scribble(&mut model, &disk, 16, 100);
        disk.flush().expect("a flush");
        let started = Instant::now();
        while !crashed.load(Ordering::Acquire) && started.elapsed() < Duration::from_secs(10) {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            crashed.load(Ordering::Acquire),
            "a header write met the crash"
        );
        drop(disk);
        engine.stop();
    }
    crashed.store(false, Ordering::Release);
    let engine = engine_on("worker-0");
    let disk = engine.warm(&volume).expect("warm after the crash");
    model.check(&disk);
    let at_freeze = Model {
        bytes: model.bytes.clone(),
    };
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    settle(&engine);
    assert!(place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))));
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    at_freeze.check(
        &other
            .warm(&VolumeName::from("copy"))
            .expect("the frozen layer reads on another worker"),
    );
}

fn old_headers_everywhere(place: &Place) {
    let image = place.dir.path().join("old.img");
    std::fs::write(&image, pattern(5, (96 * MIB) as usize)).expect("an image");
    place
        .worker("worker-9")
        .import(&LayerName::from("old"), &image)
        .expect("an old layer fills places with its headers");
    let mut state = place.record.state.lock().expect("record");
    for segment in &mut state.segments {
        segment.usage = Use::Free;
    }
}

fn crashing_engine(
    place: &Place,
    node: &str,
    armed: &Arc<AtomicBool>,
    crashed: &Arc<AtomicBool>,
) -> Arc<Engine> {
    Engine::new(EngineConfig {
        node: NodeName::from(node),
        local: place.dir.path().join(node),
        pools: HashMap::from([(
            PoolName::from("pool-a"),
            Arc::new(HeaderCrash {
                pool: Arc::clone(&place.pool),
                segment: place.segment,
                armed: Arc::clone(armed),
                crashed: Arc::clone(crashed),
            }) as Arc<dyn PoolIo>,
        )]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::new(SilentAfterCrash {
            inner: place.record.view(node),
            crashed: Arc::clone(crashed),
        }),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine")
}

fn held_unsealed(place: &Place, layer: &AnyLayer) -> usize {
    let state = place.record.state.lock().expect("record");
    state
        .segments
        .iter()
        .filter(|segment| matches!(&segment.usage, Use::Held { layer: held, .. } if held == layer))
        .count()
}

#[test]
fn a_layer_of_memory_whose_save_crashed_at_a_header_writes_the_place_as_its_own_and_wakes_elsewhere()
 {
    let place = Place::small();
    old_headers_everywhere(&place);
    let size = 40 * MIB;
    let memory = pattern(57, size as usize);
    let pages = vec![Pages {
        from: Bytes(0),
        size: Bytes(size),
    }];
    let layer = MemoryLayerName::try_from("point-crash").expect("a name");
    let any = AnyLayer::Memory(layer.clone());
    let armed = Arc::new(AtomicBool::new(true));
    let crashed = Arc::new(AtomicBool::new(false));
    {
        let engine = crashing_engine(&place, "worker-0", &armed, &crashed);
        let source = Source {
            pages: pages.clone(),
            memory: memory.clone(),
            fail_after: None,
            reads: AtomicU64::new(0),
        };
        assert!(engine.save_memory(&layer, &source).is_err());
        assert!(
            crashed.load(Ordering::Acquire),
            "a header write met the crash"
        );
        engine.stop();
    }
    crashed.store(false, Ordering::Release);
    assert!(
        held_unsealed(&place, &any) > 0,
        "the crash left a place held for the layer"
    );
    let engine = crashing_engine(&place, "worker-0", &armed, &crashed);
    let source = Source {
        pages,
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    engine
        .save_memory(&layer, &source)
        .expect("the save carries on");
    assert!(place.record.whole(&any));
    assert_eq!(
        held_unsealed(&place, &any),
        0,
        "nothing stays held for the layer"
    );
    brought_whole(&place.worker("worker-1"), &layer, &memory);
}

#[test]
fn a_state_whose_keeping_crashed_at_a_header_writes_the_place_as_its_own_and_is_fetched_elsewhere()
{
    let place = Place::small();
    old_headers_everywhere(&place);
    let point = PointId::from("p-crash");
    let any = AnyLayer::State(point.clone());
    let state = pattern(58, 9 * MIB as usize + 77);
    let armed = Arc::new(AtomicBool::new(true));
    let crashed = Arc::new(AtomicBool::new(false));
    {
        let engine = crashing_engine(&place, "worker-0", &armed, &crashed);
        assert!(engine.keep_state(&point, &state).is_err());
        assert!(
            crashed.load(Ordering::Acquire),
            "a header write met the crash"
        );
        engine.stop();
    }
    crashed.store(false, Ordering::Release);
    assert!(
        held_unsealed(&place, &any) > 0,
        "the crash left a place held for the state"
    );
    let engine = crashing_engine(&place, "worker-0", &armed, &crashed);
    engine
        .keep_state(&point, &state)
        .expect("the keeping carries on");
    assert!(
        place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Kept { point: kept, .. } if *kept == point))
    );
    assert_eq!(
        held_unsealed(&place, &any),
        0,
        "nothing stays held for the state"
    );
    assert_eq!(
        place.worker("worker-1").fetch_state(&point).expect("fetch"),
        state
    );
}

fn warm_on(place: &Place, node: &str, size: u64) -> (Arc<Engine>, Arc<Disk>) {
    place.record.put("v", size, &[], Some("v-0"), Some(node));
    let engine = place.worker(node);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    (engine, disk)
}

fn read_frozen_on(place: &Place, node: &str, size: u64) -> Model {
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), Some(node));
    let engine = place.worker(node);
    let disk = engine
        .warm(&VolumeName::from("copy"))
        .expect("warm the frozen layer");
    let mut bytes = vec![0; size as usize];
    disk.read(0, &mut bytes).expect("a read");
    Model { bytes }
}

#[test]
fn a_worker_that_took_a_live_layer_over_never_reads_a_cached_chunk_its_writer_wrote_on_since() {
    let place = Place::small();
    let size = 32 * MIB;
    let mut model = Model::new(size);
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.write(&disk, 0, &pattern(1, 9 * MIB as usize));
        disk.flush().expect("a flush");
        settle(&engine);
        engine.stop();
    }
    {
        let (engine, disk) = warm_on(&place, "worker-1", size);
        let mut whole = vec![0; size as usize];
        disk.read(0, &mut whole)
            .expect("the taking over reads the layer");
        assert!(whole == model.bytes);
        engine.stop();
    }
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.write(&disk, 4 * MIB + 512 * 1024, &pattern(2, 256 * 1024));
        disk.flush().expect("a flush");
        settle(&engine);
        engine
            .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
            .expect("freeze");
        settle(&engine);
        engine.stop();
    }
    let read = read_frozen_on(&place, "worker-1", size);
    assert!(
        read.bytes == model.bytes,
        "the frozen layer read where it was once taken over reads what its writer wrote since"
    );
}

#[test]
fn a_worker_that_took_a_live_layer_over_never_reads_a_cached_chunk_its_writer_pushed_into_since() {
    let place = Place::small();
    let size = 32 * MIB;
    let mut model = Model::new(size);
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.write(&disk, 0, &pattern(3, 9 * MIB as usize));
        disk.flush().expect("a flush");
        settle(&engine);
        place.pool.set_broken(true);
        model.write(&disk, 4 * MIB + 512 * 1024, &pattern(4, 256 * 1024));
        disk.flush().expect("a flush");
        thread::sleep(Duration::from_millis(100));
        engine.stop();
        place.pool.set_broken(false);
    }
    {
        let (engine, disk) = warm_on(&place, "worker-1", size);
        let mut whole = vec![0; size as usize];
        disk.read(0, &mut whole)
            .expect("the taking over reads what the pool has");
        engine.stop();
    }
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.check(&disk);
        settle(&engine);
        engine
            .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
            .expect("freeze");
        settle(&engine);
        engine.stop();
    }
    let read = read_frozen_on(&place, "worker-1", size);
    assert!(
        read.bytes == model.bytes,
        "the frozen layer read where it was once taken over reads the tail its writer pushed later"
    );
}

#[test]
fn a_live_layer_whose_push_mark_was_lost_behind_a_checkpoint_pushes_on_from_that_checkpoint() {
    let place = Place::small();
    let size = 32 * MIB;
    let mut model = Model::new(size);
    let mark = place.dir.path().join("worker-0/layers/v-0/pushed");
    let lost = {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.write(&disk, 0, &pattern(5, 9 * MIB as usize));
        disk.flush().expect("a flush");
        settle(&engine);
        engine.stop();
        std::fs::read(&mark).expect("the push mark")
    };
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        for round in 0..4 {
            model.write(
                &disk,
                round * 6 * MIB,
                &pattern(6 + round, 6 * MIB as usize),
            );
            disk.flush().expect("a flush");
            settle(&engine);
        }
        engine.stop();
    }
    std::fs::write(&mark, lost).expect("an old push mark");
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.check(&disk);
        model.write(&disk, MIB, &pattern(11, 64 * 1024));
        disk.flush().expect("a flush");
        settle(&engine);
        engine
            .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
            .expect("freeze");
        settle(&engine);
        engine.stop();
    }
    let read = read_frozen_on(&place, "worker-1", size);
    assert!(
        read.bytes == model.bytes,
        "the frozen layer reads what was written before and after the lost push mark"
    );
}

fn sealed_for(place: &Place, layer: &AnyLayer) -> usize {
    let state = place.record.state.lock().expect("record");
    state
        .segments
        .iter()
        .filter(
            |segment| matches!(&segment.usage, Use::Sealed { layer: sealed } if sealed == layer),
        )
        .count()
}

fn source_of(seed: u64, size: u64) -> Source {
    Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }],
        memory: pattern(seed, size as usize),
        fail_after: None,
        reads: AtomicU64::new(0),
    }
}

#[test]
fn places_granted_to_a_layer_of_memory_or_a_state_that_their_writing_did_not_use_are_given_back() {
    let place = Place::small();
    let size = 10 * MIB;
    let engine = place.worker("worker-0");
    let alone = MemoryLayerName::try_from("alone").expect("a name");
    engine
        .save_memory(&alone, &source_of(61, size))
        .expect("saved alone");
    let takes = sealed_for(&place, &AnyLayer::Memory(alone));
    let layer = MemoryLayerName::try_from("granted-more").expect("a name");
    let any = AnyLayer::Memory(layer.clone());
    let view = place.record.view("worker-0");
    for _ in 0..takes + 2 {
        view.segment(any.clone()).expect("a grant");
    }
    engine
        .save_memory(&layer, &source_of(62, size))
        .expect("saved");
    assert_eq!(
        held_unsealed(&place, &any),
        0,
        "no place stays held for the layer"
    );
    assert_eq!(
        sealed_for(&place, &any),
        takes,
        "the layer is sealed in as many places as alone"
    );
    let point = PointId::from("p-granted-more");
    let state = AnyLayer::State(point.clone());
    for _ in 0..3 {
        view.segment(state.clone()).expect("a grant");
    }
    engine
        .keep_state(&point, &pattern(63, 64 * 1024))
        .expect("kept");
    assert_eq!(
        held_unsealed(&place, &state),
        0,
        "no place stays held for the state"
    );
    assert_eq!(
        sealed_for(&place, &state),
        1,
        "the state is sealed in one place"
    );
    let given: Vec<AnyLayer> = place
        .record
        .told()
        .into_iter()
        .filter_map(|told| match told {
            Told::GivenBack { layer, .. } => Some(layer),
            _ => None,
        })
        .collect();
    assert!(given.contains(&any) && given.contains(&state));
    engine.stop();
}

struct Watching {
    inner: Arc<View>,
    engine: std::sync::OnceLock<std::sync::Weak<Engine>>,
    asked: Mutex<Vec<(AnyLayer, bool)>>,
}

impl Cluster for Watching {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        if let Some(engine) = self.engine.get().and_then(std::sync::Weak::upgrade) {
            let named = engine
                .in_hand()
                .expect("the layers in hand")
                .contains(&layer);
            self.asked
                .lock()
                .expect("asked")
                .push((layer.clone(), named));
        }
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn tell(&self, told: Told) {
        self.inner.tell(told);
    }
}

#[test]
fn a_layer_of_memory_or_a_state_is_named_among_the_layers_in_hand_whenever_a_place_is_asked_for_it()
{
    let place = Place::small();
    let watching = Arc::new(Watching {
        inner: place.record.view("worker-0"),
        engine: std::sync::OnceLock::new(),
        asked: Mutex::new(Vec::new()),
    });
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(
            PoolName::from("pool-a"),
            Arc::clone(&place.pool) as Arc<dyn PoolIo>,
        )]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::clone(&watching) as Arc<dyn Cluster>,
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let _ = watching.engine.set(Arc::downgrade(&engine));
    let layer = MemoryLayerName::try_from("in-hand").expect("a name");
    engine
        .save_memory(&layer, &source_of(64, 10 * MIB))
        .expect("saved");
    let point = PointId::from("p-in-hand");
    engine
        .keep_state(&point, &pattern(65, 64 * 1024))
        .expect("kept");
    let asked = watching.asked.lock().expect("asked").clone();
    for kind in [AnyLayer::Memory(layer), AnyLayer::State(point)] {
        assert!(
            asked.iter().any(|(layer, _)| *layer == kind),
            "places were asked for {kind}"
        );
    }
    let unnamed: Vec<&AnyLayer> = asked
        .iter()
        .filter(|(_, named)| !named)
        .map(|(layer, _)| layer)
        .collect();
    assert!(
        unnamed.is_empty(),
        "places were asked for layers not among those in hand: {unnamed:?}"
    );
    engine.stop();
}

struct Noting {
    inner: Arc<View>,
    events: Arc<Mutex<Vec<String>>>,
}

impl Cluster for Noting {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.events
            .lock()
            .expect("events")
            .push(format!("asked for {layer}"));
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn tell(&self, told: Told) {
        self.inner.tell(told);
    }
}

#[test]
fn a_keep_that_begins_while_the_layers_in_hand_are_told_asks_for_its_first_place_after_the_tell() {
    let place = Place::small();
    let events = Arc::new(Mutex::new(Vec::new()));
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(
            PoolName::from("pool-a"),
            Arc::clone(&place.pool) as Arc<dyn PoolIo>,
        )]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::new(Noting {
            inner: place.record.view("worker-0"),
            events: Arc::clone(&events),
        }),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let point = PointId::from("p-told");
    thread::scope(|scope| {
        let keeping = engine
            .tell_in_hand(|layers| {
                let keeping = scope.spawn(|| engine.keep_state(&point, &pattern(66, 64 * 1024)));
                thread::sleep(Duration::from_millis(200));
                events
                    .lock()
                    .expect("events")
                    .push(format!("told {} layers", layers.len()));
                keeping
            })
            .expect("told");
        keeping.join().expect("the keep").expect("kept");
    });
    let events = events.lock().expect("events").clone();
    assert!(
        events
            .first()
            .is_some_and(|first| first.starts_with("told")),
        "the tell comes before the keep's first ask: {events:?}"
    );
    assert!(events.iter().any(|event| event.starts_with("asked")));
    engine.stop();
}

#[test]
fn a_layer_whole_in_the_pool_whose_whole_was_never_agreed_is_told_whole_again_when_it_is_opened_after_a_restart()
 {
    let place = Place::small();
    let size = 8 * MIB;
    let mut model = Model::new(size);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    scribble(&mut model, &disk, 43, 200);
    disk.flush().expect("a flush");
    let told_before = place.record.told().len();
    engine
        .drop_volume(&VolumeName::from("v"))
        .expect("the drop");
    let live = place.record.told()[told_before..]
        .iter()
        .find_map(|told| match told {
            Told::Frozen { live, .. } => Some(live.clone()),
            _ => None,
        })
        .expect("the drop froze the live layer under a new one");
    let frozen = AnyLayer::Disk(LayerName::from("v-0"));
    let wholes = |place: &Place| {
        place
            .record
            .told()
            .iter()
            .filter(|told| matches!(told, Told::Whole { layer, .. } if *layer == frozen))
            .count()
    };
    assert_eq!(wholes(&place), 1, "the drop made the frozen layer whole");
    let every = place.record.places_of(&frozen);
    assert_eq!(
        place.record.wholes_of(&frozen),
        [None],
        "a live layer an open found nothing of names no place: the view that answered the open may have lagged"
    );
    engine.stop();
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            if segment.layer() == Some(&frozen) {
                segment.usage = Use::Held {
                    by: NodeName::from("worker-0"),
                    layer: frozen.clone(),
                };
            }
        }
    }
    place
        .record
        .put("v", size, &["v-0"], Some(live.as_str()), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after the restart");
    model.check(&disk);
    assert_eq!(
        wholes(&place),
        2,
        "the layer is told whole again while its places are held"
    );
    assert_eq!(
        place.record.wholes_of(&frozen)[1],
        Some(every),
        "opened again from the pool, it names every place whose header is the layer's"
    );
    let held = place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .filter(|segment| matches!(&segment.usage, Use::Held { layer, .. } if *layer == frozen))
        .count();
    assert_eq!(held, 0, "no place stays held for a whole layer");
    engine.stop();
}

/// A layer is told whole with its places only when this storage server began
/// it at a freeze: a live layer opened while the view had no place of it
/// names none when it is whole, and the live layer the freeze began names
/// every place of it, its log, its checkpoints and its map.
#[test]
fn only_a_layer_begun_at_a_freeze_names_its_places_when_it_is_whole() {
    let place = Place::small();
    let size = 8 * MIB;
    let mut model = Model::new(size);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    scribble(&mut model, &disk, 51, 200);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("the first freeze");
    scribble(&mut model, &disk, 52, 200);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-2"))
        .expect("the second freeze");
    settle(&engine);
    model.check(&disk);
    let opened = AnyLayer::Disk(LayerName::from("v-0"));
    let begun = AnyLayer::Disk(LayerName::from("v-1"));
    assert!(place.record.whole(&opened) && place.record.whole(&begun));
    assert_eq!(
        place.record.wholes_of(&opened),
        [None],
        "opened with no place in the view: no place named"
    );
    assert_eq!(
        place.record.wholes_of(&begun),
        [Some(place.record.places_of(&begun))],
        "begun at the freeze: every place named"
    );
    engine.stop();
}

/// Whether the segment of the pool at `at` holds a segment of a layer's log,
/// as its header says.
fn holds_log(place: &Place, at: u64) -> bool {
    use std::io::{Read, Seek, SeekFrom};
    let mut pool = std::fs::File::open(place.dir.path().join("pool")).expect("the pool file");
    pool.seek(SeekFrom::Start(at + 6)).expect("a seek");
    let mut kind = [0u8; 1];
    pool.read_exact(&mut kind).expect("a read");
    kind[0] == 1
}

/// A whole layer reopened from the pool names its places only when every
/// segment of its log that its map reaches is among the places the view
/// names for it: from a view that lacks them, as one behind would, it names
/// none, so its whole frees nothing; from one that has them, it names every
/// place found.
#[test]
fn a_reopened_layer_names_its_places_only_when_the_view_has_every_segment_its_map_reaches() {
    for lacking in [true, false] {
        let place = Place::small();
        let size = 8 * MIB;
        let mut model = Model::new(size);
        open_on(&place, "worker-0");
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 61, 200);
        disk.flush().expect("a flush");
        let told_before = place.record.told().len();
        engine
            .drop_volume(&VolumeName::from("v"))
            .expect("the drop");
        let live = place.record.told()[told_before..]
            .iter()
            .find_map(|told| match told {
                Told::Frozen { live, .. } => Some(live.clone()),
                _ => None,
            })
            .expect("the drop froze the live layer under a new one");
        engine.stop();
        let frozen = AnyLayer::Disk(LayerName::from("v-0"));
        {
            let mut state = place.record.state.lock().expect("record");
            for segment in &mut state.segments {
                if segment.layer() == Some(&frozen) {
                    let hidden = lacking && holds_log(&place, segment.at);
                    segment.usage = Use::Held {
                        by: NodeName::from("worker-0"),
                        layer: match hidden {
                            true => AnyLayer::Disk(LayerName::from("not-in-the-view")),
                            false => frozen.clone(),
                        },
                    };
                }
            }
        }
        let named = place.record.places_of(&frozen);
        place
            .record
            .put("v", size, &["v-0"], Some(live.as_str()), Some("worker-0"));
        let engine = place.worker("worker-0");
        let warmed = engine.warm(&VolumeName::from("v"));
        if !lacking {
            model.check(&warmed.expect("warm after the restart"));
        }
        let wholes = place.record.wholes_of(&frozen);
        assert_eq!(wholes.len(), 2, "told whole again as it is reopened");
        match lacking {
            true => assert_eq!(
                wholes[1], None,
                "a view without the log segments the map reaches: no place named, nothing freed"
            ),
            false => assert_eq!(wholes[1], Some(named), "every place found is named"),
        }
        engine.stop();
    }
}

/// A capture agreed while the worker was behind froze, in the cluster's record,
/// a live layer nothing was written to; the volume is then let go here before
/// the worker froze it. The layer is frozen and made whole in the pool, empty
/// as it is, before it is given up, so the volume opens again from the record,
/// here or on another worker. Given up as it was, the record would name a
/// frozen layer that is nowhere whole, and the volume could never be opened.
#[test]
fn a_live_layer_the_record_froze_is_made_whole_before_its_volume_is_let_go_written_or_not() {
    let place = Place::small();
    let size = 8 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    first.warm(&VolumeName::from("v")).expect("warm");
    place
        .record
        .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
    first
        .drop_volume(&VolumeName::from("v"))
        .expect("the volume is let go");
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "the layer the record froze is told whole: {:?}",
        place.record.told()
    );
    first.stop();
    place
        .record
        .put("v", size, &["v-0"], Some("v-1"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("the volume opens again from the record");
    let mut back = vec![1u8; 4096];
    disk.read(0, &mut back).expect("a read");
    assert!(
        back.iter().all(|byte| *byte == 0),
        "nothing was written to it"
    );
}

/// A second capture agreed in the cluster's record while the first freeze of
/// a drop is under way froze, in the record, the very live layer that freeze
/// began: the drop asks the record again, freezes that layer too and makes it
/// whole, so the volume opens again from the record.
#[test]
fn a_second_freeze_the_record_agrees_while_a_volume_is_let_go_is_followed() {
    let place = Place::small();
    let size = 8 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    first.warm(&VolumeName::from("v")).expect("warm");
    place
        .record
        .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
    place
        .record
        .state
        .lock()
        .expect("record")
        .agreed_at_freeze
        .push_back(Volume {
            name: VolumeName::from("v"),
            size,
            chain: Chain {
                frozen: vec![LayerName::from("v-0"), LayerName::from("v-1")],
                live: Some(LayerName::from("v-2")),
            },
            open: Some(NodeName::from("worker-0")),
            left: None,
        });
    first
        .drop_volume(&VolumeName::from("v"))
        .expect("the volume is let go");
    for layer in ["v-0", "v-1"] {
        assert!(
            place.record.whole(&AnyLayer::Disk(LayerName::from(layer))),
            "{layer}, frozen in the record, is told whole: {:?}",
            place.record.told()
        );
    }
    first.stop();
    place
        .record
        .put("v", size, &["v-0", "v-1"], Some("v-2"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("the volume opens again from the record");
    let mut back = vec![1u8; 4096];
    disk.read(0, &mut back).expect("a read");
    assert!(
        back.iter().all(|byte| *byte == 0),
        "nothing was written to it"
    );
    other.stop();
}

const WATCHED_TOTAL: u64 = 64 << 30;
const WATCHED_RESERVE: u64 = 1 << 30;
/// Room enough that nothing is wanted of the disk.
const PLENTY: u64 = 32 << 30;

/// The worker's disk as the storage server's watcher tells `engine` of it,
/// every 100 ms: what is free, as set, of 64 GiB, with a reserve of 1 GiB
/// (and a margin of 1 GiB, 1/64 of the disk), until dropped.
struct Watched {
    free: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Watched {
    fn new(engine: &Arc<Engine>, free: u64) -> Self {
        Self::watching(engine, free, WATCHED_RESERVE, WATCHED_TOTAL, false)
    }

    /// As `new`, of a disk of `total` with `reserve`, on which what the
    /// room keeper frees is free from the next look on, as on a real disk,
    /// looked at every millisecond.
    fn tracking(engine: &Arc<Engine>, free: u64, reserve: u64, total: u64) -> Self {
        Self::watching(engine, free, reserve, total, true)
    }

    fn watching(engine: &Arc<Engine>, free: u64, reserve: u64, total: u64, tracks: bool) -> Self {
        let free = Arc::new(AtomicU64::new(free));
        let stop = Arc::new(AtomicBool::new(false));
        let (engine, seen, stopping) = (Arc::clone(engine), Arc::clone(&free), Arc::clone(&stop));
        let thread = std::thread::spawn(move || {
            while !stopping.load(Ordering::SeqCst) {
                let freed = if tracks { engine.room_kept().freed } else { 0 };
                engine.room_seen(seen.load(Ordering::SeqCst) + freed, reserve, total);
                // Tracking, it looks often, so that looks fall inside a turn.
                std::thread::sleep(Duration::from_millis(if tracks { 1 } else { 100 }));
            }
        });
        Self {
            free,
            stop,
            thread: Some(thread),
        }
    }

    fn set(&self, free: u64) {
        self.free.store(free, Ordering::SeqCst);
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Waits until `done` holds of what the room keeper did, or panics with what
/// it did.
/// Until the engine has seen the watcher's look of a disk tight or not: a
/// figure the watcher set is the engine's only from its next look.
fn until_seen(engine: &Engine, tight: bool) {
    let started = std::time::Instant::now();
    while engine.is_tight() != tight {
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "the watcher's look did not come"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn until_kept(engine: &Engine, within: Duration, done: impl Fn(RoomKept) -> bool) -> RoomKept {
    let started = std::time::Instant::now();
    loop {
        let kept = engine.room_kept();
        if done(kept) {
            return kept;
        }
        assert!(
            started.elapsed() < within,
            "the room keeper did not get there: {kept:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A disk whose writes wait with nothing here to let go of is not scanned
/// again and again: the keeper's turns back off, a second, then two, then
/// four; it says once that the disk is short, and once, when the disk has
/// room again, that its writes go on.
#[test]
fn with_nothing_to_let_go_of_the_room_keeper_backs_off_and_says_so_once() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    std::thread::sleep(Duration::from_millis(7600));
    let kept = engine.room_kept();
    assert!(
        (3..=4).contains(&kept.turns),
        "in 7.6 s its turns came at 0, 1, 3 and 7 s, each wait twice the last: {kept:?}"
    );
    assert_eq!(kept.short_said, 1, "it said once that the disk is short");
    assert_eq!(kept.back_said, 0);
    watched.set(PLENTY);
    until_kept(&engine, Duration::from_secs(3), |kept| kept.back_said == 1);
    std::thread::sleep(Duration::from_millis(2000));
    let kept = engine.room_kept();
    assert_eq!(kept.back_said, 1, "and once that its writes go on");
    assert_eq!(kept.short_said, 1);
    drop(watched);
    engine.stop();
}

/// A keeper backing off for long stops at once when the engine stops.
#[test]
fn a_room_keeper_backing_off_stops_with_the_engine() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    until_kept(&engine, Duration::from_secs(12), |kept| kept.turns >= 4);
    let stopping = std::time::Instant::now();
    engine.stop();
    assert!(
        stopping.elapsed() < Duration::from_millis(400),
        "the engine stopped in {:?} while its keeper waited 8 s",
        stopping.elapsed()
    );
    drop(watched);
}

/// What a turn wants is what the disk lacks when it runs: asked while the
/// disk was short, and with room again by the end of the wait, the keeper
/// takes no other turn.
#[test]
fn a_room_keeper_wants_what_the_disk_lacks_when_its_turn_comes() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    until_kept(&engine, Duration::from_secs(3), |kept| kept.turns == 1);
    std::thread::sleep(Duration::from_millis(250));
    watched.set(PLENTY);
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        engine.room_kept().turns,
        1,
        "no turn once the disk has room again, however it was asked before"
    );
    drop(watched);
    engine.stop();
}

/// Under the reserve's margin but over the reserve, the keeper makes room,
/// but no write waits, and it does not say that the disk is short.
#[test]
fn a_room_keeper_says_the_disk_is_short_only_when_its_writes_wait() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, WATCHED_RESERVE + WATCHED_TOTAL / 128);
    std::thread::sleep(Duration::from_secs(3));
    let kept = engine.room_kept();
    assert!(kept.turns >= 1, "it made room: {kept:?}");
    assert_eq!(kept.short_said, 0, "and said nothing of writes waiting");
    drop(watched);
    engine.stop();
}

/// A turn that freed what was wanted is not followed by another on a look
/// of the disk taken before it ended: the next look sees what it freed, and
/// nothing more is let go of while there is room.
#[test]
fn a_room_keeper_turns_again_only_on_a_look_taken_after_its_last_turn() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    for at in (0..size).step_by(MIB as usize) {
        model.write(&disk, at, &pattern(at, MIB as usize));
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let (reserve, total) = (100 * MIB, 640 * MIB);
    let watched = Watched::tracking(&engine, reserve + 5 * MIB, reserve, total);
    let first = until_kept(&engine, Duration::from_secs(5), |kept| kept.turns == 1);
    assert!(
        first.freed >= 15 * MIB,
        "the first turn freed what was wanted: {first:?}"
    );
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        engine.room_kept(),
        first,
        "no second turn on a look from before the first ended"
    );
    drop(watched);
    model.check(&disk);
    engine.stop();
}

/// Writes that begin to wait while the keeper backs off end its wait: it
/// tries at once, and says that the disk is short.
#[test]
fn writes_that_begin_to_wait_end_the_room_keepers_back_off() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, WATCHED_RESERVE + WATCHED_TOTAL / 128);
    until_kept(&engine, Duration::from_secs(12), |kept| kept.turns >= 4);
    assert_eq!(engine.room_kept().short_said, 0);
    let waiting = std::time::Instant::now();
    watched.set(0);
    until_kept(&engine, Duration::from_secs(10), |kept| {
        kept.short_said == 1
    });
    assert!(
        waiting.elapsed() < Duration::from_millis(2000),
        "said {:?} after the writes began to wait, in a back-off of 8 s",
        waiting.elapsed()
    );
    drop(watched);
    engine.stop();
}

/// A watcher that cannot see the disk tells the engine nothing: the keeper
/// lets nothing more go on the strength of its last reading, however much
/// becomes droppable.
#[test]
fn a_room_keeper_lets_nothing_go_on_a_reading_the_watcher_did_not_renew() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let (reserve, total) = (100 * MIB, 640 * MIB);
    let watched = Watched::tracking(&engine, reserve - 2 * MIB, reserve, total);
    until_kept(&engine, Duration::from_secs(5), |kept| kept.turns >= 1);
    drop(watched);
    std::thread::sleep(Duration::from_millis(600));
    let before = engine.room_kept();
    for at in (0..size).step_by(MIB as usize) {
        model.write(&disk, at, &pattern(at, MIB as usize));
    }
    disk.flush().expect("a flush");
    settle(&engine);
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(
        engine.room_kept().freed,
        before.freed,
        "nothing let go of on an old reading"
    );
    model.check(&disk);
    engine.stop();
}

/// Writes still waiting after a turn that let go of what it could: said
/// once, though something was let go of.
#[test]
fn a_room_keeper_says_writes_wait_after_a_turn_that_let_go_of_too_little() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    for at in (0..size).step_by(MIB as usize) {
        model.write(&disk, at, &pattern(at, MIB as usize));
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let (reserve, total) = (100 * MIB, 640 * MIB);
    let watched = Watched::tracking(&engine, reserve - 64 * MIB, reserve, total);
    let kept = until_kept(&engine, Duration::from_secs(5), |kept| kept.short_said == 1);
    assert!(kept.freed > 0, "a turn let go of something first: {kept:?}");
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(engine.room_kept().short_said, 1, "and it is said once");
    drop(watched);
    model.check(&disk);
    engine.stop();
}

/// Waits shorter than the keeper's half second are not said, nor their end,
/// and with nothing here to let go of they buy no turns.
#[test]
fn short_waits_are_not_said_and_buy_no_turns() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, PLENTY);
    for _ in 0..5 {
        watched.set(0);
        std::thread::sleep(Duration::from_millis(300));
        watched.set(PLENTY);
        std::thread::sleep(Duration::from_millis(700));
    }
    let kept = engine.room_kept();
    assert_eq!(
        (kept.short_said, kept.back_said),
        (0, 0),
        "no wait of 300 ms is said, nor its end: {kept:?}"
    );
    assert!(
        kept.turns <= 3,
        "five waits in 5 s with nothing to let go of took {} turns",
        kept.turns
    );
    drop(watched);
    engine.stop();
}

/// A disk hovering at its reserve, its writes waiting a second at a time:
/// each wait is said once, and once that it ended.
#[test]
fn a_disk_hovering_at_its_reserve_says_each_wait_once() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, PLENTY);
    for _ in 0..3 {
        watched.set(0);
        std::thread::sleep(Duration::from_millis(1000));
        watched.set(PLENTY);
        std::thread::sleep(Duration::from_millis(1500));
    }
    let kept = engine.room_kept();
    assert_eq!(
        kept.short_said, 3,
        "each of three waits said once: {kept:?}"
    );
    assert_eq!(kept.back_said, 3, "and each end of them: {kept:?}");
    drop(watched);
    engine.stop();
}

/// Writes waiting are said only once they have gone on waiting half a second
/// after a turn: not at the first look that finds them waiting.
#[test]
fn writes_waiting_are_said_half_a_second_after_a_turn() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    until_kept(&engine, Duration::from_secs(3), |kept| kept.turns == 1);
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(engine.room_kept().short_said, 0, "not said yet");
    until_kept(&engine, Duration::from_secs(2), |kept| kept.short_said == 1);
    drop(watched);
    engine.stop();
}

/// While the keeper backs off, a local copy that becomes droppable (here what
/// was written to a live layer, once pushed through whole segments) is let go
/// of at once, not after the wait.
#[test]
fn what_becomes_droppable_is_let_go_of_without_waiting_out_the_back_off() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let watched = Watched::new(&engine, 0);
    let before = until_kept(&engine, Duration::from_secs(6), |kept| kept.turns >= 3);
    let backing_off = std::time::Instant::now();
    scribble(&mut model, &disk, 71, 200);
    settle(&engine);
    until_kept(&engine, Duration::from_secs(10), |kept| {
        kept.freed > before.freed
    });
    assert!(
        backing_off.elapsed() < Duration::from_secs(3),
        "what was pushed was let go of {:?} into a back-off of 4 s",
        backing_off.elapsed()
    );
    drop(watched);
    model.check(&disk);
    engine.stop();
}

/// A layer frozen whole before the worker restarted: while the next run's
/// keeper backs off, the volume is warmed and the layer opens with its local
/// copy, which the keeper lets go of at once. Nothing is written or pushed,
/// so only the layer's opening can wake it.
#[test]
fn a_layer_opened_after_a_restart_is_let_go_of_without_waiting_out_the_back_off() {
    let place = Place::small();
    let size = 8 * MIB;
    let volume = VolumeName::from("v");
    open_on(&place, "worker-0");
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        model.write(&disk, 0, &pattern(81, MIB as usize));
        disk.flush().expect("a flush");
        engine
            .freeze(&volume, LayerName::from("v-1"))
            .expect("freeze");
        place
            .record
            .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
        settle(&engine);
        engine.stop();
    }
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    let before = until_kept(&engine, Duration::from_secs(6), |kept| kept.turns >= 3);
    let warming = std::time::Instant::now();
    let disk = engine.warm(&volume).expect("warm");
    until_kept(&engine, Duration::from_secs(10), |kept| {
        kept.freed > before.freed
    });
    assert!(
        warming.elapsed() < Duration::from_millis(1500),
        "the warmed layer's copy was let go of {:?} into a back-off of 4 s",
        warming.elapsed()
    );
    drop(watched);
    model.check(&disk);
    engine.stop();
}

/// Steady writes whose pushes reach no further segment make nothing more
/// droppable, and do not wake the keeper into turns.
#[test]
fn pushes_within_a_segment_do_not_wake_the_room_keeper() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let watched = Watched::new(&engine, 0);
    let before = until_kept(&engine, Duration::from_secs(6), |kept| kept.turns >= 3);
    for round in 0..30u64 {
        model.write(&disk, round * 4096, &pattern(round, 4096));
        disk.flush().expect("a flush");
        std::thread::sleep(Duration::from_millis(100));
    }
    let after = engine.room_kept();
    assert!(
        after.turns <= before.turns + 1,
        "30 pushes within a segment over 3 s woke {} turns",
        after.turns - before.turns
    );
    drop(watched);
    model.check(&disk);
    engine.stop();
}

/// A cluster that hears that a disk layer is whole only after `delay`, as
/// one that answers slowly does.
struct SlowWhole {
    inner: Arc<View>,
    delay: Duration,
}

impl Cluster for SlowWhole {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn tell(&self, told: Told) {
        if matches!(
            told,
            Told::Whole {
                layer: AnyLayer::Disk(_),
                ..
            }
        ) {
            std::thread::sleep(self.delay);
        }
        self.inner.tell(told);
    }
}

/// A layer frozen while the keeper backs off, on a worker whose cluster hears
/// slowly that it is whole: its local copy is let go of as soon as the layer
/// is whole here, not after the wait. Less than a segment is written, so no
/// push of it wakes the keeper.
#[test]
fn a_layer_frozen_whole_is_let_go_of_without_waiting_out_the_back_off() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    open_on(&place, "worker-0");
    let delay = Duration::from_millis(1500);
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(
            PoolName::from("pool-a"),
            Arc::clone(&place.pool) as Arc<dyn PoolIo>,
        )]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::new(SlowWhole {
            inner: place.record.view("worker-0"),
            delay,
        }),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let mut model = Model::new(8 * MIB);
    let disk = engine.warm(&volume).expect("warm");
    model.write(&disk, 0, &pattern(83, MIB as usize));
    disk.flush().expect("a flush");
    let watched = Watched::new(&engine, 0);
    let before = until_kept(&engine, Duration::from_secs(6), |kept| kept.turns >= 3);
    let since = std::time::Instant::now();
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    until_kept(&engine, Duration::from_secs(20), |kept| {
        kept.freed > before.freed
    });
    assert!(
        since.elapsed() < delay + Duration::from_millis(1500),
        "what was frozen whole was let go of {:?} after the freeze, the cluster hearing of it {delay:?} late, in a back-off of 8 s",
        since.elapsed()
    );
    drop(watched);
    model.check(&disk);
    engine.stop();
}

/// Chunks a read fetched and kept while the disk had room, with the keeper
/// backing off from turns that freed nothing: when writes wait again they
/// are let go of at once, not at the end of the back-off, and the keeper
/// never says that nothing here can be let go of meanwhile.
#[test]
fn chunks_kept_while_the_disk_had_room_are_let_go_of_at_once_when_writes_wait_again() {
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(size);
    scribble(&mut model, &disk, 93, 200);
    disk.flush().expect("a flush");
    drop(disk);
    engine.drop_volume(&volume).expect("drop");
    let frozen = place
        .record
        .told()
        .iter()
        .find_map(|told| match told {
            Told::Frozen { live, .. } => Some(live.clone()),
            _ => None,
        })
        .expect("the written layer is frozen when the volume is dropped");
    place
        .record
        .put("v", size, &["v-0"], Some(frozen.as_str()), Some("worker-1"));
    let other = place.worker("worker-1");
    let theirs = place.dir.path().join("worker-1").join("layers");
    // Opened before the back-off: only the chunks a read keeps are new.
    let read = other.warm(&volume).expect("warm on another worker");
    let watched = Watched::new(&other, 0);
    let backing_off = until_kept(&other, Duration::from_secs(8), |kept| kept.turns >= 3);
    watched.set(PLENTY);
    until_kept(&other, Duration::from_secs(3), |kept| kept.back_said == 1);
    let cached = on_disk(&theirs);
    model.check(&read);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while on_disk(&theirs) < cached + 8 * MIB {
        assert!(
            std::time::Instant::now() < deadline,
            "what the read fetched is kept"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let before = other.room_kept();
    assert_eq!(
        before.turns, backing_off.turns,
        "no turn while there was room"
    );
    let waiting = std::time::Instant::now();
    watched.set(0);
    until_kept(&other, Duration::from_secs(10), |kept| {
        kept.freed > before.freed
    });
    assert!(
        waiting.elapsed() < Duration::from_millis(800),
        "what was kept was let go of {:?} after the writes began to wait",
        waiting.elapsed()
    );
    thread::sleep(Duration::from_millis(1500));
    let kept = other.room_kept();
    assert_eq!(
        (kept.short_said, kept.nothing_said),
        (before.short_said + 1, before.nothing_said),
        "the wait is said once, with what was let go of: {kept:?}"
    );
    drop(watched);
    model.check(&read);
    other.stop();
}

/// Writes that go on waiting while turns keep letting go of what is pushed,
/// a turn every few hundred milliseconds: the wait is said once, half a
/// second after the keeper's first chance at it, not put off by each turn.
#[test]
fn a_wait_is_said_half_a_second_in_however_often_turns_let_go_of_something() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let writing = AtomicBool::new(true);
    thread::scope(|scope| {
        let (writing, disk, model) = (&writing, &disk, &mut model);
        scope.spawn(move || {
            let mut seed = 500;
            while writing.load(Ordering::Acquire) {
                seed += 1;
                scribble(model, disk, seed, 40);
                disk.flush().expect("a flush");
                thread::sleep(Duration::from_millis(300));
            }
        });
        // The writer stops however the checks below end.
        struct Stops<'a>(&'a AtomicBool);
        impl Drop for Stops<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _stops = Stops(writing);
        thread::sleep(Duration::from_millis(600));
        let watched = Watched::new(&engine, 0);
        let first = until_kept(&engine, Duration::from_secs(3), |kept| kept.turns >= 1);
        let chance = std::time::Instant::now();
        let said = until_kept(&engine, Duration::from_secs(3), |kept| kept.short_said == 1);
        assert!(
            chance.elapsed() < Duration::from_millis(1000),
            "said {:?} after the keeper's first chance: {said:?}",
            chance.elapsed()
        );
        thread::sleep(Duration::from_secs(3));
        let kept = engine.room_kept();
        assert!(
            kept.turns >= first.turns + 4 && kept.freed > said.freed,
            "turns went on letting go of what was pushed: {said:?} then {kept:?}"
        );
        assert_eq!(kept.short_said, 1, "and the wait is said once: {kept:?}");
        drop(watched);
    });
    settle(&engine);
    model.check(&disk);
    engine.stop();
}

/// Writes that begin to wait again soon after a turn that let go of
/// something, if not of all it wanted: the keeper takes a turn at once, not
/// at the end of its back-off.
#[test]
fn a_new_wait_after_a_turn_that_let_go_of_something_ends_the_back_off() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    scribble(&mut model, &disk, 71, 200);
    disk.flush().expect("a flush");
    settle(&engine);
    let watched = Watched::new(&engine, 0);
    let first = until_kept(&engine, Duration::from_secs(3), |kept| kept.turns == 1);
    assert!(first.freed > 0, "the turn let go of something: {first:?}");
    watched.set(PLENTY);
    until_seen(&engine, false);
    watched.set(0);
    until_seen(&engine, true);
    let waiting = std::time::Instant::now();
    until_kept(&engine, Duration::from_secs(3), |kept| kept.turns == 2);
    assert!(
        waiting.elapsed() < Duration::from_millis(500),
        "the next turn came {:?} after the writes began to wait again, in a back-off of 1 s",
        waiting.elapsed()
    );
    drop(watched);
    model.check(&disk);
    engine.stop();
}

/// The disk's writes go on and wait again between two of the keeper's
/// looks: two waits, each said, and the end of the first said too.
#[test]
fn a_wait_that_ends_and_begins_again_between_two_looks_is_two_waits() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    until_kept(&engine, Duration::from_secs(3), |kept| kept.short_said == 1);
    // Two looks at once, while the keeper rests in its back-off.
    engine.room_seen(PLENTY, WATCHED_RESERVE, WATCHED_TOTAL);
    engine.room_seen(0, WATCHED_RESERVE, WATCHED_TOTAL);
    until_kept(&engine, Duration::from_secs(1), |kept| kept.back_said == 1);
    let kept = until_kept(&engine, Duration::from_secs(2), |kept| kept.short_said == 2);
    assert_eq!(kept.back_said, 1, "{kept:?}");
    drop(watched);
    engine.stop();
}

/// Writes that reached only the worker's local store, and the store emptied:
/// an engine that knows nothing of its store (as a build before this one)
/// opens the live layer empty and reads what the disk held before them; one
/// with a store new to it refuses the live layer open on this worker, and
/// keeps refusing it.
#[test]
fn a_live_layer_open_here_with_writes_only_in_an_emptied_store_is_refused_never_read_older() {
    let place = Place::small();
    let size = 8 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let written = pattern(7, 64 * 1024);
    let gated = Arc::new(WritesHeld::new(Arc::clone(&place.pool)));
    {
        let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
        let disk = engine.warm(&volume).expect("warm");
        disk.write(0, &written).expect("a write");
        disk.flush().expect("a flush");
        drop(disk);
        // Nothing of the writes reaches the pool: a push of them waiting on
        // the held pool fails and gives up, so the stop does not wait on it.
        gated.fail();
        engine.stop();
    }
    let local = place.dir.path().join("worker-0");
    std::fs::remove_dir_all(&local).unwrap();

    {
        let engine = place.worker("worker-0");
        let disk = engine
            .warm(&volume)
            .expect("a build that knows no store opens it");
        let mut read = vec![0; written.len()];
        disk.read(0, &mut read).expect("a read");
        assert_ne!(
            read, written,
            "it reads what the disk held before the writes"
        );
        drop(disk);
        engine.stop();
    }
    std::fs::remove_dir_all(&local).unwrap();

    std::fs::create_dir_all(&local).unwrap();
    let (identity, came) = virtax_storage::identity::Identity::open(&local).unwrap();
    assert_eq!(came, virtax_storage::identity::Came::New);
    let engine = place.worker("worker-0");
    engine.keep_identity(Arc::new(identity));
    for _ in 0..2 {
        match engine.warm(&volume) {
            Err(EngineError::Behind {
                volume: refused,
                layer,
            }) => {
                assert_eq!((refused, layer), (volume.clone(), LayerName::from("v-0")));
            }
            Err(other) => panic!("refused for another reason: {other}"),
            Ok(_) => panic!("a live layer open here not in a new store is served"),
        }
    }
    assert!(
        place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Behind { volume: behind, .. } if *behind == volume)),
        "the worker is told the volume is not served"
    );
}

/// As above with the live layer partly in the pool: its first writes pushed,
/// its newest only in the store that is emptied. A build that knows no store
/// replays the layer from the pool and reads the first writes where the
/// newest were; with a store new to it the layer is refused, whatever the
/// pool has of it.
#[test]
fn a_live_layer_open_here_partly_pushed_with_an_emptied_store_is_refused_never_read_older() {
    let place = Place::small();
    let size = 8 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let (first, newest) = (pattern(11, 64 * 1024), pattern(12, 64 * 1024));
    let gated = Arc::new(WritesHeld::new(Arc::clone(&place.pool)));
    gated.let_go();
    {
        let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
        let disk = engine.warm(&volume).expect("warm");
        disk.write(0, &first).expect("a write");
        disk.flush().expect("a flush");
        settle(&engine);
        assert!(
            place
                .record
                .told()
                .iter()
                .any(|told| matches!(told, Told::Pushed { .. })),
            "the first writes are pushed"
        );
        gated.hold();
        disk.write(0, &newest).expect("a write");
        disk.flush().expect("a flush");
        drop(disk);
        // A push of the newest writes may be waiting on the held pool: it
        // fails and gives up, so the stop does not wait on it.
        gated.fail();
        engine.stop();
    }
    let local = place.dir.path().join("worker-0");
    std::fs::remove_dir_all(&local).unwrap();

    {
        let engine = place.worker("worker-0");
        let disk = engine
            .warm(&volume)
            .expect("a build that knows no store opens it");
        let mut read = vec![0; first.len()];
        disk.read(0, &mut read).expect("a read");
        assert_eq!(
            read, first,
            "it reads the first writes where the newest were"
        );
        drop(disk);
        engine.stop();
    }
    std::fs::remove_dir_all(&local).unwrap();

    std::fs::create_dir_all(&local).unwrap();
    let (identity, _) = virtax_storage::identity::Identity::open(&local).unwrap();
    let engine = place.worker("worker-0");
    engine.keep_identity(Arc::new(identity));
    match engine.warm(&volume) {
        Err(EngineError::Behind {
            volume: refused, ..
        }) => assert_eq!(refused, volume),
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(_) => panic!("a live layer open here and not in a new store is served from the pool"),
    }
}

/// The store that comes back: store A holds writes the pool has not; the
/// server starts on an empty directory in its place (a disk not mounted
/// where A is), and refuses the live layer open here; then A is there again
/// and the server starts on it: nothing is refused, no mark of the empty
/// store follows, and the newest writes read back.
#[test]
fn a_store_that_comes_back_after_an_empty_one_serves_its_newest_writes() {
    let place = Place::small();
    let size = 8 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let newest = pattern(21, 64 * 1024);
    let local = place.dir.path().join("worker-0");
    let aside = place.dir.path().join("store-a");
    std::fs::create_dir_all(&local).unwrap();
    let gated = Arc::new(WritesHeld::new(Arc::clone(&place.pool)));
    {
        let (identity, came) = virtax_storage::identity::Identity::open(&local).unwrap();
        assert_eq!(came, virtax_storage::identity::Came::New);
        identity.known(&identity.id()).unwrap();
        let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
        engine.keep_identity(Arc::new(identity));
        let disk = engine.warm(&volume).expect("warm");
        disk.write(0, &newest).expect("a write");
        disk.flush().expect("a flush");
        drop(disk);
        // A push of the newest writes may be waiting on the held pool: it
        // fails and gives up, so the stop does not wait on it, and the
        // newest writes stay only in store A.
        gated.fail();
        engine.stop();
    }
    std::fs::rename(&local, &aside).unwrap();
    std::fs::create_dir_all(&local).unwrap();
    {
        let (identity, came) = virtax_storage::identity::Identity::open(&local).unwrap();
        assert_eq!(came, virtax_storage::identity::Came::New);
        let engine = place.worker("worker-0");
        engine.keep_identity(Arc::new(identity));
        assert!(
            matches!(engine.warm(&volume), Err(EngineError::Behind { .. })),
            "refused on the empty store"
        );
        engine.stop();
    }
    std::fs::remove_dir_all(&local).unwrap();
    std::fs::rename(&aside, &local).unwrap();
    let (identity, came) = virtax_storage::identity::Identity::open(&local).unwrap();
    assert_eq!(came, virtax_storage::identity::Came::Had);
    assert!(!identity.fresh() && identity.behind().is_empty());
    let engine = place.worker("worker-0");
    engine.keep_identity(Arc::new(identity));
    let disk = engine.warm(&volume).expect("store A serves the volume");
    let mut read = vec![0; newest.len()];
    disk.read(0, &mut read).expect("a read");
    assert_eq!(read, newest, "the newest writes read back");
}

/// A worker on a store new to it, the volume's live layer `v-0` open here
/// and nowhere in the store or the pool, and a KnownStore that comes
/// between an order's two looks at the store: it marks the layer, then
/// makes the store no longer new, as KnownStore does.
fn known_store_between_the_looks() -> (Place, Arc<Engine>, VolumeName) {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let local = place.dir.path().join("worker-0");
    std::fs::create_dir_all(&local).expect("the store's place is made");
    let (identity, came) =
        virtax_storage::identity::Identity::open(&local).expect("the store opens");
    assert_eq!(came, virtax_storage::identity::Came::New);
    let engine = place.worker("worker-0");
    engine.keep_identity(Arc::new(identity));
    engine.between_store_reads(|identity| {
        identity
            .refuse(&VolumeName::from("v"), &LayerName::from("v-0"))
            .expect("the mark is kept");
        identity.known(&identity.id()).expect("the store is known");
    });
    (place, engine, volume)
}

fn told_dropped(place: &Place, volume: &VolumeName) -> bool {
    place
        .record
        .told()
        .iter()
        .any(|told| matches!(told, Told::Dropped(dropped) if dropped == volume))
}

/// An open that a KnownStore overtakes between its look at the marks and
/// its look at whether the store is new (with the pool asked between) is
/// refused: never opened from what the pool has.
#[test]
fn an_open_a_known_store_overtakes_between_its_looks_is_refused() {
    let (_place, engine, volume) = known_store_between_the_looks();
    match engine.warm(&volume) {
        Err(EngineError::Behind {
            volume: refused,
            layer,
        }) => {
            assert_eq!((refused, layer), (volume, LayerName::from("v-0")));
        }
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(_) => panic!("opened from the pool after KnownStore marked it"),
    }
}

/// A Drop for a stop that a KnownStore overtakes between its two looks is
/// refused, never told dropped; one for a removal lets the volume go.
#[test]
fn a_drop_a_known_store_overtakes_between_its_looks_is_refused_unless_for_a_removal() {
    let (place, engine, volume) = known_store_between_the_looks();
    match engine.drop_volume_for(&volume, DropFor::Stop) {
        Err(EngineError::Behind {
            volume: refused, ..
        }) => assert_eq!(refused, volume),
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(()) => panic!("a Drop for a stop let go a volume KnownStore marked"),
    }
    assert!(!told_dropped(&place, &volume), "never told dropped");

    let (place, engine, volume) = known_store_between_the_looks();
    engine
        .drop_volume_for(&volume, DropFor::Removal)
        .expect("a Drop for a removal lets it go");
    assert!(told_dropped(&place, &volume));
}

/// A pool that stops answering while a push waits on it: the engine's stop
/// waits its bound for its threads and returns, leaving the push held in the
/// pool's answer to end with the program. What it had not pushed stays on
/// this worker's disk.
#[test]
fn a_stop_with_a_push_held_by_a_silent_pool_returns_within_its_bound() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(Arc::clone(&place.pool)));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&volume).expect("warm");
    disk.write(0, &pattern(31, 64 * 1024)).expect("a write");
    disk.flush().expect("a flush");
    drop(disk);
    let waited = Instant::now();
    while gated.holds() == 0 {
        assert!(
            waited.elapsed() < Duration::from_secs(30),
            "a push reaches the pool"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let started = Instant::now();
    engine.stop_within(Duration::from_millis(500));
    let took = started.elapsed();
    assert!(
        took < Duration::from_secs(5),
        "the stop returns within its bound, not when the pool answers: {took:?}"
    );
    assert!(gated.holds() > 0, "the push is still held");
    // The push left behind ends here, as the program's end would end it.
    gated.fail();
}

/// A stop told while a machine writes on, on a pool slower than the
/// machine: what was written when it was told is pushed and the push ends,
/// though the machine's later writes keep the log from ever being all in
/// the pool. Waiting for that, as a stop did before, would wait for good.
#[test]
fn a_push_settles_at_what_was_written_when_it_was_told_whatever_comes_after() {
    let place = Place::small();
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    disk.write(0, &pattern(1, (2 * MIB) as usize))
        .expect("a write");
    disk.flush().expect("a flush");
    place.pool.set_delay(Duration::from_millis(50));
    let marks = engine.mark();
    let writing = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let writer = std::thread::spawn({
        let (disk, writing) = (disk.clone(), Arc::clone(&writing));
        move || {
            let mut at = 0u64;
            while writing.load(std::sync::atomic::Ordering::SeqCst) {
                disk.write(at % (32 * MIB), &pattern(at / MIB, (256 << 10) as usize))
                    .expect("a write");
                at += 256 << 10;
            }
        }
    });
    let started = Instant::now();
    assert!(
        engine.settle_to(&marks, Duration::from_secs(30)),
        "what was written when the stop was told reaches the pool"
    );
    let took = started.elapsed();
    assert!(
        !engine.settle(Duration::from_secs(2)),
        "the machine's later writes keep the log from being all in the pool"
    );
    writing.store(false, std::sync::atomic::Ordering::SeqCst);
    writer.join().expect("the writer ran");
    eprintln!("settled at the mark in {took:?}");
    assert!(took < Duration::from_secs(10), "{took:?}");
    place.pool.set_delay(Duration::ZERO);
}

/// A layer dropped after a stop's mark, given up for a switch, has its log
/// in the next holder's hands: the stop does not wait for it to reach a
/// mark it never will.
#[test]
fn a_layer_given_up_after_the_mark_counts_as_settled() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    disk.write(0, &pattern(1, MIB as usize)).expect("a write");
    disk.flush().expect("a flush");
    let past = engine.mark_past_the_end();
    assert!(
        !engine.settle_to(&past, Duration::from_millis(200)),
        "a live layer never reaches a mark past its end"
    );
    drop(disk);
    engine
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    engine.give_up_volume(&volume).expect("given up");
    let started = Instant::now();
    assert!(
        engine.settle_to(&past, Duration::from_secs(10)),
        "the layer given up counts as settled"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
}
