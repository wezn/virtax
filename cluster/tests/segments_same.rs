//! Long generated logs of the changes that read and write the pool's places
//! (grants with more places and places granted twice, wholes and kept states
//! with and without their places, freezes, give-backs, what a worker's
//! storage keeps, memory regions and points taken, copies, captures, stops,
//! hibernations, moves, switches and moves brought back, removals of disks,
//! points and machines, drops, and workers leaving), applied by this build,
//! must leave after every change the same state, encoded, and the same
//! outcome, as the build before; and no change moves or takes out a place
//! listed before it the pool's places were read and written
//! through one interface (ef19b9f8).
//!
//! What each log came to there is a chain of SHA-256 digests over each
//! change's outcome and the state it left, encoded: equal chains are equal
//! states after every change. The digests at the fifth rules were made by
//! c875a118's build, the one before the old rules' branches went, computing
//! the chain as `chained` does; the `apply_log` example computes it the same
//! way over the logs this test writes when VIRTAX_WRITE_SEGMENTS_LOGS names a
//! directory:
//!
//! VIRTAX_WRITE_SEGMENTS_LOGS=/tmp/logs cargo test -p virtax-cluster --test segments_same
//! cargo run -p virtax-cluster --example apply_log -- /tmp/logs/seed-N.log RULES STATE OUTCOMES CHAIN
//!
//! The chains cover the parts of the state that hold no map, after every
//! change; two logs are also compared whole at their end.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use prost::Message;
use sha2::{Digest, Sha256};
use virtax_cluster::apply::{Outcome, apply_to as apply};
use virtax_cluster::proto::{self, Change, change::Change as C, reported::Reported};
use virtax_cluster::state::{State, Taken};
use virtax_machine::proto as model;

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % sides
    }

    fn chance(&mut self) -> bool {
        self.roll(2) == 0
    }

    fn pick<'a>(&mut self, from: &'a [&'a str]) -> &'a str {
        from[self.roll(from.len() as u64) as usize]
    }
}

const WORKERS: [&str; 3] = ["w1", "w2", "w3"];
const POOLS: [&str; 2] = ["storage-1", "storage-2"];
/// Places are drawn from few, so that they are granted again, freed and
/// granted again, and sometimes named twice.
const PLACES: u64 = 40;

fn disk_layer(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Disk(String::from(name))),
    }
}

fn memory_layer(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Memory(String::from(name))),
    }
}

fn state_layer(point: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::State(String::from(point))),
    }
}

struct Log {
    changes: Vec<Change>,
    sequence: u64,
    disks: u64,
    machines: u64,
    dice: Dice,
    /// Every grant made: who, to which layer, of which places.
    granted: Vec<(String, proto::StoredLayerName, Vec<proto::Segment>)>,
    /// Every machine made running: its name, its disk and its worker.
    running: Vec<(String, String, String)>,
}

impl Log {
    fn push(&mut self, change: C) {
        self.changes.push(Change {
            change: Some(change),
        });
    }

    fn report(&mut self, reported: Reported) {
        self.push(C::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        }));
    }

    /// A report stamped by `by`, its next sequence.
    fn stamped(&mut self, by: &str, reported: Reported, made_of: Option<proto::Places>) {
        self.sequence += 1;
        self.push(C::Reported(proto::Reported {
            reported: Some(reported),
            by: String::from(by),
            incarnation: 1,
            sequence: self.sequence,
            made_of,
        }));
    }

    fn place(&mut self) -> proto::Segment {
        let on = self.dice.pick(&POOLS);
        proto::Segment {
            on: String::from(on),
            at: self.dice.roll(PLACES) << 26,
            r#use: None,
        }
    }

    fn at(place: &proto::Segment) -> proto::SegmentAt {
        proto::SegmentAt {
            on: place.on.clone(),
            at: place.at,
        }
    }

    fn worker(&mut self) -> &'static str {
        WORKERS[self.dice.roll(WORKERS.len() as u64) as usize]
    }

    fn some_disk(&mut self) -> String {
        format!("d{}", self.dice.roll(self.disks.max(1)))
    }

    fn some_machine(&mut self) -> String {
        format!("m{}", self.dice.roll(self.machines.max(1)))
    }

    fn some_point(&mut self) -> String {
        format!(
            "p{}-{}",
            self.dice.roll(self.machines.max(1)),
            self.dice.roll(3)
        )
    }

    /// A layer of some kind, of a disk, a machine's memory or a point, that
    /// the state may or may not know.
    fn some_layer(&mut self) -> proto::StoredLayerName {
        match self.dice.roll(6) {
            0 => {
                let disk = self.some_disk();
                disk_layer(&format!("{disk}-base"))
            }
            1 | 2 => {
                let disk = self.some_disk();
                disk_layer(&format!("{disk}-live"))
            }
            3 => {
                let machine = self.some_machine();
                memory_layer(&format!("{machine}-mem{}", self.dice.roll(3)))
            }
            4 => {
                let point = self.some_point();
                state_layer(&point)
            }
            _ => disk_layer(&format!("stray{}", self.dice.roll(4))),
        }
    }

    /// Grants `layer` to `by` at one place and now and then more, a place
    /// sometimes named twice.
    fn grant(&mut self, layer: proto::StoredLayerName, by: &str) -> Vec<proto::Segment> {
        let first = self.place();
        let mut also = Vec::new();
        for _ in 0..self.dice.roll(4) {
            also.push(self.place());
        }
        if self.dice.roll(10) == 0 {
            also.push(first.clone());
        }
        let stamped = self.dice.roll(3) != 0;
        let granted = proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(first.clone()),
            to: Some(layer),
            by: String::from(by),
            also: also.clone(),
        };
        let layer = granted.to.clone().expect("a layer");
        match stamped {
            true => self.stamped(by, Reported::Granted(granted), None),
            false => self.report(Reported::Granted(granted)),
        }
        let places: Vec<proto::Segment> = std::iter::once(first).chain(also).collect();
        self.granted.push((String::from(by), layer, places.clone()));
        places
    }

    /// `by` tells `told` of `layer`, naming `written` as the dice say: all
    /// of it, more, a place of another, or nothing.
    fn told(
        &mut self,
        by: &str,
        told: Reported,
        layer: proto::StoredLayerName,
        written: &[proto::Segment],
    ) {
        if self.dice.chance() {
            self.grant(layer, by);
        }
        let mut named: Vec<proto::SegmentAt> = written.iter().map(Log::at).collect();
        if self.dice.roll(6) == 0 {
            let stray = self.place();
            named.push(Log::at(&stray));
        }
        if self.dice.roll(8) == 0 {
            named.pop();
        }
        let made_of = (self.dice.roll(4) != 0).then_some(proto::Places { places: named });
        match self.dice.roll(5) {
            0 => self.report(told),
            _ => self.stamped(by, told, made_of),
        }
    }

    fn transition(&mut self, machine: &str, to: model::Phase, on: &str) {
        self.report(Reported::Transition(proto::Transition {
            machine: String::from(machine),
            to: to as i32,
            on: String::from(on),
        }));
    }

    /// A new disk and a machine running on it, on a worker the dice pick.
    fn running(&mut self) {
        let i = self.disks;
        self.disks += 1;
        let m = self.machines;
        self.machines += 1;
        let disk = format!("d{i}");
        let on = self.worker();
        self.push(C::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        }));
        let base = self.grant(disk_layer(&format!("{disk}-base")), on);
        self.told(
            on,
            Reported::Whole(disk_layer(&format!("{disk}-base"))),
            disk_layer(&format!("{disk}-base")),
            &base,
        );
        self.report(Reported::Ready(proto::ReadyDisk {
            disk: disk.clone(),
            size: 0,
            says: None,
        }));
        self.push(C::CreateMachine(proto::CreateMachine {
            id: format!("m{m}"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk: disk.clone(),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("n1"),
                    address: format!("10.1.{}.{}", m / 200, 2 + m % 200),
                    ..Default::default()
                })),
            }],
            on: String::from(on),
        }));
        self.transition(&format!("m{m}"), model::Phase::Running, on);
        self.grant(disk_layer(&format!("{disk}-live")), on);
        self.running.push((format!("m{m}"), disk, String::from(on)));
    }

    /// A grant made before, given back in part, by whom it was granted to.
    fn give_back(&mut self) {
        if self.granted.is_empty() {
            return;
        }
        let at = self.dice.roll(self.granted.len() as u64) as usize;
        let (node, layer, places) = self.granted[at].clone();
        let mut segments: Vec<proto::SegmentAt> = places
            .iter()
            .filter(|_| self.dice.roll(3) != 0)
            .map(Log::at)
            .collect();
        if self.dice.roll(5) == 0 {
            let stray = self.place();
            segments.push(Log::at(&stray));
        }
        self.report(Reported::GivenBack(proto::reported::GivenBack {
            runs: Vec::new(),
            layer: Some(layer),
            segments,
            node,
        }));
    }

    /// A machine made running moved to another worker: switched with its
    /// disk's live places, and then running there or brought back; or
    /// captured, its point taken, and moved from that point.
    fn moving(&mut self) {
        if self.running.is_empty() {
            return;
        }
        let at = self.dice.roll(self.running.len() as u64) as usize;
        let (machine, disk, from) = self.running[at].clone();
        let to = String::from(self.worker());
        if self.dice.chance() {
            self.push(C::MoveMachine(proto::MoveMachine {
                machine: machine.clone(),
                to: to.clone(),
                held_still_at_most: None,
                draining: String::new(),
            }));
            let live = disk_layer(&format!("{disk}-live"));
            let held: Vec<proto::Segment> = self
                .granted
                .iter()
                .filter(|(by, layer, _)| *by == from && *layer == live)
                .flat_map(|(_, _, places)| places.iter().cloned())
                .collect();
            self.push(C::Switch(proto::Switch {
                machine: machine.clone(),
                from: from.clone(),
                to: to.clone(),
                volumes: vec![proto::switch::Volume {
                    volume: disk.clone(),
                    live: format!("{disk}-live"),
                    end: 4096,
                    sequence: 1,
                    held,
                }],
                incarnation: 0,
                sequence: 0,
            }));
            match self.dice.roll(3) {
                0 => self.push(C::BringBack(proto::BringBack {
                    machine: machine.clone(),
                    ..Default::default()
                })),
                _ => {
                    self.transition(&machine, model::Phase::Running, &to);
                    self.running[at].2 = to;
                }
            }
        } else {
            let point = format!("{}-{}", machine.replacen('m', "p", 1), self.dice.roll(3));
            self.push(C::CaptureMachine(proto::CaptureMachine {
                machine: machine.clone(),
                point: point.clone(),
                disks: vec![proto::CapturedDisk {
                    name: String::from("boot"),
                    disk: format!("{point}-boot"),
                    live: format!("{point}-live"),
                }],
                ..Default::default()
            }));
            let memory = format!("{machine}-mem{}", self.dice.roll(3));
            self.grant(memory_layer(&memory), &from);
            self.report(Reported::Taken(proto::TakenHere {
                point: point.clone(),
                of: Some(proto::Taken {
                    memory: vec![proto::MemoryRegion {
                        at: 0,
                        size: 1 << 30,
                        layers: vec![memory],
                    }],
                    disks: Vec::new(),
                }),
                machine: String::new(),
            }));
            self.push(C::MoveMachine(proto::MoveMachine {
                machine: machine.clone(),
                to: to.clone(),
                held_still_at_most: None,
                draining: String::new(),
            }));
            self.report(Reported::Moved(proto::reported::Moved {
                machine,
                to: to.clone(),
                from: point,
            }));
            self.running[at].2 = to;
        }
    }

    /// One thing done to what the log has made so far, as the dice say.
    fn step(&mut self) {
        match self.dice.roll(25) {
            22 => self.give_back(),
            23 | 24 => self.moving(),
            0 | 1 => self.running(),
            2..=4 => {
                let layer = self.some_layer();
                let by = self.worker();
                self.grant(layer, by);
            }
            5 | 6 => {
                let layer = self.some_layer();
                let by = self.worker();
                let written: Vec<proto::Segment> =
                    (0..self.dice.roll(3)).map(|_| self.place()).collect();
                let told = match (&layer.name, self.dice.roll(3)) {
                    (Some(proto::stored_layer_name::Name::State(point)), 0) => {
                        Reported::Kept(point.clone())
                    }
                    _ => Reported::Whole(layer.clone()),
                };
                self.told(by, told, layer, &written);
            }
            7 => {
                let disk = self.some_disk();
                let next = self.dice.roll(1_000);
                self.report(Reported::Frozen(proto::reported::Frozen {
                    frozen: disk.clone(),
                    live: format!("{disk}-live{next}"),
                }));
            }
            8 => {
                let layer = self.some_layer();
                let node = self.worker();
                let segments = (0..1 + self.dice.roll(4))
                    .map(|_| {
                        let place = self.place();
                        Log::at(&place)
                    })
                    .collect();
                self.report(Reported::GivenBack(proto::reported::GivenBack {
                    runs: Vec::new(),
                    layer: Some(layer),
                    segments,
                    node: String::from(node),
                }));
            }
            9 => {
                let by = self.worker();
                let layers = (0..self.dice.roll(4)).map(|_| self.some_layer()).collect();
                let at = self.sequence.saturating_sub(self.dice.roll(5));
                self.sequence += 1;
                let sequence = self.sequence;
                self.push(C::Reported(proto::Reported {
                    reported: Some(Reported::Local(proto::reported::Local {
                        layers,
                        incarnation: 1,
                        sequence: at,
                        ..Default::default()
                    })),
                    by: String::from(by),
                    incarnation: 1,
                    sequence,
                    made_of: None,
                }));
            }
            10 => {
                let machine = self.some_machine();
                let layers = (0..1 + self.dice.roll(3))
                    .map(|step| format!("{machine}-mem{step}"))
                    .collect();
                self.report(Reported::Regions(proto::Regions {
                    machine,
                    are: vec![proto::MemoryRegion {
                        at: 0,
                        size: 1 << 30,
                        layers,
                    }],
                    ..Default::default()
                }));
            }
            11 => {
                let machine = self.some_machine();
                let point = format!("{}-{}", machine.replacen('m', "p", 1), self.dice.roll(3));
                self.push(C::CaptureMachine(proto::CaptureMachine {
                    machine: machine.clone(),
                    point: point.clone(),
                    disks: vec![proto::CapturedDisk {
                        name: String::from("boot"),
                        disk: format!("{point}-boot"),
                        live: format!("{point}-live"),
                    }],
                    ..Default::default()
                }));
                if self.dice.chance() {
                    let memory = self.dice.roll(3);
                    self.report(Reported::Taken(proto::TakenHere {
                        point: point.clone(),
                        of: Some(proto::Taken {
                            memory: vec![proto::MemoryRegion {
                                at: 0,
                                size: 1 << 30,
                                layers: vec![format!("{machine}-mem{memory}")],
                            }],
                            disks: Vec::new(),
                        }),
                        machine: String::new(),
                    }));
                }
            }
            12 => {
                let disk = self.some_disk();
                let (copy, live, source) = (
                    self.dice.roll(1_000),
                    self.dice.roll(1_000),
                    self.dice.roll(1_000),
                );
                self.push(C::CopyDisk(proto::CopyDisk {
                    id: format!("{disk}-copy{copy}"),
                    made: None,
                    disk: disk.clone(),
                    described: None,
                    live: format!("{disk}-copylive{live}"),
                    source_live: format!("{disk}-live{source}"),
                }));
            }
            13 => {
                let machine = self.some_machine();
                let on = self.worker();
                match self.dice.roll(3) {
                    0 => {
                        self.push(C::HibernateMachine(proto::HibernateMachine {
                            machine: machine.clone(),
                        }));
                        self.transition(&machine, model::Phase::Hibernated, on);
                    }
                    _ => {
                        self.push(C::StopMachine(proto::StopMachine {
                            machine: machine.clone(),
                            force: true,
                            grace: 0,
                        }));
                        self.transition(&machine, model::Phase::Stopped, on);
                    }
                }
            }
            14 => {
                let machine = self.some_machine();
                let from = self.worker();
                let to = self.worker();
                self.push(C::MoveMachine(proto::MoveMachine {
                    machine: machine.clone(),
                    to: String::from(to),
                    held_still_at_most: None,
                    draining: String::new(),
                }));
                match self.dice.roll(3) {
                    0 => {
                        let point = self.some_point();
                        self.report(Reported::Moved(proto::reported::Moved {
                            machine,
                            to: String::from(to),
                            from: point,
                        }));
                    }
                    1 => {
                        let disk = self.some_disk();
                        let held = (0..self.dice.roll(3)).map(|_| self.place()).collect();
                        self.push(C::Switch(proto::Switch {
                            machine,
                            from: String::from(from),
                            to: String::from(to),
                            volumes: vec![proto::switch::Volume {
                                volume: disk.clone(),
                                live: format!("{disk}-live"),
                                end: 4096,
                                sequence: 1,
                                held,
                            }],
                            incarnation: 0,
                            sequence: 0,
                        }));
                    }
                    _ => self.push(C::BringBack(proto::BringBack {
                        machine,
                        ..Default::default()
                    })),
                }
            }
            15 => {
                let disk = self.some_disk();
                self.push(C::RemoveDisk(proto::RemoveDisk { disk }));
            }
            16 => {
                let machine = self.some_machine();
                self.push(C::RemoveMachine(proto::RemoveMachine { machine }));
            }
            17 => {
                let point = self.some_point();
                self.push(C::RemovePoint(proto::RemovePoint { point }));
            }
            18 => {
                let node = self.worker();
                let disks = (0..1 + self.dice.roll(2))
                    .map(|_| self.some_disk())
                    .collect();
                self.report(Reported::Dropped(proto::reported::Dropped {
                    node: String::from(node),
                    volumes: disks,
                }));
            }
            19 => {
                let node = self.worker();
                match self.dice.roll(4) {
                    0 => self.push(C::Leave(proto::LeaveNode {
                        node: String::from(node),
                    })),
                    _ => self.join(node),
                }
            }
            20 => {
                let machine = self.some_machine();
                let on = self.worker();
                self.transition(&machine, model::Phase::Running, on);
            }
            _ => {
                let disk = self.some_disk();
                let ready = proto::ReadyDisk {
                    disk,
                    size: 0,
                    says: None,
                };
                self.report(Reported::Ready(ready));
            }
        }
    }

    fn join(&mut self, name: &str) {
        let at = WORKERS
            .iter()
            .position(|worker| *worker == name)
            .unwrap_or(0);
        self.push(C::Join(proto::JoinNode {
            name: String::from(name),
            at: format!("10.0.0.{}", 1 + at),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(proto::Applies { from: 1, to: 4 }),
        }));
        self.push(C::Health(proto::FoundHealth {
            node: String::from(name),
            found: proto::Found::Alive as i32,
        }));
    }
}

/// The log of `seed`: workers joined, a network, then `steps` things done.
fn generated(seed: u64, steps: usize) -> Vec<Change> {
    let mut log = Log {
        changes: Vec::new(),
        sequence: 0,
        disks: 0,
        machines: 0,
        dice: Dice(seed),
        granted: Vec::new(),
        running: Vec::new(),
    };
    for worker in WORKERS {
        log.join(worker);
    }
    log.push(C::CreateNetwork(proto::CreateNetwork {
        extern_: None,
        own: None,
        id: String::from("n1"),
        made: None,
        described: None,
        range: None,
    }));
    for _ in 0..steps {
        log.step();
    }
    log.changes
}

/// The chain of digests over what each change of `changes` came to at
/// `rules`, and the state it left, encoded, as `apply_log` makes it.
fn chained(rules: u32, changes: &[Change]) -> (String, usize) {
    let mut state = virtax_cluster::state::State::from(proto::State {
        rules,
        ..Default::default()
    });
    let mut chain = [0u8; 32];
    let mut done = 0;
    let mut places: Vec<(String, u64)> = Vec::new();
    for change in changes {
        let line = match apply(&mut state, change.clone()) {
            Outcome::Done(_) => {
                done += 1;
                String::from("done")
            }
            Outcome::Refused(refusal) => refusal.detail_type,
        };
        let now: Vec<(String, u64)> = state
            .segments()
            .iter()
            .map(|segment| (segment.on.clone(), segment.at))
            .collect();
        assert!(
            now.starts_with(&places),
            "a change moved or took out a place listed before it"
        );
        places = now;
        let mut next = Sha256::new();
        next.update(chain);
        next.update(line.as_bytes());
        next.update(without_maps(&state).encode());
        chain = next.finalize().into();
    }
    (
        chain.iter().map(|byte| format!("{byte:02x}")).collect(),
        done,
    )
}

/// The parts of `state` that hold no map, as a state of their own, as
/// `apply_log` digests them: a map is encoded in no set order.
fn without_maps(state: &State) -> State {
    use virtax_cluster::state::{Layers, Regions, Volumes};
    let mut parts = State::from_ordered(proto::State::default(), state.segments().iter().cloned());
    for taken in state.table::<Taken>().in_order() {
        let Ok(_) = parts.put::<Taken>(taken.clone());
    }
    for layer in state.table::<Layers>().in_order() {
        let Ok(_) = parts.put::<Layers>(layer.clone());
    }
    for volume in state.table::<Volumes>().in_order() {
        let Ok(_) = parts.put::<Volumes>(volume.clone());
    }
    for region in state.table::<Regions>().in_order() {
        let Ok(_) = parts.put::<Regions>(region.clone());
    }
    parts
}

const STEPS: usize = 1_200;

const SEEDS: [u64; 8] = [1, 2, 3, 4, 5, 6, 7, 8];

/// For each seed, the chain c875a118 came to at the fifth rules.
const BEFORE: [(u64, &str); 8] = [
    (
        1,
        "26250cdeb44eca873ddd21b99950a3716b3d13f00f3249d00375e3cf2c59c697",
    ),
    (
        2,
        "a02bfa16f233f67a7185b9ff04a67dbde04581e42157c9c6c347a560dcb5c6ed",
    ),
    (
        3,
        "7596e865c7b66cc26715803cf17f58eca93e83c173b6acc7740c40fe959293e2",
    ),
    (
        4,
        "de1b4b4e04828492dd1b78c7850960f3620d4cfac4316fe6ceff81478b99fab4",
    ),
    (
        5,
        "a4a2e71c12581db37d7461f5a2e350b9231202b40e245ebfa62e3caa5f984b2f",
    ),
    (
        6,
        "65c148bdc9f6968983461cdb52cec166b4368f35ca15401797df21f3c6c1287f",
    ),
    (
        7,
        "c928699f1dd591c85e072eaee99fa903544e1a40c1923514ccd53ebd3c3c10bf",
    ),
    (
        8,
        "70f91d23f332727ebc4aedda461fe5be2f07e672859a50ebb1dbfd05ff0f1eae",
    ),
];

#[test]
fn every_change_of_long_generated_logs_leaves_the_state_the_build_before_left() {
    if let Some(directory) = std::env::var_os("VIRTAX_WRITE_SEGMENTS_LOGS") {
        let directory = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&directory).expect("a directory for the logs");
        for seed in SEEDS {
            let log: Vec<u8> = generated(seed, STEPS)
                .iter()
                .flat_map(Message::encode_length_delimited_to_vec)
                .collect();
            std::fs::write(directory.join(format!("seed-{seed}.log")), log).expect("written");
        }
    }
    assert_eq!(
        BEFORE.iter().map(|(seed, _)| *seed).collect::<Vec<_>>(),
        SEEDS.to_vec(),
        "every seed has its chains"
    );
    for (seed, fifth) in BEFORE {
        let changes = generated(seed, STEPS);
        {
            let (rules, before) = (5, fifth);
            let (chain, done) = chained(rules, &changes);
            assert!(
                done * 4 > changes.len(),
                "seed {seed}, rules {rules}: {done} of {} changes went through",
                changes.len()
            );
            assert_eq!(chain, before, "seed {seed}, rules {rules}");
        }
    }
}

/// The state a log leaves at `rules` after all of it, by this build.
fn left(rules: u32, changes: &[Change]) -> virtax_cluster::state::State {
    let mut state = virtax_cluster::state::State::from(proto::State {
        rules,
        ..Default::default()
    });
    for change in changes {
        apply(&mut state, change.clone());
    }
    state
}

fn fixture(name: &str) -> virtax_cluster::state::State {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("segments-same")
        .join(name);
    virtax_cluster::state::State::decode(&std::fs::read(path).expect("the fixture"))
        .expect("a state")
}

/// Whole, maps and all, two logs end where they ended at c875a118, at the
/// fifth rules.
#[test]
fn two_generated_logs_end_in_the_whole_state_the_build_before_left() {
    assert!(fixture("seed-1.fifth") == left(5, &generated(1, STEPS)));
    assert!(fixture("seed-2.fifth") == left(5, &generated(2, STEPS)));
}
