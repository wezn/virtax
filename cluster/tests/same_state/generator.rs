//! Long logs of every kind of change, generated from a seed: what the pool
//! is told and asked (grants, wholes and kept states with and without their
//! places, freezes, give-backs, what a worker's storage keeps, memory and
//! points taken, copies, captures, moves and switches), and everything else
//! the cluster keeps: nodes joining, draining, held and leaving, networks,
//! disks and images, machines through every phase and alteration, points,
//! secret stores, keys, sign-ins, sessions and pairings, ports, gateways,
//! hosts, zones and their records, registry credentials, the cluster's own
//! names, held addresses and raises of the rules.

use super::{model, proto};
use proto::{Change, change::Change as C, reported::Reported};

struct Dice(std::cell::Cell<u64>);

impl Dice {
    fn roll(&self, sides: u64) -> u64 {
        let next = self
            .0
            .get()
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0.set(next);
        (next >> 33) % sides
    }

    fn chance(&self) -> bool {
        self.roll(2) == 0
    }

    fn pick<'a>(&self, from: &'a [&'a str]) -> &'a str {
        from[self.roll(from.len() as u64) as usize]
    }
}

/// The fifth rules, which [`generated_raising`] raises a log to.
const FIFTH: u32 = 5;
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
    /// How many of each other thing were made: networks, stores, keys,
    /// people, zones, hosts, ports, gateways, credentials, images.
    made: [u64; 10],
    /// The time the next change is made at, in seconds.
    now: i64,
    /// The rules the log is made for: what a build that applies them says
    /// it applies.
    rules: u32,
    /// Whether a machine hibernated is now and then kept and captured as
    /// well ([`generated_holding_every_kind`]).
    every_kind: bool,
    /// How many of each thing that shares a container are made where one
    /// is ([`generated_scaled`]): 1 in every other log.
    scale: u64,
    /// The places in `changes` of what the scale added.
    extras: Vec<usize>,
    /// Every disk asked to be made from an image, with the image.
    from_image: Vec<(String, u64)>,
    /// Every point a capture was asked for, with the worker it was taken on.
    captured: Vec<(String, String)>,
    /// The step before which the log raises the rules to the fifth, if it
    /// does ([`generated_raising`]).
    raise_at: Option<usize>,
    /// The place in `changes` of that raise, once made.
    raised: Option<usize>,
    /// How many networks connected to a fabric were asked for, from the
    /// seventh rules: c0, c1 and on.
    connected: u64,
    /// Every node the log has asked to join, as first asked, in that order:
    /// those a raise joins again and whose build it says again.
    joined: Vec<proto::JoinNode>,
}

impl Log {
    /// The newest rules a node of this log's build applies: the fourth, or
    /// the rules the log is made for when they are newer.
    fn newest(&self) -> u32 {
        self.rules.max(4)
    }

    fn push(&mut self, change: C) {
        if let C::Join(join) = &change
            && !join.name.is_empty()
            && !self.joined.iter().any(|known| known.name == join.name)
        {
            self.joined.push(join.clone());
        }
        self.changes.push(Change {
            change: Some(change),
        });
    }

    /// Pushes a change the scale adds: one that rolls no dice, so that the
    /// log goes on as the log of scale 1 does.
    fn push_extra(&mut self, change: C) {
        self.extras.push(self.changes.len());
        self.push(change);
    }

    /// `scale - 1` more hosts in `zone`, made like a host of the log but
    /// with no certificate, nothing described and no dice rolled.
    fn more_hosts_in(&mut self, zone: u64, machine: &str) {
        for _ in 1..self.scale {
            let id = self.another(HOSTS);
            self.push_extra(C::CreateHost(proto::CreateHost {
                id: format!("host{id}"),
                made: self.time(),
                hostname: format!("h{id}.zone{zone}.example"),
                mode: proto::Mode::Http as i32,
                to: Some(proto::HostTarget {
                    machine: String::from(machine),
                    port: 8080,
                }),
                certificate: None,
                from: None,
                proxy_protocol: None,
                described: None,
                wakes: None,
            }));
        }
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
            granted: Some(first.clone()),
            to: Some(layer),
            by: String::from(by),
            also: also.clone(),
            ..Default::default()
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
        let size = Some(model::Size {
            cpus: 1,
            memory: 1 << 30,
            most: None,
        });
        let from = match self.dice.chance() {
            true => model::start::From::Efi(model::FromEfi {
                disk: disk.clone(),
                size,
            }),
            false => model::start::From::Oci(Box::new(model::FromOci {
                disk: disk.clone(),
                size,
                inside: Some(model::Inside {
                    run: Some(model::Run {
                        command: vec![String::from("/bin/sh")],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            })),
        };
        self.push(C::CreateMachine(proto::CreateMachine {
            id: format!("m{m}"),
            made: None,
            start: Some(model::Start { from: Some(from) }),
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
        let own = self.own_places(i, 0, 1 + self.dice.roll(3));
        self.grant_these(disk_layer(&format!("{disk}-live")), on, own);
        self.running.push((format!("m{m}"), disk, String::from(on)));
    }

    /// Places no other disk's are, for the live layer of disk `disk`: the
    /// `from`th to the `from + count`th, beyond the places drawn at random.
    fn own_places(&self, disk: u64, from: u64, count: u64) -> Vec<proto::Segment> {
        (from..from + count)
            .map(|at| proto::Segment {
                on: String::from(POOLS[(disk % 2) as usize]),
                at: ((1 << 12) + disk * 16 + at) << 26,
                r#use: None,
            })
            .collect()
    }

    /// Grants `layer` to `by` at `places`, stamped.
    fn grant_these(
        &mut self,
        layer: proto::StoredLayerName,
        by: &str,
        places: Vec<proto::Segment>,
    ) {
        let Some((first, also)) = places.split_first() else {
            return;
        };
        self.stamped(
            by,
            Reported::Granted(proto::reported::Granted {
                granted: Some(first.clone()),
                to: Some(layer.clone()),
                by: String::from(by),
                also: also.to_vec(),
                ..Default::default()
            }),
            None,
        );
        self.granted.push((String::from(by), layer, places));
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
            layer: Some(layer),
            segments,
            node,
            ..Default::default()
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
        let to = WORKERS
            .iter()
            .filter(|worker| **worker != from)
            .nth(self.dice.roll(2) as usize)
            .map_or_else(String::new, |worker| String::from(*worker));
        if self.dice.chance() {
            if self.dice.chance() {
                let other = String::from(to.as_str());
                let number = disk.trim_start_matches('d').parse::<u64>().unwrap_or(0);
                let theirs = self.own_places(number, 8, 1 + self.dice.roll(2));
                self.grant_these(disk_layer(&format!("{disk}-live")), &other, theirs);
            }
            self.push(C::MoveMachine(proto::MoveMachine {
                machine: machine.clone(),
                to: to.clone(),
                held_still_at_most: None,
                ..Default::default()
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
            let in_memory = self.grant(memory_layer(&memory), &from);
            self.report(Reported::Taken(proto::TakenHere {
                point: point.clone(),
                of: Some(proto::Taken {
                    memory: vec![proto::MemoryRegion {
                        at: 0,
                        size: 1 << 30,
                        layers: vec![memory.clone()],
                    }],
                    disks: Vec::new(),
                }),
                machine: String::new(),
            }));
            self.captured.push((point.clone(), from.clone()));
            let whole = self.dice.chance();
            if whole {
                let named = proto::Places {
                    places: in_memory.iter().map(Log::at).collect(),
                };
                self.stamped(&from, Reported::Whole(memory_layer(&memory)), Some(named));
            }
            if whole || self.dice.chance() {
                let live = disk_layer(&format!("{disk}-live"));
                let written: Vec<proto::Segment> = self
                    .granted
                    .iter()
                    .filter(|(by, layer, _)| *by == from && *layer == live)
                    .flat_map(|(_, _, places)| places.iter().cloned())
                    .collect();
                let named = proto::Places {
                    places: written.iter().map(Log::at).collect(),
                };
                self.stamped(&from, Reported::Whole(live), Some(named));
            }
            if whole || self.dice.chance() {
                let layer = state_layer(&point);
                let written = self.grant(layer.clone(), &from);
                self.told(&from, Reported::Kept(point.clone()), layer, &written);
            }
            self.push(C::MoveMachine(proto::MoveMachine {
                machine: machine.clone(),
                to: to.clone(),
                held_still_at_most: None,
                ..Default::default()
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
        self.now += 1 + self.dice.roll(90) as i64;
        let fabric = self.rules >= 7 || (self.rules == 6 && self.raise_at.is_some());
        if fabric && self.dice.roll(5) == 0 {
            self.fabric();
            return;
        }
        if self.dice.roll(8) < 3 {
            self.other();
            return;
        }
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
                    layer: Some(layer),
                    segments,
                    node: String::from(node),
                    ..Default::default()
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
                        if self.every_kind && self.dice.roll(3) == 0 {
                            self.kept_then_captured();
                        }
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
                    ..Default::default()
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
                    _ => match self.dice.chance() {
                        true => self.push(C::BringBack(proto::BringBack {
                            machine,
                            ..Default::default()
                        })),
                        false => self.report(Reported::Stayed(proto::reported::Stayed {
                            machine,
                            why: String::from("the destination refused"),
                            doing: proto::Doing::Move as i32,
                            at: self.time(),
                            ..Default::default()
                        })),
                    },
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
                let point = self.captured_point();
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
            applies: Some(proto::Applies {
                from: 1,
                to: self.newest(),
            }),
        }));
        self.push(C::Health(proto::FoundHealth {
            node: String::from(name),
            found: proto::Found::Alive as i32,
        }));
    }
}

/// The log of `seed`: workers joined, a network, then `steps` things done.
pub fn generated(seed: u64, steps: usize, rules: u32) -> Vec<Change> {
    logged(seed, steps, rules, false, 1, None).0
}

/// [`generated`] with `scale` hosts made where it makes one, in the same
/// zone, and `scale` records set where it sets one: each change marked
/// `true` where the scale added it. Without those, the changes are those of
/// [`generated`] one for one, of the same kinds, since what is added rolls
/// no dice; they name other things only where they pick one of the hosts.
#[allow(dead_code, reason = "only the written test uses it")]
pub fn generated_scaled(seed: u64, steps: usize, rules: u32, scale: u64) -> Vec<(Change, bool)> {
    let (changes, extras, _) = logged(seed, steps, rules, false, scale.max(1), None);
    changes
        .into_iter()
        .enumerate()
        .map(|(at, change)| (change, extras.binary_search(&at).is_ok()))
        .collect()
}

/// [`generated`] with, before its coverage at the end, a control node's
/// build with what it applies and a machine hibernated, its hibernation kept
/// and the machine captured: a log whose last state also holds rows that the
/// coverage takes out again where it writes them itself (what is carried, a
/// control node's applies), for a test that needs rows of every kind in one
/// state. The same_state logs never use it.
#[allow(dead_code, reason = "only the snapshot test in agreeing.rs uses it")]
pub fn generated_holding_every_kind(seed: u64, steps: usize, rules: u32) -> Vec<Change> {
    logged(seed, steps, rules, true, 1, None).0
}

/// The log of `seed` at the fourth rules, as [`generated`] makes it, raised
/// to the fifth halfway through its steps (before its coverage when it has
/// none): every node it asked to join is joined again, found alive and
/// says again its build, now one that applies the fifth rules, and the
/// rules are raised, so that
/// every step a part takes at the raise
/// ([`virtax_cluster::rules::fifth::AT_THE_RAISE`]) is taken in a state
/// that holds rows. The log goes on as one made for the
/// fifth rules, its dice rolled as in the log at the fourth, so that up to
/// the raise it is that log change for change. With the place of the raise
/// in the log.
#[allow(dead_code, reason = "only the same_state test uses it")]
pub fn generated_raising(seed: u64, steps: usize) -> (Vec<Change>, usize) {
    let (changes, _, raised) = logged(seed, steps, 4, false, 1, Some(steps / 2));
    (
        changes,
        raised.expect("the log raises the rules to the fifth"),
    )
}

/// The log of `seed` at the sixth rules, with what a build of the seventh
/// may put in it before they are agreed (networks said to be connected,
/// endpoints said), raised to the seventh by its middle step, every node
/// first saying its build applies them, and going on with the fabric's
/// steps: the raise in the middle of a log. Also where the change at the
/// raise is.
#[allow(
    dead_code,
    reason = "only the tests of the raise to the seventh use it"
)]
pub fn generated_raising_to_seventh(seed: u64, steps: usize) -> (Vec<Change>, usize) {
    let (changes, _, raised) = logged(seed, steps, 6, false, 1, Some(steps / 2));
    (
        changes,
        raised.expect("the log raises the rules to the seventh"),
    )
}

fn logged(
    seed: u64,
    steps: usize,
    rules: u32,
    every_kind: bool,
    scale: u64,
    raise_at: Option<usize>,
) -> (Vec<Change>, Vec<usize>, Option<usize>) {
    let mut log = Log {
        rules,
        changes: Vec::new(),
        sequence: 0,
        disks: 0,
        machines: 0,
        dice: Dice(std::cell::Cell::new(seed)),
        granted: Vec::new(),
        running: Vec::new(),
        made: [0; 10],
        now: 1_765_000_000,
        from_image: Vec::new(),
        captured: Vec::new(),
        every_kind,
        scale,
        extras: Vec::new(),
        raise_at,
        raised: None,
        joined: Vec::new(),
        connected: 0,
    };
    for (at, worker) in WORKERS.iter().enumerate() {
        log.join(worker);
        let newest = log.newest();
        log.push(C::Built(proto::Built {
            node: String::from(*worker),
            build: String::from("build0"),
            applies: Some(proto::Applies {
                from: 1,
                to: newest,
            }),
            size: None,
        }));
        log.push(C::Capacity(proto::Capacity {
            node: String::from(*worker),
            cpus: 64,
            memory_total: 512 << 30,
            memory_in_use: Some(0),
            segment: 64 << 20,
            pool: POOLS
                .iter()
                .map(|pool| proto::PoolStretch {
                    pool: String::from(*pool),
                    from: (at as u64) << 40,
                    to: (at as u64 + 1) << 40,
                })
                .collect(),
            volumes: POOLS
                .iter()
                .map(|pool| proto::PoolSeen {
                    pool: String::from(*pool),
                    size: 4 << 40,
                })
                .collect(),
            ..Default::default()
        }));
    }
    log.push(C::CreateNetwork(proto::CreateNetwork {
        extern_: None,
        own: None,
        id: String::from("n1"),
        made: None,
        described: None,
        range: None,
    }));
    log.waiting_for_room();
    log.leaving_with_places();
    log.room_over_free_places();
    log.gateway_on_held_addresses();
    for at in 0..steps {
        if log.raise_at == Some(at) {
            log.raised();
        }
        log.step();
    }
    if log.raise_at == Some(steps) {
        log.raised();
    }
    log.coverage();
    if log.rules >= 7 {
        log.covered_two_scopes();
    }
    (log.changes, log.extras, log.raised)
}

const NETWORKS: usize = 0;
const STORES: usize = 1;
const KEYS: usize = 2;
const PEOPLE: usize = 3;
const ZONES: usize = 4;
const HOSTS: usize = 5;
const PORTS: usize = 6;
const GATEWAYS: usize = 7;
const CREDENTIALS: usize = 8;
const IMAGES: usize = 9;

impl Log {
    fn time(&self) -> Option<prost_types::Timestamp> {
        Some(prost_types::Timestamp {
            seconds: self.now,
            nanos: 0,
        })
    }

    fn later(&self, seconds: i64) -> Option<prost_types::Timestamp> {
        Some(prost_types::Timestamp {
            seconds: self.now + seconds,
            nanos: 0,
        })
    }

    /// A new thing of `kind`, by its number.
    fn another(&mut self, kind: usize) -> u64 {
        self.made[kind] += 1;
        self.made[kind] - 1
    }

    /// A thing of `kind` made before, or one never made.
    fn some(&mut self, kind: usize) -> u64 {
        self.dice.roll(self.made[kind] + 1)
    }

    fn described(&mut self) -> Option<model::Described> {
        let mut labels = std::collections::HashMap::new();
        for _ in 0..self.dice.roll(4) {
            labels.insert(
                format!("k{}", self.dice.roll(6)),
                format!("v{}", self.dice.roll(6)),
            );
        }
        Some(model::Described {
            name: self
                .dice
                .chance()
                .then(|| format!("name{}", self.dice.roll(20))),
            labels: Some(model::Labels { labels }),
            tags: Some(model::Tags {
                tags: (0..self.dice.roll(3))
                    .map(|tag| format!("t{tag}"))
                    .collect(),
            }),
        })
    }

    fn net(&mut self, name: &str) -> proto::NewNet {
        let network = self.some(NETWORKS);
        proto::NewNet {
            name: String::from(name),
            network: format!("n{network}"),
            address: format!("10.2.{}.{}", self.dice.roll(4), 2 + self.dice.roll(200)),
            ..Default::default()
        }
    }

    /// Something done that is not of the pool, as the dice say.
    fn other(&mut self) {
        match self.dice.roll(24) {
            0 => self.nodes(),
            1 => self.networks(),
            2 | 3 => self.disks(),
            4..=7 => self.machines(),
            8 => self.points(),
            9 => self.stores(),
            10 => self.keys(),
            11 => self.people(),
            12 => self.ports(),
            13 => self.gateways(),
            14 => self.hosts(),
            15 | 16 => self.zones(),
            17 => self.credentials(),
            18 => self.own_names(),
            19 => match self.dice.chance() {
                true => self.addresses(),
                false => self.room(),
            },
            20 => self.images(),
            21 => match self.dice.roll(3) {
                0 => self.acme(),
                _ => self.images(),
            },
            22 => match self.dice.roll(3) {
                0 => self.memory(),
                _ => self.burst(),
            },
            _ => self.raise(),
        }
    }

    fn nodes(&mut self) {
        let node = String::from(self.worker());
        if self.dice.roll(3) == 0 {
            self.extra();
            return;
        }
        match self.dice.roll(11) {
            0 => self.push(C::Drain(proto::DrainNode { node })),
            1 => self.push(C::Undrain(proto::UndrainNode { node })),
            2 => self.push(C::Exclude(proto::ExcludeNode { node })),
            3 => self.push(C::Include(proto::IncludeNode { node })),
            4 => self.push(C::Health(proto::FoundHealth {
                node,
                found: match self.dice.roll(4) {
                    0 => proto::Found::Dead,
                    _ => proto::Found::Alive,
                } as i32,
            })),
            5 => self.push(C::Built(proto::Built {
                node,
                build: format!("build{}", self.dice.roll(3)),
                applies: Some(proto::Applies {
                    from: 1,
                    to: match self.dice.roll(4) {
                        0 => 3,
                        _ => self.newest(),
                    },
                }),
                size: None,
            })),
            8 => self.report(Reported::RoomWanted(proto::reported::RoomWanted { node })),
            9 => {
                let pool = String::from(self.dice.pick(&POOLS));
                let (from, to) = match self.dice.roll(4) {
                    0 => {
                        let from = self.dice.roll(64) << 30;
                        (from, from + (1 << 30))
                    }
                    _ => {
                        let from = self.dice.roll(PLACES) << 26;
                        (from, from + ((1 + self.dice.roll(3)) << 26))
                    }
                };
                self.report(Reported::RoomGiven(proto::reported::RoomGiven {
                    node,
                    piece: Some(proto::PoolStretch { pool, from, to }),
                }));
            }
            6 => self.push(C::NodeHeld(proto::NodeHeld {
                node,
                held: self.dice.chance().then(|| String::from("a newer change")),
            })),
            _ => self.push(C::Capacity(proto::Capacity {
                node,
                cpus: 8 + self.dice.roll(8) as u32,
                memory_total: (16 + self.dice.roll(16)) << 30,
                memory_in_use: Some(self.dice.roll(16) << 30),
                segment: 64 << 20,
                pool: POOLS
                    .iter()
                    .map(|pool| proto::PoolStretch {
                        pool: String::from(*pool),
                        from: 0,
                        to: (8 + self.dice.roll(8)) << 30,
                    })
                    .collect(),
                volumes: POOLS
                    .iter()
                    .map(|pool| proto::PoolSeen {
                        pool: String::from(*pool),
                        size: (64 + self.dice.roll(64)) << 30,
                    })
                    .collect(),
                ..Default::default()
            })),
        }
    }

    /// What the seventh rules are for, as the dice say: networks connected
    /// to a fabric with ranges right and wrong, their targets changed, the
    /// workers' endpoints with sessions up and down, nets of connected
    /// networks plugged and unplugged, and machines started and woken, which
    /// placement puts only where a session is up. Made only in a log at the
    /// seventh rules or newer, so that no log below them changes.
    fn fabric(&mut self) {
        let vni = 10_042 + self.dice.roll(3) as u32;
        let target = |dice: &Dice| format!("65000:{}", 10_000 + dice.roll(4));
        match self.dice.roll(10) {
            0 | 1 => {
                let id = self.connected;
                self.connected += 1;
                let range = match self.dice.roll(16) {
                    0 => None,
                    1 => Some(String::from("10.64.1.0/24")),
                    2 => Some(String::from("172.16.0.0/22")),
                    _ => Some(format!(
                        "172.{}.{}.0/24",
                        16 + self.dice.roll(4),
                        self.dice.roll(6)
                    )),
                };
                let (import, export) = match self.dice.roll(20) {
                    0 => (Vec::new(), vec![target(&self.dice)]),
                    1 => (vec![String::from("70000:70000")], vec![target(&self.dice)]),
                    _ => (vec![target(&self.dice)], vec![target(&self.dice)]),
                };
                let described = self.described();
                self.push(C::CreateNetwork(proto::CreateNetwork {
                    id: format!("c{id}"),
                    made: self.time(),
                    described,
                    range,
                    extern_: Some(model::Extern {
                        kind: Some(model::extern_::Kind::Evpn(model::Evpn {
                            vni: if self.dice.roll(30) == 0 { 0 } else { vni },
                            import,
                            export,
                        })),
                    }),
                    own: Some(String::from("10.64.0.0/10")),
                }));
            }
            2 => {
                let network = match self.dice.roll(4) {
                    0 => format!("n{}", self.some(NETWORKS)),
                    _ => format!("c{}", self.dice.roll(self.connected.max(1))),
                };
                let import = self.dice.chance().then(|| model::Targets {
                    targets: (0..self.dice.roll(3)).map(|_| target(&self.dice)).collect(),
                });
                let export = self.dice.chance().then(|| model::Targets {
                    targets: vec![target(&self.dice)],
                });
                self.push(C::UpdateNetwork(proto::UpdateNetwork {
                    network,
                    described: None,
                    extern_: Some(model::ExternChange {
                        kind: Some(model::extern_change::Kind::Evpn(model::EvpnChange {
                            import,
                            export,
                        })),
                    }),
                }));
            }
            3 | 4 => {
                let node = match self.dice.roll(12) {
                    0 => String::from("nobody"),
                    _ => String::from(self.worker()),
                };
                let endpoint = (self.dice.roll(6) != 0).then(|| proto::EndpointSeen {
                    r#as: 4_200_001_000 + self.dice.roll(3) as u32,
                    endpoint: format!("192.0.2.{}", 1 + self.dice.roll(3)),
                    links: (0..1 + self.dice.roll(2))
                        .map(|link| proto::LinkSeen {
                            link: format!("ens6f{link}np{link}"),
                            up: self.dice.roll(3) != 0,
                        })
                        .collect(),
                });
                self.push(C::EndpointSaid(proto::EndpointSaid { node, endpoint }));
            }
            5 | 6 => {
                let machine = match self.running.len() as u64 {
                    0 => self.some_machine(),
                    count => self.running[self.dice.roll(count) as usize].0.clone(),
                };
                let network = match self.dice.roll(5) {
                    0 => format!("n{}", self.some(NETWORKS)),
                    _ => format!("c{}", self.dice.roll(self.connected.max(1))),
                };
                let address = match self.dice.roll(6) {
                    0 | 1 if network.starts_with('n') => {
                        format!("172.16.{}.{}", self.dice.roll(2), 2 + self.dice.roll(4))
                    }
                    0 => format!("172.16.{}.{}", self.dice.roll(2), 2 + self.dice.roll(4)),
                    _ => String::new(),
                };
                self.push(C::PlugDevice(proto::PlugDevice {
                    machine,
                    device: Some(proto::NewDevice {
                        kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                            name: format!("eth{}", 1 + self.dice.roll(3)),
                            network,
                            address,
                            pick_from: String::from("10.64.0.0/10"),
                            ..Default::default()
                        })),
                    }),
                }));
            }
            7 => {
                let machine = self.some_machine();
                self.push(C::UnplugDevice(proto::UnplugDevice {
                    machine,
                    name: format!("eth{}", self.dice.roll(4)),
                }));
            }
            8 => {
                let machine = self.some_machine();
                let on = match self.dice.chance() {
                    true => String::new(),
                    false => String::from(self.worker()),
                };
                self.push(C::StartMachine(proto::StartMachine { machine, on }));
            }
            _ => {
                let machine = self.some_machine();
                let on = String::from(self.worker());
                self.push(C::WakeMachine(proto::WakeMachine { machine, on }));
            }
        }
    }

    /// What a build of the seventh rules may put in a network's making
    /// below them, by the network's number and no dice, so that the log is
    /// otherwise the one it always was: what it is connected to and the
    /// addresses it is judged against, the latter alone, or neither. A build
    /// below the seventh drops both; the fixtures, written by the build
    /// before, hold this build to that.
    fn said_of_a_fabric_below_seventh(&self, id: u64) -> (Option<model::Extern>, Option<String>) {
        if self.rules >= 7 {
            return (None, None);
        }
        let evpn = || model::Extern {
            kind: Some(model::extern_::Kind::Evpn(model::Evpn {
                vni: 10_042,
                import: vec![String::from("65000:10042")],
                export: vec![String::from("65000:10042")],
            })),
        };
        match id % 3 {
            1 => (Some(evpn()), Some(String::from("10.64.0.0/10"))),
            2 => (None, Some(String::from("10.64.0.0/10"))),
            _ => (None, None),
        }
    }

    fn networks(&mut self) {
        match self.dice.roll(4) {
            0 | 1 => {
                let id = self.another(NETWORKS);
                let described = self.described();
                let (extern_, own) = self.said_of_a_fabric_below_seventh(id);
                self.push(C::CreateNetwork(proto::CreateNetwork {
                    extern_,
                    own,
                    id: format!("n{id}"),
                    made: self.time(),
                    described,
                    range: None,
                }));
            }
            2 => {
                let network = self.some(NETWORKS);
                let described = self.described();
                let extern_ = (self.rules < 7 && network % 2 == 1).then(|| model::ExternChange {
                    kind: Some(model::extern_change::Kind::Evpn(model::EvpnChange {
                        import: Some(model::Targets {
                            targets: vec![String::from("65000:1")],
                        }),
                        export: None,
                    })),
                });
                self.push(C::UpdateNetwork(proto::UpdateNetwork {
                    extern_,
                    network: format!("n{network}"),
                    described,
                }));
            }
            _ => {
                let network = self.some(NETWORKS);
                self.push(C::RemoveNetwork(proto::RemoveNetwork {
                    network: format!("n{network}"),
                }));
            }
        }
    }

    fn disks(&mut self) {
        let disk = self.some_disk();
        match self.dice.roll(6) {
            0 => self.push(C::GrowDisk(proto::GrowDisk {
                disk,
                size: (2 + self.dice.roll(8)) << 30,
            })),
            1 => {
                let described = self.described();
                self.push(C::UpdateDisk(proto::UpdateDisk { disk, described }));
            }
            2 => self.report(Reported::DiskWaiting(proto::reported::DiskWaiting {
                disk,
                why: self.dice.chance().then(|| String::from("no room")),
            })),
            3 => self.report(Reported::Failed(proto::reported::Failed {
                failed: disk,
                why: String::from("could not be made"),
            })),
            4 => {
                let i = self.disks;
                self.disks += 1;
                self.push(C::CreateDisk(proto::CreateDisk {
                    id: format!("d{i}"),
                    made: self.time(),
                    size: (1 + self.dice.roll(4)) << 30,
                    described: None,
                    live: format!("d{i}-live"),
                    base: format!("d{i}-base"),
                }));
            }
            _ => self.report(Reported::Ready(proto::ReadyDisk {
                disk,
                size: self.dice.roll(4) << 30,
                says: None,
            })),
        }
    }

    fn machines(&mut self) {
        let machine = self.some_machine();
        let on = String::from(self.worker());
        match self.dice.roll(16) {
            0 => self.push(C::StartMachine(proto::StartMachine { machine, on })),
            1 => self.push(C::PauseMachine(proto::PauseMachine { machine })),
            2 => self.push(C::ResumeMachine(proto::ResumeMachine { machine })),
            3 => self.push(C::WakeMachine(proto::WakeMachine { machine, on })),
            4 => self.push(C::ResizeMachine(proto::ResizeMachine {
                machine,
                cpus: self.dice.chance().then(|| 1 + self.dice.roll(4) as u32),
                memory: self.dice.chance().then(|| (1 + self.dice.roll(4)) << 30),
            })),
            5 => {
                let name = format!("eth{}", 1 + self.dice.roll(3));
                let net = self.net(&name);
                self.push(C::PlugDevice(proto::PlugDevice {
                    machine,
                    device: Some(proto::NewDevice {
                        kind: Some(proto::new_device::Kind::Net(net)),
                    }),
                }));
            }
            6 => {
                let disk = self.some_disk();
                self.push(C::PlugDevice(proto::PlugDevice {
                    machine,
                    device: Some(proto::NewDevice {
                        kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                            name: format!("vd{}", self.dice.roll(3)),
                            disk,
                            mount_at: None,
                        })),
                    }),
                }));
            }
            7 => self.push(C::UnplugDevice(proto::UnplugDevice {
                machine,
                name: match self.dice.chance() {
                    true => format!("eth{}", self.dice.roll(4)),
                    false => format!("vd{}", self.dice.roll(3)),
                },
            })),
            8 => self.push(C::SetEgress(proto::SetEgress {
                machine,
                net: String::from("eth0"),
                egress: Some(model::Egress {
                    egress: Some(model::egress::Egress::Everything(self.dice.chance())),
                }),
            })),
            9 => {
                let mut env = std::collections::HashMap::new();
                for _ in 0..self.dice.roll(4) {
                    env.insert(
                        format!("E{}", self.dice.roll(5)),
                        model::EnvValue {
                            env_value: Some(model::env_value::EnvValue::Value(format!(
                                "x{}",
                                self.dice.roll(9)
                            ))),
                        },
                    );
                }
                self.push(C::SetEnvironment(proto::SetEnvironment {
                    machine,
                    environment: Some(model::Environment {
                        env,
                        ..Default::default()
                    }),
                }));
            }
            10 => {
                let described = self.described();
                self.push(C::UpdateMachine(proto::UpdateMachine {
                    machine,
                    described,
                }));
            }
            11 => self.report(Reported::Waiting(proto::reported::Waiting {
                machine,
                why: self
                    .dice
                    .chance()
                    .then(|| String::from("no worker has room")),
            })),
            12 => self.report(Reported::Ended(proto::Ended {
                machine,
                how: Some(match self.dice.chance() {
                    true => proto::ended::How::Code(self.dice.roll(3) as i32),
                    false => proto::ended::How::Signal(String::from("SIGKILL")),
                }),
            })),
            13 => self.transition(&machine, model::Phase::Paused, &on),
            14 => {
                let phase = match self.dice.roll(3) {
                    0 => model::Phase::Stopped,
                    1 => model::Phase::Hibernated,
                    _ => model::Phase::Running,
                };
                self.transition(&machine, phase, &on);
            }
            _ => self.running(),
        }
    }

    /// A new machine hibernated where it runs, its hibernation taken and
    /// kept in the pool under its hidden point, then the machine captured
    /// while hibernated: the point captured carries the hidden one.
    fn kept_then_captured(&mut self) {
        self.running();
        let (machine, disk, on) = self.running.last().cloned().expect("the machine just made");
        let (machine, on) = (machine.as_str(), on.as_str());
        self.push(C::HibernateMachine(proto::HibernateMachine {
            machine: String::from(machine),
        }));
        self.transition(machine, model::Phase::Hibernated, on);
        let live = disk_layer(&format!("{disk}-live"));
        let written: Vec<proto::Segment> = self
            .granted
            .iter()
            .filter(|(by, layer, _)| by == on && *layer == live)
            .flat_map(|(_, _, places)| places.iter().cloned())
            .collect();
        let named = proto::Places {
            places: written.iter().map(Log::at).collect(),
        };
        self.stamped(on, Reported::Whole(live), Some(named));
        let hidden = format!("{machine}.hibernate.{}", self.dice.roll(3));
        let memory = format!("{machine}-mem{}", self.dice.roll(3));
        self.report(Reported::Taken(proto::TakenHere {
            point: hidden.clone(),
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
        let written = self.grant(state_layer(&hidden), on);
        let named = proto::Places {
            places: written.iter().map(Log::at).collect(),
        };
        self.stamped(on, Reported::Kept(hidden), Some(named));
        let point = format!("{}-{}", machine.replacen('m', "p", 1), self.dice.roll(3));
        self.push(C::CaptureMachine(proto::CaptureMachine {
            machine: String::from(machine),
            point: point.clone(),
            disks: vec![proto::CapturedDisk {
                name: String::from("boot"),
                disk: format!("{point}-boot"),
                live: format!("{point}-live"),
            }],
            ..Default::default()
        }));
    }

    /// A point a capture was asked for, now and then one never asked for.
    fn captured_point(&mut self) -> String {
        match (self.captured.is_empty(), self.dice.roll(4)) {
            (false, 0..=2) => {
                let at = self.dice.roll(self.captured.len() as u64) as usize;
                self.captured[at].0.clone()
            }
            _ => self.some_point(),
        }
    }

    fn points(&mut self) {
        if !self.captured.is_empty() && self.dice.chance() {
            let at = self.dice.roll(self.captured.len() as u64) as usize;
            let (point, on) = self.captured[at].clone();
            let layer = state_layer(&point);
            let written = self.grant(layer.clone(), &on);
            self.told(&on, Reported::Kept(point), layer, &written);
            return;
        }
        let point = self.captured_point();
        let described = self.described();
        self.push(C::UpdatePoint(proto::UpdatePoint { point, described }));
    }

    fn memory(&mut self) {
        let machine = self.some_machine();
        let layer = format!("{machine}-mem{}", self.dice.roll(3));
        let on = String::from(self.worker());
        match self.dice.chance() {
            true => self.report(Reported::Here(proto::reported::Here { here: layer, on })),
            false => self.report(Reported::Gone(proto::reported::Gone { gone: layer, on })),
        }
    }

    fn secret(&mut self) -> model::SecretRef {
        let store = self.some(STORES);
        model::SecretRef {
            store: format!("s{store}"),
            name: format!("SECRET{}", self.dice.roll(4)),
        }
    }

    fn stores(&mut self) {
        match self.dice.roll(6) {
            0 => {
                let id = self.another(STORES);
                let described = self.described();
                self.push(C::CreateStore(proto::CreateStore {
                    id: format!("s{id}"),
                    made: self.time(),
                    sealed: (0..self.dice.roll(3))
                        .map(|at| (format!("SECRET{at}"), vec![at as u8; 12]))
                        .collect(),
                    described,
                }));
            }
            1 | 2 => {
                let secret = Some(self.secret());
                self.push(C::SetSecret(proto::SetSecret {
                    secret,
                    sealed: vec![self.dice.roll(255) as u8; 12],
                    made: self.time(),
                }));
            }
            3 => {
                let secret = Some(self.secret());
                self.push(C::RemoveSecret(proto::RemoveSecret { secret }));
            }
            4 => {
                let store = self.some(STORES);
                let described = self.described();
                self.push(C::UpdateStore(proto::UpdateStore {
                    store: format!("s{store}"),
                    described,
                }));
            }
            _ => {
                let store = self.some(STORES);
                self.push(C::RemoveStore(proto::RemoveStore {
                    store: format!("s{store}"),
                }));
            }
        }
    }

    fn keys(&mut self) {
        let person = format!("person{}", self.some(PEOPLE));
        match self.dice.roll(4) {
            0 | 1 => {
                let id = self.another(KEYS);
                let described = self.described();
                self.push(C::CreateKey(proto::CreateKey {
                    id: format!("k{id}"),
                    of: person,
                    made: self.time(),
                    expires: self.later(86_400),
                    described,
                    hash: vec![id as u8; 32],
                }));
            }
            2 => {
                let key = self.some(KEYS);
                let described = self.described();
                self.push(C::UpdateKey(proto::UpdateKey {
                    key: format!("k{key}"),
                    of: person,
                    described,
                }));
            }
            _ => {
                let key = self.some(KEYS);
                self.push(C::RevokeKey(proto::RevokeKey {
                    key: format!("k{key}"),
                    of: person,
                }));
            }
        }
    }

    fn person(&mut self) -> proto::Person {
        let id = self.some(PEOPLE);
        proto::Person {
            id: format!("person{id}"),
            email: format!("person{id}@example.com"),
            name: None,
        }
    }

    fn session(&mut self) -> proto::StartSession {
        let person = Some(self.person());
        proto::StartSession {
            person,
            hash: vec![self.dice.roll(8) as u8; 32],
            until: self.later(3_600),
        }
    }

    fn people(&mut self) {
        match self.dice.roll(8) {
            0 => {
                self.another(PEOPLE);
                let session = self.session();
                self.push(C::StartSession(session));
            }
            1 => {
                let session = self.session();
                self.push(C::StartSession(session));
            }
            2 => {
                let person = self.person();
                self.push(C::SignOut(proto::SignOut {
                    person: person.id,
                    hash: vec![self.dice.roll(8) as u8; 32],
                }));
            }
            3 => {
                let attempt = self.dice.roll(6);
                self.push(C::BeginSignIn(proto::BeginSignIn {
                    attempt: Some(proto::SignInAttempt {
                        id: format!("attempt{attempt}"),
                        nonce: format!("nonce{attempt}"),
                        until: self.later(30 * 86_400),
                    }),
                    made: self.time(),
                }));
            }
            4 => self.push(C::TakeSignIn(proto::TakeSignIn {
                attempt: format!("attempt{}", self.dice.roll(6)),
                made: self.time(),
            })),
            5 => {
                let pairing = self.dice.roll(6);
                self.push(C::Pair(proto::Pair {
                    pairing: Some(proto::WaitingPairing {
                        id: format!("pairing{pairing}"),
                        code: format!("CODE{pairing}"),
                        what: None,
                        since: self.time(),
                        until: self.later(30 * 86_400),
                        approved: None,
                    }),
                    made: self.time(),
                }));
            }
            6 => {
                let session = Some(self.session());
                self.push(C::ApprovePairing(proto::ApprovePairing {
                    code: format!("CODE{}", self.dice.roll(6)),
                    session,
                    token: vec![7; 16],
                    made: self.time(),
                }));
            }
            _ => self.push(C::TakePairing(proto::TakePairing {
                pairing: format!("pairing{}", self.dice.roll(6)),
                made: self.time(),
            })),
        }
    }

    fn ports(&mut self) {
        match self.dice.roll(3) {
            0 | 1 => {
                let id = self.another(PORTS);
                let machine = self.some_machine();
                let described = self.described();
                self.push(C::AllocatePort(proto::AllocatePort {
                    id: format!("port{id}"),
                    made: self.time(),
                    ask: Some(self.allocation()),
                    to: Some(proto::Target {
                        machine,
                        net: String::from("eth0"),
                        port: 8000 + self.dice.roll(3) as u32,
                    }),
                    from: None,
                    described,
                }));
            }
            _ => {
                let port = self.some(PORTS);
                self.push(C::ReleasePort(proto::ReleasePort {
                    port: format!("port{port}"),
                }));
            }
        }
    }

    fn gateways(&mut self) {
        match self.dice.roll(3) {
            0 | 1 => {
                let id = self.another(GATEWAYS);
                let machine = self.some_machine();
                let described = self.described();
                self.push(C::CreateGateway(proto::CreateGateway {
                    id: format!("gw{id}"),
                    made: self.time(),
                    ask: Some(self.allocation()),
                    to: Some(machine),
                    from: None,
                    keys: Vec::new(),
                    host_key: Some(proto::gateway::HostKey {
                        key: format!("ssh-ed25519 KEY{id}"),
                        fingerprint: format!("SHA256:{id}"),
                    }),
                    sealed_host_key: vec![id as u8; 16],
                    described,
                }));
            }
            _ => {
                let gateway = self.some(GATEWAYS);
                self.push(C::RemoveGateway(proto::RemoveGateway {
                    gateway: format!("gw{gateway}"),
                }));
            }
        }
    }

    fn hosts(&mut self) {
        match self.dice.roll(3) {
            0 | 1 => {
                let id = self.another(HOSTS);
                let machine = self.some_machine();
                let zone = self.some(ZONES);
                let described = self.described();
                let mode = self.dice.roll(3);
                let certificate = (mode != 2).then(|| proto::HostCertificate {
                    choice: Some(proto::host_certificate::Choice::Issued(proto::IssuedFor {
                        id: format!("cert{id}"),
                        made: self.time(),
                        issuer: Some(self.issuer()),
                    })),
                });
                self.push(C::CreateHost(proto::CreateHost {
                    id: format!("host{id}"),
                    made: self.time(),
                    hostname: match self.dice.roll(4) {
                        0 => format!("w{id}.h3.zone2.example"),
                        _ => format!("h{id}.zone{zone}.example"),
                    },
                    mode: mode as i32,
                    to: Some(proto::HostTarget {
                        machine: machine.clone(),
                        port: 8080,
                    }),
                    certificate,
                    from: None,
                    proxy_protocol: None,
                    described,
                    wakes: None,
                }));
                self.more_hosts_in(zone, &machine);
            }
            _ => {
                let host = self.some(HOSTS);
                self.push(C::RemoveHost(proto::RemoveHost {
                    host: format!("host{host}"),
                }));
            }
        }
    }

    fn zones(&mut self) {
        match self.dice.roll(5) {
            0 => {
                let id = self.another(ZONES);
                let described = self.described();
                self.push(C::CreateZone(proto::CreateZone {
                    id: format!("zone{id}"),
                    made: self.time(),
                    domain: format!("zone{id}.example"),
                    name_servers: Vec::new(),
                    described,
                }));
            }
            1 | 2 => {
                let zone = self.some(ZONES);
                self.push(C::SetRecord(proto::SetRecord {
                    zone: format!("zone{zone}"),
                    name: format!("r{}.zone{zone}.example", self.dice.roll(5)),
                    kind: proto::RecordKind::A as i32,
                    values: vec![format!("192.0.2.{}", 1 + self.dice.roll(200))],
                    ttl: 300,
                }));
                for more in 1..self.scale {
                    self.push_extra(C::SetRecord(proto::SetRecord {
                        zone: format!("zone{zone}"),
                        name: format!("r{}.zone{zone}.example", 4 + more),
                        kind: proto::RecordKind::A as i32,
                        values: vec![String::from("192.0.2.250")],
                        ttl: 300,
                    }));
                }
            }
            3 => {
                let zone = self.some(ZONES);
                self.push(C::UnsetRecord(proto::UnsetRecord {
                    zone: format!("zone{zone}"),
                    name: format!("r{}.zone{zone}.example", self.dice.roll(5)),
                    kind: proto::RecordKind::A as i32,
                }));
            }
            _ => {
                let zone = self.some(ZONES);
                self.push(C::RemoveZone(proto::RemoveZone {
                    zone: format!("zone{zone}"),
                }));
            }
        }
    }

    fn credentials(&mut self) {
        match self.dice.roll(3) {
            0 | 1 => {
                let id = self.another(CREDENTIALS);
                self.push(C::CreateCredential(proto::CreateCredential {
                    credential: Some(model::RegistryCredential {
                        id: format!("cred{id}"),
                        registry: format!("registry{}.example", self.dice.roll(3)),
                        username: format!("user{id}"),
                        secret: None,
                        name: format!("cred{id}"),
                        labels: std::collections::HashMap::new(),
                        tags: Vec::new(),
                        made: self.time(),
                    }),
                    sealed: vec![id as u8; 12],
                }));
            }
            _ => {
                let credential = self.some(CREDENTIALS);
                self.push(C::RemoveCredential(proto::RemoveCredential {
                    credential: format!("cred{credential}"),
                }));
            }
        }
    }

    fn own_names(&mut self) {
        let names = (0..self.dice.roll(3))
            .map(|at| {
                let which = self.dice.roll(2);
                proto::set_own_names::Named {
                    name: Some(proto::OwnName {
                        hostname: format!("own{at}-{which}.example"),
                        certificate: format!("owncert{at}-{which}"),
                        ..Default::default()
                    }),
                    issuer: Some(self.issuer()),
                }
            })
            .collect();
        self.push(C::SetOwnNames(proto::SetOwnNames {
            names,
            made: self.time(),
        }));
    }

    fn addresses(&mut self) {
        let node = String::from(match self.dice.roll(4) {
            0 => "i1",
            _ => self.worker(),
        });
        let held = (0..self.dice.roll(3))
            .map(|_| proto::RangeHeld {
                range: String::from(self.dice.pick(&["web", "web2", "edge"])),
                address: format!("198.51.100.{}", 1 + self.dice.roll(10)),
                ..Default::default()
            })
            .collect();
        let dns = self.dice.chance().then(|| proto::Dns {
            address: format!("198.51.100.{}", 50 + self.dice.roll(4)),
            name: format!("ns{}.example", self.dice.roll(4)),
        });
        self.push(C::HoldAddresses(proto::HoldAddresses { node, held, dns }));
    }

    /// The issuer's account, and proofs of the names of the certificates
    /// hosts asked for.
    fn acme(&mut self) {
        match self.dice.roll(3) {
            0 => self.push(C::AcmeAccount(proto::AcmeAccount {
                issuer: format!("issuer{}", self.dice.roll(3)),
                directory: String::from("https://acme.example/directory"),
                credentials: vec![1 + self.dice.roll(200) as u8; 16],
            })),
            _ => {
                let host = self.some(HOSTS);
                let token = self.dice.roll(1 << 20);
                self.push(C::Prove(proto::Prove {
                    certificate: format!("cert{host}"),
                    dns: Vec::new(),
                    http: vec![proto::Http01 {
                        token: format!("token{token}"),
                        answer: format!("answer{token}"),
                        hostname: format!("h{host}.zone{}.example", self.dice.roll(3)),
                        certificate: format!("cert{host}"),
                    }],
                }));
            }
        }
    }

    /// Machines that wait for room together, and a stop that frees room for
    /// exactly one of them: two machines run on w1 and stop, so that w1 holds
    /// their disks; a larger one fills w1; both are asked to start again, and
    /// wait for w1, which holds their disks; the larger one stops.
    fn waiting_for_room(&mut self) {
        for worker in WORKERS {
            self.push(C::Capacity(proto::Capacity {
                node: String::from(worker),
                cpus: 64,
                memory_total: 512 << 30,
                memory_in_use: Some(0),
                overcommit: Some(proto::Overcommit {
                    most: Some(proto::overcommit::Most::Times(1.0)),
                }),
                segment: 64 << 20,
                ..Default::default()
            }));
        }
        let mut made = Vec::new();
        for memory in [300u64, 300, 400] {
            let i = self.disks;
            self.disks += 1;
            let m = self.machines;
            self.machines += 1;
            let machine = format!("m{m}");
            self.push(C::CreateDisk(proto::CreateDisk {
                id: format!("d{i}"),
                made: self.time(),
                size: 1 << 30,
                described: None,
                live: format!("d{i}-live"),
                base: format!("d{i}-base"),
            }));
            self.report(Reported::Ready(proto::ReadyDisk {
                disk: format!("d{i}"),
                size: 0,
                says: None,
            }));
            self.push(C::CreateMachine(proto::CreateMachine {
                id: machine.clone(),
                made: self.time(),
                start: Some(model::Start {
                    from: Some(model::start::From::Efi(model::FromEfi {
                        disk: format!("d{i}"),
                        size: Some(model::Size {
                            cpus: 1,
                            memory: memory << 30,
                            most: None,
                        }),
                    })),
                }),
                described: None,
                devices: Vec::new(),
                on: String::from("w1"),
            }));
            self.transition(&machine, model::Phase::Running, "w1");
            if memory == 300 {
                self.push(C::StopMachine(proto::StopMachine {
                    machine: machine.clone(),
                    force: true,
                    grace: 0,
                }));
                self.transition(&machine, model::Phase::Stopped, "w1");
            }
            made.push(machine);
        }
        for machine in &made[..2] {
            self.push(C::StartMachine(proto::StartMachine {
                machine: machine.clone(),
                on: String::new(),
            }));
        }
        self.push(C::StopMachine(proto::StopMachine {
            machine: made[2].clone(),
            force: true,
            grace: 0,
        }));
        self.transition(&made[2], model::Phase::Stopped, "w1");
    }

    /// A gateway given an address from the range for ports: on the seeded
    /// states every such address is held by two nodes, so the node it is
    /// held by is the first holder the cluster finds.
    fn gateway_on_held_addresses(&mut self) {
        let id = self.another(GATEWAYS);
        self.push(C::CreateGateway(proto::CreateGateway {
            id: format!("gw{id}"),
            made: self.time(),
            ask: Some(proto::Allocation {
                seed: 7,
                ..self.allocation()
            }),
            to: None,
            from: None,
            keys: Vec::new(),
            host_key: Some(proto::gateway::HostKey {
                key: format!("ssh-ed25519 KEY{id}"),
                fingerprint: format!("SHA256:{id}"),
            }),
            sealed_host_key: vec![id as u8; 16],
            described: None,
        }));
    }

    /// A worker gives back room in which the only places listed are free:
    /// it is granted a place, gives it back, and then gives back the piece of
    /// room around it, which the cluster takes since nothing there is used.
    fn room_over_free_places(&mut self) {
        let place = proto::Segment {
            on: String::from("storage-1"),
            at: 30 << 26,
            r#use: None,
        };
        let layer = memory_layer("room-mem");
        self.grant_these(layer.clone(), "w1", vec![place.clone()]);
        self.report(Reported::GivenBack(proto::reported::GivenBack {
            layer: Some(layer),
            segments: vec![Log::at(&place)],
            node: String::from("w1"),
            ..Default::default()
        }));
        self.report(Reported::RoomGiven(proto::reported::RoomGiven {
            node: String::from("w1"),
            piece: Some(proto::PoolStretch {
                pool: String::from("storage-1"),
                from: 30 << 26,
                to: 31 << 26,
            }),
        }));
    }

    /// A worker that joins, is granted places for a layer of memory and a
    /// layer of a point's state that nothing refers to, and drains and
    /// leaves holding them: only its leaving frees them.
    fn leaving_with_places(&mut self) {
        let node = "w6";
        self.push(C::Join(proto::JoinNode {
            name: String::from(node),
            at: String::from("10.0.0.6"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(proto::Applies {
                from: 1,
                to: self.newest(),
            }),
        }));
        self.push(C::Health(proto::FoundHealth {
            node: String::from(node),
            found: proto::Found::Alive as i32,
        }));
        for (at, layer) in [memory_layer("orphan-mem0"), state_layer("orphan-point")]
            .into_iter()
            .enumerate()
        {
            let places = (0..2)
                .map(|k| proto::Segment {
                    on: String::from(POOLS[at % 2]),
                    at: ((1 << 13) + at as u64 * 4 + k) << 26,
                    r#use: None,
                })
                .collect();
            self.grant_these(layer, node, places);
        }
        self.push(C::Drain(proto::DrainNode {
            node: String::from(node),
        }));
        self.push(C::Leave(proto::LeaveNode {
            node: String::from(node),
        }));
    }

    /// Machines asked for without a worker, several at once and large, so
    /// that the cluster picks their workers and some wait for room until
    /// others stop.
    fn burst(&mut self) {
        for _ in 0..2 + self.dice.roll(4) {
            let i = self.disks;
            self.disks += 1;
            let m = self.machines;
            self.machines += 1;
            self.push(C::CreateDisk(proto::CreateDisk {
                id: format!("d{i}"),
                made: self.time(),
                size: 1 << 30,
                described: None,
                live: format!("d{i}-live"),
                base: format!("d{i}-base"),
            }));
            self.report(Reported::Ready(proto::ReadyDisk {
                disk: format!("d{i}"),
                size: 0,
                says: None,
            }));
            self.push(C::CreateMachine(proto::CreateMachine {
                id: format!("m{m}"),
                made: self.time(),
                start: Some(model::Start {
                    from: Some(model::start::From::Efi(model::FromEfi {
                        disk: format!("d{i}"),
                        size: Some(model::Size {
                            cpus: 1,
                            memory: (64 + self.dice.roll(4) * 64) << 30,
                            most: None,
                        }),
                    })),
                }),
                described: None,
                devices: Vec::new(),
                on: String::new(),
            }));
        }
        for _ in 0..self.dice.roll(3) {
            let back = 1 + self.dice.roll(8);
            let machine = format!("m{}", self.machines.saturating_sub(back));
            self.push(C::StopMachine(proto::StopMachine {
                machine: machine.clone(),
                force: true,
                grace: 0,
            }));
            for worker in WORKERS {
                self.transition(&machine, model::Phase::Stopped, worker);
            }
        }
        for _ in 0..self.dice.roll(4) {
            let back = 1 + self.dice.roll(12);
            let machine = format!("m{}", self.machines.saturating_sub(back));
            self.push(C::StartMachine(proto::StartMachine {
                machine,
                on: String::new(),
            }));
        }
    }

    /// A worker gives back room, now and then where places are listed.
    fn room(&mut self) {
        let at = self.dice.roll(WORKERS.len() as u64);
        let node = String::from(WORKERS[at as usize]);
        let pool = String::from(self.dice.pick(&POOLS));
        let (from, to) = match self.dice.roll(3) {
            0 => {
                let from = (at << 40) + (self.dice.roll(64) << 30);
                (from, from + (1 << 30))
            }
            _ => {
                let from = self.dice.roll(PLACES) << 26;
                (from, from + ((1 + self.dice.roll(3)) << 26))
            }
        };
        self.report(Reported::RoomGiven(proto::reported::RoomGiven {
            node,
            piece: Some(proto::PoolStretch { pool, from, to }),
        }));
    }

    fn allocation(&self) -> proto::Allocation {
        proto::Allocation {
            range: Some(proto::RangeConfig {
                name: String::from("ports"),
                r#use: proto::RangeUse::Ports as i32,
                blocks: vec![String::from("203.0.113.0/28")],
                only: Vec::new(),
            }),
            protocol: 0,
            address: None,
            port: Some(model::PortOrRange {
                port_or_range: Some(model::port_or_range::PortOrRange::Port(
                    2000 + self.dice.roll(4) as u32,
                )),
            }),
            seed: self.dice.roll(1 << 20),
        }
    }

    /// An allocation of a port from a range of them.
    fn ranged_allocation(&self) -> proto::Allocation {
        proto::Allocation {
            port: Some(model::PortOrRange {
                port_or_range: Some(model::port_or_range::PortOrRange::Ports(model::PortRange {
                    from: 3000,
                    to: 3015,
                })),
            }),
            ..self.allocation()
        }
    }

    fn issuer(&self) -> proto::IssuerChosen {
        proto::IssuerChosen {
            name: String::from("issuer"),
            proof: proto::Proof::Signed as i32,
        }
    }

    /// Nodes beyond the workers machines are placed on: they join, drain,
    /// leave and join again, between the others in the list of members.
    fn extra(&mut self) {
        let (name, kind) = match self.dice.roll(3) {
            0 => ("w4", proto::NodeKind::Worker),
            1 => ("w5", proto::NodeKind::Worker),
            _ => ("i1", proto::NodeKind::Ingress),
        };
        let node = String::from(name);
        match self.dice.roll(3) {
            0 => {
                self.push(C::Join(proto::JoinNode {
                    name: node.clone(),
                    at: format!("10.0.1.{}", 1 + self.dice.roll(9)),
                    kind: kind as i32,
                    applies: Some(proto::Applies {
                        from: 1,
                        to: self.newest(),
                    }),
                }));
                self.push(C::Health(proto::FoundHealth {
                    node,
                    found: proto::Found::Alive as i32,
                }));
            }
            1 => self.push(C::Drain(proto::DrainNode { node })),
            _ => self.push(C::Leave(proto::LeaveNode { node })),
        }
    }

    fn images(&mut self) {
        match self.dice.roll(3) {
            0 | 1 => {
                let i = self.disks;
                self.disks += 1;
                let image = self.some(IMAGES);
                if image == self.made[IMAGES] {
                    self.another(IMAGES);
                }
                let described = self.described();
                self.from_image.push((format!("d{i}"), image));
                self.push(C::DiskFromImage(proto::DiskFromImage {
                    id: format!("d{i}"),
                    made: self.time(),
                    image: format!("registry.example/image{image}:1"),
                    credentials: None,
                    described,
                    live: format!("d{i}-live"),
                    credential: String::new(),
                }));
            }
            2 if self.dice.chance() && !self.from_image.is_empty() => {
                let at = self.dice.roll(self.from_image.len() as u64) as usize;
                let (disk, image) = self.from_image[at].clone();
                self.report(Reported::Resolved(proto::reported::Resolved {
                    disk,
                    digest: format!("sha256:{image:064x}"),
                }));
            }
            _ => {
                let disk = self.some_disk();
                let image = self.some(IMAGES);
                self.report(Reported::Ready(proto::ReadyDisk {
                    disk,
                    size: 1 << 30,
                    says: Some(model::ImageSays {
                        image: format!("registry.example/image{image}:1"),
                        command: vec![String::from("/bin/sh")],
                        ..Default::default()
                    }),
                }));
            }
        }
    }

    /// Every node the log asked to join is joined again (a member stays as
    /// it is, one that left comes back), found alive and says its build
    /// again, one that applies the fifth rules, since a member that has not
    /// said it or is down holds a raise back; and the rules are raised to
    /// them. From here on the log is one made for the fifth rules. Rolls no
    /// dice.
    /// The raise of a raising log: from the sixth rules to the seventh,
    /// otherwise from the fourth to the fifth.
    fn raised(&mut self) {
        match self.rules {
            6 => self.raised_to_seventh(),
            _ => self.raised_to_fifth(),
        }
    }

    /// At the seventh rules: one address held by a net of a network of the
    /// cluster's own and by a net of a connected network, on one machine
    /// that runs on a worker whose endpoint has a session up.
    fn covered_two_scopes(&mut self) {
        self.running();
        let (machine, _, on) = self.running.last().cloned().expect("a machine running");
        self.push(C::EndpointSaid(proto::EndpointSaid {
            node: on,
            endpoint: Some(proto::EndpointSeen {
                r#as: 4_200_001_099,
                endpoint: String::from("192.0.2.99"),
                links: vec![proto::LinkSeen {
                    link: String::from("ens6f0np0"),
                    up: true,
                }],
            }),
        }));
        self.push(C::CreateNetwork(proto::CreateNetwork {
            id: String::from("c-two"),
            made: self.time(),
            described: None,
            range: Some(String::from("172.31.0.0/24")),
            extern_: Some(model::Extern {
                kind: Some(model::extern_::Kind::Evpn(model::Evpn {
                    vni: 10_099,
                    import: vec![String::from("65000:10099")],
                    export: vec![String::from("65000:10099")],
                })),
            }),
            own: Some(String::from("10.64.0.0/10")),
        }));
        self.push(C::CreateNetwork(proto::CreateNetwork {
            id: String::from("n-two"),
            made: self.time(),
            ..Default::default()
        }));
        for (name, network) in [("two-c", "c-two"), ("two-n", "n-two")] {
            self.push(C::PlugDevice(proto::PlugDevice {
                machine: machine.clone(),
                device: Some(proto::NewDevice {
                    kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                        name: String::from(name),
                        network: String::from(network),
                        address: String::from("172.31.0.9"),
                        pick_from: String::from("10.64.0.0/10"),
                        ..Default::default()
                    })),
                }),
            }));
        }
    }

    fn raised_to_seventh(&mut self) {
        self.rules = 7;
        let mut named: Vec<String> = Vec::new();
        for change in &self.changes {
            let node = match &change.change {
                Some(C::Join(join)) => &join.name,
                Some(C::Built(built)) => &built.node,
                _ => continue,
            };
            if !named.contains(node) {
                named.push(node.clone());
            }
        }
        for node in named {
            self.push(C::Health(proto::FoundHealth {
                node: node.clone(),
                found: proto::Found::Alive as i32,
            }));
            self.push(C::Built(proto::Built {
                node,
                build: String::from("build7"),
                applies: Some(proto::Applies { from: 1, to: 7 }),
                size: None,
            }));
        }
        self.raised = Some(self.changes.len());
        self.push(C::RaiseRules(proto::RaiseRules { to: 7 }));
    }

    fn raised_to_fifth(&mut self) {
        self.rules = FIFTH;
        for join in self.joined.clone() {
            let node = join.name.clone();
            self.push(C::Join(proto::JoinNode {
                applies: Some(proto::Applies {
                    from: 1,
                    to: self.newest(),
                }),
                ..join
            }));
            self.push(C::Health(proto::FoundHealth {
                node: node.clone(),
                found: proto::Found::Alive as i32,
            }));
            self.push(C::Built(proto::Built {
                node,
                build: String::from("build0"),
                applies: Some(proto::Applies {
                    from: 1,
                    to: self.newest(),
                }),
                size: None,
            }));
        }
        self.raised = Some(self.changes.len());
        self.push(C::RaiseRules(proto::RaiseRules { to: self.newest() }));
    }

    fn raise(&mut self) {
        self.push(C::RaiseRules(proto::RaiseRules {
            to: 2 + self.dice.roll(3) as u32,
        }));
    }
}

/// The state a run of `seed` begins from, at `rules`, whole as a keep
/// writes it (the places and ranges beside the rest, at their fields' numbers, since
/// the agreed state's Rust type may have no field for them): an empty one for
/// seeds 1 to 4 (and every seed below 10 but those), and for seeds 5 to 8 a
/// state as builds before the cluster held each place once may have left:
/// places listed twice (some with the same holder and use, some free),
/// places held by a worker that is no member, and for seeds 7 and 8 a place
/// off the grid of every worker's segments and one beyond a pebibyte.
pub fn start(rules: u32, seed: u64) -> Vec<u8> {
    if seed == 9 {
        #[allow(
            clippy::needless_update,
            reason = "a build before, which make and fit build this with, has fields this one does not"
        )]
        let state = proto::State {
            rules,
            image_names: 3,
            ..Default::default()
        };
        let mut beside = Beside::default();
        stuck_images(&mut beside, &["b", "a", "c"]);
        settled_image(&mut beside, "d");
        return beside.written_after(prost::Message::encode_to_vec(&state));
    }
    if !(5..=8).contains(&seed) && seed < 10 {
        return prost::Message::encode_to_vec(&proto::State {
            rules,
            ..Default::default()
        });
    }
    let place = |on: &str, at: u64, r#use: proto::segment::Use| proto::Segment {
        on: String::from(on),
        at,
        r#use: Some(r#use),
    };
    let free = || proto::segment::Use::Free(proto::segment::Free {});
    let held = |by: &str, layer: &str| {
        proto::segment::Use::Held(proto::segment::Held {
            by: String::from(by),
            layer: Some(disk_layer(layer)),
            incarnation: 1,
            sequence: 0,
        })
    };
    let sealed = |layer: &str| {
        proto::segment::Use::Sealed(proto::segment::Sealed {
            layer: Some(disk_layer(layer)),
        })
    };
    let mut segments = vec![
        place("storage-1", 3 << 26, free()),
        place("storage-1", 3 << 26, held("w1", "d0-live")),
        place("storage-2", 5 << 26, sealed("d0-base")),
        place("storage-2", 5 << 26, free()),
        place("storage-1", 7 << 26, held("w2", "d1-live")),
        place("storage-1", 7 << 26, held("w2", "d1-live")),
        place("storage-2", 9 << 26, free()),
        place("storage-2", 9 << 26, free()),
        place("storage-1", 11 << 26, held("w9", "d2-live")),
        place("storage-2", 12 << 26, held("w9", "stray0")),
    ];
    if matches!(seed, 7 | 8) || (seed >= 10 && seed % 2 == 1) {
        segments.push(place("storage-1", (13 << 26) + 4096, held("w3", "d1-live")));
        segments.push(place("storage-2", (1 << 50) + (2 << 26), sealed("d2-base")));
    }
    let mut state = proto::State {
        rules,
        ..Default::default()
    };
    let mut beside = Beside::default();
    if matches!(seed, 6..=8) || seed >= 10 {
        beside = seeded_beside(&mut state);
    }
    let mut whole = prost::Message::encode_to_vec(&state);
    for segment in &segments {
        prost::encoding::message::encode(PLACES_FIELD, segment, &mut whole);
    }
    beside.written_after(whole)
}

/// The agreed state's field number of its disks.
const DISKS_FIELD: u32 = 4;

/// The agreed state's field number of its volumes.
const VOLUMES_FIELD: u32 = 15;

/// One cpu and 1 GiB that may grow to two cpus and 2 GiB, read from its
/// bytes: the most a size may grow to is a message whose two halves have
/// kept their numbers since before they could be left out, so the same
/// bytes read at every build the harness runs at, whatever its type is
/// called there.
fn growable_size() -> model::Size {
    let mut most = Vec::new();
    prost::encoding::uint32::encode(1, &2, &mut most);
    prost::encoding::uint64::encode(2, &(2 << 30), &mut most);
    let mut size = Vec::new();
    prost::encoding::uint32::encode(1, &1, &mut size);
    prost::encoding::uint64::encode(2, &(1 << 30), &mut size);
    prost::encoding::bytes::encode(3, &most, &mut size);
    <model::Size as prost::Message>::decode(size.as_slice())
        .expect("a size reads from its own bytes")
}

/// The agreed state's field number of its places.
const PLACES_FIELD: u32 = 16;
/// The agreed state's field number of the disks being made.
const MAKING_FIELD: u32 = 21;
/// The agreed state's field number of the images' layers.
const IMAGES_FIELD: u32 = 22;

/// What a start lists beside the rest, in the kinds the agreed state's Rust
/// type may have no field for.
#[derive(Default)]
struct Beside {
    disks: Vec<model::Disk>,
    volumes: Vec<proto::Volume>,
    ranges: Vec<proto::Range>,
    making: Vec<proto::Making>,
    images: Vec<proto::ImageLayer>,
    zones: Vec<proto::Zone>,
}

/// The agreed state's field number of its ranges.
const RANGES_FIELD: u32 = 6;

/// The agreed state's field number of its zones.
const ZONES_FIELD: u32 = 10;

impl Beside {
    /// `whole` with these listed after it, at their fields' numbers.
    fn written_after(&self, mut whole: Vec<u8>) -> Vec<u8> {
        for disk in &self.disks {
            prost::encoding::message::encode(DISKS_FIELD, disk, &mut whole);
        }
        for volume in &self.volumes {
            prost::encoding::message::encode(VOLUMES_FIELD, volume, &mut whole);
        }
        for range in &self.ranges {
            prost::encoding::message::encode(RANGES_FIELD, range, &mut whole);
        }
        for zone in &self.zones {
            prost::encoding::message::encode(ZONES_FIELD, zone, &mut whole);
        }
        for making in &self.making {
            prost::encoding::message::encode(MAKING_FIELD, making, &mut whole);
        }
        for image in &self.images {
            prost::encoding::message::encode(IMAGES_FIELD, image, &mut whole);
        }
        whole
    }
}

/// Images made by no disk yet, each named by the frozen layer of a disk
/// still being made from it, under the names builds before gave them: the
/// first settle gives each a fresh name in one pass, in the order listed,
/// and moves their volumes to it.
fn stuck_images(beside: &mut Beside, names: &[&str]) {
    for name in names {
        let digest = format!("sha256:{}", name.repeat(64));
        let layer = format!("image{name}-1");
        let disk = format!("dimage-{name}");
        beside.images.push(proto::ImageLayer {
            digest: digest.clone(),
            generation: 1,
            layer: layer.clone(),
            made: false,
            size: 0,
            says: None,
            maker: disk.clone(),
        });
        beside.disks.push(model::Disk {
            id: disk.clone(),
            size: 1 << 30,
            ..Default::default()
        });
        beside.volumes.push(proto::Volume {
            name: disk.clone(),
            size: 1 << 30,
            chain: vec![
                proto::ChainLayer {
                    layer,
                    is: proto::chain_layer::Is::Frozen as i32,
                },
                proto::ChainLayer {
                    layer: format!("{disk}-live"),
                    is: proto::chain_layer::Is::Live as i32,
                },
            ],
            ..Default::default()
        });
        beside.making.push(proto::Making {
            disk,
            from: Some(proto::making::From::Image(format!(
                "registry.example/image{name}:1"
            ))),
            credentials: None,
            digest,
        });
    }
}

/// An image made, named by the frozen layer of a ready disk made from it,
/// listed after the stuck ones: no settle names it again, so it stays where
/// it is, and an image the settle moved would come after it.
fn settled_image(beside: &mut Beside, name: &str) {
    let digest = format!("sha256:{}", name.repeat(64));
    let layer = format!("image{name}-1");
    let disk = format!("dimage-{name}");
    beside.images.push(proto::ImageLayer {
        digest,
        generation: 1,
        layer: layer.clone(),
        made: true,
        size: 1 << 30,
        says: None,
        maker: String::new(),
    });
    beside.disks.push(model::Disk {
        id: disk.clone(),
        size: 1 << 30,
        ready: true,
        ..Default::default()
    });
    beside.volumes.push(proto::Volume {
        name: disk.clone(),
        size: 1 << 30,
        chain: vec![
            proto::ChainLayer {
                layer,
                is: proto::chain_layer::Is::Frozen as i32,
            },
            proto::ChainLayer {
                layer: format!("{disk}-live"),
                is: proto::chain_layer::Is::Live as i32,
            },
        ],
        ..Default::default()
    });
}

/// What a state kept by builds before the refusals that keep them out may
/// hold beside its places: two images made and named by no volume, so that
/// both get a fresh name in one pass; two zones, one inside the other; and
/// every address of a range for ports held by two nodes. The images'
/// volumes, makings and layers are given back, to be written at their
/// fields.
fn seeded_beside(state: &mut proto::State) -> Beside {
    let mut beside = Beside::default();
    stuck_images(&mut beside, &["a", "b", "c"]);
    state.image_names = 3;
    for (id, domain) in [
        ("zone-outer", "zone2.example"),
        ("zone-inner", "h3.zone2.example"),
    ] {
        beside.zones.push(proto::Zone {
            id: String::from(id),
            domain: String::from(domain),
            ..Default::default()
        });
    }
    for (name, by) in [("ports", "i1"), ("ports-b", "w1")] {
        beside.ranges.push(proto::Range {
            name: String::from(name),
            r#use: proto::RangeUse::Ports as i32,
            blocks: vec![String::from("203.0.113.0/28")],
            held: (0..16)
                .map(|at| proto::range::Held {
                    address: format!("203.0.113.{at}"),
                    by: String::from(by),
                })
                .collect(),
            ..Default::default()
        });
    }
    beside
}

/// The kinds of change the generator does not make, each with why. A kind
/// listed here is left out of the test that every kind of
/// change is made.
#[allow(
    dead_code,
    reason = "read by same_state alone of the generator's users"
)]
pub const NOT_MADE: &[(&str, &str)] = &[
    (
        "EndpointSaid",
        "of the seventh rules, and the fixtures are logs at rules 5: below them it is refused as an empty change; seventh_rules.rs mixes it into logs at 6 and apply's fabric_tests apply it at 7",
    ),
    (
        "Identify",
        "made only in a log at the sixth rules (covered_sixth), and the fixtures are logs at rules 5 the build before applied; agreeing.rs sends it to a learner at 6, sixth_rules.rs applies it at 5 against the fifth rules",
    ),
    (
        "SetLicense",
        "made only in a log at the sixth rules (covered_sixth), and the fixtures are logs at rules 5 the build before applied; agreeing.rs sends it to a learner at 6, sixth_rules.rs applies it at 5 against the fifth rules",
    ),
];

/// The kinds of change no state can refuse, each with why. Every other kind
/// is refused at least once over the fixtures' runs.
#[allow(
    dead_code,
    reason = "read by same_state alone of the generator's users"
)]
pub const NEVER_REFUSED: &[(&str, &str)] = &[
    (
        "LeaderElected",
        "a leader's election is noted whatever the state",
    ),
    (
        "Reported::GivenBack",
        "places given back that are not the worker's are passed over",
    ),
    (
        "SignOut",
        "signing out a session that is not there is noted as done",
    ),
    (
        "ReportedMany",
        "each report's refusal is part of the answer, never the change's",
    ),
    (
        "Reported::Here",
        "a layer of memory a worker has is noted, known or not",
    ),
    (
        "Reported::Gone",
        "a layer of memory a worker no longer has is noted, known or not",
    ),
    (
        "Reported::Unreadable",
        "a layer that is no image's is passed over, and an image's is made anew",
    ),
];

/// The choices inside a change that no change the generator makes takes in
/// one that goes through, each as `message.oneof=field`, with why.
#[allow(
    dead_code,
    reason = "read by same_state alone of the generator's users"
)]
pub const NESTED_NOT_MADE: &[(&str, &str)] = &[
    (
        "virtax.cluster.Segment.use=free",
        "a change names a place by its pool and offset; what the place is used for is the state's, and no change's is read",
    ),
    (
        "virtax.cluster.Segment.use=held",
        "a change names a place by its pool and offset; what the place is used for is the state's, and no change's is read",
    ),
    (
        "virtax.cluster.Segment.use=sealed",
        "a change names a place by its pool and offset; what the place is used for is the state's, and no change's is read",
    ),
];

/// How many times the coverage that ends every log goes round its kinds of
/// change.
const ROUNDS: u64 = 3;

/// How many names an image can have been given before the one an
/// unreadable layer names: its name has the count of every image's name the
/// cluster made, which the logs keep below this.
const UNREADABLE_WINDOW: u64 = 24;

impl Log {
    /// Every kind of change the steps before never make, or never make go
    /// through or be refused, made after them: each in a state where it goes
    /// through and in one where it is refused, on things made for it, which
    /// are written, changed in place and taken out. It comes after the steps,
    /// so that what the steps make is the same as before it was added.
    fn coverage(&mut self) {
        for round in 0..ROUNDS {
            self.covered_nodes(round);
            self.covered_reports(round);
            self.covered_disks(round);
            let (machine, on) = self.covered_machine(round);
            self.covered_machine_changes(round, &machine, &on);
            self.covered_secrets(round, &machine);
            self.covered_ports(round, &machine);
            self.covered_gateways(round, &machine);
            self.covered_zones_and_hosts(round, &machine, &on);
            self.covered_credentials(round);
            self.covered_certificates(round);
            self.covered_pairing(round);
            self.covered_many(round);
            self.covered_images(round);
            self.covered_stamps(round, &machine, &on);
            if round + 1 == ROUNDS {
                self.covered_volumes_out_of_key_order();
                self.covered_waiting_start(&machine, &on);
                self.covered_failed_disk_under_ready_point();
                self.covered_regions(round);
                self.covered_captures(round);
                self.covered_hibernations(round);
                self.covered_freed_layer(round);
                self.covered_disk_ready_again_under_a_point_ready_before();
                self.covered_hidden_point_tied_on_its_second_report();
            }
        }
    }

    /// A start that waits for its disk, which the worker the machine ran on
    /// still holds, naming another worker: the log ends with it asked on.
    fn covered_waiting_start(&mut self, machine: &str, on: &str) {
        let other = WORKERS
            .iter()
            .find(|worker| **worker != on)
            .copied()
            .unwrap_or(WORKERS[0]);
        self.push(C::StopMachine(proto::StopMachine {
            machine: String::from(machine),
            force: true,
            grace: 0,
        }));
        self.transition(machine, model::Phase::Stopped, on);
        self.push(C::StartMachine(proto::StartMachine {
            machine: String::from(machine),
            on: String::from(other),
        }));
    }

    /// A point captured with its disk, the disk told failed before the
    /// point is whole and kept: the point made ready makes its disk ready
    /// too, failed as it is (apply.rs `settle_points`).
    fn covered_failed_disk_under_ready_point(&mut self) {
        let on = WORKERS[0];
        let disk = format!("d{}", self.disks);
        let i = self.whole_disk(&disk, on);
        let machine = self.running_from(&disk, on);
        let live = disk_layer(&format!("{disk}-live"));
        let written = self.own_places(i, 9, 1);
        self.grant_these(live.clone(), on, written.clone());
        let point = String::from("fpoint");
        self.push(C::CaptureMachine(proto::CaptureMachine {
            machine,
            point: point.clone(),
            disks: vec![proto::CapturedDisk {
                name: String::from("boot"),
                disk: format!("{point}-boot"),
                live: format!("{point}-live"),
            }],
            ..Default::default()
        }));
        let memory = format!("{point}-mem");
        let in_memory = self.own_places(i, 10, 1);
        self.grant_these(memory_layer(&memory), on, in_memory.clone());
        self.report(Reported::Taken(proto::TakenHere {
            point: point.clone(),
            of: Some(proto::Taken {
                memory: vec![proto::MemoryRegion {
                    at: 0,
                    size: 1 << 30,
                    layers: vec![memory.clone()],
                }],
                disks: Vec::new(),
            }),
            machine: String::new(),
        }));
        self.report(Reported::Failed(proto::reported::Failed {
            failed: format!("{point}-boot"),
            why: String::from("could not be made"),
        }));
        for (layer, places) in [(memory_layer(&memory), in_memory), (live, written)] {
            self.stamped(
                on,
                Reported::Whole(layer),
                Some(proto::Places {
                    places: places.iter().map(Log::at).collect(),
                }),
            );
        }
        let kept = state_layer(&point);
        let places = self.own_places(i, 11, 1);
        self.grant_these(kept, on, places.clone());
        self.stamped(
            on,
            Reported::Kept(point),
            Some(proto::Places {
                places: places.iter().map(Log::at).collect(),
            }),
        );
    }

    /// A point made ready, its disk then told failed, and a second point of
    /// the same machine made ready: the settle that makes the second ready
    /// makes the first point's disk ready again, for the point ready before
    /// (apply.rs `settle_points`).
    fn covered_disk_ready_again_under_a_point_ready_before(&mut self) {
        let on = WORKERS[0];
        let disk = format!("d{}", self.disks);
        let i = self.whole_disk(&disk, on);
        let machine = self.running_from(&disk, on);
        let mut frozen = format!("{disk}-live");
        let mut first = None;
        for (n, point) in ["readyagain-a", "readyagain-b"].into_iter().enumerate() {
            let at = 9 + 4 * n as u64;
            let live = disk_layer(&frozen);
            let written = self.own_places(i, at, 1);
            self.grant_these(live.clone(), on, written.clone());
            self.push(C::CaptureMachine(proto::CaptureMachine {
                machine: machine.clone(),
                point: String::from(point),
                disks: vec![proto::CapturedDisk {
                    name: String::from("boot"),
                    disk: format!("{point}-boot"),
                    live: format!("{point}-live"),
                }],
                ..Default::default()
            }));
            let memory = format!("{point}-mem");
            let in_memory = self.own_places(i, at + 1, 1);
            self.grant_these(memory_layer(&memory), on, in_memory.clone());
            self.report(Reported::Taken(proto::TakenHere {
                point: String::from(point),
                of: Some(proto::Taken {
                    memory: vec![proto::MemoryRegion {
                        at: 0,
                        size: 1 << 30,
                        layers: vec![memory.clone()],
                    }],
                    disks: Vec::new(),
                }),
                machine: String::new(),
            }));
            for (layer, places) in [(memory_layer(&memory), in_memory), (live, written)] {
                self.stamped(
                    on,
                    Reported::Whole(layer),
                    Some(proto::Places {
                        places: places.iter().map(Log::at).collect(),
                    }),
                );
            }
            if let Some(first) = first.take() {
                self.report(Reported::Failed(proto::reported::Failed {
                    failed: format!("{first}-boot"),
                    why: String::from("lost after its point was ready"),
                }));
            }
            let places = self.own_places(i, at + 2, 1);
            self.grant_these(state_layer(point), on, places.clone());
            self.stamped(
                on,
                Reported::Kept(String::from(point)),
                Some(proto::Places {
                    places: places.iter().map(Log::at).collect(),
                }),
            );
            first = Some(point);
            frozen = format!("{point}-live");
        }
    }

    /// What a hibernation took, told first while its machine still runs
    /// (held tied to no machine) and told again once the machine is
    /// hibernating: the second report ties it to the machine (apply.rs, the
    /// taken report of a hidden point already held).
    fn covered_hidden_point_tied_on_its_second_report(&mut self) {
        let on = WORKERS[0];
        self.room_on(on);
        let disk = format!("d{}", self.disks);
        self.whole_disk(&disk, on);
        let machine = self.running_from(&disk, on);
        let point = format!("{machine}.hibernate.tied");
        let taken = |log: &mut Log| {
            log.report(Reported::Taken(proto::TakenHere {
                point: point.clone(),
                of: Some(proto::Taken {
                    memory: vec![proto::MemoryRegion {
                        at: 0,
                        size: 1 << 30,
                        layers: vec![format!("{machine}.mem.tied")],
                    }],
                    disks: Vec::new(),
                }),
                machine: machine.clone(),
            }));
        };
        taken(self);
        self.push(C::HibernateMachine(proto::HibernateMachine {
            machine: machine.clone(),
        }));
        taken(self);
    }

    /// `on` alive, a member that takes machines, with room for any.
    fn room_on(&mut self, on: &str) {
        let node = || String::from(on);
        self.push(C::Health(proto::FoundHealth {
            node: node(),
            found: proto::Found::Alive as i32,
        }));
        self.push(C::Undrain(proto::UndrainNode { node: node() }));
        self.push(C::Include(proto::IncludeNode { node: node() }));
        self.push(C::NodeHeld(proto::NodeHeld {
            node: node(),
            held: None,
        }));
        self.push(C::Capacity(proto::Capacity {
            node: node(),
            cpus: 1_024,
            memory_total: 1 << 50,
            memory_in_use: Some(0),
            ..Default::default()
        }));
    }

    /// A disk `disk` made whole on `on` and ready, its base at places of
    /// its own: the number its places are drawn by.
    fn whole_disk(&mut self, disk: &str, on: &str) -> u64 {
        let i = self.disks;
        self.disks += 1;
        self.push(C::CreateDisk(proto::CreateDisk {
            id: String::from(disk),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        }));
        self.whole_layer(&format!("{disk}-base"), on, self.own_places(i, 8, 1));
        self.report(Reported::Ready(proto::ReadyDisk {
            disk: String::from(disk),
            size: 0,
            says: None,
        }));
        i
    }

    /// `layer` granted to `on` at `places` and told whole by it.
    fn whole_layer(&mut self, layer: &str, on: &str, places: Vec<proto::Segment>) {
        self.grant_these(disk_layer(layer), on, places.clone());
        self.stamped(
            on,
            Reported::Whole(disk_layer(layer)),
            Some(proto::Places {
                places: places.iter().map(Log::at).collect(),
            }),
        );
    }

    /// A machine created from `disk` and running on `on`: its name.
    fn running_from(&mut self, disk: &str, on: &str) -> String {
        let m = self.machines;
        self.machines += 1;
        let machine = format!("m{m}");
        self.push(C::CreateMachine(proto::CreateMachine {
            id: machine.clone(),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Oci(Box::new(model::FromOci {
                    disk: String::from(disk),
                    size: Some(growable_size()),
                    inside: Some(model::Inside {
                        run: Some(model::Run {
                            command: vec![String::from("/bin/sh")],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                }))),
            }),
            described: None,
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("n1"),
                    address: format!("10.5.0.{}", 2 + m % 200),
                    ..Default::default()
                })),
            }],
            on: String::from(on),
        }));
        self.transition(&machine, model::Phase::Running, on);
        machine
    }

    fn stopped(&mut self, machine: &str, on: &str) {
        self.push(C::StopMachine(proto::StopMachine {
            machine: String::from(machine),
            force: true,
            grace: 0,
        }));
        self.transition(machine, model::Phase::Stopped, on);
    }

    /// Two states where the first of two volumes in the state's order
    /// decides, each with the volumes made out of their key order:
    /// - a stopped machine whose two disks two workers still hold (one let
    ///   go by the machine it ran on, one unplugged from a machine running
    ///   elsewhere and plugged into it) is started: the first volume held
    ///   says where it goes (place.rs `where_held`);
    /// - a disk running on one worker and its copy, run and stopped on
    ///   another, stand on one layer, and that layer is told empty: the
    ///   first volume says which refusal it gets (apply.rs `empty`).
    fn covered_volumes_out_of_key_order(&mut self) {
        let (one, other) = (WORKERS[0], WORKERS[1]);
        self.room_on(one);
        self.room_on(other);
        self.whole_disk("vol-z", other);
        let elsewhere_disk = format!("d{}", self.disks);
        self.whole_disk(&elsewhere_disk, other);
        let elsewhere = self.running_from(&elsewhere_disk, other);
        self.push(C::PlugDevice(proto::PlugDevice {
            machine: elsewhere.clone(),
            device: Some(proto::NewDevice {
                kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                    name: String::from("data"),
                    disk: String::from("vol-z"),
                    mount_at: None,
                })),
            }),
        }));
        self.push(C::UnplugDevice(proto::UnplugDevice {
            machine: elsewhere,
            name: String::from("data"),
        }));
        self.whole_disk("vol-a", one);
        let machine = self.running_from("vol-a", one);
        self.stopped(&machine, one);
        self.push(C::PlugDevice(proto::PlugDevice {
            machine: machine.clone(),
            device: Some(proto::NewDevice {
                kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                    name: String::from("data"),
                    disk: String::from("vol-z"),
                    mount_at: None,
                })),
            }),
        }));
        self.push(C::StartMachine(proto::StartMachine {
            machine,
            on: String::new(),
        }));

        let source = self.whole_disk("vol-ez", one);
        self.running_from("vol-ez", one);
        let live = self.own_places(source, 9, 1);
        self.grant_these(disk_layer("vol-ez-live"), one, live.clone());
        self.push(C::CopyDisk(proto::CopyDisk {
            id: String::from("vol-ea"),
            made: None,
            disk: String::from("vol-ez"),
            described: None,
            live: String::from("vol-ea-live"),
            source_live: String::from("vol-ez-live2"),
        }));
        self.stamped(
            one,
            Reported::Whole(disk_layer("vol-ez-live")),
            Some(proto::Places {
                places: live.iter().map(Log::at).collect(),
            }),
        );
        let copy = self.running_from("vol-ea", other);
        self.stopped(&copy, other);
        self.report(Reported::Empty(String::from("vol-ez-live")));
    }

    /// The changes only the sixth rules know, in a log made for them alone
    /// (a log at 5 rolls and makes the same as before): the cluster is given
    /// its id, given another that changes nothing, and refused one that is
    /// not 16 bytes; its license is taken out, then set.
    fn covered_sixth(&mut self) {
        self.push(C::Identify(proto::Identify { id: vec![6; 16] }));
        self.push(C::Identify(proto::Identify { id: vec![7; 16] }));
        self.push(C::Identify(proto::Identify { id: vec![6; 8] }));
        self.push(C::SetLicense(proto::SetLicense { text: None }));
        self.push(C::SetLicense(proto::SetLicense {
            text: Some(String::from("virtax-lic1_generated")),
        }));
    }

    fn covered_nodes(&mut self, round: u64) {
        let node = |name: &str| String::from(name);
        self.push(C::LeaderElected(proto::LeaderElected {
            node: format!("ctl-{round}"),
        }));
        self.push(C::Join(proto::JoinNode {
            name: String::new(),
            at: String::from("10.0.9.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        }));
        self.push(C::Join(proto::JoinNode {
            name: node("w9"),
            at: String::from("10.0.9.9"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(proto::Applies { from: 9, to: 9 }),
        }));
        self.push(C::Join(proto::JoinNode {
            name: node("i9"),
            at: String::from("10.0.9.19"),
            kind: proto::NodeKind::Ingress as i32,
            applies: Some(proto::Applies {
                from: 1,
                to: self.newest(),
            }),
        }));
        if virtax_cluster::rules::fifth_number(self.rules) {
            self.push(C::Join(proto::JoinNode {
                name: node("w7"),
                at: String::from("10.0.9.7"),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(proto::Applies { from: 1, to: 4 }),
            }));
        }
        if virtax_cluster::rules::sixth_number(self.rules) {
            self.covered_sixth();
        }
        for name in ["nobody", "i9"] {
            self.push(C::Exclude(proto::ExcludeNode { node: node(name) }));
            self.push(C::Include(proto::IncludeNode { node: node(name) }));
            self.push(C::Undrain(proto::UndrainNode { node: node(name) }));
            self.push(C::Capacity(proto::Capacity {
                node: node(name),
                cpus: 4,
                memory_total: 8 << 30,
                ..Default::default()
            }));
        }
        self.push(C::Health(proto::FoundHealth {
            node: node("nobody"),
            found: proto::Found::Alive as i32,
        }));
        self.push(C::Built(proto::Built {
            node: String::new(),
            build: String::from("build0"),
            applies: None,
            size: None,
        }));
        self.push(C::HoldAddresses(proto::HoldAddresses {
            node: String::new(),
            held: Vec::new(),
            dns: None,
        }));
        self.push(C::HoldAddresses(proto::HoldAddresses {
            node: node("i9"),
            held: vec![proto::RangeHeld {
                range: String::from("web"),
                address: format!("198.51.100.{}", 20 + round),
                ..Default::default()
            }],
            dns: Some(proto::Dns {
                address: format!("198.51.100.{}", 60 + round),
                name: format!("ns{round}.zone0.example"),
            }),
        }));
        let worker = String::from(self.worker());
        for held in [Some(String::from("a newer change")), None] {
            self.push(C::NodeHeld(proto::NodeHeld {
                node: worker.clone(),
                held,
            }));
        }
        self.push(C::NodeHeld(proto::NodeHeld {
            node: node("nobody"),
            held: None,
        }));
        self.push(C::Drain(proto::DrainNode { node: node("w9") }));
        self.push(C::Leave(proto::LeaveNode { node: node("w9") }));
        self.push(C::Join(proto::JoinNode {
            name: node("w8"),
            at: String::from("10.0.9.8"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(proto::Applies {
                from: 1,
                to: self.newest(),
            }),
        }));
        self.push(C::Capacity(proto::Capacity {
            node: node("w8"),
            cpus: 4,
            memory_total: 8 << 30,
            overcommit: Some(proto::Overcommit {
                most: Some(match round % 2 {
                    0 => proto::overcommit::Most::Disabled(true),
                    _ => proto::overcommit::Most::Times(1.5),
                }),
            }),
            segment: 64 << 20,
            pool: POOLS
                .iter()
                .map(|pool| proto::PoolStretch {
                    pool: String::from(*pool),
                    from: 0,
                    to: 1 << 44,
                })
                .collect(),
            volumes: vec![proto::PoolSeen {
                pool: String::from(POOLS[0]),
                size: (4 << 40) + ((1 + round) << 30),
            }],
            ..Default::default()
        }));
        let wanting = String::from(self.worker());
        for wants in [wanting.clone(), String::new(), node("nobody"), node("i9")] {
            self.report(Reported::RoomWanted(proto::reported::RoomWanted {
                node: wants,
            }));
        }
        self.report(Reported::Dropped(proto::reported::Dropped {
            node: String::new(),
            volumes: vec![format!("cdisk{round}")],
        }));
        self.report(Reported::Local(proto::reported::Local {
            layers: Vec::new(),
            incarnation: 1,
            sequence: self.sequence,
            ..Default::default()
        }));
        self.push(C::Health(proto::FoundHealth {
            node: node("w8"),
            found: proto::Found::Dead as i32,
        }));
        self.push(C::Drain(proto::DrainNode { node: node("w8") }));
        self.push(C::Leave(proto::LeaveNode { node: node("w8") }));
        for (build, applies) in [
            (
                format!("ctl-build{round}"),
                Some(proto::Applies {
                    from: 1,
                    to: self.newest(),
                }),
            ),
            (
                format!("ctl-build{round}"),
                Some(proto::Applies { from: 1, to: 3 }),
            ),
            (format!("ctl-other{round}"), None),
        ] {
            self.push(C::Built(proto::Built {
                node: format!("ctl-{}", round % 2),
                build,
                applies,
                size: None,
            }));
        }
        if round + 1 == ROUNDS {
            self.push(C::Built(proto::Built {
                node: String::from("ctl-0"),
                build: String::from("ctl-last"),
                applies: Some(proto::Applies {
                    from: 1,
                    to: self.newest(),
                }),
                size: None,
            }));
        }
        self.push(C::Leave(proto::LeaveNode { node: node("i9") }));
    }

    fn covered_reports(&mut self, round: u64) {
        let worker = String::from(self.worker());
        self.report(Reported::Here(proto::reported::Here {
            here: String::from("m0-mem0"),
            on: String::new(),
        }));
        self.report(Reported::Gone(proto::reported::Gone {
            gone: String::from("m0-mem0"),
            on: String::new(),
        }));
        self.report(Reported::Unreadable(proto::reported::Unreadable {
            layer: format!("stray{round}"),
            why: String::from("its blocks do not read"),
        }));
        self.report(Reported::Unreadable(proto::reported::Unreadable {
            layer: String::new(),
            why: String::new(),
        }));
        let from_image = self.disks;
        self.disks += 1;
        let disk = format!("d{from_image}");
        self.push(C::DiskFromImage(proto::DiskFromImage {
            id: disk.clone(),
            made: self.time(),
            image: format!("registry.example/covered{round}:1"),
            credentials: None,
            described: None,
            live: format!("{disk}-live"),
            credential: String::new(),
        }));
        let stem = format!("c0ffee{round:018x}");
        self.report(Reported::Resolved(proto::reported::Resolved {
            disk,
            digest: format!("sha256:{stem}{:040x}", 0),
        }));
        for minted in 1..=UNREADABLE_WINDOW {
            self.report(Reported::Unreadable(proto::reported::Unreadable {
                layer: format!("image-{stem}-n{minted}"),
                why: String::from("its blocks do not read"),
            }));
        }
        self.report(Reported::RoomWanted(proto::reported::RoomWanted {
            node: worker.clone(),
        }));
        self.report(Reported::Dropped(proto::reported::Dropped {
            node: worker,
            volumes: vec![format!("cdisk{round}")],
        }));
        let empty = self.disks;
        self.disks += 1;
        let disk = format!("d{empty}");
        self.push(C::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        }));
        self.report(Reported::Empty(format!("{disk}-live")));
        self.report(Reported::Frozen(proto::reported::Frozen {
            frozen: disk.clone(),
            live: format!("{disk}-live2"),
        }));
        self.report(Reported::Empty(format!("{disk}-live")));
        self.report(Reported::Empty(String::new()));
    }

    fn covered_disks(&mut self, round: u64) {
        let at = self.disks;
        self.disks += 1;
        let disk = format!("d{at}");
        for url in ["https://images.example/disk.img", ""] {
            let described = self.described();
            self.push(C::DiskFromUrl(proto::DiskFromUrl {
                id: disk.clone(),
                made: self.time(),
                url: String::from(url),
                described,
                live: format!("{disk}-live"),
                base: format!("{disk}-base"),
            }));
        }
        self.push(C::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live{round}"),
            base: format!("{disk}-base{round}"),
        }));
        self.push(C::DiskFromImage(proto::DiskFromImage {
            id: disk.clone(),
            made: self.time(),
            image: String::from("registry.example/image0:1"),
            credentials: None,
            described: None,
            live: format!("{disk}-live{round}"),
            credential: String::new(),
        }));
        self.push(C::CreateStore(proto::CreateStore {
            id: disk.clone(),
            made: self.time(),
            sealed: std::collections::HashMap::new(),
            described: None,
        }));
        self.push(C::CreateKey(proto::CreateKey {
            id: disk,
            of: String::from("person0"),
            made: self.time(),
            expires: self.later(86_400),
            described: None,
            hash: vec![round as u8; 32],
        }));
    }

    /// A disk and a machine that runs from it, from an image, on a worker
    /// the dice pick: its name and the worker.
    fn covered_machine(&mut self, round: u64) -> (String, String) {
        let i = self.disks;
        self.disks += 1;
        let m = self.machines;
        self.machines += 1;
        let disk = format!("d{i}");
        let machine = format!("m{m}");
        let on = String::from(self.worker());
        self.room_on(&on);
        self.push(C::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        }));
        let base = self.own_places(i, 8, 1);
        self.grant_these(disk_layer(&format!("{disk}-base")), &on, base.clone());
        self.stamped(
            &on,
            Reported::Whole(disk_layer(&format!("{disk}-base"))),
            Some(proto::Places {
                places: base.iter().map(Log::at).collect(),
            }),
        );
        self.report(Reported::Ready(proto::ReadyDisk {
            disk: disk.clone(),
            size: 0,
            says: None,
        }));
        self.push(C::CreateMachine(proto::CreateMachine {
            id: machine.clone(),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Oci(Box::new(model::FromOci {
                    disk: disk.clone(),
                    size: Some(growable_size()),
                    inside: Some(model::Inside {
                        run: Some(model::Run {
                            command: vec![String::from("/bin/sh")],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                }))),
            }),
            described: None,
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("n1"),
                    address: format!("10.3.{round}.{}", 2 + m % 200),
                    ..Default::default()
                })),
            }],
            on: on.clone(),
        }));
        self.transition(&machine, model::Phase::Running, &on);
        self.running.push((machine.clone(), disk, on.clone()));
        (machine, on)
    }

    fn covered_machine_changes(&mut self, round: u64, machine: &str, on: &str) {
        let m = || String::from(machine);
        self.push(C::SetNames(proto::SetNames {
            machine: m(),
            net: String::from("eth0"),
            names: vec![format!("web{round}"), format!("www{round}")],
        }));
        self.push(C::SetNames(proto::SetNames {
            machine: m(),
            net: String::from("eth9"),
            names: vec![String::from("nowhere")],
        }));
        for target in [m(), String::from("nobody")] {
            self.push(C::SetServices(proto::SetServices {
                machine: target,
                services: vec![model::UsesService {
                    service: format!("service{round}"),
                    config: None,
                }],
            }));
        }
        self.push(C::ResizeMachine(proto::ResizeMachine {
            machine: m(),
            cpus: Some(2),
            memory: Some(2 << 30),
        }));
        self.push(C::ResizeMachine(proto::ResizeMachine {
            machine: m(),
            cpus: Some(9),
            memory: None,
        }));
        self.push(C::PauseMachine(proto::PauseMachine { machine: m() }));
        self.transition(machine, model::Phase::Paused, on);
        self.push(C::ResumeMachine(proto::ResumeMachine { machine: m() }));
        self.transition(machine, model::Phase::Running, on);
        let block = self.disks;
        self.disks += 1;
        let disk = format!("d{block}");
        self.push(C::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        }));
        self.report(Reported::Ready(proto::ReadyDisk {
            disk: disk.clone(),
            size: 0,
            says: None,
        }));
        self.push(C::PlugDevice(proto::PlugDevice {
            machine: m(),
            device: Some(proto::NewDevice {
                kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                    name: String::from("data"),
                    disk,
                    mount_at: None,
                })),
            }),
        }));
        for name in ["data", "boot", "nothing"] {
            self.push(C::UnplugDevice(proto::UnplugDevice {
                machine: m(),
                name: String::from(name),
            }));
        }
        self.push(C::HibernateMachine(proto::HibernateMachine {
            machine: m(),
        }));
        let hidden = format!("{machine}.h{round}");
        self.report(Reported::Taken(proto::TakenHere {
            point: hidden.clone(),
            of: Some(proto::Taken {
                memory: vec![proto::MemoryRegion {
                    at: 0,
                    size: 1 << 30,
                    layers: vec![format!("{machine}-mem{round}")],
                }],
                disks: Vec::new(),
            }),
            machine: m(),
        }));
        let disk = self
            .running
            .iter()
            .rev()
            .find(|(name, _, _)| name == machine)
            .and_then(|(_, disk, _)| disk.strip_prefix('d')?.parse().ok())
            .unwrap_or(0);
        let written = self.own_places(disk, 12, 1);
        self.grant_these(state_layer(&hidden), on, written.clone());
        self.stamped(
            on,
            Reported::Kept(hidden),
            Some(proto::Places {
                places: written.iter().map(Log::at).collect(),
            }),
        );
        self.transition(machine, model::Phase::Hibernated, on);
        let point = format!("cpoint{round}x{}", self.machines);
        let boot = self
            .running
            .iter()
            .rev()
            .find(|(name, _, _)| name == machine)
            .map(|(_, disk, _)| disk.clone())
            .unwrap_or_default();
        self.report(Reported::Dropped(proto::reported::Dropped {
            node: String::from(on),
            volumes: vec![boot],
        }));
        self.push(C::CaptureMachine(proto::CaptureMachine {
            machine: m(),
            point: point.clone(),
            disks: vec![proto::CapturedDisk {
                name: String::from("boot"),
                disk: format!("{point}-boot"),
                live: format!("{point}-live"),
            }],
            ..Default::default()
        }));
        self.captured.push((point.clone(), String::from(on)));
        let from_point = self.machines;
        self.machines += 1;
        self.push(C::CopyDisk(proto::CopyDisk {
            id: format!("{point}-copy"),
            made: None,
            disk: format!("{point}-boot"),
            described: None,
            live: format!("{point}-copylive"),
            source_live: format!("{point}-live"),
        }));
        self.push(C::CreateMachine(proto::CreateMachine {
            id: format!("m{from_point}"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Point(model::FromPoint {
                    point: point.clone(),
                    disk: format!("{point}-copy"),
                })),
            }),
            described: None,
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("n1"),
                    address: format!("10.4.{round}.{}", 2 + from_point % 200),
                    ..Default::default()
                })),
            }],
            on: String::from(on),
        }));
        if round + 1 < ROUNDS {
            self.push(C::RemovePoint(proto::RemovePoint { point }));
        }
        self.push(C::WakeMachine(proto::WakeMachine {
            machine: m(),
            on: String::new(),
        }));
        self.transition(machine, model::Phase::Running, on);
        self.push(C::WakeMachine(proto::WakeMachine {
            machine: m(),
            on: String::new(),
        }));
        let to = WORKERS
            .iter()
            .find(|worker| **worker != on)
            .copied()
            .unwrap_or(WORKERS[0]);
        for times in 0..2 {
            self.push(C::MoveMachine(proto::MoveMachine {
                machine: m(),
                to: String::from(to),
                held_still_at_most: None,
                ..Default::default()
            }));
            self.report(Reported::Stayed(proto::reported::Stayed {
                machine: m(),
                why: format!("the destination refused, {times}"),
                doing: proto::Doing::Move as i32,
                at: self.time(),
                ..Default::default()
            }));
        }
    }

    fn covered_secrets(&mut self, round: u64, machine: &str) {
        let id = self.another(STORES);
        let store = format!("s{id}");
        let sealed = |names: &[&str], value: u8| -> std::collections::HashMap<String, Vec<u8>> {
            names
                .iter()
                .map(|name| (String::from(*name), vec![value; 12]))
                .collect()
        };
        self.push(C::CreateStore(proto::CreateStore {
            id: store.clone(),
            made: self.time(),
            sealed: sealed(&["CERT", "OLD"], 1),
            described: None,
        }));
        for target in [store.clone(), String::from("nostore")] {
            self.push(C::SetAllSecrets(proto::SetAllSecrets {
                store: target,
                sealed: sealed(&["CERT", "KEY"], 2 + round as u8),
                made: self.time(),
            }));
        }
        let secret = |name: &str| model::SecretRef {
            store: store.clone(),
            name: String::from(name),
        };
        let mut env = std::collections::HashMap::new();
        env.insert(
            String::from("TOKEN"),
            model::EnvValue {
                env_value: Some(model::env_value::EnvValue::Secret(secret("KEY"))),
            },
        );
        self.push(C::SetEnvironment(proto::SetEnvironment {
            machine: String::from(machine),
            environment: Some(model::Environment {
                env,
                ..Default::default()
            }),
        }));
        self.push(C::SetAllSecrets(proto::SetAllSecrets {
            store: store.clone(),
            sealed: sealed(&["CERT"], 9),
            made: self.time(),
        }));
        self.push(C::RemoveSecret(proto::RemoveSecret {
            secret: Some(secret("KEY")),
        }));
        self.push(C::RemoveStore(proto::RemoveStore {
            store: store.clone(),
        }));
        self.push(C::SetEgress(proto::SetEgress {
            machine: String::from(machine),
            net: String::from("eth0"),
            egress: Some(model::Egress {
                egress: Some(model::egress::Egress::Rules(model::Rules {
                    rules: vec![model::Rule {
                        action: model::rule::Action::Allow as i32,
                        to: format!("10.{}.0.0/16", 9 + round),
                        protocol: Some(model::rule::Protocol::Tcp as i32),
                        ports: vec![
                            model::PortOrRange {
                                port_or_range: Some(model::port_or_range::PortOrRange::Port(443)),
                            },
                            model::PortOrRange {
                                port_or_range: Some(model::port_or_range::PortOrRange::Ports(
                                    model::PortRange {
                                        from: 8000,
                                        to: 8099,
                                    },
                                )),
                            },
                        ],
                    }],
                })),
            }),
        }));
    }

    fn covered_ports(&mut self, round: u64, machine: &str) {
        let target = |net: &str| proto::Target {
            machine: String::from(machine),
            net: String::from(net),
            port: 8080 + round as u32,
        };
        let mut ports = Vec::new();
        for ranged in [false, true] {
            let id = self.another(PORTS);
            let port = format!("port{id}");
            let ask = match ranged {
                true => self.ranged_allocation(),
                false => self.allocation(),
            };
            self.push(C::AllocatePort(proto::AllocatePort {
                id: port.clone(),
                made: self.time(),
                ask: Some(ask),
                to: Some(target("eth0")),
                from: None,
                described: None,
            }));
            ports.push(port);
        }
        let port = ports[0].clone();
        for which in ports.into_iter().chain([String::from("noport")]) {
            let described = self.described();
            self.push(C::UpdatePort(proto::UpdatePort {
                port: which.clone(),
                described,
            }));
            self.push(C::PointPort(proto::PointPort {
                port: which.clone(),
                to: Some(proto::Target {
                    port: 9000 + round as u32,
                    ..target("eth0")
                }),
            }));
            self.push(C::AllowPort(proto::AllowPort {
                port: which,
                from: Some(model::AddressBlocks {
                    blocks: vec![format!("192.0.2.{}/32", round)],
                }),
            }));
        }
        self.push(C::PointPort(proto::PointPort {
            port: port.clone(),
            to: Some(target("eth9")),
        }));
        self.push(C::AllowPort(proto::AllowPort {
            port,
            from: Some(model::AddressBlocks {
                blocks: vec![String::from("not a block")],
            }),
        }));
    }

    fn covered_gateways(&mut self, round: u64, machine: &str) {
        let id = self.another(GATEWAYS);
        let gateway = format!("gw{id}");
        self.push(C::CreateGateway(proto::CreateGateway {
            id: gateway.clone(),
            made: self.time(),
            ask: Some(self.allocation()),
            to: Some(String::from(machine)),
            from: None,
            keys: Vec::new(),
            host_key: Some(proto::gateway::HostKey {
                key: format!("ssh-ed25519 KEY{id}"),
                fingerprint: format!("SHA256:{id}"),
            }),
            sealed_host_key: vec![id as u8; 16],
            described: None,
        }));
        let second = self.another(GATEWAYS);
        self.push(C::CreateGateway(proto::CreateGateway {
            id: format!("gw{second}"),
            made: self.time(),
            ask: Some(self.ranged_allocation()),
            to: Some(String::from(machine)),
            from: None,
            keys: Vec::new(),
            host_key: Some(proto::gateway::HostKey {
                key: format!("ssh-ed25519 KEY{second}"),
                fingerprint: format!("SHA256:{second}"),
            }),
            sealed_host_key: vec![second as u8; 16],
            described: None,
        }));
        let key = |at: u64| proto::NewSshKey {
            id: format!("sshkey{id}-{at}"),
            made: None,
            key: format!("ssh-ed25519 USER{id}{at}"),
            fingerprint: format!("SHA256:user{id}"),
            users: vec![String::from("root")],
            described: None,
        };
        for which in [
            gateway.clone(),
            format!("gw{second}"),
            String::from("nogateway"),
        ] {
            let described = self.described();
            self.push(C::UpdateGateway(proto::UpdateGateway {
                gateway: which.clone(),
                described,
            }));
            for to in [None, Some(String::from(machine))] {
                self.push(C::PointGateway(proto::PointGateway {
                    gateway: which.clone(),
                    to,
                }));
            }
            self.push(C::AllowGateway(proto::AllowGateway {
                gateway: which.clone(),
                from: Some(model::AddressBlocks {
                    blocks: vec![format!("192.0.2.{}/32", round)],
                }),
            }));
            self.push(C::AuthorizeSshKey(proto::AuthorizeSshKey {
                gateway: which,
                key: Some(key(0)),
            }));
        }
        self.push(C::AuthorizeSshKey(proto::AuthorizeSshKey {
            gateway: gateway.clone(),
            key: Some(key(1)),
        }));
        for revoked in [format!("sshkey{id}-0"), String::from("nokey")] {
            self.push(C::RevokeSshKey(proto::RevokeSshKey {
                gateway: gateway.clone(),
                key: revoked,
            }));
        }
        self.push(C::PointGateway(proto::PointGateway {
            gateway,
            to: Some(String::from("nobody")),
        }));
    }

    fn covered_zones_and_hosts(&mut self, round: u64, machine: &str, on: &str) {
        let zone_id = self.another(ZONES);
        let zone = format!("zone{zone_id}");
        self.push(C::CreateZone(proto::CreateZone {
            id: zone.clone(),
            made: self.time(),
            domain: format!("zone{zone_id}.example"),
            name_servers: Vec::new(),
            described: None,
        }));
        for which in [zone.clone(), String::from("nozone")] {
            let described = self.described();
            self.push(C::UpdateZone(proto::UpdateZone {
                zone: which.clone(),
                described,
            }));
            for delegated in [true, false, true] {
                self.push(C::ZoneDelegated(proto::ZoneDelegated {
                    zone: which.clone(),
                    delegated,
                }));
            }
        }
        let other = self.another(HOSTS);
        self.push(C::CreateHost(proto::CreateHost {
            id: format!("host{other}"),
            made: self.time(),
            hostname: format!("h{other}.zone{zone_id}.example"),
            mode: proto::Mode::Http as i32,
            to: Some(proto::HostTarget {
                machine: String::from(machine),
                port: 8080,
            }),
            certificate: Some(proto::HostCertificate {
                choice: Some(proto::host_certificate::Choice::Issued(proto::IssuedFor {
                    id: format!("cert{other}"),
                    made: self.time(),
                    issuer: Some(self.issuer()),
                })),
            }),
            from: None,
            proxy_protocol: Some(true),
            described: None,
            wakes: None,
        }));
        let id = self.another(HOSTS);
        let host = format!("host{id}");
        self.push(C::CreateHost(proto::CreateHost {
            id: host.clone(),
            made: self.time(),
            hostname: format!("h{id}.zone{zone_id}.example"),
            mode: proto::Mode::Http as i32,
            to: Some(proto::HostTarget {
                machine: String::from(machine),
                port: 8080,
            }),
            certificate: Some(proto::HostCertificate {
                choice: Some(proto::host_certificate::Choice::Issued(proto::IssuedFor {
                    id: format!("cert{id}"),
                    made: self.time(),
                    issuer: Some(self.issuer()),
                })),
            }),
            from: None,
            proxy_protocol: None,
            described: None,
            wakes: Some(true),
        }));
        self.more_hosts_in(zone_id, machine);
        for which in [host.clone(), format!("host{other}"), String::from("nohost")] {
            let described = self.described();
            self.push(C::UpdateHost(proto::UpdateHost {
                host: which.clone(),
                described,
            }));
            self.push(C::PointHost(proto::PointHost {
                host: which.clone(),
                to: Some(proto::HostTarget {
                    machine: String::from(machine),
                    port: 8081,
                }),
            }));
            self.push(C::AllowHost(proto::AllowHost {
                host: which.clone(),
                from: Some(model::AddressBlocks {
                    blocks: vec![format!("192.0.2.{}/32", round)],
                }),
            }));
            for on in [true, false] {
                self.push(C::ProxyHost(proto::ProxyHost {
                    host: which.clone(),
                    on,
                }));
            }
            for resolves in [true, false, true] {
                self.push(C::HostResolved(proto::HostResolved {
                    host: which.clone(),
                    resolves,
                }));
            }
            self.push(C::CertifyHost(proto::CertifyHost {
                host: which,
                certificate: Some(proto::HostCertificate {
                    choice: Some(proto::host_certificate::Choice::Issued(proto::IssuedFor {
                        id: format!("cert{id}-again"),
                        made: self.time(),
                        issuer: Some(self.issuer()),
                    })),
                }),
            }));
        }
        self.push(C::CertifyHost(proto::CertifyHost {
            host: host.clone(),
            certificate: Some(proto::HostCertificate {
                choice: Some(proto::host_certificate::Choice::Certificate(String::from(
                    "nocert",
                ))),
            }),
        }));
        let wake = || proto::WakeForHost {
            host: host.clone(),
            machine: String::from(machine),
        };
        self.push(C::WakeForHost(wake()));
        self.push(C::HibernateMachine(proto::HibernateMachine {
            machine: String::from(machine),
        }));
        self.transition(machine, model::Phase::Hibernated, on);
        self.push(C::WakeForHost(proto::WakeForHost {
            host: host.clone(),
            machine: String::from("nobody"),
        }));
        self.push(C::WakeForHost(wake()));
        self.transition(machine, model::Phase::Running, on);
        self.push(C::RemoveHost(proto::RemoveHost { host }));
    }

    fn covered_credentials(&mut self, round: u64) {
        let id = self.another(CREDENTIALS);
        let credential = format!("cred{id}");
        self.push(C::CreateCredential(proto::CreateCredential {
            credential: Some(model::RegistryCredential {
                id: credential.clone(),
                registry: String::from("registry0.example"),
                username: format!("user{id}"),
                secret: None,
                name: credential.clone(),
                labels: std::collections::HashMap::new(),
                tags: Vec::new(),
                made: self.time(),
            }),
            sealed: vec![id as u8; 12],
        }));
        self.push(C::CreateCredential(proto::CreateCredential {
            credential: Some(model::RegistryCredential {
                id: credential.clone(),
                registry: String::from("registry0.example"),
                username: String::from("again"),
                secret: None,
                name: credential.clone(),
                labels: std::collections::HashMap::new(),
                tags: Vec::new(),
                made: self.time(),
            }),
            sealed: vec![1; 12],
        }));
        for which in [credential.clone(), String::from("nocred")] {
            let described = self.described();
            self.push(C::UpdateCredential(proto::UpdateCredential {
                credential: which,
                username: Some(format!("user{id}-{round}")),
                password: Some(proto::update_credential::Password::Sealed(vec![9; 12])),
                described,
            }));
        }
        let store = format!("s{}", self.made[STORES].saturating_sub(1));
        let secret = || model::SecretRef {
            store: store.clone(),
            name: String::from("CERT"),
        };
        self.push(C::UpdateCredential(proto::UpdateCredential {
            credential: credential.clone(),
            username: None,
            password: Some(proto::update_credential::Password::Secret(secret())),
            described: None,
        }));
        let passwords = [
            proto::image_credentials::Password::Sealed(vec![4; 12]),
            proto::image_credentials::Password::Secret(secret()),
        ];
        for password in passwords {
            let at = self.disks;
            self.disks += 1;
            self.push(C::DiskFromImage(proto::DiskFromImage {
                id: format!("d{at}"),
                made: self.time(),
                image: format!("registry0.example/private{round}:1"),
                credentials: Some(proto::ImageCredentials {
                    username: format!("user{id}"),
                    password: Some(password),
                }),
                described: None,
                live: format!("d{at}-live"),
                credential: String::new(),
            }));
        }
        let at = self.disks;
        self.disks += 1;
        self.push(C::DiskFromImage(proto::DiskFromImage {
            id: format!("d{at}"),
            made: self.time(),
            image: format!("registry0.example/private{round}:1"),
            credentials: None,
            described: None,
            live: format!("d{at}-live"),
            credential: credential.clone(),
        }));
        self.push(C::RemoveCredential(proto::RemoveCredential {
            credential: credential.clone(),
        }));
        self.push(C::RemoveDisk(proto::RemoveDisk {
            disk: format!("d{at}"),
        }));
        self.push(C::RemoveCredential(proto::RemoveCredential { credential }));
    }

    fn covered_certificates(&mut self, round: u64) {
        let zone = self.made[ZONES].saturating_sub(1);
        let issued = format!("icert{round}x{}", self.dice.roll(1 << 20));
        let given = format!("gcert{round}x{}", self.dice.roll(1 << 20));
        let store = format!("s{}", self.made[STORES].saturating_sub(1));
        let secret = |name: &str| model::SecretRef {
            store: store.clone(),
            name: String::from(name),
        };
        let issuers = [
            self.issuer(),
            proto::IssuerChosen {
                name: String::from("issuer"),
                proof: proto::Proof::Http01 as i32,
            },
        ];
        for issuer in issuers {
            let described = self.described();
            self.push(C::IssueCertificate(proto::IssueCertificate {
                id: issued.clone(),
                made: self.time(),
                hostnames: vec![format!("app{round}.zone{zone}.example")],
                issuer: Some(issuer),
                described,
            }));
        }
        self.push(C::IssueCertificate(proto::IssueCertificate {
            id: format!("{issued}-none"),
            made: self.time(),
            hostnames: Vec::new(),
            issuer: Some(self.issuer()),
            described: None,
        }));
        let host = self.made[HOSTS].saturating_sub(2);
        for (key, hostnames) in [
            (
                "KEY",
                vec![
                    format!("given{round}.zone{zone}.example"),
                    format!("h{host}.zone{zone}.example"),
                ],
            ),
            ("NOKEY", vec![format!("given{round}.zone{zone}.example")]),
            ("KEY", Vec::new()),
        ] {
            self.push(C::GivenCertificate(proto::GivenCertificate {
                id: given.clone(),
                made: self.time(),
                certificate: Some(secret("CERT")),
                key: Some(secret(key)),
                hostnames,
                expires: self.later(90 * 86_400),
                described: None,
                ..Default::default()
            }));
        }
        self.push(C::CertifyHost(proto::CertifyHost {
            host: format!("host{host}"),
            certificate: Some(proto::HostCertificate {
                choice: Some(proto::host_certificate::Choice::Certificate(given.clone())),
            }),
        }));
        for which in [issued.clone(), given.clone(), String::from("nocert")] {
            let described = self.described();
            self.push(C::UpdateCertificate(proto::UpdateCertificate {
                certificate: which.clone(),
                described,
            }));
            self.push(C::RenewCertificate(proto::RenewCertificate {
                certificate: which.clone(),
            }));
            self.push(C::CertificateOrdered(proto::CertificateOrdered {
                certificate: which.clone(),
                url: format!("https://acme.example/order/{round}"),
                key: vec![5; 16],
                at: self.now,
            }));
            let token = self.dice.roll(1 << 20);
            for answer in 0..2 {
                self.push(C::Prove(proto::Prove {
                    certificate: which.clone(),
                    dns: Vec::new(),
                    http: vec![
                        proto::Http01 {
                            token: format!("token{token}"),
                            answer: format!("answer{token}-{answer}"),
                            hostname: format!("app{round}.zone{zone}.example"),
                            certificate: which.clone(),
                        },
                        proto::Http01 {
                            token: format!("token{token}b"),
                            answer: format!("answer{token}b"),
                            hostname: format!("www{round}.zone{zone}.example"),
                            certificate: which.clone(),
                        },
                    ],
                }));
            }
            self.push(C::Proved(proto::Proved {
                certificate: which.clone(),
            }));
            self.push(C::CertificateFailed(proto::CertificateFailed {
                certificate: which.clone(),
                why: String::from("the order was refused"),
            }));
            for chain in ["-----BEGIN CERTIFICATE-----", ""] {
                self.push(C::CertificateIssued(proto::CertificateIssued {
                    certificate: which.clone(),
                    chain: String::from(chain),
                    key: vec![6; 16],
                    expires: self.later(90 * 86_400),
                }));
            }
        }
        let host = self.made[HOSTS].saturating_sub(1);
        for which in [format!("cert{host}"), issued, given, String::from("nocert")] {
            self.push(C::RemoveCertificate(proto::RemoveCertificate {
                certificate: which,
            }));
        }
    }

    fn covered_pairing(&mut self, round: u64) {
        let id = format!("cpairing{round}");
        let code = format!("CPAIR{round}");
        self.push(C::Pair(proto::Pair {
            pairing: Some(proto::WaitingPairing {
                id: id.clone(),
                code: code.clone(),
                what: None,
                since: self.time(),
                until: self.later(30 * 86_400),
                approved: None,
            }),
            made: self.time(),
        }));
        let session = Some(self.session());
        self.push(C::ApprovePairing(proto::ApprovePairing {
            code,
            session,
            token: vec![8; 16],
            made: self.time(),
        }));
        for _ in 0..2 {
            self.push(C::TakePairing(proto::TakePairing {
                pairing: id.clone(),
                made: self.time(),
            }));
        }
        self.people();
        let person = Some(self.person());
        self.push(C::StartSession(proto::StartSession {
            person,
            hash: Vec::new(),
            until: self.later(3_600),
        }));
        self.push(C::BeginSignIn(proto::BeginSignIn {
            attempt: None,
            made: self.time(),
        }));
        self.push(C::AcmeAccount(proto::AcmeAccount {
            issuer: String::new(),
            directory: String::from("https://acme.example/directory"),
            credentials: vec![1; 16],
        }));
        self.push(C::SetOwnNames(proto::SetOwnNames {
            names: vec![proto::set_own_names::Named {
                name: Some(proto::OwnName {
                    hostname: format!("*.own{round}.example"),
                    certificate: format!("owncert-wild{round}"),
                    ..Default::default()
                }),
                issuer: Some(self.issuer()),
            }],
            made: self.time(),
        }));
    }

    /// Disks of images whose order reaches what is agreed: two images made,
    /// the first one's disk removed while the second's stays, so that the
    /// first settles before one that does not; and three disks of one image
    /// whose ids are not in the order they were made, the maker removed while
    /// it makes, so that the next maker is the first made of the others.
    fn covered_images(&mut self, round: u64) {
        let made_from = |log: &mut Log, disk: &str, image: &str| {
            log.push(C::DiskFromImage(proto::DiskFromImage {
                id: String::from(disk),
                made: log.time(),
                image: String::from(image),
                credentials: None,
                described: None,
                live: format!("{disk}-live"),
                credential: String::new(),
            }));
        };
        let digest = |hex: &str| format!("sha256:{}", hex.repeat(64 / hex.len()));
        let pair = [
            (
                format!("dimg{round}a"),
                format!("registry.example/settles{round}:1"),
                digest(&format!("e{round}")),
            ),
            (
                format!("dimg{round}b"),
                format!("registry.example/stays{round}:1"),
                digest(&format!("f{round}")),
            ),
        ];
        for (disk, image, digest) in &pair {
            made_from(self, disk, image);
            self.report(Reported::Resolved(proto::reported::Resolved {
                disk: disk.clone(),
                digest: digest.clone(),
            }));
            self.report(Reported::Ready(proto::ReadyDisk {
                disk: disk.clone(),
                size: 1 << 30,
                says: Some(model::ImageSays {
                    image: image.clone(),
                    command: vec![String::from("/bin/sh")],
                    ..Default::default()
                }),
            }));
        }
        self.push(C::RemoveDisk(proto::RemoveDisk {
            disk: pair[0].0.clone(),
        }));
        let image = format!("registry.example/makers{round}:1");
        let shared = digest(&format!("{:x}", 7 + round));
        let makers = [
            format!("dmk{round}x5"),
            format!("dmk{round}x9"),
            format!("dmk{round}x10"),
        ];
        for disk in &makers {
            made_from(self, disk, &image);
            self.report(Reported::Resolved(proto::reported::Resolved {
                disk: disk.clone(),
                digest: shared.clone(),
            }));
        }
        self.push(C::RemoveDisk(proto::RemoveDisk {
            disk: makers[0].clone(),
        }));
        self.report(Reported::Ready(proto::ReadyDisk {
            disk: makers[1].clone(),
            size: 1 << 30,
            says: Some(model::ImageSays {
                image,
                command: vec![String::from("/bin/sh")],
                ..Default::default()
            }),
        }));
    }

    /// A disk whose base was told whole, so that its places are sealed,
    /// removed: freeing its layers frees the sealed places too.
    fn covered_freed_layer(&mut self, round: u64) {
        let on = WORKERS[0];
        self.room_on(on);
        let disk = format!("freed{round}");
        self.whole_disk(&disk, on);
        self.push(C::RemoveDisk(proto::RemoveDisk { disk }));
    }

    /// A running machine's memory told in three regions, in an order that
    /// is not their places', and then told again in two.
    fn covered_regions(&mut self, round: u64) {
        let on = WORKERS[0];
        self.room_on(on);
        let disk = format!("regd{round}");
        self.whole_disk(&disk, on);
        let machine = self.running_from(&disk, on);
        let region = |at: u64, step: u64| proto::MemoryRegion {
            at: at << 30,
            size: 1 << 30,
            layers: vec![format!("{machine}-region{round}x{step}")],
        };
        let three = vec![region(2, 0), region(0, 1), region(1, 2)];
        let two = vec![region(1, 3), region(0, 4)];
        for are in [three, two] {
            self.report(Reported::Regions(proto::Regions {
                machine: machine.clone(),
                are,
                ..Default::default()
            }));
        }
    }

    /// Three captures of one running machine, each told kept, its memory
    /// whole and the live layer it froze whole, each of the three told last
    /// in one of them.
    fn covered_captures(&mut self, round: u64) {
        let on = WORKERS[0];
        self.room_on(on);
        let disk = format!("capd{round}");
        self.whole_disk(&disk, on);
        let machine = self.running_from(&disk, on);
        let mut frozen = format!("{disk}-live");
        for last in 0..3usize {
            let point = format!("{}-cap{round}x{last}", machine.replacen('m', "p", 1));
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
            let memory = format!("{machine}-capmem{round}x{last}");
            let in_memory = self.grant(memory_layer(&memory), on);
            self.report(Reported::Taken(proto::TakenHere {
                point: point.clone(),
                of: Some(proto::Taken {
                    memory: vec![proto::MemoryRegion {
                        at: 0,
                        size: 1 << 30,
                        layers: vec![memory.clone()],
                    }],
                    disks: Vec::new(),
                }),
                machine: String::new(),
            }));
            self.captured.push((point.clone(), String::from(on)));
            let in_frozen = self.grant(disk_layer(&frozen), on);
            let in_state = self.grant(state_layer(&point), on);
            let named = |placed: &[proto::Segment]| {
                Some(proto::Places {
                    places: placed.iter().map(Log::at).collect(),
                })
            };
            let mut told = vec![
                (Reported::Kept(point.clone()), named(&in_state)),
                (Reported::Whole(memory_layer(&memory)), named(&in_memory)),
                (Reported::Whole(disk_layer(&frozen)), named(&in_frozen)),
            ];
            let at_last = told.remove(last);
            told.push(at_last);
            for (report, made_of) in told {
                self.stamped(on, report, made_of);
            }
            frozen = format!("{point}-live");
        }
    }

    /// Hibernations whose worker tells what it took tied to the machine:
    /// one called off, one whose machine is stopped before it ends, and one
    /// hibernated, woken and hibernated again while its first point is still
    /// held, so that the second point tied to it drops the first.
    fn covered_hibernations(&mut self, round: u64) {
        let on = WORKERS[0];
        self.room_on(on);
        let taken = |log: &mut Log, machine: &str, step: u64| {
            let point = format!("{machine}.hibernate.{round}x{step}");
            log.report(Reported::Taken(proto::TakenHere {
                point: point.clone(),
                of: Some(proto::Taken {
                    memory: vec![proto::MemoryRegion {
                        at: 0,
                        size: 1 << 30,
                        layers: vec![format!("{machine}.mem{round}x{step}")],
                    }],
                    disks: Vec::new(),
                }),
                machine: String::from(machine),
            }));
            point
        };
        let hibernate = |log: &mut Log, machine: &str| {
            log.push(C::HibernateMachine(proto::HibernateMachine {
                machine: String::from(machine),
            }));
        };
        let mut machines = Vec::new();
        for k in 0..3 {
            let disk = format!("hibd{round}x{k}");
            self.whole_disk(&disk, on);
            machines.push(self.running_from(&disk, on));
        }
        hibernate(self, &machines[0]);
        let point = taken(self, &machines[0], 1);
        self.report(Reported::Stayed(proto::reported::Stayed {
            machine: machines[0].clone(),
            why: String::from("its state could not be saved"),
            doing: proto::Doing::Hibernation as i32,
            point,
            at: self.time(),
        }));
        hibernate(self, &machines[1]);
        taken(self, &machines[1], 1);
        self.stopped(&machines[1], on);
        for step in 1..=2 {
            hibernate(self, &machines[2]);
            let point = taken(self, &machines[2], step);
            let written = self.grant(state_layer(&point), on);
            self.stamped(
                on,
                Reported::Kept(point),
                Some(proto::Places {
                    places: written.iter().map(Log::at).collect(),
                }),
            );
            self.transition(&machines[2], model::Phase::Hibernated, on);
            if step == 1 {
                self.transition(&machines[2], model::Phase::Running, on);
            }
        }
    }

    /// Stamped reports a worker sends that are refused for not being its
    /// own: a machine's that is neither on it nor moving to it, and a freeze
    /// of a volume it neither holds nor opens; each followed by a report of
    /// the same worker at the sequence refused, which the stamp the refusal
    /// still advanced makes a repeat.
    fn covered_stamps(&mut self, round: u64, machine: &str, on: &str) {
        let other = WORKERS
            .iter()
            .find(|worker| **worker != on)
            .copied()
            .unwrap_or(WORKERS[0]);
        let refused = [
            Reported::Transition(proto::Transition {
                machine: String::from(machine),
                to: model::Phase::Running as i32,
                on: String::from(other),
            }),
            Reported::Waiting(proto::reported::Waiting {
                machine: String::from(machine),
                why: Some(format!("not its own, {round}")),
            }),
            Reported::Frozen(proto::reported::Frozen {
                frozen: self
                    .running
                    .iter()
                    .rev()
                    .find(|(name, _, _)| name == machine)
                    .map(|(_, disk, _)| disk.clone())
                    .unwrap_or_default(),
                live: format!("stamped{round}-live"),
            }),
        ];
        for report in refused {
            self.stamped(other, report, None);
            let sequence = self.sequence;
            self.push(C::Reported(proto::Reported {
                reported: Some(Reported::Here(proto::reported::Here {
                    here: format!("{machine}-stamp{round}"),
                    on: String::from(other),
                })),
                by: String::from(other),
                incarnation: 1,
                sequence,
                made_of: None,
            }));
        }
    }

    fn covered_many(&mut self, round: u64) {
        let disk = self.some_disk();
        let machine = self.some_machine();
        self.push(C::ReportedMany(proto::ReportedMany {
            reports: vec![
                proto::Reported {
                    reported: Some(Reported::Ready(proto::ReadyDisk {
                        disk,
                        size: 0,
                        says: None,
                    })),
                    ..Default::default()
                },
                proto::Reported {
                    reported: Some(Reported::Waiting(proto::reported::Waiting {
                        machine,
                        why: Some(format!("round {round}")),
                    })),
                    ..Default::default()
                },
            ],
        }));
        self.push(C::ReportedMany(proto::ReportedMany {
            reports: vec![proto::Reported::default()],
        }));
    }
}
