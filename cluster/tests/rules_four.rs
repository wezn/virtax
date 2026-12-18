//! A generated log that exercises what the fourth rules change: copies and
//! captures crossed by a switch or by a disk let go without being made whole,
//! words that a point was taken crossed by the point's failing, each
//! sometimes crossed and sometimes not, and wholes and kept states that
//! name their places,
//! with a place granted after and unwritten, or a place the cluster has as
//! free, or none named.
//!
//! `rules-four/log` is the log. Under the fifth rules it leaves no copy or
//! capture of a disk not let go or not whole where it lands.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use std::path::PathBuf;

use prost::Message;
use virtax_cluster::apply::Outcome;
use virtax_cluster::proto::{self, Change, change::Change as C, reported::Reported};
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
}

struct Log {
    changes: Vec<Change>,
    places: u64,
    sequence: u64,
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

    fn place(&mut self) -> proto::Segment {
        self.places += 1;
        proto::Segment {
            on: String::from("pool"),
            at: self.places,
            r#use: None,
        }
    }

    fn grant(&mut self, layer: proto::StoredLayerName, by: &str) -> proto::Segment {
        let granted = self.place();
        self.report(Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(granted.clone()),
            to: Some(layer),
            by: String::from(by),
            also: Vec::new(),
        }));
        granted
    }

    /// w1 tells `layer` whole, of the places `written`, as the dice say: with
    /// a place granted after and never written, with its places named or
    /// not, and now and then naming a place the cluster has as free.
    fn whole(
        &mut self,
        layer: proto::StoredLayerName,
        written: &[proto::Segment],
        dice: &mut Dice,
    ) {
        self.told(Reported::Whole(layer.clone()), layer, written, dice);
    }

    /// w1 tells `told` of `layer`, of the places `written`, as [`Log::whole`]
    /// says.
    fn told(
        &mut self,
        told: Reported,
        layer: proto::StoredLayerName,
        written: &[proto::Segment],
        dice: &mut Dice,
    ) {
        if dice.chance() {
            self.grant(layer.clone(), "w1");
        }
        let mut named: Vec<proto::SegmentAt> = written
            .iter()
            .map(|place| proto::SegmentAt {
                on: place.on.clone(),
                at: place.at,
            })
            .collect();
        if dice.roll(8) == 0 {
            let stray = self.place();
            named.push(proto::SegmentAt {
                on: stray.on,
                at: stray.at,
            });
        }
        self.sequence += 1;
        self.push(C::Reported(proto::Reported {
            reported: Some(told),
            by: String::from("w1"),
            incarnation: 1,
            sequence: self.sequence,
            made_of: (dice.roll(4) != 0).then_some(proto::Places { places: named }),
        }));
    }

    fn transition(&mut self, machine: &str, to: model::Phase, on: &str) {
        self.report(Reported::Transition(proto::Transition {
            machine: String::from(machine),
            to: to as i32,
            on: String::from(on),
        }));
    }

    /// Disk `d{i}` and machine `m{i}` running on w1, with places granted to
    /// the disk's base and live layers, the base whole.
    fn running(&mut self, i: u64) -> Vec<proto::Segment> {
        let disk = format!("d{i}");
        self.push(C::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        }));
        self.grant(layer(&format!("{disk}-base")), "w1");
        self.report(Reported::Whole(layer(&format!("{disk}-base"))));
        self.report(Reported::Ready(proto::ReadyDisk {
            disk: disk.clone(),
            size: 0,
            says: None,
        }));
        self.push(C::CreateMachine(proto::CreateMachine {
            id: format!("m{i}"),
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
                    address: format!("10.1.{}.{}", i / 200, 2 + i % 200),
                    ..Default::default()
                })),
            }],
            on: String::from("w1"),
        }));
        self.transition(&format!("m{i}"), model::Phase::Running, "w1");
        let live = layer(&format!("{disk}-live"));
        vec![self.grant(live.clone(), "w1"), self.grant(live, "w1")]
    }

    fn copy(&mut self, i: u64, n: u64) {
        let disk = format!("d{i}");
        self.push(C::CopyDisk(proto::CopyDisk {
            id: format!("{disk}-copy{n}"),
            made: None,
            disk: disk.clone(),
            described: None,
            live: format!("{disk}-copy{n}-live"),
            source_live: format!("{disk}-live{n}"),
        }));
    }

    fn capture(&mut self, i: u64, n: u64) {
        self.push(C::CaptureMachine(proto::CaptureMachine {
            machine: format!("m{i}"),
            point: format!("p{i}-{n}"),
            disks: vec![proto::CapturedDisk {
                name: String::from("boot"),
                disk: format!("p{i}-{n}-boot"),
                live: format!("p{i}-{n}-live"),
            }],
            ..Default::default()
        }));
    }

    fn stop(&mut self, i: u64) {
        self.push(C::StopMachine(proto::StopMachine {
            machine: format!("m{i}"),
            force: true,
            grace: 0,
        }));
        self.transition(&format!("m{i}"), model::Phase::Stopped, "w1");
    }

    /// A copy or a capture crossed by the switch of the move it races, or
    /// not, as the dice say.
    fn racing_a_switch(&mut self, i: u64, dice: &mut Dice) {
        let mut held = self.running(i);
        let mut live = format!("d{i}-live");
        if dice.chance() {
            self.copy(i, 1);
            held.clear();
            live = format!("d{i}-live1");
        }
        self.push(C::MoveMachine(proto::MoveMachine {
            machine: format!("m{i}"),
            to: String::from("w2"),
            held_still_at_most: None,
            draining: String::new(),
        }));
        self.push(C::Switch(proto::Switch {
            machine: format!("m{i}"),
            from: String::from("w1"),
            to: String::from("w2"),
            volumes: vec![proto::switch::Volume {
                volume: format!("d{i}"),
                live,
                end: 4096,
                sequence: 1,
                held,
            }],
            incarnation: 0,
            sequence: 0,
        }));
        self.copy(i, 2);
        self.capture(i, 2);
        if dice.chance() {
            self.transition(&format!("m{i}"), model::Phase::Running, "w2");
            self.copy(i, 3);
        }
    }

    /// A copy or a capture crossed by the disk's let-go without its frozen
    /// layer being made whole, or not.
    fn racing_a_let_go(&mut self, i: u64, dice: &mut Dice) {
        let written = self.running(i);
        let disk = format!("d{i}");
        self.report(Reported::Frozen(proto::reported::Frozen {
            frozen: disk.clone(),
            live: format!("{disk}-next"),
        }));
        let hibernated = dice.chance();
        if hibernated {
            self.push(C::HibernateMachine(proto::HibernateMachine {
                machine: format!("m{i}"),
            }));
            self.transition(&format!("m{i}"), model::Phase::Hibernated, "w1");
        } else {
            self.stop(i);
        }
        if dice.chance() {
            self.whole(layer(&format!("{disk}-live")), &written, dice);
        }
        self.push(C::Reported(proto::Reported {
            reported: Some(Reported::Dropped(proto::reported::Dropped {
                node: String::from("w1"),
                volumes: vec![disk],
            })),
            ..Default::default()
        }));
        self.copy(i, 1);
        if hibernated {
            self.capture(i, 1);
        }
    }

    /// A point whose word that it was taken is crossed by its failing, or
    /// not, then kept and its disk's layers made whole.
    fn racing_a_failure(&mut self, i: u64, dice: &mut Dice) {
        let written = self.running(i);
        self.capture(i, 1);
        let point = format!("p{i}-1");
        let fails = dice.chance();
        if fails {
            self.stop(i);
        }
        self.report(Reported::Taken(proto::TakenHere {
            point: point.clone(),
            of: Some(proto::Taken::default()),
            machine: String::new(),
        }));
        self.whole(layer(&format!("d{i}-live")), &written, dice);
        let state = proto::StoredLayerName {
            name: Some(proto::stored_layer_name::Name::State(point.clone())),
        };
        let written = self.grant(state.clone(), "w1");
        self.told(Reported::Kept(point), state, &[written], dice);
        if !fails {
            self.stop(i);
        }
    }
}

fn layer(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Disk(String::from(name))),
    }
}

fn generated() -> Vec<Change> {
    let mut log = Log {
        changes: Vec::new(),
        places: 0,
        sequence: 0,
    };
    for (name, at) in [("w1", "10.0.0.1"), ("w2", "10.0.0.2")] {
        log.push(C::Join(proto::JoinNode {
            name: String::from(name),
            at: String::from(at),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(proto::Applies { from: 1, to: 4 }),
        }));
        log.push(C::Health(proto::FoundHealth {
            node: String::from(name),
            found: proto::Found::Alive as i32,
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
    let mut dice = Dice(4);
    for i in 0..48 {
        match dice.roll(3) {
            0 => log.racing_a_switch(i, &mut dice),
            1 => log.racing_a_let_go(i, &mut dice),
            _ => log.racing_a_failure(i, &mut dice),
        }
    }
    log.changes
}

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("rules-four")
        .join(name)
}

fn encoded(changes: &[Change]) -> Vec<u8> {
    changes
        .iter()
        .flat_map(Message::encode_length_delimited_to_vec)
        .collect()
}

#[test]
fn the_log_is_the_one_generated() {
    let log = encoded(&generated());
    if std::env::var_os("VIRTAX_WRITE_RULES_FOUR_LOG").is_some() {
        std::fs::write(fixture("log"), &log).expect("written");
    }
    assert!(
        std::fs::read(fixture("log")).expect("the log") == log,
        "the generated log is the one the build before applied"
    );
}

/// What each change of `changes` came to at `rules`, with whether it was a
/// copy or a capture that went through for a disk not let go or not whole
/// in the state it landed on.
fn marked_unready(
    rules: u32,
    changes: &[Change],
) -> (virtax_cluster::state::State, Vec<String>, usize) {
    let mut state = virtax_cluster::state::State::from(proto::State {
        rules,
        ..Default::default()
    });
    let mut marked = 0;
    let mut outcomes = Vec::new();
    for change in changes {
        let refused = match change.change.as_ref() {
            Some(C::CopyDisk(copy)) => virtax_cluster::apply::copy_refused(&state, &copy.disk),
            Some(C::CaptureMachine(capture)) => {
                virtax_cluster::apply::capture_refused(&state, &capture.machine)
            }
            _ => None,
        };
        let outcome = match virtax_cluster::apply::apply_to(&mut state, change.clone()) {
            Outcome::Done(_) => String::from("done"),
            Outcome::Refused(refusal) => refusal.detail_type,
        };
        if refused.is_some() && outcome == "done" {
            marked += 1;
        }
        outcomes.push(outcome);
    }
    (state, outcomes, marked)
}

#[test]
fn under_the_fifth_rules_the_log_marks_no_disk_not_let_go_or_whole() {
    let (_, said, marked) = marked_unready(5, &generated());
    assert!(
        said.iter().any(|outcome| matches!(
            outcome.as_str(),
            "virtax.machine.DiskNotLetGo" | "virtax.machine.DiskNotWhole"
        )),
        "the log exercises copies and captures of disks not let go or not whole"
    );
    assert_eq!(marked, 0);
}
