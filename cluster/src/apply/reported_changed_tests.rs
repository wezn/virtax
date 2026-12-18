//! A worker's reports that say what changed, from the fifth rules: a
//! machine's regions and the layers its storage no longer keeps.
#![allow(deprecated, reason = "tests build and read agreed states whole")]
use super::*;
use prost::Message;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done<M: Message + Default>(outcome: Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().unwrap(),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn report(state: &mut State, reported: Reported) -> Outcome {
    apply(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        })),
    )
}

fn transition(state: &mut State, machine: &str, to: Phase) {
    done::<proto::Placed>(report(
        state,
        Reported::Transition(proto::Transition {
            machine: String::from(machine),
            to: to as i32,
            on: String::from("w1"),
        }),
    ));
}

fn cluster() -> State {
    let mut state = State::default();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
    done::<model::Network>(apply(
        &mut state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: String::from("n1"),
            made: None,
            described: None,
            range: None,
        })),
    ));
    state
}

fn efi_machine(id: &str, disk: &str, address: &str) -> proto::Change {
    change(Change::CreateMachine(proto::CreateMachine {
        id: String::from(id),
        made: None,
        start: Some(model::Start {
            from: Some(model::start::From::Efi(model::FromEfi {
                disk: String::from(disk),
                size: Some(model::Size {
                    cpus: 2,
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
                address: String::from(address),
                egress: None,
                names: Vec::new(),
                ..Default::default()
            })),
        }],
        on: String::from("w1"),
    }))
}

fn disk(state: &mut State, id: &str) {
    done::<model::Disk>(apply(
        state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from(id),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
        })),
    ));
    done::<model::Disk>(report(
        state,
        Reported::Ready(proto::ReadyDisk {
            disk: String::from(id),
            size: 0,
            says: None,
        }),
    ));
}

fn grant(state: &mut State, at: u64, layer: &str) {
    done::<proto::Noted>(report(
        state,
        Reported::Granted(proto::reported::Granted {
            granted: Some(proto::Segment {
                on: String::from("pool-a"),
                at,
                r#use: None,
            }),
            to: Some(memory_layer(layer)),
            by: String::from("w1"),
            also: Vec::new(),
            runs: Vec::new(),
        }),
    ));
}

fn use_at(state: &State, at: u64) -> &'static str {
    match state
        .segments()
        .iter()
        .find(|segment| segment.at == at)
        .and_then(|segment| segment.r#use.as_ref())
    {
        Some(proto::segment::Use::Free(_)) | None => "free",
        Some(proto::segment::Use::Held(_)) => "held",
        Some(proto::segment::Use::Sealed(_)) => "sealed",
    }
}

const SEGMENT: u64 = 1 << 26;

/// A cluster with machine `m1` running on `w1`, at the rules given.
fn running(fifth: bool) -> State {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    if fifth {
        crate::rules::fifth::raised(&mut state);
    }
    state
}

fn region(at: u64, size: u64, layer: &str) -> proto::MemoryRegion {
    proto::MemoryRegion {
        at,
        size,
        layers: vec![String::from(layer)],
    }
}

fn whole_regions(are: Vec<proto::MemoryRegion>) -> Reported {
    Reported::Regions(proto::Regions {
        machine: String::from("m1"),
        are,
        ..Default::default()
    })
}

/// What changed from `had` to `are`, as a worker says it.
fn changed_regions(had: &[proto::MemoryRegion], are: &[proto::MemoryRegion]) -> Reported {
    Reported::Regions(proto::Regions {
        machine: String::from("m1"),
        put: are
            .iter()
            .filter(|region| !had.contains(region))
            .cloned()
            .collect(),
        removed: had
            .iter()
            .filter(|known| !are.iter().any(|region| region.at == known.at))
            .map(|known| known.at)
            .collect(),
        changed: true,
        ..Default::default()
    })
}

fn regions_of(state: &State) -> Vec<(u64, u64, Vec<String>)> {
    let mut regions: Vec<_> = state
        .table::<Regions>()
        .of_machine("m1")
        .map(|region| (region.at, region.size, region.layers.clone()))
        .collect();
    regions.sort();
    regions
}

/// A small generator of region sets: the same seed gives the same sets.
struct Draws(u64);

impl Draws {
    fn next(&mut self, below: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % below
    }

    fn regions(&mut self) -> Vec<proto::MemoryRegion> {
        let mut regions = Vec::new();
        for slot in 0..8 {
            if self.next(3) > 0 {
                let size = 1 << (20 + self.next(3));
                let layer = format!("m1.{}", self.next(4));
                regions.push(region(slot << 24, size, &layer));
            }
        }
        regions
    }
}

#[test]
fn from_the_fifth_rules_regions_said_as_what_changed_end_where_every_region_said_ends() {
    let mut draws = Draws(5);
    for _ in 0..200 {
        let (had, are) = (draws.regions(), draws.regions());
        let mut whole = running(true);
        let mut changed = running(true);
        for state in [&mut whole, &mut changed] {
            done::<proto::Noted>(report(state, whole_regions(had.clone())));
        }
        done::<proto::Noted>(report(&mut whole, whole_regions(are.clone())));
        done::<proto::Noted>(report(&mut changed, changed_regions(&had, &are)));
        assert_eq!(
            regions_of(&changed),
            regions_of(&whole),
            "from {had:?} to {are:?}"
        );
    }
}

#[test]
fn regions_said_as_what_changed_of_a_machine_the_cluster_does_not_have_are_refused() {
    let mut state = running(true);
    let outcome = report(
        &mut state,
        Reported::Regions(proto::Regions {
            machine: String::from("m9"),
            put: vec![region(0, 1 << 20, "m9.a")],
            changed: true,
            ..Default::default()
        }),
    );
    assert!(matches!(outcome, Outcome::Refused(_)));
    assert!(state.table::<Regions>().of_machine("m9").next().is_none());
}

fn local(changed: bool, layers: &[&str], not_kept: &[&str]) -> Reported {
    Reported::Local(proto::reported::Local {
        layers: layers.iter().map(|layer| memory_layer(layer)).collect(),
        incarnation: u64::MAX,
        sequence: u64::MAX,
        not_kept: not_kept.iter().map(|layer| memory_layer(layer)).collect(),
        changed,
    })
}

fn by_w1(state: &mut State, reported: Reported) -> Outcome {
    apply(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(reported),
            by: String::from("w1"),
            ..Default::default()
        })),
    )
}

#[test]
fn from_the_fifth_rules_only_the_layers_the_storage_says_it_no_longer_keeps_are_let_go() {
    let mut whole = running(true);
    let mut changed = running(true);
    for state in [&mut whole, &mut changed] {
        grant(state, 0, "w1.kept");
        grant(state, SEGMENT, "w1.lost");
    }
    done::<proto::Noted>(by_w1(&mut whole, local(false, &["w1.kept"], &[])));
    done::<proto::Noted>(by_w1(&mut changed, local(true, &[], &["w1.lost"])));
    for state in [&whole, &changed] {
        assert_eq!(
            use_at(state, 0),
            "held",
            "a layer the storage keeps stays held"
        );
        assert_eq!(
            use_at(state, SEGMENT),
            "free",
            "a layer it no longer keeps is free"
        );
    }
}

/// A machine's first regions, said as what changed while the cluster has
/// none for it (a start, or a wake after its hibernation took them out), are
/// never judged a report that changes nothing: it is proposed, and the
/// cluster then knows them.
#[test]
fn regions_said_as_what_changed_of_a_machine_with_none_are_not_taken_for_unchanged() {
    let mut state = running(true);
    let are = vec![region(0, 1 << 20, "m1.a"), region(1 << 24, 1 << 21, "m1.b")];
    let reported = proto::Reported {
        reported: Some(changed_regions(&[], &are)),
        ..Default::default()
    };
    assert!(
        unchanged::by(&state, &reported).is_none(),
        "a delta that adds regions is proposed"
    );
    done::<proto::Noted>(report(&mut state, changed_regions(&[], &are)));
    assert_eq!(
        regions_of(&state),
        are.iter()
            .map(|region| (region.at, region.size, region.layers.clone()))
            .collect::<Vec<_>>()
    );
}
