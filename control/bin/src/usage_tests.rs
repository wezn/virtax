use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime};

use serde_json::Value;
use virtax_cluster::proto::{self, Ingress, Learner, Member, Placed, Worker, learner};
use virtax_cluster::state::{Disks, Members, Networks, Points, State};
use virtax_license::{At, ClusterId, Keys, Licensed, Rejection};
use virtax_machine::proto::{Disk, Inside, Point, Run, Shape};

use super::{Known, Made, Sized, next};

const PLANTED: &[&str] = &[
    "planted-machine-name",
    "planted-machine-label",
    "planted-label-value",
    "planted-machine-tag",
    "planted-command",
    "planted-disk-name",
    "planted-disk-label",
    "planted-network-name",
    "planted-network-tag",
    "10.99.0.0/24",
    "planted-point-name",
    "planted-worker-name",
    "203.0.113.7",
    "planted-ingress-name",
    "planted-ingress.example.com",
    "mch-planted-id",
    "dsk-planted-id",
];

const TOP: [&str; 18] = [
    "format",
    "cluster",
    "release",
    "commit",
    "sent",
    "license",
    "nodes",
    "controls",
    "workers",
    "ingress",
    "workerCpus",
    "workerMemory",
    "machines",
    "machineCpus",
    "machineMemory",
    "disks",
    "networks",
    "points",
];

const MADE: Made = Made {
    release: "0.4.2",
    commit: "0123abc",
};

fn cluster() -> ClusterId {
    "00112233445566778899aabbccddeeff"
        .parse()
        .expect("a cluster id")
}

fn labels(key: &str) -> std::collections::HashMap<String, String> {
    [(key.to_owned(), String::from("planted-label-value"))].into()
}

fn member(kind: learner::Kind, cpus: Option<u32>, memory: Option<u64>) -> Member {
    Member {
        node: Some(Learner { kind: Some(kind) }),
        cpus,
        memory_total: memory,
        ..Default::default()
    }
}

fn worker(name: &str, cpus: Option<u32>, memory: Option<u64>) -> Member {
    member(
        learner::Kind::Worker(Worker {
            name: name.to_owned(),
            at: String::from("203.0.113.7"),
        }),
        cpus,
        memory,
    )
}

fn machine(id: &str, cpus: u32, memory: u64) -> Placed {
    Placed {
        id: id.to_owned(),
        name: String::from("planted-machine-name"),
        labels: labels("planted-machine-label"),
        tags: vec![String::from("planted-machine-tag")],
        shape: Some(Shape {
            cpus,
            memory,
            ..Default::default()
        }),
        inside: Some(Inside {
            run: Some(Run {
                command: vec![String::from("planted-command")],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn full() -> State {
    let mut state = crate::machines_held::with(
        proto::State::default(),
        [
            machine("mch-planted-id", 4, 8 << 30),
            machine("mch-2", 2, 1 << 30),
            Placed {
                id: String::from("mch-3"),
                ..Default::default()
            },
        ],
    );
    let members = [
        worker("planted-worker-name", Some(64), Some(512 << 30)),
        worker("w-2", Some(8), None),
        worker("w-3", None, None),
        member(
            learner::Kind::Ingress(Ingress {
                name: String::from("planted-ingress-name"),
                at: String::from("planted-ingress.example.com"),
            }),
            None,
            None,
        ),
    ];
    for member in members {
        let Ok(_) = state.put::<Members>(member);
    }
    for id in ["dsk-planted-id", "dsk-2"] {
        let Ok(_) = state.put::<Disks>(Disk {
            id: id.to_owned(),
            name: String::from("planted-disk-name"),
            labels: labels("planted-disk-label"),
            ..Default::default()
        });
    }
    let Ok(_) = state.put::<Networks>(virtax_cluster::proto::KeptNetwork {
        id: String::from("net-1"),
        name: String::from("planted-network-name"),
        tags: vec![String::from("planted-network-tag")],
        range: Some(String::from("10.99.0.0/24")),
        ..Default::default()
    });
    let Ok(_) = state.put::<Points>(Point {
        id: String::from("pnt-1"),
        of: String::from("mch-planted-id"),
        name: String::from("planted-point-name"),
        ..Default::default()
    });
    state
}

fn opt_out() -> Licensed {
    Keys::DEBUG.licensed(
        Some(include_str!("../../license/tests/vectors/opt-out.txt")),
        None,
        At(1_797_206_400),
    )
}

fn sent() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_797_210_000)
}

fn report_of(state: &State, licensed: &Licensed, controls: &[Sized]) -> Value {
    let report = next(
        state,
        &Known {
            cluster: &cluster(),
            licensed,
            controls,
        },
        MADE,
        sent(),
    );
    virtax_client::shape::answer(&report, "virtax.control.usage_reports.UsageReport")
}

fn keys(value: &Value) -> BTreeSet<&str> {
    value
        .as_object()
        .expect("an object")
        .keys()
        .map(String::as_str)
        .collect()
}

#[test]
fn a_report_holds_the_fields_the_spec_names_and_none_of_what_people_wrote() {
    let controls = [
        Sized {
            cpus: Some(16),
            memory: Some(64 << 30),
        },
        Sized::default(),
        Sized::default(),
    ];
    let licenses = [
        Licensed::None,
        Licensed::Rejected(Rejection::UnknownKey),
        opt_out(),
    ];
    for licensed in &licenses {
        let report = report_of(&full(), licensed, &controls);
        assert_eq!(keys(&report), BTreeSet::from(TOP));
        let license = &report["license"];
        let expected: BTreeSet<&str> = match licensed.license() {
            Some(_) => BTreeSet::from(["state", "id", "licensee", "features"]),
            None => BTreeSet::from(["state"]),
        };
        assert_eq!(keys(license), expected);
        for node in report["nodes"].as_array().expect("a list") {
            assert!(keys(node).is_subset(&BTreeSet::from(["kind", "cpus", "memory"])));
            assert!(keys(node).contains("kind"));
        }
        let written = report.to_string();
        for planted in PLANTED {
            assert!(!written.contains(planted), "{planted} is in {written}");
        }
    }
}

#[test]
fn a_report_counts_and_adds_up() {
    let controls = [
        Sized {
            cpus: Some(16),
            memory: Some(64 << 30),
        },
        Sized::default(),
        Sized {
            cpus: Some(4),
            memory: None,
        },
    ];
    let report = report_of(&full(), &opt_out(), &controls);
    let numbers: BTreeMap<&str, u64> = TOP
        .into_iter()
        .filter_map(|field| report[field].as_u64().map(|number| (field, number)))
        .collect();
    assert_eq!(
        numbers,
        BTreeMap::from([
            ("format", 1),
            ("controls", 3),
            ("workers", 3),
            ("ingress", 1),
            ("workerCpus", 72),
            ("workerMemory", 512 << 30),
            ("machines", 3),
            ("machineCpus", 6),
            ("machineMemory", 9 << 30),
            ("disks", 2),
            ("networks", 1),
            ("points", 1),
        ])
    );
    assert_eq!(report["cluster"], "00112233445566778899aabbccddeeff");
    assert_eq!(report["release"], "0.4.2");
    assert_eq!(report["commit"], "0123abc");
    assert_eq!(report["sent"], "2026-12-14T01:00:00Z");
}

#[test]
fn nodes_go_by_kind_then_processors_then_memory_and_say_only_what_they_said() {
    let controls = [
        Sized {
            cpus: Some(16),
            memory: Some(64 << 30),
        },
        Sized::default(),
        Sized {
            cpus: Some(4),
            memory: None,
        },
    ];
    let report = report_of(&full(), &opt_out(), &controls);
    assert_eq!(
        report["nodes"],
        serde_json::json!([
            {"kind": "control"},
            {"kind": "control", "cpus": 4},
            {"kind": "control", "cpus": 16, "memory": 64_u64 << 30},
            {"kind": "worker"},
            {"kind": "worker", "cpus": 8},
            {"kind": "worker", "cpus": 64, "memory": 512_u64 << 30},
            {"kind": "ingress"},
        ])
    );
}

#[test]
fn the_license_is_said_as_the_node_tells_it() {
    let none = report_of(&full(), &Licensed::None, &[]);
    assert_eq!(none["license"], serde_json::json!({"state": "none"}));
    let rejected = report_of(&full(), &Licensed::Rejected(Rejection::BadSignature), &[]);
    assert_eq!(
        rejected["license"],
        serde_json::json!({"state": "rejected"})
    );
    let held = report_of(&full(), &opt_out(), &[]);
    assert_eq!(
        held["license"],
        serde_json::json!({
            "state": "valid",
            "id": "000102030405060708090a0b0c0d0e0f",
            "licensee": "Example-Ltd",
            "features": ["usage-reports-opt-out"],
        })
    );
    let Licensed::Valid(license) = opt_out() else {
        panic!("the vector is valid then");
    };
    let states = [
        (Licensed::ExpiringSoon(license.clone()), "expiring-soon"),
        (Licensed::Grace(license.clone()), "grace"),
        (Licensed::Expired(license), "expired"),
    ];
    for (licensed, state) in states {
        assert_eq!(
            report_of(&full(), &licensed, &[])["license"]["state"],
            state
        );
    }
}

#[test]
fn an_empty_cluster_reports_zeros() {
    let report = report_of(&State::from(proto::State::default()), &Licensed::None, &[]);
    assert_eq!(keys(&report), BTreeSet::from(TOP));
    assert_eq!(report["nodes"], serde_json::json!([]));
    assert_eq!(report["workerMemory"], 0);
}
