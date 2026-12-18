//! The seventh rules against the sixth, over long generated logs.
//!
//! A node of the seventh rules in a cluster still at the sixth ends where a
//! build of the sixth ends: what a change of the sixth says of a fabric is
//! dropped, as a build of the sixth drops a field it does not know, and the
//! one change only the seventh rules know is refused and changes nothing.
//!
//! A cluster at the seventh rules with no connected network works out,
//! change for change, the state and the outcome it worked out at the sixth:
//! the same log is applied from the same start at both, and the two are
//! compared after every change, the number of the rules aside.

#![allow(deprecated, reason = "tests build and read agreed states whole")]
#![allow(dead_code, reason = "the harness's modules serve other tests too")]

#[path = "same_state/adapter.rs"]
mod adapter;
#[path = "same_state/canonical.rs"]
mod canonical;
#[path = "same_state/generator.rs"]
mod generator;

use prost_reflect::{DynamicMessage, ReflectMessage};
use virtax_cluster::apply::Outcome;
use virtax_cluster::proto::{self, EndpointSaid, EndpointSeen, LinkSeen, change::Change};
use virtax_machine::proto as model;

const STEPS: usize = 600;
const SEEDS: [u64; 4] = [1, 2, 3, 4];

fn evpn() -> model::Extern {
    model::Extern {
        kind: Some(model::extern_::Kind::Evpn(model::Evpn {
            vni: 10042,
            import: vec![String::from("65000:10042")],
            export: vec![String::from("65000:10042")],
        })),
    }
}

/// `changes` with what only the seventh rules know of a fabric: every
/// network made connected, every network's targets changed, and a worker's
/// endpoint after every eleventh change.
fn mixed(changes: Vec<proto::Change>) -> Vec<proto::Change> {
    let mut out = Vec::with_capacity(changes.len() * 12 / 11 + 1);
    for (at, mut change) in changes.into_iter().enumerate() {
        match change.change.as_mut() {
            Some(Change::CreateNetwork(create)) => {
                create.extern_ = Some(evpn());
                create.own = Some(String::from("10.64.0.0/10"));
            }
            Some(Change::UpdateNetwork(update)) => {
                update.extern_ = Some(model::ExternChange {
                    kind: Some(model::extern_change::Kind::Evpn(model::EvpnChange {
                        import: Some(model::Targets {
                            targets: vec![String::from("65000:1")],
                        }),
                        export: None,
                    })),
                });
            }
            _ => {}
        }
        out.push(change);
        if at % 11 == 10 {
            out.push(proto::Change {
                change: Some(Change::EndpointSaid(EndpointSaid {
                    node: String::from("worker-1"),
                    endpoint: Some(EndpointSeen {
                        r#as: 65001,
                        endpoint: String::from("192.0.2.1"),
                        links: vec![LinkSeen {
                            link: String::from("eth9"),
                            up: true,
                        }],
                    }),
                })),
            });
        }
    }
    out
}

/// `changes` with every node saying its build applies the seventh rules
/// too: a node that cannot follow them is not let into a cluster at them.
fn of_builds_of_the_seventh(mut changes: Vec<proto::Change>) -> Vec<proto::Change> {
    let seventh = |applies: &mut Option<proto::Applies>| {
        if let Some(applies) = applies.as_mut()
            && applies.to == 6
        {
            applies.to = 7;
        }
    };
    for change in &mut changes {
        match change.change.as_mut() {
            Some(Change::Join(join)) => seventh(&mut join.applies),
            Some(Change::Built(built)) => seventh(&mut built.applies),
            _ => {}
        }
    }
    changes
}

/// `change` as a build of the sixth rules reads it.
fn as_the_sixth_reads(change: &proto::Change) -> proto::Change {
    let mut read = change.clone();
    match read.change.as_mut() {
        Some(Change::EndpointSaid(_)) => read.change = None,
        Some(Change::CreateNetwork(create)) => {
            create.extern_ = None;
            create.own = None;
        }
        Some(Change::UpdateNetwork(update)) => update.extern_ = None,
        _ => {}
    }
    read
}

fn said(shape: &canonical::Shape, outcome: Outcome) -> Vec<u8> {
    match outcome {
        Outcome::Done(answer) => {
            let mut said = b"done ".to_vec();
            said.extend(answer.type_name.as_bytes());
            said.extend(canonical::canonical_message(
                shape,
                &answer.type_name,
                &answer.bytes,
            ));
            said
        }
        Outcome::Refused(refusal) => {
            let mut said = b"refused ".to_vec();
            said.extend(refusal.reason.as_bytes());
            said.extend(refusal.detail_type.as_bytes());
            said.extend(canonical::canonical_message(
                shape,
                &refusal.detail_type,
                &refusal.detail,
            ));
            said
        }
    }
}

/// `outcome` with the rules a refusal of a node that cannot follow them
/// names left out: they are the cluster's, which differ by design.
fn but_the_agreed(outcome: Outcome) -> Outcome {
    match outcome {
        Outcome::Refused(mut refusal) if refusal.detail_type == "virtax.cluster.CannotFollow" => {
            let mut detail: proto::CannotFollow = refusal.decode().expect("its detail");
            detail.agreed = 0;
            refusal.detail = prost::Message::encode_to_vec(&detail);
            Outcome::Refused(refusal)
        }
        outcome => outcome,
    }
}

/// The state written out in the canonical form, with its rules left out.
fn but_the_rules(
    pool: &prost_reflect::DescriptorPool,
    shape: &canonical::Shape,
    whole: &adapter::Whole,
) -> Vec<u8> {
    let described = pool
        .get_message_by_name("virtax.cluster.State")
        .expect("the state's descriptor");
    let mut state = DynamicMessage::decode(
        described.clone(),
        prost::Message::encode_to_vec(whole).as_slice(),
    )
    .expect("the state reads");
    state.clear_field_by_name("rules");
    assert_eq!(state.descriptor().full_name(), "virtax.cluster.State");
    canonical::canonical(shape, &state)
}

fn in_runs(each: impl Fn(u64) + Sync) {
    std::thread::scope(|scope| {
        let each = &each;
        let runs: Vec<_> = SEEDS
            .iter()
            .map(|seed| scope.spawn(move || each(*seed)))
            .collect();
        for run in runs {
            run.join().expect("a run");
        }
    });
}

#[test]
fn a_node_of_the_seventh_rules_at_the_sixth_ends_where_a_build_of_the_sixth_ends() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    in_runs(|seed| {
        let changes = mixed(generator::generated(seed, STEPS, 6));
        let start = generator::start(6, seed);
        let mut seventh = adapter::hold_whole(&start);
        let mut sixth = adapter::hold_whole(&start);
        let mut fabric = 0;
        for (at, change) in changes.iter().enumerate() {
            let ours = said(&shape, adapter::apply(&mut seventh, change.clone()));
            let theirs = said(
                &shape,
                adapter::apply(&mut sixth, as_the_sixth_reads(change)),
            );
            assert_eq!(ours, theirs, "seed {seed}: the outcome of change {at}");
            assert_eq!(
                canonical::canonical(&shape, &adapter::whole(&seventh)),
                canonical::canonical(&shape, &adapter::whole(&sixth)),
                "seed {seed}: the state after change {at}"
            );
            fabric += usize::from(matches!(
                change.change,
                Some(Change::EndpointSaid(_) | Change::CreateNetwork(_))
            ));
        }
        assert!(fabric > 0, "seed {seed} said something of a fabric");
    });
}

#[test]
fn a_cluster_with_no_connected_network_works_out_at_the_seventh_rules_what_it_did_at_the_sixth() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    in_runs(|seed| {
        let changes: Vec<proto::Change> =
            of_builds_of_the_seventh(generator::generated(seed, STEPS, 6))
                .iter()
                .map(as_the_sixth_reads)
                .filter(|change| change.change.is_some())
                .collect();
        let mut sixth = adapter::hold_whole(&generator::start(6, seed));
        let mut seventh = adapter::hold_whole(&generator::start(7, seed));
        let mut done = 0;
        for (at, change) in changes.iter().enumerate() {
            let at_six = adapter::apply(&mut sixth, change.clone());
            done += usize::from(matches!(at_six, Outcome::Done(_)));
            assert_eq!(
                said(
                    &shape,
                    but_the_agreed(adapter::apply(&mut seventh, change.clone()))
                ),
                said(&shape, but_the_agreed(at_six)),
                "seed {seed}: the outcome of change {at}"
            );
            assert_eq!(
                but_the_rules(&pool, &shape, &adapter::whole(&seventh)),
                but_the_rules(&pool, &shape, &adapter::whole(&sixth)),
                "seed {seed}: the state after change {at}"
            );
        }
        assert!(
            done * 4 > changes.len(),
            "seed {seed}: most changes were done"
        );
    });
}

/// What a log at the seventh rules makes of a fabric, seed by seed: each
/// kind is done and refused, sessions are said up and down, and machines
/// are placed on a connected network. Printed for the record.
#[test]
fn a_log_at_the_seventh_rules_makes_what_they_are_for() {
    in_runs(|seed| {
        let changes = generator::generated(seed, STEPS * 2, 7);
        let mut state = adapter::hold_whole(&generator::start(7, seed));
        let mut tally: std::collections::BTreeMap<&str, (usize, usize)> = Default::default();
        let (mut up, mut down, mut placed) = (0, 0, 0);
        for change in changes {
            let kind = match &change.change {
                Some(Change::CreateNetwork(create)) if create.extern_.is_some() => "connect",
                Some(Change::UpdateNetwork(update)) if update.extern_.is_some() => "retarget",
                Some(Change::EndpointSaid(said)) => {
                    let links = said.endpoint.iter().flat_map(|endpoint| &endpoint.links);
                    for link in links {
                        match link.up {
                            true => up += 1,
                            false => down += 1,
                        }
                    }
                    "endpoint"
                }
                Some(Change::PlugDevice(plug)) => match &plug.device {
                    Some(proto::NewDevice {
                        kind: Some(proto::new_device::Kind::Net(net)),
                    }) if net.network.starts_with('c') => "plug connected",
                    _ => "plug",
                },
                Some(Change::UnplugDevice(_)) => "unplug",
                _ => "",
            };
            let outcome = adapter::apply(&mut state, change);
            if kind.is_empty() {
                continue;
            }
            let entry = tally.entry(kind).or_default();
            match outcome {
                Outcome::Done(answer) => {
                    entry.0 += 1;
                    if kind == "plug connected" {
                        let machine: proto::Placed =
                            <proto::Placed as prost::Message>::decode(answer.bytes.as_slice())
                                .expect("a machine");
                        placed += usize::from(machine.on.is_some());
                    }
                }
                Outcome::Refused(_) => entry.1 += 1,
            }
        }
        println!(
            "virtax-try: seed {seed} at rules 7: {tally:?}; links said up {up}, down {down}; connected nets plugged on a placed machine {placed}"
        );
        for kind in [
            "connect",
            "retarget",
            "endpoint",
            "plug connected",
            "unplug",
        ] {
            let (done, refused) = tally.get(kind).copied().unwrap_or_default();
            assert!(done > 0, "seed {seed}: {kind} done");
            assert!(refused > 0, "seed {seed}: {kind} refused");
        }
        assert!(up > 0 && down > 0, "seed {seed}: sessions up and down");
    });
}

/// The three messages as main's build (bd26118d) knows them, field for
/// field: what a node of the sixth rules reads of this build's bytes.
mod main_build {
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct CreateNetwork {
        #[prost(string, tag = "1")]
        pub id: String,
        #[prost(message, optional, tag = "2")]
        pub made: Option<prost_types::Timestamp>,
        #[prost(message, optional, tag = "3")]
        pub described: Option<virtax_machine::proto::Described>,
        #[prost(string, optional, tag = "4")]
        pub range: Option<String>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct UpdateNetwork {
        #[prost(string, tag = "1")]
        pub network: String,
        #[prost(message, optional, tag = "2")]
        pub described: Option<virtax_machine::proto::Described>,
    }

    /// A change of which main knows none of the kinds below: it reads an
    /// EndpointSaid as no change at all.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ChangeOfNothingKnown {}
}

/// `bytes` read by a message of main's and written again.
fn create_as_main_reads(ours: &proto::CreateNetwork) -> proto::CreateNetwork {
    let main = <main_build::CreateNetwork as prost::Message>::decode(
        prost::Message::encode_to_vec(ours).as_slice(),
    )
    .expect("main reads it");
    <proto::CreateNetwork as prost::Message>::decode(
        prost::Message::encode_to_vec(&main).as_slice(),
    )
    .expect("read again")
}

fn update_as_main_reads(ours: &proto::UpdateNetwork) -> proto::UpdateNetwork {
    let main = <main_build::UpdateNetwork as prost::Message>::decode(
        prost::Message::encode_to_vec(ours).as_slice(),
    )
    .expect("main reads it");
    <proto::UpdateNetwork as prost::Message>::decode(
        prost::Message::encode_to_vec(&main).as_slice(),
    )
    .expect("read again")
}

fn change_as_main_reads(ours: &proto::Change) -> proto::Change {
    let main = <main_build::ChangeOfNothingKnown as prost::Message>::decode(
        prost::Message::encode_to_vec(ours).as_slice(),
    )
    .expect("main reads it");
    <proto::Change as prost::Message>::decode(prost::Message::encode_to_vec(&main).as_slice())
        .expect("read again")
}

#[test]
fn the_model_of_the_sixth_rules_reading_is_what_main_s_messages_read_of_these_bytes() {
    let changes = mixed(generator::generated(1, STEPS, 6));
    let mut seen = [0usize; 3];
    for change in &changes {
        let modelled = as_the_sixth_reads(change);
        match (&change.change, &modelled.change) {
            (Some(Change::CreateNetwork(ours)), Some(Change::CreateNetwork(theirs))) => {
                seen[0] += 1;
                assert_eq!(&create_as_main_reads(ours), theirs);
            }
            (Some(Change::UpdateNetwork(ours)), Some(Change::UpdateNetwork(theirs))) => {
                seen[1] += 1;
                assert_eq!(&update_as_main_reads(ours), theirs);
            }
            (Some(Change::EndpointSaid(_)), None) => {
                seen[2] += 1;
                assert_eq!(change_as_main_reads(change), modelled);
            }
            _ => {}
        }
    }
    assert!(
        seen.iter().all(|seen| *seen > 0),
        "each of the three is read: {seen:?}"
    );
}

/// A log at the sixth rules raised to the seventh in its middle: up to the
/// raise a node of this build ends where a build of the sixth ends, change
/// for change; the raise is agreed; and each side makes its own of the
/// fabric. Printed for the record.
#[test]
fn up_to_a_raise_in_the_middle_of_a_log_a_node_ends_where_a_build_of_the_sixth_ends() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    in_runs(|seed| {
        let (changes, raised) = generator::generated_raising_to_seventh(seed, STEPS * 2);
        let start = generator::start(6, seed);
        let mut seventh = adapter::hold_whole(&start);
        let mut sixth = adapter::hold_whole(&start);
        let mut sides: [std::collections::BTreeMap<&str, (usize, usize)>; 2] = Default::default();
        for (at, change) in changes.iter().enumerate() {
            let kind = match &change.change {
                Some(Change::CreateNetwork(create)) if create.extern_.is_some() => "connect",
                Some(Change::UpdateNetwork(update)) if update.extern_.is_some() => "retarget",
                Some(Change::EndpointSaid(_)) => "endpoint",
                Some(Change::PlugDevice(_)) => "plug",
                Some(Change::RaiseRules(_)) => "raise",
                _ => "",
            };
            let ours = adapter::apply(&mut seventh, change.clone());
            let done = matches!(ours, Outcome::Done(_));
            if !kind.is_empty() {
                let entry = sides[usize::from(at > raised)].entry(kind).or_default();
                match done {
                    true => entry.0 += 1,
                    false => entry.1 += 1,
                }
            }
            if at == raised {
                assert!(done, "seed {seed}: the raise is agreed: {ours:?}");
                continue;
            }
            if at > raised {
                continue;
            }
            let theirs = adapter::apply(&mut sixth, as_the_sixth_reads(change));
            assert_eq!(
                said(&shape, ours),
                said(&shape, theirs),
                "seed {seed}: the outcome of change {at}"
            );
            assert_eq!(
                canonical::canonical(&shape, &adapter::whole(&seventh)),
                canonical::canonical(&shape, &adapter::whole(&sixth)),
                "seed {seed}: the state after change {at}"
            );
        }
        println!(
            "virtax-try: seed {seed}, raised at change {raised} of {}: before {:?}; after {:?}",
            changes.len(),
            sides[0],
            sides[1]
        );
        for (side, made) in sides.iter().enumerate() {
            assert!(
                made.get("connect").is_some_and(|(done, _)| *done > 0),
                "seed {seed}: networks said connected on side {side}"
            );
            assert!(
                made.get("endpoint")
                    .is_some_and(|(done, refused)| *done + *refused > 0),
                "seed {seed}: endpoints said on side {side}"
            );
        }
    });
}
