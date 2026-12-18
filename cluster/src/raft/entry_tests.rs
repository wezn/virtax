use std::collections::BTreeSet;

use super::*;
use crate::proto::change::Change as Kind;
use crate::proto::reported::Reported as R;

fn id(index: u64) -> LogIdOf<Types> {
    LogIdOf::<Types>::new(
        CommittedLeaderIdOf::<Types>::new(17, 9_669_587_733_122_114_783),
        index,
    )
}

fn normal(index: u64, change: Kind, trace: Option<TraceEnvelope>) -> EntryOf<Types> {
    EntryOf::<Types>::new_normal(
        id(index),
        Proposal {
            from: String::from("worker-1"),
            change: proto::Change {
                change: Some(change),
            }
            .encode_to_vec(),
            trace,
        },
    )
}

fn transition(n: u64) -> proto::Reported {
    proto::Reported {
        reported: Some(R::Transition(proto::Transition {
            machine: format!("mch_1a2b3c4d5e6f7a8b.{n:016x}"),
            to: 1,
            on: String::from("worker-1"),
        })),
        by: String::from("worker-1"),
        incarnation: 1_733_000_000_000_000_000,
        sequence: 41_000 + n,
        made_of: None,
    }
}

/// Every kind of entry: a change with and without its trace, a blank one, a
/// membership change.
fn every_kind() -> Vec<EntryOf<Types>> {
    let voters: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
    vec![
        normal(706_515, Kind::Reported(transition(1)), None),
        normal(
            706_516,
            Kind::Reported(transition(2)),
            Some(TraceEnvelope {
                traceparent: String::from(
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                ),
                tracestate: Some(String::from("vendor=1")),
            }),
        ),
        EntryOf::<Types>::new_blank(id(706_517)),
        EntryOf::<Types>::new_membership(
            id(706_518),
            MembershipOf::<Types>::new_with_defaults(vec![voters.clone()], voters),
        ),
    ]
}

#[test]
fn every_kind_of_entry_reads_back_the_same_in_either_form() {
    for entry in every_kind() {
        for compact in [false, true] {
            let bytes = encode(&entry, compact).expect("encoded");
            assert_eq!(
                bytes[0] == COMPACT,
                compact,
                "the form shows in the first byte"
            );
            assert_eq!(
                decode(&bytes).expect("decoded"),
                entry,
                "compact: {compact}"
            );
        }
    }
}

#[test]
fn a_text_entry_as_the_builds_before_wrote_it_is_read() {
    for entry in every_kind() {
        let written = serde_json::to_vec(&entry).expect("as the builds before wrote it");
        assert_eq!(
            written[0], b'{',
            "a text entry starts with a brace, never the marker"
        );
        assert_eq!(decode(&written).expect("read"), entry);
    }
}

#[test]
fn a_compact_entry_is_its_change_with_little_more() {
    let cases = [
        ("one report", Kind::Reported(transition(1))),
        (
            "ten reports in one batch",
            Kind::ReportedMany(proto::ReportedMany {
                reports: (0..10).map(transition).collect(),
            }),
        ),
        (
            "a network made",
            Kind::CreateNetwork(proto::CreateNetwork {
                extern_: None,
                own: None,
                id: String::from("net_0123456789abcdef"),
                made: None,
                described: None,
                range: None,
            }),
        ),
    ];
    for (name, change) in cases {
        let entry = normal(706_515, change, None);
        let EntryPayload::Normal(proposal) = &entry.payload else {
            unreachable!("a change");
        };
        let change = proposal.change.len();
        let text = encode(&entry, false).expect("text").len();
        let compact = encode(&entry, true).expect("compact").len();
        assert!(
            compact <= change + 40,
            "{name}: compact {compact} bytes for a change of {change} (text {text})"
        );
        assert!(compact * 3 < text, "{name}: compact {compact}, text {text}");
    }
}
