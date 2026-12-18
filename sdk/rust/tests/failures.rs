#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use std::error::Error as _;

use fake::{Fake, failure};
use prost::Message;
use tonic::{Code, Status};
use virtax::{
    Bytes, Class, Conflict, Error, Exhausted, Forbidden, Invalid, Limited, Missing, Phase,
    RulePart, TargetList, Transport, Unavailable, Unready,
};
use virtax_client::api;
use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

struct Sent {
    code: Code,
    sentence: &'static str,
    name: &'static str,
    detail: Vec<u8>,
    shown: &'static [&'static str],
    class: Class,
    is: fn(&Error) -> bool,
}

fn table() -> Vec<Sent> {
    vec![
        Sent {
            code: Code::InvalidArgument,
            sentence: "two devices of a machine have the same name",
            name: "virtax.machine.NameTwice",
            detail: model::NameTwice {
                name: "data".into(),
            }
            .encode_to_vec(),
            shown: &["name data"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NameTwice { name }) if name == "data"),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "no command was given, and the boot disk was not made from an image that says what to run",
            name: "virtax.machine.NothingToRun",
            detail: model::NothingToRun {
                disk: "dsk_1".into(),
            }
            .encode_to_vec(),
            shown: &["disk dsk_1"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NothingToRun { disk }) if disk.as_str() == "dsk_1"),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "a disk can be made larger, never smaller",
            name: "virtax.machine.NotSmaller",
            detail: model::NotSmaller { size: 2 << 30 }.encode_to_vec(),
            shown: &["size 2 GiB"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NotSmaller { size }) if *size == Bytes::gib(2)),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "this is not the name of a signal",
            name: "virtax.machine.NotASignal",
            detail: model::NotASignal {
                signal: "NOPE".into(),
            }
            .encode_to_vec(),
            shown: &["signal NOPE"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NotASignal { signal }) if signal == "NOPE"),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "a name, a label or a tag is longer than it may be, or there are too many of something",
            name: "virtax.machine.OverLimit",
            detail: model::OverLimit {
                what: model::over_limit::What::Tags.into(),
            }
            .encode_to_vec(),
            shown: &["what tags"],
            class: Class::Invalid,
            is: |e| {
                matches!(
                    e,
                    Error::Invalid(Invalid::OverLimit {
                        what: Limited::Tags,
                        ..
                    })
                )
            },
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "a name, a label or a tag is longer than it may be, or there are too many of something",
            name: "virtax.machine.OverLimit",
            detail: model::OverLimit {
                what: model::over_limit::What::From.into(),
            }
            .encode_to_vec(),
            shown: &["what from"],
            class: Class::Invalid,
            is: |e| {
                matches!(
                    e,
                    Error::Invalid(Invalid::OverLimit {
                        what: Limited::From,
                        ..
                    })
                )
            },
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "a name, a label or a tag is longer than it may be, or there are too many of something",
            name: "virtax.machine.OverLimit",
            detail: model::OverLimit {
                what: model::over_limit::What::Targets.into(),
            }
            .encode_to_vec(),
            shown: &["what targets"],
            class: Class::Invalid,
            is: |e| {
                matches!(
                    e,
                    Error::Invalid(Invalid::OverLimit {
                        what: Limited::Targets,
                        ..
                    })
                )
            },
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "the request leaves out egress",
            name: "virtax.NotGiven",
            detail: virtax_machine::refused::NotGiven {
                field: "egress".into(),
            }
            .encode_to_vec(),
            shown: &[],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NotGiven { field }) if field == "egress"),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "a part of a rule cannot be read",
            name: "virtax.machine.RuleNotRead",
            detail: model::RuleNotRead { rule: 0, what: 9 }.encode_to_vec(),
            shown: &["rule 0", "what unknown"],
            class: Class::Invalid,
            is: |e| {
                matches!(
                    e,
                    Error::Invalid(Invalid::RuleNotRead {
                        rule: 0,
                        what: RulePart::Unknown
                    })
                )
            },
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "a part of a rule cannot be read",
            name: "virtax.machine.RuleNotRead",
            detail: model::RuleNotRead {
                rule: 2,
                what: model::rule_not_read::What::Ports.into(),
            }
            .encode_to_vec(),
            shown: &["rule 2", "what ports"],
            class: Class::Invalid,
            is: |e| {
                matches!(
                    e,
                    Error::Invalid(Invalid::RuleNotRead {
                        rule: 2,
                        what: RulePart::Ports
                    })
                )
            },
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "a name of a net is not one DNS allows",
            name: "virtax.machine.NotAName",
            detail: model::NotAName {
                name: "no_way".into(),
            }
            .encode_to_vec(),
            shown: &["name no_way"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NotAName { name }) if name == "no_way"),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "more than the machine can be grown to",
            name: "virtax.machine.OverMost",
            detail: model::OverMost {
                most: Some(model::Most {
                    cpus: 4,
                    memory: 8 << 30,
                }),
            }
            .encode_to_vec(),
            shown: &["most 4 processors and 8 GiB"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::OverMost { most }) if most.cpus == Some(4)),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "a running machine's memory changes in steps of 128 MiB from what it started with",
            name: "virtax.machine.NotAStep",
            detail: model::NotAStep {
                below: 1 << 30,
                above: Some((1 << 30) + (128 << 20)),
            }
            .encode_to_vec(),
            shown: &["below 1 GiB", "above 1152 MiB"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NotAStep { above: Some(_), .. })),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "the credential is for another registry than the image's",
            name: "virtax.machine.OtherRegistry",
            detail: model::OtherRegistry {
                credential: "crd_1".into(),
                registry: "ghcr.io".into(),
                image: "docker.io/x".into(),
            }
            .encode_to_vec(),
            shown: &["credential crd_1", "registry ghcr.io", "image docker.io/x"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::OtherRegistry { .. })),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "the node is not a worker",
            name: "virtax.cluster.NotWorker",
            detail: cluster::NotWorker {
                node: "ctl-0".into(),
            }
            .encode_to_vec(),
            shown: &["node ctl-0"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NotWorker { node }) if node.as_str() == "ctl-0"),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "the node is not a worker",
            name: "virtax.control.cluster.NotWorker",
            detail: api::cluster::NotWorker {
                node: "ctl-0".into(),
            }
            .encode_to_vec(),
            shown: &["node ctl-0"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NotWorker { .. })),
        },
        Sent {
            code: Code::NotFound,
            sentence: "no such machine",
            name: "virtax.machine.NoSuchMachine",
            detail: model::NoSuchMachine {
                machine: "mch_9".into(),
            }
            .encode_to_vec(),
            shown: &["machine mch_9"],
            class: Class::Missing,
            is: |e| matches!(e, Error::Missing(Missing::NoSuchMachine { machine }) if machine.as_str() == "mch_9"),
        },
        Sent {
            code: Code::NotFound,
            sentence: "no such disk",
            name: "virtax.machine.NoSuchDisk",
            detail: model::NoSuchDisk {
                disk: "dsk_9".into(),
            }
            .encode_to_vec(),
            shown: &["disk dsk_9"],
            class: Class::Missing,
            is: |e| matches!(e, Error::Missing(Missing::NoSuchDisk { .. })),
        },
        Sent {
            code: Code::NotFound,
            sentence: "no such network",
            name: "virtax.machine.NoSuchNetwork",
            detail: model::NoSuchNetwork {
                network: "net_9".into(),
            }
            .encode_to_vec(),
            shown: &["network net_9"],
            class: Class::Missing,
            is: |e| matches!(e, Error::Missing(Missing::NoSuchNetwork { .. })),
        },
        Sent {
            code: Code::NotFound,
            sentence: "no such point",
            name: "virtax.machine.NoSuchPoint",
            detail: model::NoSuchPoint {
                point: "pnt_9".into(),
            }
            .encode_to_vec(),
            shown: &["point pnt_9"],
            class: Class::Missing,
            is: |e| matches!(e, Error::Missing(Missing::NoSuchPoint { .. })),
        },
        Sent {
            code: Code::NotFound,
            sentence: "the machine has no block or net of this name",
            name: "virtax.machine.NoSuchDevice",
            detail: model::NoSuchDevice {
                name: "data".into(),
            }
            .encode_to_vec(),
            shown: &["name data"],
            class: Class::Missing,
            is: |e| matches!(e, Error::Missing(Missing::NoSuchDevice { .. })),
        },
        Sent {
            code: Code::NotFound,
            sentence: "no such secret store",
            name: "virtax.machine.NoSuchStore",
            detail: model::NoSuchStore {
                store: "sto_9".into(),
            }
            .encode_to_vec(),
            shown: &["store sto_9"],
            class: Class::Missing,
            is: |e| matches!(e, Error::Missing(Missing::NoSuchStore { .. })),
        },
        Sent {
            code: Code::NotFound,
            sentence: "no such secret",
            name: "virtax.machine.NoSuchSecret",
            detail: model::NoSuchSecret {
                secret: Some(model::SecretRef {
                    store: "sto_1".into(),
                    name: "KEY".into(),
                }),
            }
            .encode_to_vec(),
            shown: &["secret sto_1/KEY"],
            class: Class::Missing,
            is: |e| matches!(e, Error::Missing(Missing::NoSuchSecret { secret }) if secret.name == "KEY"),
        },
        Sent {
            code: Code::NotFound,
            sentence: "no such registry credential",
            name: "virtax.machine.NoSuchCredential",
            detail: model::NoSuchCredential {
                credential: "crd_9".into(),
            }
            .encode_to_vec(),
            shown: &["credential crd_9"],
            class: Class::Missing,
            is: |e| matches!(e, Error::Missing(Missing::NoSuchCredential { .. })),
        },
        Sent {
            code: Code::NotFound,
            sentence: "no such node",
            name: "virtax.cluster.NoSuchNode",
            detail: cluster::NoSuchNode {
                node: "worker-9".into(),
            }
            .encode_to_vec(),
            shown: &["node worker-9"],
            class: Class::Missing,
            is: |e| matches!(e, Error::Missing(Missing::NoSuchNode { .. })),
        },
        Sent {
            code: Code::NotFound,
            sentence: "no such node",
            name: "virtax.control.cluster.NoSuchNode",
            detail: api::cluster::NoSuchNode {
                node: "worker-9".into(),
            }
            .encode_to_vec(),
            shown: &["node worker-9"],
            class: Class::Missing,
            is: |e| matches!(e, Error::Missing(Missing::NoSuchNode { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the machine cannot do this in the phase it is in",
            name: "virtax.machine.WrongPhase",
            detail: model::WrongPhase {
                phase: model::Phase::Paused.into(),
                toward: Some(model::Phase::Hibernated.into()),
            }
            .encode_to_vec(),
            shown: &["phase paused", "toward hibernated"],
            class: Class::Conflict,
            is: |e| {
                matches!(
                    e,
                    Error::Conflict(Conflict::WrongPhase {
                        phase: Phase::Paused,
                        toward: Some(Phase::Hibernated)
                    })
                )
            },
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the machine has a block or a net of this name already",
            name: "virtax.machine.NameInUse",
            detail: model::NameInUse {
                name: "data".into(),
            }
            .encode_to_vec(),
            shown: &["name data"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NameInUse { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "a machine has the disk as a block",
            name: "virtax.machine.DiskInUse",
            detail: model::DiskInUse {
                disk: "dsk_1".into(),
                machine: "mch_1".into(),
            }
            .encode_to_vec(),
            shown: &["disk dsk_1", "machine mch_1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::DiskInUse { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "a frozen disk can be copied, and no machine can have it as a block",
            name: "virtax.machine.DiskFrozen",
            detail: model::DiskFrozen {
                disk: "dsk_1".into(),
            }
            .encode_to_vec(),
            shown: &["disk dsk_1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::DiskFrozen { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "a point still has the disk",
            name: "virtax.machine.DiskHeld",
            detail: model::DiskHeld {
                disk: "dsk_1".into(),
                point: "pnt_1".into(),
            }
            .encode_to_vec(),
            shown: &["disk dsk_1", "point pnt_1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::DiskHeld { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "another worker has not let the disk go yet",
            name: "virtax.machine.DiskNotLetGo",
            detail: model::DiskNotLetGo {
                disk: "dsk_1".into(),
                worker: "worker-1".into(),
            }
            .encode_to_vec(),
            shown: &["disk dsk_1", "worker worker-1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::DiskNotLetGo { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the disk was let go by a move that did not finish, and its newest writes were never made whole in the pool",
            name: "virtax.machine.DiskNotWhole",
            detail: model::DiskNotWhole {
                disk: "dsk_1".into(),
                worker: Some("worker-1".into()),
            }
            .encode_to_vec(),
            shown: &["disk dsk_1", "worker worker-1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::DiskNotWhole { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the machine is not between two workers",
            name: "virtax.cluster.NotArriving",
            detail: cluster::NotArriving {
                machine: "mch_1".into(),
            }
            .encode_to_vec(),
            shown: &["machine mch_1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NotArriving { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the machine is not between two workers",
            name: "virtax.control.machine.NotArriving",
            detail: api::machine::NotArriving {
                machine: "mch_1".into(),
            }
            .encode_to_vec(),
            shown: &["machine mch_1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NotArriving { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the worker the machine moved to runs it",
            name: "virtax.cluster.RunsThere",
            detail: cluster::RunsThere {
                machine: "mch_1".into(),
                on: "worker-1".into(),
            }
            .encode_to_vec(),
            shown: &["machine mch_1", "on worker-1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::RunsThere { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the worker the machine moved to has not said whether it runs the machine",
            name: "virtax.control.machine.NotHeard",
            detail: api::machine::NotHeard {
                machine: "mch_1".into(),
                on: "worker-1".into(),
            }
            .encode_to_vec(),
            shown: &["machine mch_1", "on worker-1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NotHeard { .. })),
        },
        Sent {
            code: Code::Unavailable,
            sentence: "the worker the machine moved to answers and cannot say yet whether it runs the machine",
            name: "virtax.control.machine.NotSettled",
            detail: api::machine::NotSettled {
                machine: "mch_1".into(),
                on: "worker-1".into(),
            }
            .encode_to_vec(),
            shown: &["machine mch_1", "on worker-1"],
            class: Class::Unavailable,
            is: |e| matches!(e, Error::Unavailable(Unavailable::NotSettled { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "it is still being made",
            name: "virtax.machine.NotReady",
            detail: model::NotReady {
                what: Some(model::not_ready::What::Point("pnt_1".into())),
            }
            .encode_to_vec(),
            shown: &["point pnt_1"],
            class: Class::Conflict,
            is: |e| {
                matches!(
                    e,
                    Error::Conflict(Conflict::NotReady {
                        what: Unready::Point(_)
                    })
                )
            },
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the disk could not be made, and never becomes ready",
            name: "virtax.machine.NeverReady",
            detail: model::NeverReady {
                disk: "dsk_1".into(),
                why: "the image does not exist".into(),
            }
            .encode_to_vec(),
            shown: &["disk dsk_1", "why the image does not exist"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NeverReady { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the point could not be kept, and never becomes ready",
            name: "virtax.machine.PointFailed",
            detail: model::PointFailed {
                point: "pnt_1".into(),
                why: "its machine stopped".into(),
            }
            .encode_to_vec(),
            shown: &["point pnt_1", "why its machine stopped"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::PointFailed { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the devices do not line up with the point the machine is to start from",
            name: "virtax.machine.Mismatch",
            detail: model::Mismatch {
                device: "data".into(),
            }
            .encode_to_vec(),
            shown: &["device data"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::Mismatch { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "another net in the cluster has the address",
            name: "virtax.machine.AddressTaken",
            detail: model::AddressTaken {
                address: "10.0.0.2".into(),
            }
            .encode_to_vec(),
            shown: &["address 10.0.0.2"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::AddressTaken { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "machines still have nets on the network",
            name: "virtax.machine.NetworkInUse",
            detail: model::NetworkInUse {
                network: "net_1".into(),
            }
            .encode_to_vec(),
            shown: &["network net_1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NetworkInUse { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "nothing of virtax runs inside an efi machine",
            name: "virtax.machine.NoInit",
            detail: model::NoInit {
                machine: "mch_1".into(),
            }
            .encode_to_vec(),
            shown: &["machine mch_1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NoInit { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "a machine cannot lose the block it starts from",
            name: "virtax.machine.BootBlockStays",
            detail: model::BootBlockStays {
                block: "boot".into(),
            }
            .encode_to_vec(),
            shown: &["block boot"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::BootBlockStays { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the worker still has machines on it",
            name: "virtax.cluster.NotDrained",
            detail: cluster::NotDrained {
                node: "worker-1".into(),
            }
            .encode_to_vec(),
            shown: &["node worker-1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NotDrained { .. })),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the worker still has machines on it",
            name: "virtax.control.cluster.NotDrained",
            detail: api::cluster::NotDrained {
                node: "worker-1".into(),
            }
            .encode_to_vec(),
            shown: &["node worker-1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NotDrained { .. })),
        },
        Sent {
            code: Code::ResourceExhausted,
            sentence: "no worker has room for the machine",
            name: "virtax.machine.NoRoom",
            detail: model::NoRoom { why: None }.encode_to_vec(),
            shown: &[],
            class: Class::Exhausted,
            is: |e| matches!(e, Error::Exhausted(Exhausted::NoRoom { why: None })),
        },
        Sent {
            code: Code::ResourceExhausted,
            sentence: "no worker has room for the machine",
            name: "virtax.machine.NoRoom",
            detail: model::NoRoom {
                why: Some("every worker lacks memory".into()),
            }
            .encode_to_vec(),
            shown: &["why every worker lacks memory"],
            class: Class::Exhausted,
            is: |e| matches!(e, Error::Exhausted(Exhausted::NoRoom { why: Some(why) }) if why == "every worker lacks memory"),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "this is not a number a fabric knows a routed network by",
            name: "virtax.machine.NotAVni",
            detail: model::NotAVni { vni: 16_777_216 }.encode_to_vec(),
            shown: &["vni 16777216"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NotAVni { vni: 16_777_216 })),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "this is not a route target",
            name: "virtax.machine.NotATarget",
            detail: model::NotATarget {
                target: "65000-1".into(),
            }
            .encode_to_vec(),
            shown: &["target 65000-1"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NotATarget { target }) if target == "65000-1"),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "a connected network imports at least one route target and exports at least one",
            name: "virtax.machine.NoTargets",
            detail: model::NoTargets {
                missing: model::no_targets::Missing::Export.into(),
            }
            .encode_to_vec(),
            shown: &["missing export"],
            class: Class::Invalid,
            is: |e| {
                matches!(
                    e,
                    Error::Invalid(Invalid::NoTargets {
                        missing: TargetList::Export
                    })
                )
            },
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "a connected network needs a range of its own",
            name: "virtax.machine.NoRangeGiven",
            detail: model::NoRangeGiven {}.encode_to_vec(),
            shown: &[],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::NoRangeGiven)),
        },
        Sent {
            code: Code::InvalidArgument,
            sentence: "the range of a connected network shares addresses with the addresses the cluster gives its own machines",
            name: "virtax.machine.InOwnAddresses",
            detail: model::InOwnAddresses {
                range: "10.64.1.0/24".into(),
                addresses: "10.64.0.0/10".into(),
            }
            .encode_to_vec(),
            shown: &["range 10.64.1.0/24", "addresses 10.64.0.0/10"],
            class: Class::Invalid,
            is: |e| matches!(e, Error::Invalid(Invalid::InOwnAddresses { range, .. }) if range == "10.64.1.0/24"),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the network is not connected to anything outside the cluster",
            name: "virtax.machine.NotConnected",
            detail: model::NotConnected {
                network: "net_1".into(),
            }
            .encode_to_vec(),
            shown: &["network net_1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NotConnected { network }) if network.as_str() == "net_1"),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the net is on a connected network, which the outside reaches through the fabric it is connected to",
            name: "virtax.machine.NetConnected",
            detail: model::NetConnected {
                machine: "mch_1".into(),
                net: "fabric".into(),
            }
            .encode_to_vec(),
            shown: &["machine mch_1", "net fabric"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NetConnected { net, .. }) if net == "fabric"),
        },
        Sent {
            code: Code::FailedPrecondition,
            sentence: "the worker the machine is on has no endpoint in the fabric with a session up",
            name: "virtax.machine.NoEndpointThere",
            detail: model::NoEndpointThere {
                node: "worker-1".into(),
            }
            .encode_to_vec(),
            shown: &["node worker-1"],
            class: Class::Conflict,
            is: |e| matches!(e, Error::Conflict(Conflict::NoEndpointThere { node }) if node.as_str() == "worker-1"),
        },
        Sent {
            code: Code::PermissionDenied,
            sentence: "the routed network or one of the route targets is reserved in the cluster's configuration, and no network may name it",
            name: "virtax.machine.ReservedInTheFabric",
            detail: model::ReservedInTheFabric {
                vni: Some(4000),
                targets: vec!["65000:4000".into()],
            }
            .encode_to_vec(),
            shown: &["vni 4000", "targets 65000:4000"],
            class: Class::Forbidden,
            is: |e| matches!(e, Error::Forbidden(Forbidden::ReservedInTheFabric { vni: Some(4000), targets }) if targets == &["65000:4000"]),
        },
        Sent {
            code: Code::ResourceExhausted,
            sentence: "no address of the machines' block is free",
            name: "virtax.cluster.NoAddressFree",
            detail: cluster::NoAddressFree {
                block: "10.0.0.0/24".into(),
            }
            .encode_to_vec(),
            shown: &["block 10.0.0.0/24"],
            class: Class::Exhausted,
            is: |e| matches!(e, Error::Exhausted(Exhausted::NoAddressFree { block }) if block == "10.0.0.0/24"),
        },
        Sent {
            code: Code::ResourceExhausted,
            sentence: "the pool has no room left to hand out",
            name: "virtax.cluster.PoolFull",
            detail: cluster::PoolFull {}.encode_to_vec(),
            shown: &[],
            class: Class::Exhausted,
            is: |e| matches!(e, Error::Exhausted(Exhausted::PoolFull)),
        },
        Sent {
            code: Code::Unauthenticated,
            sentence: "the call does not prove who is calling",
            name: "virtax.control.access.Unproven",
            detail: api::access::Unproven {}.encode_to_vec(),
            shown: &[],
            class: Class::Forbidden,
            is: |e| matches!(e, Error::Forbidden(Forbidden::Unproven)),
        },
        Sent {
            code: Code::PermissionDenied,
            sentence: "only a person who is signed in can do this, not an API key",
            name: "virtax.control.access.NeedsPerson",
            detail: api::access::NeedsPerson {}.encode_to_vec(),
            shown: &[],
            class: Class::Forbidden,
            is: |e| matches!(e, Error::Forbidden(Forbidden::NeedsPerson)),
        },
        Sent {
            code: Code::Unavailable,
            sentence: "the change may or may not have been made",
            name: "virtax.cluster.OutcomeUnknown",
            detail: cluster::OutcomeUnknown {
                why: "the leader went away".into(),
            }
            .encode_to_vec(),
            shown: &["why the leader went away"],
            class: Class::Unavailable,
            is: |e| matches!(e, Error::Unavailable(Unavailable::OutcomeUnknown { .. })),
        },
        Sent {
            code: Code::Unavailable,
            sentence: "changing a running machine's processors and memory is not built yet",
            name: "virtax.control.machine.NotBuilt",
            detail: api::machine::NotBuilt {
                what: "changing a running machine's processors and memory is not built yet".into(),
            }
            .encode_to_vec(),
            shown: &[],
            class: Class::Unavailable,
            is: |e| matches!(e, Error::Unavailable(Unavailable::NotBuilt { .. })),
        },
        Sent {
            code: Code::Unavailable,
            sentence: "the machine's worker, or init in the machine, does not answer",
            name: "virtax.control.inside.Unreachable",
            detail: api::inside::Unreachable {
                machine: "mch_1".into(),
            }
            .encode_to_vec(),
            shown: &["machine mch_1"],
            class: Class::Unavailable,
            is: |e| matches!(e, Error::Unavailable(Unavailable::Unreachable { .. })),
        },
    ]
}

async fn failed(fake: &Fake, client: &virtax::Client, status: Status) -> Error {
    fake.fail("Network.Get", status);
    client
        .networks()
        .get("net_1")
        .await
        .expect_err("the fake fails the call")
}

#[tokio::test]
async fn every_failure_the_sdk_knows_comes_as_its_class_with_its_fields_and_the_apis_sentence() {
    let (fake, client) = Fake::start().await;
    for sent in table() {
        let error = failed(
            &fake,
            &client,
            failure(sent.code, sent.sentence, sent.name, sent.detail.clone()),
        )
        .await;
        assert!((sent.is)(&error), "{} came as {error:?}", sent.name);
        assert_eq!(error.class(), Some(sent.class), "{}", sent.name);
        let shown = error.to_string();
        assert!(
            shown.starts_with(sent.sentence),
            "{} shows {shown:?}",
            sent.name
        );
        for field in sent.shown {
            assert!(
                shown.contains(field),
                "{} shows {shown:?}, not {field:?}",
                sent.name
            );
        }
        assert!(!shown.contains('{') && !shown.contains('}'), "{shown}");
        let whole = format!("{error:?}");
        let variant = sent.name.rsplit('.').next().unwrap_or_default();
        assert!(whole.contains(variant), "{whole}");
    }
}

#[tokio::test]
async fn a_failure_the_sdk_does_not_know_keeps_its_class_name_and_words() {
    let (fake, client) = Fake::start().await;
    let error = failed(
        &fake,
        &client,
        failure(
            Code::FailedPrecondition,
            "the moon is in the way",
            "virtax.machine.MoonInTheWay",
            Vec::new(),
        ),
    )
    .await;
    match &error {
        Error::Conflict(Conflict::Other { name, reason }) => {
            assert_eq!(name, "virtax.machine.MoonInTheWay");
            assert_eq!(reason, "the moon is in the way");
        }
        other => panic!("came as {other:?}"),
    }
    assert_eq!(error.to_string(), "the moon is in the way");
}

#[tokio::test]
async fn a_failure_without_a_detail_still_has_its_class() {
    let (fake, client) = Fake::start().await;
    let error = failed(&fake, &client, Status::not_found("gone")).await;
    assert!(
        matches!(&error, Error::Missing(Missing::Other { name, reason }) if name.is_empty() && reason == "gone")
    );
}

#[tokio::test]
async fn no_answer_is_a_transport_failure_with_its_source() {
    let (fake, client) = Fake::start().await;
    let error = failed(&fake, &client, Status::unavailable("the connection broke")).await;
    assert!(
        matches!(error, Error::Transport(Transport::Broken { .. })),
        "{error:?}"
    );
    assert_eq!(error.class(), None);
    assert!(error.source().is_some());
    assert!(
        error.to_string().contains("the connection broke"),
        "{error}"
    );
}

#[tokio::test]
async fn an_operation_the_api_does_not_have_yet_says_so() {
    let (fake, client) = Fake::start().await;
    let error = failed(&fake, &client, Status::unimplemented("")).await;
    assert!(
        matches!(error, Error::Unavailable(Unavailable::NotInApi)),
        "{error:?}"
    );
    assert_eq!(error.to_string(), "the API does not do this yet");
}

#[tokio::test]
async fn an_api_that_is_not_in_dns_cannot_be_reached() {
    let api: virtax::Api = "no-such-api.invalid".parse().unwrap();
    let key: virtax::ApiKey = "secret".parse().unwrap();
    let error = virtax::Client::connect(&api, key).await.unwrap_err();
    assert!(
        matches!(error, Error::Transport(Transport::Unreachable { .. })),
        "{error:?}"
    );
    assert!(error.source().is_some());
    assert!(
        error
            .to_string()
            .starts_with("the control API at no-such-api.invalid cannot be reached"),
        "{error}"
    );
}

#[test]
fn a_key_never_shows_in_debug() {
    let key: virtax::ApiKey = "very-secret".parse().unwrap();
    assert!(!format!("{key:?}").contains("very-secret"));
    let proof = virtax::Proof::from(key);
    assert!(!format!("{proof:?}").contains("very-secret"));
    assert!("".parse::<virtax::ApiKey>().is_err());
}
