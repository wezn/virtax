//! A machine moves only to a worker whose processors can show it all that
//! its own show it where it runs: one that cannot says so at once, and the
//! move ends before the machine is held still.

use virtax_vmm::vm::arch::Shown;

use super::handover::{Handed, hand_over_ending, hand_over_named};
use super::*;

/// What the moving machine's processors show it where it runs.
#[cfg(target_arch = "x86_64")]
const SHOWN: &str = "leaf 0x7.0 Ebx 0x1, leaf 0x7.0 Ecx 0x80, leaf 0x80000008.0 Ebx 0x100000";

// ARM64 points currently require identical fields. An additional bit
// can change the meaning of a multi-bit field rather than add a feature.
#[cfg(target_arch = "aarch64")]
const SHOWN: &str = "aarch64-gicv3-its-v1/1/4/0/0/0/0/0/0/0/0/0/0/0/0";

#[cfg(target_arch = "aarch64")]
pub(super) fn here_for(machine: &str) -> Option<Shown> {
    if machine.contains("shows-less") {
        Some(Shown::default())
    } else if machine.contains("shows-same") {
        Some(SHOWN.parse().expect("the ARM feature set reads"))
    } else {
        None
    }
}

/// What worker-1's processors can show a machine, for a machine named so:
/// less than [`SHOWN`], the same, or more. `None` for every other machine,
/// whose worker-1 does not know and so compares nothing.
#[cfg(target_arch = "x86_64")]
pub(super) fn here_for(machine: &str) -> Option<Shown> {
    let here = if machine.contains("shows-less") {
        "leaf 0x7.0 Ebx 0xffffffff, leaf 0x80000008.0 Ebx 0x1"
    } else if machine.contains("shows-same") {
        SHOWN
    } else if machine.contains("shows-more") {
        "leaf 0x7.0 Ebx 0xffffffff, leaf 0x7.0 Ecx 0xffffffff, leaf 0x80000008.0 Ebx 0xffffffff"
    } else {
        return None;
    };
    Some(here.parse().expect("what a host shows reads"))
}

fn built(shown: &str) -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 * MIB,
        room_cpus: 1,
        room_memory: 64 * MIB,
        queues: 1,
        present: vec![0],
        reporting: true,
        blocks: vec![vmm::BlockQueues {
            name: "root".into(),
            queues: 1,
        }],
        shown: shown.to_owned(),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_worker_whose_processors_show_less_refuses_the_machine_at_once_and_it_is_never_held_still()
 {
    let Handed {
        expected,
        comings,
        redirects,
        stayed,
        took,
        pauses,
        state,
        ..
    } = hand_over_ending("shows-less", Some(built(SHOWN)), "worker-0").await;
    assert!(
        expected.is_empty(),
        "worker-1 keeps nothing for the machine: {expected:?}"
    );
    assert_eq!(pauses, 0, "the machine is never held still");
    assert!(
        !CHUNKS
            .lock()
            .unwrap()
            .iter()
            .any(|(machine, _)| machine == "shows-less"),
        "nothing of its memory is sent"
    );
    assert!(
        comings.is_empty() && redirects.is_empty(),
        "nothing else of it is sent: {comings:?} {redirects:?}"
    );
    assert!(
        state.points.is_empty(),
        "it is not tried the longer way, through a point: {:?}",
        state.points.keys().collect::<Vec<_>>()
    );
    let [why] = stayed.as_slice() else {
        panic!("the move ends once, and says why: {stayed:?}");
    };
    for named in [
        "worker-1 can never run the machine",
        #[cfg(target_arch = "aarch64")]
        "ARM CPU register 0xc000 requires 0x1",
        #[cfg(target_arch = "aarch64")]
        "ARM CPU register 0xc020 requires 0x4",
        #[cfg(target_arch = "x86_64")]
        "leaf 0x7.0 Ecx 0x80 (bit 7)",
        #[cfg(target_arch = "x86_64")]
        "leaf 0x80000008.0 Ebx 0x100000 (bit 20)",
    ] {
        assert!(
            why.contains(named),
            "it names the worker and what it lacks ({named}): {why}"
        );
    }
    #[cfg(target_arch = "x86_64")]
    assert!(
        !why.contains("Ebx 0x1 "),
        "what worker-1 can show is not named: {why}"
    );
    assert!(
        took < crate::work::REACHING,
        "a worker that can never run the machine is not asked again: the move ended after {took:?}"
    );
    let machine = &state.machines[&MachineId::from("shows-less")];
    assert_eq!(machine.on, Some("worker-0".into()));
    assert_eq!(machine.moving, None);
}

#[tokio::test]
async fn a_worker_whose_processors_show_as_much_or_more_takes_the_machine() {
    for name in [
        "shows-same",
        #[cfg(target_arch = "x86_64")]
        "shows-more",
    ] {
        let Handed {
            expected, pauses, ..
        } = hand_over_named(name, Some(built(SHOWN))).await;
        let [Some(said)] = expected.as_slice() else {
            panic!("{name}: worker-1 expects the machine once: {expected:?}");
        };
        assert_eq!(
            said.shown, SHOWN,
            "{name}: it is told what the machine is shown"
        );
        assert!(
            pauses > 0,
            "{name}: the machine moves, held still at the end"
        );
    }
}

/// A worker of a build before says nothing of what the machine is shown:
/// then nothing is compared, and the move goes as it went before.
#[tokio::test]
async fn a_machine_whose_worker_does_not_say_what_it_is_shown_moves_as_before() {
    let Handed { expected, .. } = hand_over_named("shows-less-unsaid", Some(built(""))).await;
    assert_eq!(
        expected.len(),
        1,
        "worker-1 expects it though its processors show less: {expected:?}"
    );
}

/// A worker of a later build may say what the machine is shown in a form this
/// one cannot read: it is not compared, and the restore decides.
#[tokio::test]
async fn a_machine_whose_shown_this_worker_cannot_read_moves_and_its_restore_decides() {
    let Handed { expected, .. } = hand_over_named(
        "shows-less-unread",
        Some(built("leaf 0x7.0 Ecx 0x80 avx512f")),
    )
    .await;
    assert_eq!(
        expected.len(),
        1,
        "worker-1 expects it though its processors show less: {expected:?}"
    );
}

/// A worker of a build before reads an expect that says what the machine is
/// shown as one that does not: the field is new, and skipped by it.
#[test]
fn a_worker_of_a_build_before_reads_what_the_machine_is_shown_as_nothing() {
    use prost::Message;

    #[derive(Clone, PartialEq, prost::Message)]
    struct Before {
        #[prost(uint64, tag = "1")]
        memory: u64,
        #[prost(uint32, tag = "4")]
        queues: u32,
        #[prost(optional, string, tag = "8")]
        assets: Option<String>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct ExpectBefore {
        #[prost(string, tag = "1")]
        machine: String,
        #[prost(message, optional, tag = "3")]
        built: Option<Before>,
    }
    let sent = crate::proto::ExpectRequest {
        machine: "m".into(),
        built: Some(vmm::AsBuilt {
            assets: Some("a".into()),
            ..built(SHOWN)
        }),
        ..Default::default()
    };
    let read = ExpectBefore::decode(sent.encode_to_vec().as_slice()).expect("it reads");
    assert_eq!(
        read,
        ExpectBefore {
            machine: "m".into(),
            built: Some(Before {
                memory: 64 * MIB,
                queues: 1,
                assets: Some("a".into()),
            }),
        }
    );
}
