//! The functions that settle drains and pick a free address, against the ones
//! they replaced, kept here as they were: over random states, after every
//! change, both give the same.

use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

/// Settles drains as the build before did.
fn settle_drains_before(state: &mut State) {
    let busy: HashSet<String> = machines(state)
        .filter_map(|machine| machine.on.clone())
        .collect();
    let drained: Vec<String> = state
        .table::<Members>()
        .in_order()
        .filter(|member| member.membership() == proto::Membership::Draining)
        .filter_map(member_name)
        .filter(|name| !busy.contains(*name))
        .map(String::from)
        .collect();
    for name in drained {
        let _ = state.update::<Members, ()>(&name, |member| {
            member.set_membership(proto::Membership::Drained);
        });
    }
}

/// Picks a free address of a network's range as the build before did.
fn free_in_range_before(
    state: &State,
    range: &str,
    claimed: &HashSet<String>,
    kept: &[String],
) -> Result<String, Refusal> {
    let (first, size) =
        block_of(range).ok_or_else(|| malformed("an IPv4 block for the network's range"))?;
    let taken: HashSet<&str> = machines(state)
        .flat_map(|machine| nets(machine.shape.as_ref()))
        .filter_map(|net| net.address.as_deref())
        .collect();
    (0..size)
        .map(|offset| std::net::Ipv4Addr::from(first + offset).to_string())
        .find(|candidate| {
            !taken.contains(candidate.as_str())
                && !claimed.contains(candidate)
                && !kept.contains(candidate)
        })
        .ok_or_else(|| {
            proto::NoAddressFree {
                block: String::from(range),
            }
            .into()
        })
}

/// Picks a free address of a block as the build before did.
fn free_address_before(
    state: &State,
    block: &str,
    claimed: &HashSet<String>,
    kept: &[String],
) -> Result<String, Refusal> {
    let unreadable = || malformed("an IPv4 block of addresses for machines");
    let (address, prefix) = block.split_once('/').ok_or_else(unreadable)?;
    let address: std::net::Ipv4Addr = address.parse().map_err(|_| unreadable())?;
    let prefix: u32 = prefix.parse().map_err(|_| unreadable())?;
    if !(1..=30).contains(&prefix) {
        return Err(unreadable());
    }
    let size = 1u32 << (32 - prefix);
    let first = (u32::from(address) & !(size - 1)) + 2;
    let taken: HashSet<&str> = machines(state)
        .flat_map(|machine| nets(machine.shape.as_ref()))
        .filter_map(|net| net.address.as_deref())
        .collect();
    let ranges = ranges(state, fabric::Scope::Cluster);
    (0..size - 3)
        .map(|offset| std::net::Ipv4Addr::from(first + offset).to_string())
        .find(|candidate| {
            !taken.contains(candidate.as_str())
                && !claimed.contains(candidate)
                && !kept.contains(candidate)
                && !ranges.iter().any(|range| holds(*range, candidate))
        })
        .ok_or_else(|| {
            proto::NoAddressFree {
                block: String::from(block),
            }
            .into()
        })
}

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % sides
    }

    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[usize::try_from(self.roll(of.len() as u64)).expect("small")]
    }
}

/// An address as a machine's net, a claim or a kept address may have it:
/// mostly one of the few small blocks the run picks from, written as a number
/// is written, and now and then in a form that is no such number.
fn address(dice: &mut Dice) -> String {
    match dice.roll(12) {
        0 => {
            String::from(dice.pick(&["010.0.0.3", "10.0.0.3 ", "", "::1", "10.0.0.256", "10.0.0"]))
        }
        1..=6 => format!("10.0.0.{}", dice.roll(20)),
        7..=9 => format!("10.0.1.{}", dice.roll(12)),
        _ => format!("10.0.2.{}", dice.roll(8)),
    }
}

fn net(address: String) -> model::Device {
    model::Device {
        kind: Some(model::device::Kind::Net(model::NetDevice {
            scope: None,
            name: String::from("eth0"),
            network: String::from("n"),
            address: Some(address),
            egress: None,
            names: Vec::new(),
        })),
    }
}

fn member(name: &str, membership: proto::Membership) -> proto::Member {
    let mut member = proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Worker(proto::Worker {
                name: String::from(name),
                at: String::from("10.9.0.1"),
            })),
        }),
        ..Default::default()
    };
    member.set_membership(membership);
    member
}

/// A random state: networks with ranges or none, machines on workers or none
/// with nets in and out of those blocks, members serving, draining or drained.
fn state(dice: &mut Dice) -> State {
    let mut state = State::default();
    let mut members = Vec::new();
    for (n, range) in ["10.0.1.0/28", "10.0.2.0/29", "10.0.3.0/30"]
        .iter()
        .enumerate()
    {
        if dice.roll(3) != 0 {
            let Ok(_) = state.put::<Networks>(crate::proto::KeptNetwork {
                id: format!("n{n}"),
                range: Some(String::from(*range)),
                ..Default::default()
            });
        }
    }
    for n in 0..dice.roll(30) {
        held::put(
            &mut state,
            proto::Placed {
                id: format!("m{n}"),
                on: (dice.roll(4) != 0).then(|| format!("w{}", dice.roll(5))),
                shape: Some(model::Shape {
                    devices: (0..dice.roll(3)).map(|_| net(address(dice))).collect(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
    }
    for n in 0..dice.roll(6) {
        let membership = match dice.roll(3) {
            0 => proto::Membership::Serving,
            1 => proto::Membership::Draining,
            _ => proto::Membership::Drained,
        };
        members.push(member(&format!("w{n}"), membership));
    }
    for member in members {
        let Ok(_) = state.put::<Members>(member);
    }
    let _ = state.take_touched();
    state
}

#[test]
fn drains_settle_as_they_did_before_over_random_states() {
    let mut dice = Dice(1);
    let (mut draining, mut quiet) = (0, 0);
    for _ in 0..20_000 {
        let mut before = state(&mut dice);
        if before
            .table::<Members>()
            .in_order()
            .any(|member| member.membership() == proto::Membership::Draining)
        {
            draining += 1;
        } else {
            quiet += 1;
        }
        let mut now = before.clone();
        settle_drains_before(&mut before);
        settle_drains(&mut now);
        assert!(now == before, "the drains settle as before: {now:?}");
    }
    assert!(
        draining > 1_000 && quiet > 1_000,
        "{draining} with drains, {quiet} without"
    );
}

#[test]
fn a_free_address_is_the_one_picked_before_over_random_states() {
    let mut dice = Dice(2);
    let mut found = [0u32; 2];
    for _ in 0..20_000 {
        let state = state(&mut dice);
        let claimed: HashSet<String> = (0..dice.roll(6)).map(|_| address(&mut dice)).collect();
        let kept: Vec<String> = (0..dice.roll(4)).map(|_| address(&mut dice)).collect();
        let range = dice.pick(&[
            "10.0.1.0/28",
            "10.0.2.0/29",
            "10.0.3.0/30",
            "10.0.0.0/27",
            "10.0.0.7/32",
            "nonsense",
        ]);
        let picked = free_in_range(
            &state,
            range,
            fabric::Scope::Cluster,
            &scoped(&claimed),
            &kept,
        );
        assert_eq!(
            picked,
            free_in_range_before(&state, range, &claimed, &kept),
            "the range {range}"
        );
        found[usize::from(picked.is_ok())] += 1;
        let block = dice.pick(&[
            "10.0.0.0/27",
            "10.0.0.0/28",
            "10.0.0.0/30",
            "10.0.0.0/24",
            "10.0.0.0/31",
            "10.0.0/24",
            "10.0.0.0/x",
        ]);
        let picked = free_address(&state, block, &scoped(&claimed), &kept);
        assert_eq!(
            picked,
            free_address_before(&state, block, &claimed, &kept),
            "the block {block}"
        );
        found[usize::from(picked.is_ok())] += 1;
    }
    assert!(
        found[0] > 1_000 && found[1] > 1_000,
        "both a free address and none were found: {found:?}"
    );
}

fn applied(state: &mut State, change: Change) -> Outcome {
    apply(
        state,
        proto::Change {
            change: Some(change),
        },
    )
}

fn reported(state: &mut State, reported: Reported) -> Outcome {
    applied(
        state,
        Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        }),
    )
}

/// Makes machine `n` with a disk of its own and a net on `network`; what the
/// cluster answers, a refusal for an exhausted range among them.
fn made(state: &mut State, n: u64, network: &str) -> Outcome {
    let disk = format!("d{n}");
    applied(
        state,
        Change::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        }),
    );
    reported(
        state,
        Reported::Ready(proto::ReadyDisk {
            disk: disk.clone(),
            size: 0,
            says: None,
        }),
    );
    applied(
        state,
        Change::CreateMachine(proto::CreateMachine {
            id: format!("m{n}"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk,
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 20,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from(network),
                    pick_from: String::from("10.0.0.0/28"),
                    ..Default::default()
                })),
            }],
            on: String::new(),
        }),
    )
}

/// After every change of the run, drains settle and free addresses are picked
/// as the build before did.
fn as_before(state: &State, dice: &mut Dice, case: &str) {
    let mut before = state.clone();
    let mut now = state.clone();
    settle_drains_before(&mut before);
    settle_drains(&mut now);
    assert!(now == before, "{case}: the drains settle as before");
    let claimed: HashSet<String> = (0..dice.roll(3)).map(|_| address(dice)).collect();
    let kept: Vec<String> = (0..dice.roll(2)).map(|_| address(dice)).collect();
    assert_eq!(
        free_in_range(
            state,
            "10.0.1.0/28",
            fabric::Scope::Cluster,
            &scoped(&claimed),
            &kept
        ),
        free_in_range_before(state, "10.0.1.0/28", &claimed, &kept),
        "{case}: the range's free address"
    );
    assert_eq!(
        free_address(state, "10.0.0.0/28", &scoped(&claimed), &kept),
        free_address_before(state, "10.0.0.0/28", &claimed, &kept),
        "{case}: the block's free address"
    );
}

#[test]
fn over_a_random_run_of_changes_drains_and_free_addresses_are_as_before_after_every_change() {
    for seed in 1..=2 {
        let mut dice = Dice(seed);
        let mut state = State::default();
        for name in ["w1", "w2"] {
            applied(
                &mut state,
                Change::Join(proto::JoinNode {
                    name: String::from(name),
                    at: String::from("10.9.0.1"),
                    kind: proto::NodeKind::Worker as i32,
                    applies: None,
                }),
            );
            applied(
                &mut state,
                Change::Capacity(proto::Capacity {
                    node: String::from(name),
                    cpus: 10_000,
                    memory_total: 1 << 40,
                    ..Default::default()
                }),
            );
        }
        for (id, range) in [("r", Some("10.0.1.0/28")), ("p", None)] {
            applied(
                &mut state,
                Change::CreateNetwork(proto::CreateNetwork {
                    extern_: None,
                    own: None,
                    id: String::from(id),
                    made: None,
                    described: None,
                    range: range.map(String::from),
                }),
            );
        }
        let (mut exhausted, mut removed, mut drained) = (0, 0, 0);
        for step in 0..1_500u64 {
            match dice.roll(10) {
                0..=4 => {
                    let network = if dice.roll(2) == 0 { "r" } else { "p" };
                    if matches!(made(&mut state, step, network), Outcome::Refused(_)) {
                        exhausted += 1;
                    }
                }
                5..=7 => {
                    let Some(machine) = machines(&state)
                        .nth(
                            usize::try_from(
                                dice.roll(state.table::<Machines>().len().max(1) as u64),
                            )
                            .expect("small"),
                        )
                        .map(|machine| machine.id.clone())
                    else {
                        continue;
                    };
                    applied(
                        &mut state,
                        Change::StopMachine(proto::StopMachine {
                            machine: machine.clone(),
                            force: true,
                            grace: 0,
                        }),
                    );
                    reported(
                        &mut state,
                        Reported::Transition(proto::Transition {
                            machine: machine.clone(),
                            to: Phase::Stopped as i32,
                            on: String::new(),
                        }),
                    );
                    if matches!(
                        applied(
                            &mut state,
                            Change::RemoveMachine(proto::RemoveMachine { machine })
                        ),
                        Outcome::Done(_)
                    ) {
                        removed += 1;
                    }
                }
                8 => {
                    drained += 1;
                    applied(
                        &mut state,
                        Change::Drain(proto::DrainNode {
                            node: String::from(dice.pick(&["w1", "w2"])),
                        }),
                    );
                }
                _ => {
                    applied(
                        &mut state,
                        Change::Undrain(proto::UndrainNode {
                            node: String::from(dice.pick(&["w1", "w2"])),
                        }),
                    );
                }
            }
            as_before(&state, &mut dice, &format!("seed {seed}, step {step}"));
        }
        assert!(
            exhausted > 10 && removed > 50 && drained > 50,
            "seed {seed}: {exhausted} refused for a full range, {removed} removed, {drained} drains"
        );
    }
}

/// Addresses claimed by a change, all of them the cluster's own.
fn scoped(claimed: &HashSet<String>) -> Claimed {
    claimed
        .iter()
        .map(|address| (fabric::Scope::Cluster, address.clone()))
        .collect()
}
