use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}
use prost::Message;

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

#[test]
fn a_machine_is_made_only_on_a_worker_that_takes_machines() {
    let mut state = cluster();
    disk(&mut state, "d1");
    disk(&mut state, "d2");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Drain(proto::DrainNode {
            node: String::from("w1"),
        })),
    ));
    match apply(&mut state, efi_machine("m2", "d2", "10.1.0.3")) {
        Outcome::Refused(refusal) => assert_eq!(refusal.detail_type, "virtax.machine.NoRoom"),
        Outcome::Done(answer) => panic!("a draining worker took a machine: {answer:?}"),
    }
}

fn worker(state: &mut State, name: &str, cpus: u32, memory_total: u64) {
    done::<proto::Member>(apply(
        state,
        change(Change::Join(proto::JoinNode {
            name: String::from(name),
            at: String::from("10.0.0.9"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::proto::Applies { from: 1, to: 5 }),
        })),
    ));
    done::<proto::Member>(apply(
        state,
        change(Change::Capacity(proto::Capacity {
            node: String::from(name),
            cpus,
            memory_total,
            ..Default::default()
        })),
    ));
}

fn bare_machine(id: &str, disk: &str, on: &str) -> proto::Change {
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
        devices: Vec::new(),
        on: String::from(on),
    }))
}

fn no_room(outcome: Outcome) {
    match outcome {
        Outcome::Refused(refusal) => assert_eq!(refusal.detail_type, "virtax.machine.NoRoom"),
        Outcome::Done(answer) => panic!("placed where there is no room: {answer:?}"),
    }
}

fn overcommit(state: &mut State, name: &str, most: proto::overcommit::Most) {
    let member = state
        .table::<Members>()
        .get(&String::from(name))
        .cloned()
        .unwrap_or_default();
    done::<proto::Member>(apply(
        state,
        change(Change::Capacity(proto::Capacity {
            node: String::from(name),
            cpus: member.cpus.unwrap_or(0),
            memory_total: member.memory_total.unwrap_or(0),
            overcommit: Some(proto::Overcommit { most: Some(most) }),
            ..Default::default()
        })),
    ));
}

fn strict(state: &mut State) {
    let sized: Vec<String> = state
        .table::<Members>()
        .in_order()
        .filter(|member| member.memory_total.is_some())
        .filter_map(|member| member_name(member).map(String::from))
        .collect();
    for name in sized {
        overcommit(state, &name, proto::overcommit::Most::Times(1.0));
    }
}

fn two_workers() -> State {
    let mut state = State::default();
    worker(&mut state, "big", 16, 20 << 30);
    worker(&mut state, "small", 8, 10 << 30);
    strict(&mut state);
    state
}

#[test]
fn creates_made_at_the_same_moment_spread_over_the_workers_by_room_until_none_is_left() {
    let mut state = two_workers();
    for at in 0..31 {
        disk(&mut state, &format!("d{at}"));
    }
    let creates: Vec<_> = (0..31)
        .map(|at| bare_machine(&format!("m{at}"), &format!("d{at}"), ""))
        .collect();
    let mut on = Vec::new();
    for create in creates.iter().take(30).cloned() {
        let placed: proto::Placed = done(apply(&mut state, create));
        on.push(placed.on.unwrap());
    }
    let count = |name: &str| on.iter().filter(|on| *on == name).count();
    assert_eq!((count("big"), count("small")), (20, 10));
    assert_eq!(on[..3], ["big", "small", "big"], "spread from the first");
    no_room(apply(&mut state, creates[30].clone()));
}

#[test]
fn a_worker_a_caller_names_is_checked_and_a_move_goes_where_there_is_room() {
    let mut state = two_workers();
    for at in 0..12 {
        disk(&mut state, &format!("d{at}"));
    }
    for at in 0..10 {
        done::<proto::Placed>(apply(
            &mut state,
            bare_machine(&format!("m{at}"), &format!("d{at}"), "small"),
        ));
    }
    no_room(apply(&mut state, bare_machine("m10", "d10", "small")));
    let placed: proto::Placed = done(apply(&mut state, bare_machine("m10", "d10", "big")));
    assert_eq!(placed.on.as_deref(), Some("big"));
    done::<proto::Placed>(report(
        &mut state,
        Reported::Transition(proto::Transition {
            machine: String::from("m10"),
            to: Phase::Running as i32,
            on: String::from("big"),
        }),
    ));
    let moving = |to: &str| {
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m10"),
            to: String::from(to),
            held_still_at_most: None,
            draining: String::new(),
        }))
    };
    let here: proto::Placed = done(apply(&mut state, moving("big")));
    assert_eq!(here.on.as_deref(), Some("big"));
    assert_eq!(
        here.moving, None,
        "a move to where the machine is changes nothing"
    );
    no_room(apply(&mut state, moving("small")));
    no_room(apply(&mut state, moving("")));
    worker(&mut state, "other", 4, 1 << 30);
    strict(&mut state);
    let moved: proto::Placed = done(apply(&mut state, moving("")));
    assert_eq!(moved.moving.as_deref(), Some("other"));
    no_room(apply(&mut state, bare_machine("m11", "d11", "other")));
}

#[test]
fn a_running_machine_grows_only_into_the_room_its_worker_has_left() {
    let mut state = two_workers();
    for at in 0..10 {
        disk(&mut state, &format!("d{at}"));
    }
    for at in 0..10 {
        done::<proto::Placed>(apply(
            &mut state,
            bare_machine(&format!("m{at}"), &format!("d{at}"), "small"),
        ));
    }
    done::<proto::Placed>(report(
        &mut state,
        Reported::Transition(proto::Transition {
            machine: String::from("m0"),
            to: Phase::Running as i32,
            on: String::from("small"),
        }),
    ));
    held::change(&mut state, 0, |machine| {
        machine.shape.as_mut().unwrap().most = Some(model::Most {
            cpus: 16,
            memory: 4 << 30,
        });
    });
    let resize = |cpus: u32, memory: u64| {
        change(Change::ResizeMachine(proto::ResizeMachine {
            machine: String::from("m0"),
            cpus: Some(cpus),
            memory: Some(memory),
        }))
    };
    no_room(apply(&mut state, resize(2, 2 << 30)));
    no_room(apply(&mut state, resize(16, 1 << 30)));
    done::<proto::Placed>(apply(&mut state, resize(8, 1 << 30)));
}

#[test]
fn a_worker_that_has_not_said_its_size_is_picked_only_when_no_other_has_room() {
    let mut state = State::default();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("unsaid"),
            at: String::from("10.0.0.8"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
    worker(&mut state, "said", 4, 1 << 30);
    strict(&mut state);
    assert_eq!(crate::state::members::member_at(&state, 0).cpus, None);
    assert_eq!(
        crate::state::members::member_at(&state, 0).memory_total,
        None
    );
    disk(&mut state, "d0");
    disk(&mut state, "d1");
    let first: proto::Placed = done(apply(&mut state, bare_machine("m0", "d0", "")));
    assert_eq!(first.on.as_deref(), Some("said"));
    let second: proto::Placed = done(apply(&mut state, bare_machine("m1", "d1", "")));
    assert_eq!(second.on.as_deref(), Some("unsaid"));
}

fn in_use(state: &mut State, name: &str, cpus: u32, memory_total: u64, in_use: u64) {
    done::<proto::Member>(apply(
        state,
        change(Change::Capacity(proto::Capacity {
            node: String::from(name),
            cpus,
            memory_total,
            memory_in_use: Some(in_use),
            ..Default::default()
        })),
    ));
}

fn make(state: &mut State, count: usize) -> Vec<Outcome> {
    let start = state.table::<Machines>().len();
    (start..start + count)
        .map(|at| {
            disk(state, &format!("d{at}"));
            apply(
                state,
                bare_machine(&format!("m{at}"), &format!("d{at}"), ""),
            )
        })
        .collect()
}

fn one_worker(most: Option<proto::overcommit::Most>) -> State {
    let mut state = State::default();
    worker(&mut state, "w", 64, 10 << 30);
    if let Some(most) = most {
        overcommit(&mut state, "w", most);
    }
    state
}

#[test]
fn what_its_machines_are_given_may_be_more_than_the_worker_has_up_to_the_ratio() {
    let mut state = one_worker(None);
    let made = make(&mut state, 20);
    assert!(
        made.iter()
            .all(|outcome| matches!(outcome, Outcome::Done(_))),
        "20 GiB given on 10 GiB, at the ratio of 2"
    );
    assert_eq!(super::place::given_to(&state, "w"), 20 << 30);
    no_room(make(&mut state, 1).remove(0));
}

#[test]
fn with_the_ratio_disabled_only_the_memory_in_use_keeps_a_machine_out() {
    let mut state = one_worker(Some(proto::overcommit::Most::Disabled(true)));
    let made = make(&mut state, 100);
    assert!(
        made.iter()
            .all(|outcome| matches!(outcome, Outcome::Done(_))),
        "100 GiB given on 10 GiB"
    );
    in_use(&mut state, "w", 64, 10 << 30, (9 << 30) + (512 << 20));
    no_room(make(&mut state, 1).remove(0));
}

#[test]
fn memory_in_use_that_leaves_no_room_refuses_though_little_is_given() {
    let mut state = one_worker(None);
    in_use(&mut state, "w", 64, 10 << 30, 9 << 30);
    let made = make(&mut state, 1);
    assert!(matches!(made[0], Outcome::Done(_)), "1 GiB is free");
    in_use(&mut state, "w", 64, 10 << 30, (9 << 30) + 1);
    no_room(make(&mut state, 1).remove(0));
    assert_eq!(super::place::given_to(&state, "w"), 1 << 30);
}

#[test]
fn creates_at_once_spread_by_what_each_worker_was_given_for_its_size() {
    let mut state = State::default();
    worker(&mut state, "big", 64, 40 << 30);
    worker(&mut state, "small", 64, 20 << 30);
    let mut on = Vec::new();
    for outcome in make(&mut state, 30) {
        match outcome {
            Outcome::Done(answer) => on.push(answer.decode::<proto::Placed>().unwrap().on.unwrap()),
            Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
        }
    }
    let count = |name: &str| on.iter().filter(|on| *on == name).count();
    assert_eq!((count("big"), count("small")), (20, 10));
}

#[test]
fn a_changed_ratio_moves_and_stops_nothing() {
    let mut state = one_worker(None);
    let made = make(&mut state, 20);
    assert!(
        made.iter()
            .all(|outcome| matches!(outcome, Outcome::Done(_)))
    );
    let before = held::machines(&state);
    strict(&mut state);
    assert_eq!(held::machines(&state), before);
    no_room(make(&mut state, 1).remove(0));
}

#[test]
fn each_worker_takes_what_its_own_ratio_allows() {
    let mut state = State::default();
    worker(&mut state, "four", 64, 10 << 30);
    worker(&mut state, "one", 64, 10 << 30);
    overcommit(&mut state, "four", proto::overcommit::Most::Times(4.0));
    overcommit(&mut state, "one", proto::overcommit::Most::Times(1.0));
    let mut on = Vec::new();
    for outcome in make(&mut state, 50) {
        match outcome {
            Outcome::Done(answer) => on.push(answer.decode::<proto::Placed>().unwrap().on.unwrap()),
            Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
        }
    }
    let count = |name: &str| on.iter().filter(|on| *on == name).count();
    assert_eq!((count("four"), count("one")), (40, 10));
    no_room(make(&mut state, 1).remove(0));
}

#[test]
fn a_worker_with_the_ratio_disabled_beside_one_held_to_its_size() {
    let mut state = State::default();
    worker(&mut state, "free", 64, 10 << 30);
    worker(&mut state, "held", 64, 10 << 30);
    overcommit(&mut state, "free", proto::overcommit::Most::Disabled(true));
    overcommit(&mut state, "held", proto::overcommit::Most::Times(1.0));
    let made = make(&mut state, 200);
    assert!(
        made.iter()
            .all(|outcome| matches!(outcome, Outcome::Done(_)))
    );
    assert_eq!(super::place::given_to(&state, "held"), 10 << 30);
    assert_eq!(super::place::given_to(&state, "free"), 190 << 30);
}

#[test]
fn a_worker_that_has_not_said_a_ratio_counts_as_two() {
    let mut state = one_worker(None);
    assert_eq!(crate::state::members::member_at(&state, 0).overcommit, None);
    let made = make(&mut state, 20);
    assert!(
        made.iter()
            .all(|outcome| matches!(outcome, Outcome::Done(_)))
    );
    no_room(make(&mut state, 1).remove(0));
}

#[test]
fn a_start_goes_to_the_worker_that_still_has_a_disk_of_the_machine_open() {
    let mut state = State::default();
    worker(&mut state, "roomy", 64, 100 << 30);
    worker(&mut state, "near", 64, 10 << 30);
    disk(&mut state, "d0");
    let placed: proto::Placed = done(apply(&mut state, bare_machine("m0", "d0", "roomy")));
    assert_eq!(placed.on.as_deref(), Some("roomy"));
    held::change(&mut state, 0, |machine| machine.set_wanted(Phase::Stopped));
    held::change(&mut state, 0, |machine| machine.set_phase(Phase::Stopped));
    held::change(&mut state, 0, |machine| machine.on = None);
    crate::apply::edit_volume(&mut state, "d0", |volume| {
        volume.open = Some(String::from("near"));
    });
    let started: proto::Wanted = done(apply(
        &mut state,
        change(Change::StartMachine(proto::StartMachine {
            machine: String::from("m0"),
            on: String::new(),
        })),
    ));
    assert_eq!(started.wanted(), Phase::Running);
    assert_eq!(
        held::machine(&state, 0).on.as_deref(),
        Some("near"),
        "where its disk still is"
    );
    held::change(&mut state, 0, |machine| machine.set_wanted(Phase::Stopped));
    held::change(&mut state, 0, |machine| machine.on = None);
    in_use(&mut state, "near", 64, 10 << 30, 10 << 30);
    done::<proto::Wanted>(apply(
        &mut state,
        change(Change::StartMachine(proto::StartMachine {
            machine: String::from("m0"),
            on: String::new(),
        })),
    ));
    assert_eq!(
        held::machine(&state, 0).on.as_deref(),
        Some("roomy"),
        "elsewhere when that worker cannot take it"
    );
}

#[test]
fn a_member_keeps_its_memory_put_away_and_the_room_for_more() {
    let mut state = State::default();
    worker(&mut state, "w", 64, 10 << 30);
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Capacity(proto::Capacity {
            node: String::from("w"),
            cpus: 64,
            memory_total: 10 << 30,
            memory_put_away: Some(3 << 30),
            put_away_room: Some(50 << 30),
            ..Default::default()
        })),
    ));
    let member = crate::state::members::member_at(&state, 0);
    assert_eq!(
        (member.memory_put_away, member.put_away_room),
        (Some(3 << 30), Some(50 << 30))
    );
}

#[test]
fn of_workers_with_the_same_room_the_pick_is_the_one_that_joined_first_and_a_rejoin_goes_last() {
    let mut state = State::default();
    for name in ["wb", "wc", "wa"] {
        worker(&mut state, name, 8, 16 << 30);
    }
    let need = place::Need {
        cpus: 1,
        memory: 1 << 30,
        reach: place::Reach::Anywhere,
    };
    assert_eq!(
        place::pick(&state, need, None).ok().as_deref(),
        Some("wb"),
        "the first joined, not the lowest name"
    );
    assert_eq!(
        place::pick(&state, need, Some("wb")).ok().as_deref(),
        Some("wc")
    );
    for left in [
        Change::Drain(proto::DrainNode {
            node: String::from("wb"),
        }),
        Change::Leave(proto::LeaveNode {
            node: String::from("wb"),
        }),
    ] {
        assert!(matches!(apply(&mut state, change(left)), Outcome::Done(_)));
    }
    worker(&mut state, "wb", 8, 16 << 30);
    assert_eq!(
        place::pick(&state, need, None).ok().as_deref(),
        Some("wc"),
        "wb left and joined again: it is now the last"
    );
    let order: Vec<&str> = state
        .table::<Members>()
        .in_order()
        .filter_map(member_name)
        .collect();
    assert_eq!(order, ["wc", "wa", "wb"]);
}

/// What a worker's machines are given, as a walk of every machine counted
/// it before the index.
fn given_by_walk(state: &State, worker: &str) -> u64 {
    state
        .table::<Machines>()
        .in_order()
        .filter(|machine| {
            let here = machine.on.as_deref() == Some(worker)
                && matches!(machine.wanted(), Phase::Running | Phase::Paused);
            here || machine.moving.as_deref() == Some(worker)
        })
        .filter_map(|machine| machine.shape.as_ref())
        .map(|shape| shape.memory)
        .fold(0, u64::saturating_add)
}

#[test]
fn what_a_worker_is_given_is_counted_by_its_index_as_a_walk_of_every_machine_counted_it() {
    let mut state = two_workers();
    let agree = |state: &State, what: &str| {
        for name in ["big", "small", "other"] {
            assert_eq!(
                place::given_to(state, name),
                given_by_walk(state, name),
                "{what}: {name}"
            );
        }
    };
    make(&mut state, 6);
    agree(&state, "made");
    done::<proto::Placed>(report(
        &mut state,
        Reported::Transition(proto::Transition {
            machine: String::from("m0"),
            to: Phase::Running as i32,
            on: String::from("big"),
        }),
    ));
    agree(&state, "one running");
    worker(&mut state, "other", 16, 20 << 30);
    strict(&mut state);
    let _ = apply(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m0"),
            to: String::from("other"),
            held_still_at_most: None,
            draining: String::new(),
        })),
    );
    agree(&state, "one moving");
    let _ = apply(
        &mut state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            force: true,
            grace: 0,
        })),
    );
    agree(&state, "one stopped");
    let _ = apply(
        &mut state,
        change(Change::RemoveMachine(proto::RemoveMachine {
            machine: String::from("m2"),
        })),
    );
    agree(&state, "one removed");
}

fn asked_by_a_drain(machine: &str, draining: &str) -> proto::Change {
    change(Change::MoveMachine(proto::MoveMachine {
        machine: String::from(machine),
        to: String::new(),
        held_still_at_most: None,
        draining: String::from(draining),
    }))
}

fn running_on_small(state: &mut State, machine: &str, disk_id: &str) {
    disk(state, disk_id);
    done::<proto::Placed>(apply(state, bare_machine(machine, disk_id, "small")));
    done::<proto::Placed>(report(
        state,
        Reported::Transition(proto::Transition {
            machine: String::from(machine),
            to: Phase::Running as i32,
            on: String::from("small"),
        }),
    ));
}

/// A move a drain asked for names the draining worker: from the fifth
/// rules it is refused when that worker does not drain, or when the machine
/// is no longer on it.
#[test]
fn a_move_a_drain_asked_for_is_refused_from_the_fifth_rules_unless_the_machine_is_still_on_the_draining_worker()
 {
    {
        let rules = 5;
        let mut state = State::from(proto::State {
            rules,
            ..Default::default()
        });
        worker(&mut state, "big", 16, 20 << 30);
        worker(&mut state, "small", 8, 10 << 30);
        strict(&mut state);
        running_on_small(&mut state, "m0", "d0");
        running_on_small(&mut state, "m1", "d1");
        let not_draining = apply(&mut state, asked_by_a_drain("m0", "small"));
        let _ = apply(
            &mut state,
            change(Change::Drain(proto::DrainNode {
                node: String::from("small"),
            })),
        );
        let not_on_it = apply(&mut state, asked_by_a_drain("m1", "big"));
        let fifth = crate::rules::fifth(&state);
        assert_eq!(
            matches!(not_draining, Outcome::Refused(_)),
            fifth,
            "rules {rules}: a worker that does not drain"
        );
        assert_eq!(
            matches!(not_on_it, Outcome::Refused(_)),
            fifth,
            "rules {rules}: a worker the machine is not on"
        );
        if fifth {
            let placed: proto::Placed = done(apply(&mut state, asked_by_a_drain("m1", "small")));
            assert_eq!(placed.moving.as_deref(), Some("big"));
        }
    }
}
