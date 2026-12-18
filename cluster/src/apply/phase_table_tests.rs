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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Start,
    Stop,
    Pause,
    Resume,
    Hibernate,
    Wake,
    Capture,
    Move,
    Resize,
    Remove,
}

const OPS: [Op; 10] = [
    Op::Start,
    Op::Stop,
    Op::Pause,
    Op::Resume,
    Op::Hibernate,
    Op::Wake,
    Op::Capture,
    Op::Move,
    Op::Resize,
    Op::Remove,
];

#[derive(Debug, Clone, Copy)]
struct Shape {
    phase: Phase,
    wanted: Phase,
    moving: bool,
}

const fn at_rest(phase: Phase) -> Shape {
    Shape {
        phase,
        wanted: phase,
        moving: false,
    }
}

const fn on_its_way_to(phase: Phase, wanted: Phase) -> Shape {
    Shape {
        phase,
        wanted,
        moving: false,
    }
}

fn machine_in(shape: Shape) -> State {
    let mut state = cluster();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w2"),
            at: String::from("10.0.0.2"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
        })),
    ));
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    held::change(&mut state, 0, |machine| {
        machine.set_phase(shape.phase);
        machine.set_wanted(shape.wanted);
        machine.on = match (shape.phase, shape.wanted) {
            (Phase::Stopped | Phase::Hibernated, Phase::Stopped | Phase::Hibernated) => None,
            _ => Some(String::from("w1")),
        };
        machine.moving = shape.moving.then(|| String::from("w2"));
    });
    state
}

fn ask(state: &mut State, op: Op) -> Outcome {
    let machine = String::from("m1");
    let asked = match op {
        Op::Start => Change::StartMachine(proto::StartMachine {
            machine,
            on: String::new(),
        }),
        Op::Stop => Change::StopMachine(proto::StopMachine {
            machine,
            force: false,
            grace: 10,
        }),
        Op::Pause => Change::PauseMachine(proto::PauseMachine { machine }),
        Op::Resume => Change::ResumeMachine(proto::ResumeMachine { machine }),
        Op::Hibernate => Change::HibernateMachine(proto::HibernateMachine { machine }),
        Op::Wake => Change::WakeMachine(proto::WakeMachine {
            machine,
            on: String::new(),
        }),
        Op::Capture => {
            let disks = blocks(held::machine(state, 0).shape.as_ref())
                .map(|block| proto::CapturedDisk {
                    name: block.name.clone(),
                    disk: String::from("p1-disk"),
                    live: String::from("p1-live"),
                })
                .collect();
            Change::CaptureMachine(proto::CaptureMachine {
                machine,
                point: String::from("p1"),
                disks,
                ..Default::default()
            })
        }
        Op::Move => Change::MoveMachine(proto::MoveMachine {
            machine,
            to: String::new(),
            held_still_at_most: None,
            draining: String::new(),
        }),
        Op::Resize => Change::ResizeMachine(proto::ResizeMachine {
            machine,
            cpus: None,
            memory: None,
        }),
        Op::Remove => Change::RemoveMachine(proto::RemoveMachine { machine }),
    };
    apply(state, change(asked))
}

fn taken_at_rest(phase: Phase, op: Op) -> bool {
    match op {
        Op::Stop => true,
        Op::Start => phase == Phase::Stopped,
        Op::Pause | Op::Resize => phase == Phase::Running,
        Op::Resume => phase == Phase::Paused,
        Op::Hibernate | Op::Move => matches!(phase, Phase::Running | Phase::Paused),
        Op::Wake => phase == Phase::Hibernated,
        Op::Capture => matches!(phase, Phase::Running | Phase::Paused | Phase::Hibernated),
        Op::Remove => matches!(phase, Phase::Stopped | Phase::Hibernated),
    }
}

fn wrong_phase_of(outcome: &Outcome) -> Option<model::WrongPhase> {
    match outcome {
        Outcome::Refused(refusal) if refusal.detail_type == "virtax.machine.WrongPhase" => {
            Some(model::WrongPhase::decode(refusal.detail.as_slice()).unwrap())
        }
        _ => None,
    }
}

#[test]
fn a_machine_at_rest_takes_what_its_phase_allows_and_refuses_the_rest_with_its_phase() {
    for phase in [
        Phase::Running,
        Phase::Paused,
        Phase::Stopped,
        Phase::Hibernated,
    ] {
        for op in OPS {
            let mut state = machine_in(at_rest(phase));
            let door = (op == Op::Capture)
                .then(|| capture_refused(&state, "m1"))
                .flatten();
            let outcome = ask(&mut state, op);
            if let Some(door) = door {
                assert!(
                    matches!(&outcome, Outcome::Refused(refusal) if *refusal == door),
                    "{op:?} on a machine {phase:?} is refused at its change as the door refuses it: {outcome:?}"
                );
                continue;
            }
            if taken_at_rest(phase, op) {
                assert!(
                    matches!(outcome, Outcome::Done(_)),
                    "{op:?} on a machine {phase:?} is taken: {outcome:?}"
                );
            } else {
                let refused = wrong_phase_of(&outcome).unwrap_or_else(|| {
                    panic!("{op:?} on a machine {phase:?} is refused with WrongPhase: {outcome:?}")
                });
                assert_eq!(
                    refused.toward, None,
                    "{op:?} on a machine at rest {phase:?}"
                );
            }
        }
    }
}

#[test]
fn a_machine_between_phases_refuses_everything_but_a_stop_and_says_where_it_is_going() {
    let between = [
        on_its_way_to(Phase::Running, Phase::Stopped),
        on_its_way_to(Phase::Paused, Phase::Stopped),
        on_its_way_to(Phase::Hibernated, Phase::Stopped),
        on_its_way_to(Phase::Running, Phase::Paused),
        on_its_way_to(Phase::Paused, Phase::Running),
        on_its_way_to(Phase::Running, Phase::Hibernated),
        on_its_way_to(Phase::Paused, Phase::Hibernated),
        on_its_way_to(Phase::Hibernated, Phase::Running),
        on_its_way_to(Phase::Stopped, Phase::Running),
        Shape {
            phase: Phase::Running,
            wanted: Phase::Running,
            moving: true,
        },
        Shape {
            phase: Phase::Paused,
            wanted: Phase::Paused,
            moving: true,
        },
    ];
    for shape in between {
        for op in OPS {
            let mut state = machine_in(shape);
            let door = (op == Op::Capture)
                .then(|| capture_refused(&state, "m1"))
                .flatten();
            let outcome = ask(&mut state, op);
            if let Some(door) = door {
                assert!(
                    matches!(&outcome, Outcome::Refused(refusal) if *refusal == door),
                    "{op:?} from {shape:?} is refused at its change as the door refuses it: {outcome:?}"
                );
                continue;
            }
            if op == Op::Stop {
                assert!(
                    matches!(outcome, Outcome::Done(_)),
                    "a stop is taken from {shape:?}: {outcome:?}"
                );
                assert_eq!(held::machine(&state, 0).wanted(), Phase::Stopped);
                continue;
            }
            let refused = wrong_phase_of(&outcome).unwrap_or_else(|| {
                panic!("{op:?} from {shape:?} is refused with WrongPhase: {outcome:?}")
            });
            assert_eq!(
                refused.phase, shape.phase as i32,
                "{op:?} from {shape:?} says where it is"
            );
            assert_eq!(
                refused.toward,
                Some(shape.wanted as i32),
                "{op:?} from {shape:?} says where it is going"
            );
        }
    }
}

#[test]
fn a_start_asked_during_a_gentle_stop_is_refused_and_the_stop_ends_as_asked() {
    let mut state = machine_in(at_rest(Phase::Running));
    done::<proto::Wanted>(ask(&mut state, Op::Stop));
    assert!(wrong_phase_of(&ask(&mut state, Op::Start)).is_some());
    assert!(wrong_phase_of(&ask(&mut state, Op::Hibernate)).is_some());
    transition(&mut state, "m1", Phase::Stopped);
    let machine = &held::machine(&state, 0);
    assert_eq!(
        (machine.phase(), machine.wanted()),
        (Phase::Stopped, Phase::Stopped)
    );
    done::<proto::Wanted>(ask(&mut state, Op::Start));
    assert_eq!(held::machine(&state, 0).wanted(), Phase::Running);
}

#[test]
fn a_machine_stopped_before_it_could_be_hibernated_is_wanted_stopped_and_says_why() {
    for wanted in [Phase::Hibernated, Phase::Paused] {
        let mut state = machine_in(on_its_way_to(Phase::Running, wanted));
        transition(&mut state, "m1", Phase::Stopped);
        let machine = &held::machine(&state, 0);
        assert_eq!(
            (machine.phase(), machine.wanted()),
            (Phase::Stopped, Phase::Stopped)
        );
        assert!(!stranded(machine));
        if wanted == Phase::Hibernated {
            let off = machine
                .called_off
                .clone()
                .expect("the hibernation is called off");
            assert_eq!(off.doing(), proto::Doing::Hibernation);
            assert_eq!(
                off.why,
                "the machine was stopped before it could be hibernated"
            );
            assert_eq!(
                state
                    .table::<CallsOff>()
                    .get(&String::from("m1"))
                    .expect("its row")
                    .off()
                    .times,
                1,
                "the events say so"
            );
        }
    }
}

#[test]
fn no_report_from_any_phase_leaves_a_machine_where_nothing_carries_it() {
    let shapes = [
        at_rest(Phase::Running),
        at_rest(Phase::Paused),
        on_its_way_to(Phase::Running, Phase::Stopped),
        on_its_way_to(Phase::Running, Phase::Paused),
        on_its_way_to(Phase::Paused, Phase::Running),
        on_its_way_to(Phase::Running, Phase::Hibernated),
        on_its_way_to(Phase::Paused, Phase::Hibernated),
        on_its_way_to(Phase::Stopped, Phase::Running),
    ];
    for shape in shapes {
        for to in [Phase::Running, Phase::Paused, Phase::Stopped] {
            let mut state = machine_in(shape);
            transition(&mut state, "m1", to);
            assert!(
                !stranded(&held::machine(&state, 0)),
                "{shape:?} then {to:?} leaves {:?} wanted {:?}",
                held::machine(&state, 0).phase(),
                held::machine(&state, 0).wanted()
            );
        }
    }
}

#[test]
fn a_stop_asked_at_any_instant_of_any_transition_ends_with_the_machine_stopped() {
    let transitions = [
        (Phase::Stopped, Phase::Running),
        (Phase::Running, Phase::Paused),
        (Phase::Paused, Phase::Running),
        (Phase::Running, Phase::Hibernated),
        (Phase::Paused, Phase::Hibernated),
        (Phase::Hibernated, Phase::Running),
    ];
    for (from, to) in transitions {
        let mut state = machine_in(on_its_way_to(from, to));
        assert!(matches!(ask(&mut state, Op::Stop), Outcome::Done(_)));
        assert_eq!(held::machine(&state, 0).wanted(), Phase::Stopped);
        if to != Phase::Hibernated {
            transition(&mut state, "m1", to);
        }
        assert_eq!(
            held::machine(&state, 0).wanted(),
            Phase::Stopped,
            "{from:?} -> {to:?}: the worker's report of {to:?} leaves the stop asked"
        );
        if held::machine(&state, 0).phase() != Phase::Stopped {
            transition(&mut state, "m1", Phase::Stopped);
        }
        let machine = &held::machine(&state, 0);
        assert_eq!(
            (machine.phase(), machine.wanted()),
            (Phase::Stopped, Phase::Stopped),
            "{from:?} -> {to:?}: a stop asked on the way ends stopped"
        );
    }
}

#[test]
fn a_machine_stopped_before_it_ever_ran_lets_go_of_its_worker_at_once() {
    let mut state = machine_in(on_its_way_to(Phase::Stopped, Phase::Running));
    assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w1"));
    assert!(matches!(ask(&mut state, Op::Stop), Outcome::Done(_)));
    let machine = &held::machine(&state, 0);
    assert_eq!(
        (machine.phase(), machine.wanted()),
        (Phase::Stopped, Phase::Stopped)
    );
    assert_eq!(
        machine.on, None,
        "nothing ran, so nothing waits for a report"
    );
}

#[test]
fn a_paused_machine_at_the_handover_of_its_move_is_not_stranded() {
    let mut state = machine_in(Shape {
        phase: Phase::Stopped,
        wanted: Phase::Paused,
        moving: true,
    });
    assert!(
        !stranded(&held::machine(&state, 0)),
        "the move carries it to paused"
    );
    held::change(&mut state, 0, |machine| machine.moving = None);
    assert!(
        stranded(&held::machine(&state, 0)),
        "with no move under way nothing does"
    );
}
