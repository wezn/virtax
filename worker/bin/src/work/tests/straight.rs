use super::super::straight::{self, Next, Piece, Run};
use super::handover::{Peered, Recorded};
use super::*;

fn ran(round: u32, left: u64, before: Option<u64>, rate: f64, written: f64) -> straight::Ran {
    straight::Ran {
        round,
        left,
        before,
        rate,
        written,
        sent: 1 << 30,
    }
}

const MS: Duration = Duration::from_millis(1);

#[test]
fn the_rounds_end_by_boxds_rule() {
    let (still, rest, now) = (50 * MS, 30 * MS, Instant::now());
    let next = |r: straight::Ran| straight::Ending::default().next(r, still, rest, 30, now);
    assert_eq!(
        next(ran(0, 0, None, 1e9, 0.0)),
        Next::Switch("nothing written")
    );
    assert_eq!(
        next(ran(1, 10 << 20, Some(1 << 30), 1e9, 1e8)),
        Next::Switch("converged"),
        "10 MiB at 1 GB/s takes 10 ms, within the 20 ms the switch leaves"
    );
    assert_eq!(
        next(ran(1, 100 << 20, Some(1 << 30), 1e9, 1e8)),
        Next::Round,
        "100 MiB at 1 GB/s takes 100 ms: another round"
    );
    assert_eq!(
        next(ran(2, 95 << 20, Some(100 << 20), 1e9, 1e9)),
        Next::Round,
        "before round 3 a round that shrank little is followed by another"
    );
}

#[test]
fn when_still_leaves_nothing_after_the_rest_the_last_may_take_its_floor() {
    let now = Instant::now();
    let mut ending = straight::Ending::default();
    assert_eq!(
        ending.next(
            ran(1, 8 << 20, Some(1 << 30), 1e9, 1e8),
            50 * MS,
            70 * MS,
            30,
            now
        ),
        Next::Switch("converged"),
        "8 MiB at 1 GB/s takes 8 ms: within the 10 ms floor, though the rest alone is past still"
    );
    let mut ending = straight::Ending::default();
    assert_eq!(
        ending.next(
            ran(1, 20 << 20, Some(1 << 30), 1e9, 1e8),
            50 * MS,
            70 * MS,
            30,
            now
        ),
        Next::Round,
        "20 MiB takes 21 ms: past the floor, so not on a guess"
    );
}

#[test]
fn a_round_far_slower_than_the_ones_before_gets_one_more_round_before_anything_is_decided() {
    let (still, rest, now) = (50 * MS, 30 * MS, Instant::now());
    let mut ending = straight::Ending::default();
    for round in 0..4 {
        assert_eq!(
            ending.next(
                ran(round, 500 << 20, Some(600 << 20), 900e6, 300e6),
                still,
                rest,
                30,
                now
            ),
            Next::Round
        );
    }
    assert_eq!(
        ending.next(
            ran(4, 500 << 20, Some(500 << 20), 143e6, 300e6),
            still,
            rest,
            30,
            now
        ),
        Next::FreshRound,
        "a sick round neither slows the machine nor ends the rounds"
    );
    assert_eq!(ending.share(), 1.0);
    assert_eq!(
        ending.next(
            ran(5, 500 << 20, Some(500 << 20), 900e6, 300e6),
            still,
            rest,
            30,
            now
        ),
        Next::Slow(0.5),
        "the round after, healthy and not converging, slows it"
    );
}

#[test]
fn a_machine_that_writes_faster_than_its_rounds_carry_is_slowed_in_steps_and_its_move_called_off_at_the_floor()
 {
    let (still, rest, now) = (50 * MS, 30 * MS, Instant::now());
    let mut ending = straight::Ending::default();
    for round in 0..3 {
        assert_eq!(
            ending.next(
                ran(round, 2 << 30, Some(3 << 30), 900e6, 1500e6),
                still,
                rest,
                30,
                now
            ),
            Next::Round
        );
    }
    let mut shares = Vec::new();
    let mut round = 3;
    let called_off = loop {
        match ending.next(
            ran(round, 2 << 30, Some(2 << 30), 900e6, 1500e6),
            still,
            rest,
            30,
            now,
        ) {
            Next::Slow(share) => shares.push(share),
            Next::CallOff(why) => break why,
            other => panic!("{other:?}"),
        }
        round += 1;
    };
    assert_eq!(
        shares.first(),
        Some(&0.3),
        "it writes 1.5 GB/s against 0.9 carried: half of what is carried, 0.3"
    );
    assert!(
        shares
            .windows(2)
            .all(|pair| pair[1] <= pair[0] / 2.0 + 1e-9),
        "{shares:?}"
    );
    assert_eq!(shares.last(), Some(&straight::SHARE_FLOOR), "{shares:?}");
    assert!(
        called_off.starts_with(
            "its rounds cannot close: it writes 1500 MB/s at share 0.10 against 900 MB/s carried"
        ),
        "{called_off}"
    );
}

#[test]
fn a_slowed_machine_whose_rounds_then_close_switches_without_being_slowed_further() {
    let (still, rest, now) = (50 * MS, 30 * MS, Instant::now());
    let mut ending = straight::Ending::default();
    for round in 0..3 {
        ending.next(
            ran(round, 600 << 20, Some(700 << 20), 900e6, 900e6),
            still,
            rest,
            30,
            now,
        );
    }
    assert_eq!(
        ending.next(
            ran(3, 600 << 20, Some(600 << 20), 900e6, 900e6),
            still,
            rest,
            30,
            now
        ),
        Next::Slow(0.5)
    );
    assert_eq!(
        ending.next(
            ran(4, 300 << 20, Some(600 << 20), 900e6, 450e6),
            still,
            rest,
            30,
            now
        ),
        Next::Round,
        "slowed, what is left halves: the rounds go on, no further slowing"
    );
    assert_eq!(
        ending.next(
            ran(5, 10 << 20, Some(300 << 20), 900e6, 20e6),
            still,
            rest,
            30,
            now
        ),
        Next::Switch("converged")
    );
    assert_eq!(ending.share(), 0.5);
}

#[test]
fn a_machine_kept_below_half_its_time_too_long_has_its_move_called_off() {
    let (still, rest) = (50 * MS, 30 * MS);
    let began = Instant::now();
    let mut ending = straight::Ending::default();
    for round in 0..3 {
        ending.next(
            ran(round, 600 << 20, Some(700 << 20), 900e6, 2000e6),
            still,
            rest,
            30,
            began,
        );
    }
    assert!(matches!(
        ending.next(ran(3, 600 << 20, Some(600 << 20), 900e6, 2000e6), still, rest, 30, began),
        Next::Slow(share) if share < straight::SHARE_LOW
    ));
    assert_eq!(
        ending.next(
            ran(4, 500 << 20, Some(600 << 20), 900e6, 2000e6),
            still,
            rest,
            30,
            began + 2 * straight::LOW_AT_MOST
        ),
        Next::CallOff(String::from(
            "its rounds cannot close: slowed to share 0.5 or less for more than 60 s, it writes 2000 MB/s at share 0.23 against 900 MB/s carried"
        ))
    );
}

#[test]
fn a_machine_slowed_to_exactly_half_counts_against_the_safety_net_and_a_large_dirty_set_has_time_to_close()
 {
    let (still, rest) = (50 * MS, 30 * MS);
    let began = Instant::now();
    let mut ending = straight::Ending::default();
    for round in 0..3 {
        ending.next(
            ran(round, 600 << 20, Some(700 << 20), 900e6, 900e6),
            still,
            rest,
            30,
            began,
        );
    }
    assert_eq!(
        ending.next(
            ran(3, 600 << 20, Some(600 << 20), 900e6, 900e6),
            still,
            rest,
            30,
            began
        ),
        Next::Slow(0.5)
    );
    assert_eq!(
        ending.next(
            ran(4, 300 << 20, Some(600 << 20), 900e6, 450e6),
            still,
            rest,
            30,
            began + Duration::from_secs(20)
        ),
        Next::Round,
        "20 s at half speed, its rounds closing: no call-off, as for heavy's 5.4 GB halving round by round"
    );
    assert!(
        matches!(
            ending.next(ran(5, 200 << 20, Some(300 << 20), 900e6, 450e6), still, rest, 30, began + straight::LOW_AT_MOST + MS),
            Next::CallOff(why) if why.contains("slowed to share 0.5 or less for more than 60 s")
        ),
        "at share 0.5 the safety net counts too"
    );
}

#[test]
fn a_move_whose_own_span_is_shorter_than_the_least_a_switch_takes_here_is_refused_before_the_machine_is_held_still()
 {
    assert_eq!(straight::too_short(None, 65 * MS), None);
    assert_eq!(
        straight::too_short(Some(Duration::from_secs(1)), 65 * MS),
        None
    );
    assert_eq!(
        straight::too_short(Some(50 * MS), 65 * MS),
        Some(String::from(
            "it may be held still 50 ms, less than the least a switch takes on this worker (75 ms: 10 ms for the last at the least and 65 ms for the rest of a switch here): it is not held still only to be called off"
        ))
    );
    assert!(straight::too_short(Some(5 * MS), straight::SWITCH_FIXED).is_some());
}

#[test]
fn a_round_0_far_slower_than_the_recent_rounds_into_that_worker_is_sick_and_a_small_round_is_never_judged()
 {
    let (still, rest, now) = (50 * MS, 30 * MS, Instant::now());
    let mut ending = straight::Ending::with_recent(Some(900e6));
    assert_eq!(
        ending.next(ran(0, 2 << 30, None, 150e6, 300e6), still, rest, 30, now),
        Next::FreshRound,
        "a connection crippled from round 0 is seen against this worker's recent rounds into that worker"
    );
    assert!(
        !ending.counted(),
        "a sick round does not count among the recent rates"
    );
    assert_eq!(
        ending.next(
            ran(1, 1 << 30, Some(2 << 30), 880e6, 300e6),
            still,
            rest,
            30,
            now
        ),
        Next::Round
    );
    assert!(ending.counted());
    let mut small = straight::Ending::with_recent(Some(900e6));
    let tiny = straight::Ran {
        sent: 2 << 20,
        ..ran(5, 30 << 20, Some(40 << 20), 200e6, 100e6)
    };
    assert_eq!(
        small.next(tiny, still, rest, 30, now),
        Next::Round,
        "a 2 MiB round is not judged"
    );
    assert!(!small.counted());
}

#[test]
fn rounds_sent_while_the_switch_waits_neither_slow_the_machine_nor_call_the_move_off() {
    let budget = straight::LAST_FLOOR;
    assert!(
        straight::still_ends(12 << 20, Some(900e6), budget),
        "a steady writer's waiting round leaves 12 MiB: 14 ms at 900 MB/s, within twice the 10 ms budget"
    );
    assert!(
        !straight::still_ends(64 << 20, Some(900e6), budget),
        "64 MiB would take 75 ms: back to ordinary rounds, not a slowing"
    );
    assert!(
        !straight::still_ends(1 << 20, None, budget),
        "with no healthy rate, ordinary rounds"
    );
}

#[test]
fn round_0_is_judged_only_against_round_0s_and_later_rounds_against_the_moves_own() {
    let (still, rest, now) = (50 * MS, 30 * MS, Instant::now());
    let mut ending = straight::Ending::with_recent(Some(700e6));
    assert_eq!(
        ending.next(ran(0, 2 << 30, None, 600e6, 300e6), still, rest, 30, now),
        Next::Round,
        "a cold round 0 at 0.6 GB/s against recent round 0s at 0.7 is healthy"
    );
    assert_eq!(
        ending.next(
            ran(1, 1 << 30, Some(2 << 30), 1500e6, 300e6),
            still,
            rest,
            30,
            now
        ),
        Next::Round
    );
    assert_eq!(
        ending.next(
            ran(2, 800 << 20, Some(1 << 30), 250e6, 300e6),
            still,
            rest,
            30,
            now
        ),
        Next::FreshRound,
        "a warm round far below this move's own earlier rounds is sick"
    );
}

#[test]
fn rounds_sent_while_the_switch_waits_with_no_healthy_rate_go_by_the_rate_the_rule_ended_on() {
    let (still, rest, now) = (50 * MS, 30 * MS, Instant::now());
    let mut ending = straight::Ending::default();
    let small = straight::Ran {
        sent: 40 << 20,
        ..ran(1, 4 << 20, Some(40 << 20), 900e6, 300e6)
    };
    assert_eq!(
        ending.next(small, still, rest, 30, now),
        Next::Switch("converged")
    );
    assert_eq!(ending.healthy(), None, "no round of 64 MiB or more counted");
    assert_eq!(ending.waiting_rate(), Some(900e6));
    assert!(straight::still_ends(
        12 << 20,
        ending.waiting_rate(),
        straight::LAST_FLOOR
    ));
}

#[test]
fn a_waiting_round_that_left_nothing_keeps_the_switch_with_no_rate_at_all() {
    assert!(straight::still_ends(0, None, straight::LAST_FLOOR));
    let (still, rest, now) = (50 * MS, 30 * MS, Instant::now());
    let mut ending = straight::Ending::default();
    let idle = straight::Ran {
        sent: 8 << 20,
        ..ran(1, 0, Some(8 << 20), 700e6, 0.0)
    };
    assert_eq!(
        ending.next(idle, still, rest, 30, now),
        Next::Switch("nothing written")
    );
    assert_eq!(
        ending.waiting_rate(),
        Some(700e6),
        "an idle machine's rounds ended with nothing written keep their rate"
    );
    assert!(straight::still_ends(
        4 << 20,
        ending.waiting_rate(),
        straight::LAST_FLOOR
    ));
}

#[test]
fn a_stalled_round_does_not_count_against_the_slowed_time() {
    let (still, rest) = (50 * MS, 30 * MS);
    let began = Instant::now();
    let mut ending = straight::Ending::default();
    for round in 0..3 {
        ending.next(
            ran(round, 600 << 20, Some(700 << 20), 900e6, 900e6),
            still,
            rest,
            30,
            began,
        );
    }
    assert_eq!(
        ending.next(
            ran(3, 600 << 20, Some(600 << 20), 900e6, 900e6),
            still,
            rest,
            30,
            began
        ),
        Next::Slow(0.5)
    );
    ending.excuse(Duration::from_secs(10));
    assert_eq!(
        ending.next(
            ran(4, 300 << 20, Some(600 << 20), 900e6, 450e6),
            still,
            rest,
            30,
            began + straight::LOW_AT_MOST + Duration::from_secs(5)
        ),
        Next::Round,
        "65 s after its first slowing, 10 of them a stalled round: 55 s counted, within the minute"
    );
}

#[test]
fn the_last_may_take_what_still_leaves_after_the_rest_and_never_less_than_its_floor() {
    assert_eq!(straight::budget(50 * MS, 30 * MS), 20 * MS);
    assert_eq!(straight::budget(50 * MS, 65 * MS), straight::LAST_FLOOR);
    assert_eq!(straight::budget(50 * MS, 45 * MS), straight::LAST_FLOOR);
}

#[test]
fn the_rounds_aim_at_the_stillness_a_move_asked_for_when_it_is_shorter_than_the_configured_one() {
    let configured = straight::STILL;
    assert_eq!(straight::aim(configured, None), straight::STILL);
    assert_eq!(straight::aim(configured, Some(20 * MS)), 20 * MS);
    assert_eq!(
        straight::aim(configured, Some(Duration::from_secs(5))),
        straight::STILL,
        "a longer span asked is a bound for the switch, not a longer aim"
    );
    assert_eq!(
        straight::aim(80 * MS, None),
        80 * MS,
        "the common configuration's aim"
    );
}

#[test]
fn runs_are_merged_and_cut_into_units_of_at_most_two_mebibytes() {
    let units = straight::units(&[
        Run {
            at: 8 << 20,
            len: 4096,
        },
        Run {
            at: 0,
            len: 5 << 20,
        },
        Run {
            at: 5 << 20,
            len: 4096,
        },
        Run {
            at: 9 << 20,
            len: 0,
        },
    ]);
    assert_eq!(
        units,
        vec![
            Run {
                at: 0,
                len: 2 << 20
            },
            Run {
                at: 2 << 20,
                len: 2 << 20
            },
            Run {
                at: 4 << 20,
                len: (1 << 20) + 4096
            },
            Run {
                at: 8 << 20,
                len: 4096
            },
        ]
    );
}

#[test]
fn pages_that_are_all_zeros_are_only_named() {
    let mut bytes = vec![0u8; 4 * 4096];
    bytes[4096] = 1;
    bytes[2 * 4096 + 7] = 2;
    let pieces = straight::pieces(1 << 20, &bytes::Bytes::from(bytes));
    assert_eq!(pieces.len(), 3);
    assert_eq!(
        pieces[0],
        Piece::Zeros {
            at: 1 << 20,
            len: 4096
        }
    );
    assert!(
        matches!(&pieces[1], Piece::Data { at, data } if *at == (1 << 20) + 4096 && data.len() == 2 * 4096)
    );
    assert_eq!(
        pieces[2],
        Piece::Zeros {
            at: (1 << 20) + 3 * 4096,
            len: 4096
        }
    );
}

#[tokio::test]
async fn a_moving_machines_first_round_names_it_the_round_and_the_layer_its_pages_stand_for() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || {
                State::new(
                    64 * MIB,
                    vec![Stretch {
                        on: "pool".into(),
                        from: 0,
                        to: 1 << 30,
                    }],
                )
            },
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let peer_at = directory.path().join("worker-1.sock");
    let sent: Arc<Mutex<Vec<crate::proto::PageChunk>>> = Arc::default();
    let pages = sent.clone();
    let (peers, mut asked) = crate::peers::peers();
    let peer_serving = {
        let (at, stop) = (peer_at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(
                    crate::proto::workers_server::WorkersServer::new(super::TakesPages(
                        peers, pages,
                    )),
                ),
                &at,
                stop,
            )
            .await
        })
    };
    let comings = Arc::new(Mutex::new(Vec::<crate::proto::Coming>::new()));
    let answering = {
        let comings = comings.clone();
        tokio::spawn(async move {
            while let Some(asking) = asked.recv().await {
                let Some(asking) = super::took_packets(asking) else {
                    continue;
                };
                if let crate::peers::Asked::Bring(coming) = asking.asked {
                    comings.lock().unwrap().push(coming);
                }
                let _ = asking.answer.send(Ok(()));
            }
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    let memory = FakeMemory::default();
    memory.0.lock().unwrap().written = vec![512 << 20, 1 << 20];
    let sockets = Sockets::default();
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
        },
    )
    .await;
    let seen: Arc<Mutex<Vec<Change>>> = Arc::default();
    let worker = Worker::new(Parts {
        cluster: Arc::new(Recorded {
            inner: Peered {
                local: local.clone(),
                peer: peer_at,
            },
            seen: seen.clone(),
        }),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(memory.clone()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: sockets.clone(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    want(&local, phase_of("m", Phase::Running)).await;
    {
        let mut module = memory.0.lock().unwrap();
        module.pending = vec![(4 << 20, 4096)];
        module.own_holds = vec![(4 << 20, 4096)];
        module.asks = [Vec::new(), vec![(8 << 20, 4096)]].into();
        module.during_read = vec![(12 << 20, 4096)];
    }

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while local.state().machines[&MachineId::from("m")].on != Some("worker-1".into()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the machine is handed over to worker-1");
    let carried = |at: u64, rounds: &dyn Fn(u32) -> bool| {
        sent.lock().unwrap().iter().any(|chunk| {
            let len = if chunk.data.is_empty() {
                chunk.zeros
            } else {
                chunk.data.len() as u64
            };
            let covered = match chunk.runs.is_empty() {
                true => chunk.at <= at && at < chunk.at + len,
                false => chunk
                    .runs
                    .iter()
                    .any(|run| run.at <= at && at < run.at + run.len),
            };
            covered && rounds(chunk.round)
        })
    };
    let asked = memory.0.lock().unwrap().seen.clone();
    assert!(
        matches!(asked.first(), Some(Seen::Written(_))),
        "round 0's ask comes first, before any read of the machine's memory: {asked:?}"
    );
    let mut told: Vec<(u64, u64)> = Vec::new();
    for event in &asked {
        match event {
            Seen::Written(runs) | Seen::Holds(runs) => told.extend(runs),
            Seen::WrittenFailed => {}
            Seen::Read { at, len } => assert!(
                told.iter()
                    .any(|(from, size)| *from < at + len && *at < from + size),
                "pages at {at} are read only after an ask that told them returned, or as the machine's own in round 0: {asked:?}"
            ),
        }
    }
    assert!(
        carried(4 << 20, &|round| round == 0),
        "a page the machine has of its own goes in round 0, read while the machine runs, although round 0's ask took its mark: nothing is frozen for the rounds"
    );
    assert!(
        carried(8 << 20, &|round| round >= 1) && !carried(8 << 20, &|round| round == 0),
        "a page written after round 0's ask, while round 0 reads, reaches the other worker in a round after round 0 or the last"
    );
    assert!(
        carried(12 << 20, &|round| round >= 1) && !carried(12 << 20, &|round| round == 0),
        "a page written while a round after round 0 read the machine's memory, and never again, reaches the other worker with the last, or in a round that goes on while the switch is not ready"
    );
    assert!(
        Recorded::stopped(&seen, "m").is_empty(),
        "nothing the source reported while it handed the machine over says it stopped: {:?}",
        seen.lock().unwrap()
    );

    let sent = sent.lock().unwrap().clone();
    let first = sent
        .iter()
        .find(|chunk| !chunk.machine.is_empty())
        .expect("a round of the machine's memory went straight to worker-1");
    assert_eq!(first.machine, "m");
    assert_eq!(first.round, 0, "the first round sent is round 0");
    assert!(
        sent.iter()
            .any(|chunk| chunk.round == u32::MAX && chunk.machine == "m"),
        "the switch sends the last of the machine straight, its state first"
    );
    let state = local.state();
    let point = state.machines[&MachineId::from("m")]
        .from
        .clone()
        .expect("the machine is carried on from its own point");
    let layers: Vec<String> = state.points[&point]
        .taken
        .clone()
        .expect("the point was taken")
        .memory
        .iter()
        .flat_map(|region| region.layers.iter().map(|layer| layer.0.clone()))
        .collect();
    assert!(
        first
            .over
            .split(',')
            .filter(|over| !over.is_empty())
            .all(|over| layers.contains(&over.to_owned())),
        "round 0 names only layers of the machine's memory that the pool lacks, which are in its point, and none frozen for the rounds: {} in {layers:?}",
        first.over
    );

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
    let _ = peer_serving.await;
    answering.abort();
}

/// A worker that refuses the first call of a round at once and keeps every
/// other one waiting for ever, as a worker whose round 0 cannot be held does
/// while it waits on its own lock.
struct RefusesOne(crate::peers::Peers, Arc<std::sync::atomic::AtomicUsize>);

#[tonic::async_trait]
impl crate::proto::workers_server::Workers for RefusesOne {
    async fn expect(
        &self,
        request: Request<crate::proto::ExpectRequest>,
    ) -> Result<Response<crate::proto::ExpectAnswer>, Status> {
        self.0.expect(request).await
    }

    async fn bring(
        &self,
        request: Request<crate::proto::Coming>,
    ) -> Result<Response<crate::proto::BringAnswer>, Status> {
        self.0.bring(request).await
    }

    async fn forget(
        &self,
        request: Request<crate::proto::ForgetRequest>,
    ) -> Result<Response<crate::proto::ForgetAnswer>, Status> {
        self.0.forget(request).await
    }

    async fn pages(
        &self,
        _request: Request<Streaming<crate::proto::PageChunk>>,
    ) -> Result<Response<crate::proto::PagesHeld>, Status> {
        if self.1.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(Status::failed_precondition(
                "the layers of the machine's memory the pool has are not brought here",
            ));
        }
        std::future::pending().await
    }

    async fn last(
        &self,
        request: Request<Streaming<crate::proto::LastChunk>>,
    ) -> Result<Response<crate::proto::LastReady>, Status> {
        self.0.last(request).await
    }

    async fn run(
        &self,
        request: Request<crate::proto::RunRequest>,
    ) -> Result<Response<crate::proto::RunAnswer>, Status> {
        self.0.run(request).await
    }

    async fn pushed(
        &self,
        request: Request<crate::proto::PushedRequest>,
    ) -> Result<Response<crate::proto::PushedAnswer>, Status> {
        self.0.pushed(request).await
    }
}

/// A worker that takes the first chunk of each call of a round and then
/// neither reads another nor answers, as a worker whose connection stopped
/// being served does.
struct TakesNothing(crate::peers::Peers);

#[tonic::async_trait]
impl crate::proto::workers_server::Workers for TakesNothing {
    async fn expect(
        &self,
        request: Request<crate::proto::ExpectRequest>,
    ) -> Result<Response<crate::proto::ExpectAnswer>, Status> {
        self.0.expect(request).await
    }

    async fn bring(
        &self,
        request: Request<crate::proto::Coming>,
    ) -> Result<Response<crate::proto::BringAnswer>, Status> {
        self.0.bring(request).await
    }

    async fn forget(
        &self,
        request: Request<crate::proto::ForgetRequest>,
    ) -> Result<Response<crate::proto::ForgetAnswer>, Status> {
        self.0.forget(request).await
    }

    async fn pages(
        &self,
        request: Request<Streaming<crate::proto::PageChunk>>,
    ) -> Result<Response<crate::proto::PagesHeld>, Status> {
        let mut chunks = request.into_inner();
        let _first = chunks.message().await?;
        std::future::pending().await
    }

    async fn last(
        &self,
        request: Request<Streaming<crate::proto::LastChunk>>,
    ) -> Result<Response<crate::proto::LastReady>, Status> {
        self.0.last(request).await
    }

    async fn run(
        &self,
        request: Request<crate::proto::RunRequest>,
    ) -> Result<Response<crate::proto::RunAnswer>, Status> {
        self.0.run(request).await
    }

    async fn pushed(
        &self,
        request: Request<crate::proto::PushedRequest>,
    ) -> Result<Response<crate::proto::PushedAnswer>, Status> {
        self.0.pushed(request).await
    }
}

#[tokio::test]
async fn a_round_whose_other_worker_stops_taking_chunks_ends_stalled_within_seconds_naming_each_call()
 {
    let directory = tempfile::tempdir().unwrap();
    let at = directory.path().join("worker-1.sock");
    let stop = CancellationToken::new();
    {
        let (at, stop) = (at.clone(), stop.clone());
        let (peers, _asked) = crate::peers::peers();
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(
                    crate::proto::workers_server::WorkersServer::new(TakesNothing(peers)),
                ),
                &at,
                stop,
            )
            .await
        });
    }
    let peer = crate::proto::workers_client::WorkersClient::with_interceptor(
        virtax_program::telemetry::grpc::traced_channel(
            virtax_program::unix_channel(at),
            crate::proto::METHODS,
            virtax_program::telemetry::grpc::always_traced,
        ),
        virtax_cluster::proof::NodeProof::default().carry(),
    );
    let memory: Arc<dyn crate::memory::PagesOut> = Arc::new(crate::memory::Zeros);
    let units = straight::units(&[Run {
        at: 0,
        len: 64 << 20,
    }]);
    let sent = tokio::time::timeout(
        straight::NO_PROGRESS * 6,
        straight::send_round(
            std::slice::from_ref(&peer),
            memory,
            units,
            "m",
            1,
            "",
            false,
            "",
            0,
        ),
    )
    .await
    .expect("a round that makes no progress ends within its own bound, not the round's");
    let error = sent.expect_err("the round is not held");
    assert!(
        error.is::<straight::Stalled>(),
        "it ends stalled, which a fresh connection may cure: {error:#}"
    );
    let said = format!("{error:#}");
    assert!(
        said.contains("no progress") && said.contains("call 0 ") && said.contains("call 7 "),
        "it names what each call was doing: {said}"
    );
    stop.cancel();
}

#[tokio::test]
async fn a_round_one_call_of_which_is_refused_ends_at_once_and_lets_the_machines_memory_go() {
    let directory = tempfile::tempdir().unwrap();
    let at = directory.path().join("worker-1.sock");
    let stop = CancellationToken::new();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    {
        let (at, stop, calls) = (at.clone(), stop.clone(), calls.clone());
        let (peers, _asked) = crate::peers::peers();
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(
                    crate::proto::workers_server::WorkersServer::new(RefusesOne(peers, calls)),
                ),
                &at,
                stop,
            )
            .await
        });
    }
    let peer = crate::proto::workers_client::WorkersClient::with_interceptor(
        virtax_program::telemetry::grpc::traced_channel(
            virtax_program::unix_channel(at),
            crate::proto::METHODS,
            virtax_program::telemetry::grpc::always_traced,
        ),
        virtax_cluster::proof::NodeProof::default().carry(),
    );
    let memory: Arc<dyn crate::memory::PagesOut> = Arc::new(crate::memory::Zeros);
    let units = straight::units(&[Run {
        at: 0,
        len: 64 << 20,
    }]);
    let sent = tokio::time::timeout(
        Duration::from_secs(10),
        straight::send_round(
            std::slice::from_ref(&peer),
            Arc::clone(&memory),
            units,
            "m",
            0,
            "m.l0",
            false,
            "",
            0,
        ),
    )
    .await
    .expect("a round with a refused call ends at once, not when the others give up");
    let error = sent.expect_err("the round is not held");
    assert!(
        format!("{error:#}").contains("not brought here"),
        "it says the other worker's own words: {error:#}"
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while Arc::strong_count(&memory) > 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("nothing of the round still holds the machine's memory");
    assert!(
        calls.load(Ordering::SeqCst) > 1,
        "several calls carried the round"
    );
    stop.cancel();
}

/// How fast a round tells zero pages from the rest and cuts a unit into
/// pieces: pages a second for a unit of data pages (each page's last byte
/// set, so the check must read it whole), for one of zeros, and for one
/// that alternates. Run in release: `cargo test --release -p virtax-worker
/// --bin virtax-worker -- scanning_speed --ignored --nocapture`.
#[test]
#[ignore = "a measurement, run by hand in release"]
fn scanning_speed() {
    const UNIT: usize = 2 << 20;
    const UNITS: usize = 256;
    let page = straight::PAGE as usize;
    let mut data = vec![0u8; UNIT];
    for end in (page..=UNIT).step_by(page) {
        data[end - 1] = 1;
    }
    let zeros = vec![0u8; UNIT];
    let mut mixed = vec![0u8; UNIT];
    for end in (page..=UNIT).step_by(2 * page) {
        mixed[end - 1] = 1;
    }
    for (what, unit) in [("data", &data), ("zeros", &zeros), ("mixed", &mixed)] {
        let unit = bytes::Bytes::from(unit.clone());
        let started = std::time::Instant::now();
        let mut cut = 0;
        for at in 0..UNITS {
            cut += straight::pieces((at * UNIT) as u64, &unit).len();
        }
        let took = started.elapsed();
        let pages = (UNITS * UNIT / page) as f64;
        println!(
            "virtax-try: scanning {what}: {:.1} M pages/s, {:.2} GB/s ({cut} pieces)",
            pages / took.as_secs_f64() / 1e6,
            (UNITS * UNIT) as f64 / took.as_secs_f64() / 1e9
        );
    }
}

/// A page is told zero only when every byte of it is, wherever in the page
/// the one byte set lies, and a page's data is the page as it was read.
#[test]
fn a_page_with_any_one_byte_set_is_data() {
    let page = straight::PAGE as usize;
    for set in [0, 7, 8, 63, 64, 1000, page - 9, page - 1] {
        let mut bytes = vec![0u8; 2 * page];
        bytes[page + set] = 0x5a;
        let pieces = straight::pieces(0, &bytes::Bytes::from(bytes.clone()));
        assert_eq!(
            pieces,
            vec![
                Piece::Zeros {
                    at: 0,
                    len: page as u64
                },
                Piece::Data {
                    at: page as u64,
                    data: bytes::Bytes::copy_from_slice(&bytes[page..]),
                },
            ],
            "byte {set} of the second page set"
        );
    }
}

fn data_piece(at: u64, len: usize, byte: u8) -> straight::Piece {
    straight::Piece::Data {
        at,
        data: bytes::Bytes::from(vec![byte; len]),
    }
}

/// To a worker that does not say it takes runs, every piece goes alone, as
/// an older worker reads it.
#[test]
fn a_worker_that_does_not_take_runs_gets_one_piece_a_chunk() {
    let mut packer = straight::Packer::new(false);
    let mut carried = Vec::new();
    for page in 0..10u64 {
        carried.extend(packer.push(data_piece(page * 8192, 4096, 1)));
    }
    carried.extend(packer.finish());
    assert_eq!(carried.len(), 10);
    assert!(carried.iter().all(|chunk| chunk.runs.is_empty()));
}

/// Scattered pages go together, up to the most data and the most runs a
/// chunk carries, in order; a piece half as large as that goes alone, as it
/// is, without a copy; zeros are only named.
#[test]
fn scattered_pieces_are_packed_into_chunks_of_runs_and_large_ones_go_alone() {
    let mut packer = straight::Packer::new(true);
    let mut carried = Vec::new();
    let pages = straight::PACKED as u64 / 4096 + 3;
    for page in 0..pages {
        carried.extend(packer.push(data_piece(page * 8192, 4096, 2)));
    }
    carried.extend(packer.push(straight::Piece::Zeros {
        at: 1 << 30,
        len: 1 << 20,
    }));
    let large = bytes::Bytes::from(vec![3u8; straight::PACKED]);
    let pointer = large.as_ptr();
    carried.extend(packer.push(straight::Piece::Data {
        at: 2 << 30,
        data: large,
    }));
    carried.extend(packer.finish());
    assert_eq!(
        carried.len(),
        3,
        "{:?}",
        carried
            .iter()
            .map(|chunk| chunk.runs.len())
            .collect::<Vec<_>>()
    );
    assert_eq!(carried[0].runs.len(), straight::PACKED / 4096);
    assert_eq!(carried[0].data.len(), straight::PACKED);
    assert_eq!(carried[1].runs.len(), 4, "three pages and the zeros");
    assert_eq!(carried[1].data.len(), 3 * 4096);
    assert!(carried[1].runs[3].zeros && carried[1].runs[3].len == 1 << 20);
    assert!(carried[2].runs.is_empty(), "the large piece goes alone");
    assert_eq!(carried[2].at, 2 << 30);
    assert_eq!(carried[2].data.as_ptr(), pointer, "and is not copied");
    let mut runs = carried.iter().flat_map(|chunk| chunk.runs.iter());
    let mut expected = 0..pages;
    for run in runs.by_ref().take(pages as usize) {
        assert_eq!(
            run.at,
            expected.next().unwrap() * 8192,
            "the runs keep their order"
        );
    }
}

/// Nor do the runs of one chunk ever pass the most a chunk carries.
#[test]
fn a_chunk_never_carries_more_runs_than_the_most() {
    let mut packer = straight::Packer::new(true);
    let mut carried = Vec::new();
    for page in 0..(straight::PACKED_RUNS as u64 * 2 + 1) {
        carried.extend(packer.push(straight::Piece::Zeros {
            at: page * 8192,
            len: 4096,
        }));
    }
    carried.extend(packer.finish());
    assert_eq!(carried.len(), 3);
    assert!(
        carried
            .iter()
            .all(|chunk| chunk.runs.len() <= straight::PACKED_RUNS)
    );
}

/// What a machine wrote while its switch was made ready takes one more
/// round only when, with what the rounds left, the last would take longer
/// than the budget at the last round's rate; nothing written takes none.
#[test]
fn what_was_written_while_the_switch_was_readied_takes_one_more_round_only_past_the_rule() {
    let (still, rest) = (50 * MS, 30 * MS);
    let rate = 100e6;
    assert!(
        !straight::one_more_round(1 << 20, 0, rate, still, rest),
        "nothing written meanwhile"
    );
    assert!(
        !straight::one_more_round(208_896, 1 << 20, rate, still, rest),
        "a megabyte at 100 MB/s fits in 20 ms"
    );
    assert!(
        straight::one_more_round(208_896, 61_657_088, rate, still, rest),
        "61.7 MB at 100 MB/s does not"
    );
    assert!(
        straight::one_more_round(0, 4096, 0.0, still, rest),
        "no rate to judge by: one more round"
    );
}
