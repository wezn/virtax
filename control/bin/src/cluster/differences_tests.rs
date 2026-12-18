use super::*;
use event::What;
use virtax_cluster::proto::{
    Certificate, Gateway, Host, KeptCertificate, KeptGateway, KeptStore, Placed, PublicPort, Zone,
};
use virtax_cluster::state::{
    CallOff, CallsOff, Certificates, ControlBuild, ControlBuilds, Credentials, Disks, Gateways,
    Held, Hosts, Members, Networks, Points, Ports, State, Stores, Zones,
};
use virtax_control_api::cluster::changed::Of;

/// Writes the first member with `edit`, in place.
fn first_member(state: &mut State, edit: impl FnOnce(&mut virtax_cluster::proto::Member)) {
    let mut member = state
        .table::<Members>()
        .in_order()
        .next()
        .expect("a member")
        .clone();
    edit(&mut member);
    let Ok(_) = state.put::<Members>(member);
}

/// A state of `rest` with `members` put in their order.
fn with_members(
    mut state: virtax_cluster::state::State,
    members: impl IntoIterator<Item = virtax_cluster::proto::Member>,
) -> virtax_cluster::state::State {
    for member in members {
        let Ok(_) = state.put::<virtax_cluster::state::Members>(member);
    }
    state
}

/// Writes the row of `key` again as `change` leaves it.
fn edit<K: Held<Key = String>>(state: &mut State, key: &str, change: impl FnOnce(&mut K::Row)) {
    let mut row = state.table::<K>().get(&String::from(key)).cloned().unwrap();
    change(&mut row);
    assert!(state.put::<K>(row).is_ok());
}

fn rewrite<K: Held<Key = String>>(state: &mut State, key: &str, change: impl FnOnce(&mut K::Row)) {
    let mut row = state
        .table::<K>()
        .get(&key.to_owned())
        .cloned()
        .expect("the row");
    change(&mut row);
    assert!(state.put::<K>(row).is_ok(), "the row is written again");
}

fn changed(events: &[What]) -> Vec<(Of, String, bool)> {
    events
        .iter()
        .filter_map(|what| match what {
            What::Changed(changed) => Some((changed.of(), changed.id.clone(), changed.gone)),
            _ => None,
        })
        .collect()
}

#[test]
fn ten_machines_removed_together_are_ten_events() {
    let before = crate::machines_held::with(
        virtax_cluster::proto::State {
            ..Default::default()
        },
        (0..10)
            .map(|at| Placed {
                id: format!("mch_{at}"),
                ..Default::default()
            })
            .collect::<Vec<_>>(),
    );
    let events = differences(&before, &State::default());
    let removed = events
        .iter()
        .filter(|what| matches!(what, What::MachineRemoved(_)))
        .count();
    assert_eq!(removed, 10);
}

#[test]
fn every_kind_of_thing_says_when_it_is_made_changed_or_gone() {
    let certificate = |state: i32| KeptCertificate {
        certificate: Some(Certificate {
            id: String::from("crt_1"),
            state,
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut before = State::from(virtax_cluster::proto::State {
        ..Default::default()
    });
    let Ok(_) = before.put::<Certificates>(certificate(0));
    before
        .put::<Hosts>(Host {
            id: String::from("hst_1"),
            ..Default::default()
        })
        .unwrap();
    let Ok(_) = before.put::<Zones>(Zone {
        id: String::from("zon_1"),
        ..Default::default()
    });
    let Ok(_) = before.put::<Stores>(KeptStore {
        store: Some(virtax_machine::proto::SecretStore {
            id: String::from("sto_1"),
            ..Default::default()
        }),
        ..Default::default()
    });
    assert!(
        before
            .put::<Ports>(PublicPort {
                id: String::from("prt_1"),
                ..Default::default()
            })
            .is_ok()
    );
    let mut after = before.clone();
    let Ok(_) = after.put::<Certificates>(certificate(1));
    rewrite::<Hosts>(&mut after, "hst_1", |host| host.resolves = true);
    rewrite::<Zones>(&mut after, "zon_1", |zone| zone.delegated = true);
    after.delete::<Ports>(&String::from("prt_1"));
    rewrite::<Stores>(&mut after, "sto_1", |kept| {
        kept.sealed.insert(String::from("token"), vec![1, 2, 3]);
    });
    assert!(
        after
            .put::<Gateways>(KeptGateway {
                gateway: Some(Gateway {
                    id: String::from("gtw_1"),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .is_ok()
    );
    let _ = after.put::<ControlBuilds>(ControlBuild::new(
        String::from("ctl-0"),
        String::from("b-2"),
    ));
    let mut seen = changed(&differences(&before, &after));
    seen.sort_by_key(|(of, id, _)| (*of as i32, id.clone()));
    assert_eq!(
        seen,
        [
            (Of::Port, String::from("prt_1"), true),
            (Of::Gateway, String::from("gtw_1"), false),
            (Of::Host, String::from("hst_1"), false),
            (Of::Zone, String::from("zon_1"), false),
            (Of::Certificate, String::from("crt_1"), false),
            (Of::Store, String::from("sto_1"), false),
            (Of::Node, String::from("ctl-0"), false),
        ]
    );
}

fn said(before: &State, change: impl FnOnce(&mut State)) -> Vec<What> {
    let mut after = before.clone();
    change(&mut after);
    differences(before, &after)
}

fn changed_of(events: &[What], of: Of, id: &str) -> bool {
    changed(events)
        .iter()
        .any(|(kind, said, gone)| *kind == of && said == id && !gone)
}

fn everything() -> State {
    let mut member = virtax_cluster::proto::Member {
        node: Some(virtax_cluster::proto::Learner {
            kind: Some(virtax_cluster::proto::learner::Kind::Worker(
                virtax_cluster::proto::Worker {
                    name: String::from("worker-0"),
                    ..Default::default()
                },
            )),
        }),
        ..Default::default()
    };
    member.set_membership(virtax_cluster::proto::Membership::Serving);
    let mut state = with_members(
        crate::machines_held::with(
            virtax_cluster::proto::State {
                ..Default::default()
            },
            vec![Placed {
                id: String::from("mch_1"),
                on: Some(String::from("worker-0")),
                ..Default::default()
            }],
        ),
        vec![member],
    );
    state
        .put::<Hosts>(Host {
            id: String::from("hst_1"),
            ..Default::default()
        })
        .unwrap();
    let Ok(_) = state.put::<Zones>(Zone {
        id: String::from("zon_1"),
        ..Default::default()
    });
    let Ok(_) = state.put::<Certificates>(KeptCertificate {
        certificate: Some(Certificate {
            id: String::from("crt_1"),
            ..Default::default()
        }),
        ..Default::default()
    });
    assert!(
        state
            .put::<Networks>(virtax_cluster::proto::KeptNetwork {
                id: String::from("net_1"),
                ..Default::default()
            })
            .is_ok()
    );
    assert!(
        state
            .put::<Ports>(PublicPort {
                id: String::from("prt_1"),
                ..Default::default()
            })
            .is_ok()
    );
    assert!(
        state
            .put::<Gateways>(KeptGateway {
                gateway: Some(Gateway {
                    id: String::from("gtw_1"),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .is_ok()
    );
    let Ok(_) = state.put::<Points>(virtax_machine::proto::Point {
        id: String::from("pnt_1"),
        ..Default::default()
    });
    let Ok(_) = state.put::<Disks>(virtax_machine::proto::Disk {
        id: String::from("dsk_1"),
        ..Default::default()
    });
    state
}

/// Changes the one disk of `state`, as a change of it writes it in place.
fn disk(state: &mut State, change: impl FnOnce(&mut virtax_machine::proto::Disk)) {
    let mut disk = state
        .table::<Disks>()
        .get(&String::from("dsk_1"))
        .cloned()
        .expect("the disk");
    change(&mut disk);
    let Ok(_) = state.put::<Disks>(disk);
}

type Case = (Of, &'static str, Box<dyn FnOnce(&mut State)>);

#[test]
fn a_change_of_any_part_of_a_thing_is_said() {
    let state = everything();
    let cases: Vec<Case> = vec![
        (
            Of::Port,
            "prt_1",
            Box::new(|s| {
                edit::<Ports>(s, "prt_1", |port| {
                    port.from.push(String::from("10.0.0.0/8"))
                })
            }),
        ),
        (
            Of::Port,
            "prt_1",
            Box::new(|s| edit::<Ports>(s, "prt_1", |port| port.to = Some(Default::default()))),
        ),
        (
            Of::Gateway,
            "gtw_1",
            Box::new(|s| {
                edit::<Gateways>(s, "gtw_1", |kept| {
                    kept.gateway
                        .as_mut()
                        .unwrap()
                        .from
                        .push(String::from("10.0.0.0/8"))
                })
            }),
        ),
        (
            Of::Host,
            "hst_1",
            Box::new(|s| rewrite::<Hosts>(s, "hst_1", |host| host.resolves = true)),
        ),
        (
            Of::Host,
            "hst_1",
            Box::new(|s| rewrite::<Hosts>(s, "hst_1", |host| host.ready = true)),
        ),
        (
            Of::Zone,
            "zon_1",
            Box::new(|s| rewrite::<Zones>(s, "zon_1", |zone| zone.delegated = true)),
        ),
        (
            Of::Zone,
            "zon_1",
            Box::new(|s| {
                rewrite::<Zones>(s, "zon_1", |zone| zone.records.push(Default::default()))
            }),
        ),
        (
            Of::Certificate,
            "crt_1",
            Box::new(|s| {
                rewrite::<Certificates>(s, "crt_1", |kept| {
                    kept.certificate.as_mut().unwrap().state = 2
                })
            }),
        ),
        (
            Of::Certificate,
            "crt_1",
            Box::new(|s| rewrite::<Certificates>(s, "crt_1", |kept| kept.renewing = true)),
        ),
        (
            Of::Certificate,
            "crt_1",
            Box::new(|s| {
                rewrite::<Certificates>(s, "crt_1", |kept| kept.chain = String::from("renewed"))
            }),
        ),
        (
            Of::Node,
            "worker-0",
            Box::new(|s| first_member(s, |m| m.cpus = Some(64))),
        ),
        (
            Of::Node,
            "worker-0",
            Box::new(|s| first_member(s, |m| m.build = Some(String::from("b-2")))),
        ),
        (
            Of::Disk,
            "dsk_1",
            Box::new(|s| disk(s, |d| d.failed = Some(String::from("gone")))),
        ),
        (Of::Disk, "dsk_1", Box::new(|s| disk(s, |d| d.size = 2))),
        (
            Of::Disk,
            "dsk_1",
            Box::new(|s| disk(s, |d| d.name = String::from("data"))),
        ),
        (
            Of::Network,
            "net_1",
            Box::new(|s| {
                edit::<Networks>(s, "net_1", |network| network.name = String::from("front"))
            }),
        ),
        (
            Of::Point,
            "pnt_1",
            Box::new(|s| {
                s.update::<Points, _>(&String::from("pnt_1"), |point| {
                    point.name = String::from("before");
                });
            }),
        ),
        (
            Of::Machine,
            "mch_1",
            Box::new(|s| {
                crate::machines_held::change(s, 0, |machine| {
                    machine.shape = Some(Default::default())
                })
            }),
        ),
        (
            Of::Machine,
            "mch_1",
            Box::new(|s| {
                crate::machines_held::change(s, 0, |machine| {
                    machine.waiting = Some(String::from("its image"))
                })
            }),
        ),
        (
            Of::Machine,
            "mch_1",
            Box::new(|s| {
                crate::machines_held::change(s, 0, |machine| {
                    machine.moving = Some(String::from("worker-1"))
                })
            }),
        ),
        (
            Of::Machine,
            "mch_1",
            Box::new(|s| {
                crate::machines_held::change(s, 0, |machine| machine.name = String::from("web"))
            }),
        ),
    ];
    for (at, (of, id, change)) in cases.into_iter().enumerate() {
        assert!(
            changed_of(&said(&state, change), of, id),
            "case {at}: {of:?} {id}"
        );
    }
}

#[test]
fn a_node_s_membership_placement_and_leaving_and_a_machine_s_move_are_said() {
    let state = everything();
    let events = said(&state, |s| {
        first_member(s, |m| {
            m.set_membership(virtax_cluster::proto::Membership::Draining);
            m.set_placement(virtax_cluster::proto::Placement::Excluded);
        });
        crate::machines_held::change(s, 0, |machine| machine.on = Some(String::from("worker-1")));
    });
    assert!(
        events
            .iter()
            .any(|what| matches!(what, What::NodeMembership(_)))
    );
    assert!(
        events
            .iter()
            .any(|what| matches!(what, What::NodePlacement(_)))
    );
    assert!(
        events
            .iter()
            .any(|what| matches!(what, What::MachineMoved(_)))
    );
    let left = said(&state, |s| {
        s.delete::<Members>(&String::from("worker-0"));
    });
    assert!(left.iter().any(|what| matches!(what, What::NodeLeft(_))));
}

#[test]
fn everything_removed_says_gone() {
    let state = everything();
    let events = changed(&differences(&state, &State::default()));
    for (of, id) in [
        (Of::Port, "prt_1"),
        (Of::Gateway, "gtw_1"),
        (Of::Host, "hst_1"),
        (Of::Zone, "zon_1"),
        (Of::Certificate, "crt_1"),
    ] {
        assert!(
            events
                .iter()
                .any(|(kind, said, gone)| *kind == of && said == id && *gone),
            "{of:?}"
        );
    }
}

#[test]
fn a_credential_says_when_it_is_made_changed_or_gone_and_never_its_password() {
    let kept = |username: &str, sealed: Vec<u8>| virtax_cluster::proto::KeptCredential {
        credential: Some(virtax_machine::proto::RegistryCredential {
            id: String::from("rgc_1"),
            username: String::from(username),
            ..Default::default()
        }),
        sealed,
    };
    let with = |kept: virtax_cluster::proto::KeptCredential| {
        let mut state = State::default();
        let Ok(_) = state.put::<Credentials>(kept);
        state
    };
    let none = State::default();
    let one = with(kept("laur", vec![1, 2, 3]));
    let other = with(kept("laur", vec![4, 5, 6]));
    let renamed = with(kept("bot", vec![1, 2, 3]));
    for (before, after, gone) in [
        (&none, &one, false),
        (&one, &other, false),
        (&one, &renamed, false),
        (&one, &none, true),
    ] {
        let events = differences(before, after);
        assert_eq!(
            changed(&events),
            [(Of::Credential, String::from("rgc_1"), gone)]
        );
        let said = format!("{events:?}");
        assert!(
            !said.contains("[1, 2, 3]") && !said.contains("[4, 5, 6]"),
            "{said}"
        );
    }
}

#[test]
fn each_move_or_hibernation_called_off_is_told_once_with_why() {
    use virtax_cluster::proto::{CalledOff, Doing};
    use virtax_control_api::cluster::machine_called_off;
    let off = |doing: Doing, why: &str, times: u64| CalledOff {
        doing: doing.into(),
        why: String::from(why),
        times,
        at: None,
    };
    let before = crate::machines_held::with(
        virtax_cluster::proto::State {
            ..Default::default()
        },
        vec![Placed {
            id: String::from("mch_1"),
            ..Default::default()
        }],
    );
    let mut after = before.clone();
    let _ = after.put::<CallsOff>(CallOff::new(
        String::from("mch_1"),
        off(Doing::Hibernation, "its state could not be saved", 1),
    ));
    let told: Vec<_> = differences(&before, &after)
        .into_iter()
        .filter_map(|what| match what {
            What::MachineCalledOff(off) => Some((off.machine.clone(), off.doing(), off.why)),
            _ => None,
        })
        .collect();
    assert_eq!(
        told,
        [(
            String::from("mch_1"),
            machine_called_off::Doing::Hibernation,
            String::from("its state could not be saved")
        )]
    );
    assert!(
        !differences(&after, &after)
            .iter()
            .any(|what| matches!(what, What::MachineCalledOff(_))),
        "nothing new is not told again"
    );
    let mut again = after.clone();
    let _ = again.put::<CallsOff>(CallOff::new(
        String::from("mch_1"),
        off(Doing::Move, "the other worker is full", 2),
    ));
    let told: Vec<_> = differences(&after, &again)
        .into_iter()
        .filter_map(|what| match what {
            What::MachineCalledOff(off) => Some((off.doing(), off.why)),
            _ => None,
        })
        .collect();
    assert_eq!(
        told,
        [(
            machine_called_off::Doing::Move,
            String::from("the other worker is full")
        )]
    );
}

#[test]
fn machines_called_off_and_control_builds_are_told_by_name_whatever_order_they_were_written_in() {
    use virtax_cluster::proto::{CalledOff, Doing};
    let before = crate::machines_held::with(
        virtax_cluster::proto::State::default(),
        ["mch_a", "mch_b", "mch_c"].map(|id| Placed {
            id: String::from(id),
            ..Default::default()
        }),
    );
    let mut after = before.clone();
    for machine in ["mch_c", "mch_a", "mch_b"] {
        let _ = after.put::<CallsOff>(CallOff::new(
            String::from(machine),
            CalledOff {
                doing: Doing::Move.into(),
                why: String::from("the other worker is full"),
                times: 1,
                at: None,
            },
        ));
    }
    for node in ["ctl-2", "ctl-0", "ctl-1"] {
        let _ =
            after.put::<ControlBuilds>(ControlBuild::new(String::from(node), String::from("b")));
    }
    let events = differences(&before, &after);
    let called_off: Vec<String> = events
        .iter()
        .filter_map(|what| match what {
            What::MachineCalledOff(off) => Some(off.machine.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(called_off, ["mch_a", "mch_b", "mch_c"]);
    let nodes: Vec<String> = changed(&events)
        .into_iter()
        .filter(|(of, _, _)| *of == Of::Node)
        .map(|(_, id, _)| id)
        .collect();
    assert_eq!(nodes, ["ctl-0", "ctl-1", "ctl-2"]);
}

fn worker_member(
    name: &str,
    membership: virtax_cluster::proto::Membership,
) -> virtax_cluster::proto::Member {
    let mut member = virtax_cluster::proto::Member {
        node: Some(virtax_cluster::proto::Learner {
            kind: Some(virtax_cluster::proto::learner::Kind::Worker(
                virtax_cluster::proto::Worker {
                    name: String::from(name),
                    ..Default::default()
                },
            )),
        }),
        ..Default::default()
    };
    member.set_membership(membership);
    member
}

fn joined(members: &[(&str, virtax_cluster::proto::Membership)]) -> State {
    let mut state = State::default();
    for (name, membership) in members {
        let Ok(_) = state.put::<Members>(worker_member(name, *membership));
    }
    state
}

#[test]
fn the_nodes_answer_lists_members_in_the_order_they_joined() {
    use virtax_cluster::proto::Membership::Serving;
    let state = joined(&[("wb", Serving), ("wa", Serving)]);
    let names: Vec<String> = given(&state)
        .iter()
        .map(|member| member_name(member).to_owned())
        .collect();
    assert_eq!(names, ["wb", "wa"], "wb joined before wa");
}

#[test]
fn members_drained_by_one_change_are_told_in_the_order_of_their_names() {
    use virtax_cluster::proto::Membership::{Drained, Draining};
    let before = joined(&[("wb", Draining), ("wa", Draining)]);
    let after = joined(&[("wb", Drained), ("wa", Drained)]);
    let told: Vec<String> = differences(&before, &after)
        .into_iter()
        .filter_map(|what| match what {
            What::NodeMembership(membership) => Some(membership.node),
            _ => None,
        })
        .collect();
    assert_eq!(
        told,
        ["wa", "wb"],
        "events come in the order of the members' names, as the pairing of the lists gave them"
    );
}

/// Two things of one kind written by one change are told in the order of
/// their ids, whatever order the state holds them in, as when they were
/// lists: changed ones first, then gone ones.
#[test]
fn things_changed_together_are_told_in_the_order_of_their_ids() {
    let mut before = State::default();
    for (id, port) in [("prt_b", 1), ("prt_a", 2)] {
        assert!(
            before
                .put::<Ports>(PublicPort {
                    id: String::from(id),
                    port,
                    ..Default::default()
                })
                .is_ok()
        );
    }
    let mut after = before.clone();
    for id in ["prt_b", "prt_a"] {
        edit::<Ports>(&mut after, id, |port| port.port += 10);
    }
    assert_eq!(
        changed(&differences(&before, &after)),
        [
            (Of::Port, String::from("prt_a"), false),
            (Of::Port, String::from("prt_b"), false),
        ]
    );
    let mut emptied = before.clone();
    for id in ["prt_b", "prt_a"] {
        emptied.delete::<Ports>(&String::from(id));
    }
    assert_eq!(
        changed(&differences(&before, &emptied)),
        [
            (Of::Port, String::from("prt_a"), true),
            (Of::Port, String::from("prt_b"), true),
        ]
    );
}

/// Networks made, changed and removed by one change are told in the order
/// of their ids, whatever order the state holds them in.
#[test]
fn networks_changed_together_are_told_in_the_order_of_their_ids() {
    let mut before = State::default();
    for id in ["net_d", "net_b", "net_c"] {
        assert!(
            before
                .put::<Networks>(virtax_cluster::proto::KeptNetwork {
                    id: String::from(id),
                    ..Default::default()
                })
                .is_ok()
        );
    }
    let mut after = before.clone();
    for id in ["net_d", "net_b"] {
        edit::<Networks>(&mut after, id, |network| {
            network.name = String::from("front")
        });
    }
    after.delete::<Networks>(&String::from("net_c"));
    assert!(
        after
            .put::<Networks>(virtax_cluster::proto::KeptNetwork {
                id: String::from("net_a"),
                ..Default::default()
            })
            .is_ok()
    );
    let told: Vec<String> = differences(&before, &after)
        .into_iter()
        .map(|what| match what {
            What::NetworkCreated(made) => format!("made {}", made.network),
            What::NetworkRemoved(gone) => format!("gone {}", gone.network),
            What::Changed(changed) => format!("changed {}", changed.id),
            other => format!("{other:?}"),
        })
        .collect();
    assert_eq!(
        told,
        ["made net_a", "changed net_b", "changed net_d", "gone net_c"]
    );
}

/// Gateways changed and gone by one change are told in the order of their
/// ids, whatever order the state holds them in.
#[test]
fn gateways_changed_together_are_told_in_the_order_of_their_ids() {
    let gateway = |id: &str| KeptGateway {
        gateway: Some(Gateway {
            id: String::from(id),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut before = State::default();
    for id in ["gtw_c", "gtw_a", "gtw_b"] {
        assert!(before.put::<Gateways>(gateway(id)).is_ok());
    }
    let mut after = before.clone();
    for id in ["gtw_c", "gtw_a"] {
        edit::<Gateways>(&mut after, id, |kept| {
            if let Some(gateway) = kept.gateway.as_mut() {
                gateway.port += 1;
            }
        });
    }
    after.delete::<Gateways>(&String::from("gtw_b"));
    assert_eq!(
        changed(&differences(&before, &after)),
        [
            (Of::Gateway, String::from("gtw_a"), false),
            (Of::Gateway, String::from("gtw_c"), false),
            (Of::Gateway, String::from("gtw_b"), true),
        ]
    );
}

/// What `change` makes of `before`, told twice: from both states walked
/// whole, and from what the change touched alone.
fn said_both_ways(before: &State, change: impl FnOnce(&mut State)) -> (Vec<What>, Vec<What>) {
    let mut before = before.clone();
    drop(before.take_touched());
    let mut after = before.clone();
    change(&mut after);
    let since = virtax_cluster::state::Since::of([std::sync::Arc::new(after.take_touched())]);
    (
        differences(&before, &after),
        differences_since(&before, &after, Some(&since)),
    )
}

#[test]
fn a_change_told_from_what_it_touched_is_told_as_from_both_states_walked() {
    use virtax_cluster::proto::{CalledOff, Doing};
    let before = everything();
    type Change<'a> = Box<dyn FnOnce(&mut State) + 'a>;
    let changes: Vec<Change<'_>> = vec![
        Box::new(|state| disk(state, |disk| disk.ready = true)),
        Box::new(|state| {
            first_member(state, |member| {
                member.membership = virtax_cluster::proto::Membership::Draining as i32;
            });
        }),
        Box::new(|state| {
            for key in state
                .table::<Disks>()
                .in_order()
                .map(|disk| disk.id.clone())
                .collect::<Vec<_>>()
            {
                let _ = state.delete::<Disks>(&key);
            }
        }),
        Box::new(|state| {
            for machine in ["mch_c", "mch_a", "mch_b"] {
                let _ = state.put::<CallsOff>(CallOff::new(
                    String::from(machine),
                    CalledOff {
                        doing: Doing::Move.into(),
                        why: String::from("the other worker is full"),
                        times: 1,
                        at: None,
                    },
                ));
            }
        }),
        Box::new(|state| {
            for node in ["ctl-2", "ctl-0", "ctl-1"] {
                let _ = state
                    .put::<ControlBuilds>(ControlBuild::new(String::from(node), String::from("c")));
            }
        }),
    ];
    for change in changes {
        let (walked, touched) = said_both_ways(&before, change);
        assert!(!walked.is_empty(), "each change says something");
        assert_eq!(touched, walked, "the same events, in the same order");
    }
}

#[test]
fn rows_no_change_touched_are_not_read() {
    let before = everything();
    let mut after = before.clone();
    disk(&mut after, |disk| disk.ready = true);
    drop(after.take_touched());
    let since = virtax_cluster::state::Since::default();
    assert!(
        differences_since(&before, &after, Some(&since)).is_empty(),
        "told by what the changes touched, a row they did not touch is not looked at"
    );
    assert!(!differences(&before, &after).is_empty());
}

#[test]
fn a_kind_taken_in_whole_on_the_way_is_walked_whole() {
    let before = everything();
    let mut after = before.clone();
    disk(&mut after, |disk| disk.ready = true);
    drop(after.take_touched());
    let since = virtax_cluster::state::Since::of([std::sync::Arc::new(
        virtax_cluster::state::Touched::every_kind(),
    )]);
    assert_eq!(
        differences_since(&before, &after, Some(&since)),
        differences(&before, &after)
    );
}
