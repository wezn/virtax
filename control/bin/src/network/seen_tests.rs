use super::*;
use virtax_cluster::proto::{self as cluster, KeptNetwork};
use virtax_cluster::state::{Members, Networks, State};
use virtax_machine::proto as model;

fn connected() -> KeptNetwork {
    KeptNetwork {
        id: String::from("net_a"),
        range: Some(String::from("172.16.4.0/24")),
        extern_: Some(model::Extern {
            kind: Some(model::extern_::Kind::Evpn(model::Evpn {
                vni: 10042,
                import: vec![String::from("65000:1")],
                export: vec![String::from("65000:2")],
            })),
        }),
        ..Default::default()
    }
}

fn worker(name: &str, links: &[bool]) -> cluster::Member {
    cluster::Member {
        node: Some(cluster::Learner {
            kind: Some(cluster::learner::Kind::Worker(cluster::Worker {
                name: String::from(name),
                at: String::from("10.0.0.9"),
            })),
        }),
        endpoint: (!links.is_empty()).then(|| cluster::EndpointSeen {
            r#as: 65001,
            endpoint: String::from("192.0.2.1"),
            links: links
                .iter()
                .enumerate()
                .map(|(at, up)| cluster::LinkSeen {
                    link: format!("eth{at}"),
                    up: *up,
                })
                .collect(),
        }),
        ..Default::default()
    }
}

#[test]
fn a_connected_network_is_read_with_the_leader_s_figures_and_the_sessions_of_the_state() {
    let mut state = State::default();
    let Ok(_) = state.put::<Networks>(connected());
    for member in [
        worker("w-1", &[true, false]),
        worker("w-2", &[true]),
        worker("w-3", &[]),
    ] {
        let Ok(_) = state.put::<Members>(member);
    }
    let said = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000);
    let figures: Figures = [(
        String::from("net_a"),
        virtax_cluster::fabric::Figures {
            learned: 40,
            announced: 7,
            said: Some(said),
        },
    )]
    .into();
    let read = seen(&state, &connected(), &figures);
    let Some(model::extern_seen::Kind::Evpn(evpn)) = read.extern_.and_then(|extern_| extern_.kind)
    else {
        panic!("read as connected");
    };
    assert_eq!(
        (evpn.vni, evpn.import.len(), evpn.export.len()),
        (10042, 1, 1)
    );
    assert_eq!(
        evpn.routes,
        Some(model::Routes {
            learned: 40,
            announced: 7
        })
    );
    assert_eq!(evpn.sessions, Some(model::Sessions { up: 2, of: 3 }));
    assert_eq!(evpn.said, Some(prost_types::Timestamp::from(said)));

    let unheard = seen(&state, &connected(), &Figures::default());
    let Some(model::extern_seen::Kind::Evpn(evpn)) =
        unheard.extern_.and_then(|extern_| extern_.kind)
    else {
        panic!("read as connected");
    };
    assert_eq!(
        evpn.routes,
        Some(model::Routes {
            learned: 0,
            announced: 0
        }),
        "a network no host spoke of yet shows 0 routes"
    );
    assert_eq!(evpn.said, None, "and no time: it was not said");
}

#[test]
fn a_network_of_the_cluster_s_own_is_read_as_the_state_has_it() {
    let state = State::default();
    let own = KeptNetwork {
        id: String::from("net_b"),
        ..Default::default()
    };
    assert_eq!(
        seen(&state, &own, &Figures::default()),
        virtax_cluster::state::answered(&own)
    );
}

#[test]
fn the_sessions_are_counted_on_alive_workers_alone() {
    let mut state = State::default();
    let Ok(_) = state.put::<Networks>(connected());
    let dead = cluster::Member {
        health: cluster::Health::Dead as i32,
        ..worker("w-dead", &[true, true])
    };
    for member in [worker("w-1", &[true, false]), dead] {
        let Ok(_) = state.put::<Members>(member);
    }
    let read = seen(&state, &connected(), &Figures::default());
    let Some(model::extern_seen::Kind::Evpn(evpn)) = read.extern_.and_then(|extern_| extern_.kind)
    else {
        panic!("read as connected");
    };
    assert_eq!(
        evpn.sessions,
        Some(model::Sessions { up: 1, of: 2 }),
        "a dead worker's links are not counted"
    );
}
