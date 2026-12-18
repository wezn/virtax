use super::*;
use virtax_cluster::state::{Networks, State};

#[tokio::test]
async fn networks_are_listed_in_the_order_they_were_made_not_by_id() {
    let mut state = State::default();
    for id in ["net_c", "net_a", "net_b"] {
        let Ok(_) = state.put::<Networks>(virtax_cluster::proto::KeptNetwork {
            id: id.to_owned(),
            ..Default::default()
        });
    }
    let ids: Vec<String> = listed(&state, &ListRequest::default(), async {
        Figures::default()
    })
    .await
    .into_iter()
    .map(|network| network.id)
    .collect();
    assert_eq!(ids, ["net_c", "net_a", "net_b"]);
}

/// A leader that never answers: asking it never ends.
fn never_answers() -> impl Future<Output = Figures> {
    std::future::pending()
}

#[tokio::test]
async fn with_no_connected_network_a_read_answers_at_once_and_the_leader_is_not_asked() {
    let mut state = State::default();
    let Ok(_) = state.put::<Networks>(virtax_cluster::proto::KeptNetwork {
        id: String::from("net_a"),
        ..Default::default()
    });
    let at_once = std::time::Duration::from_secs(1);
    let got = tokio::time::timeout(at_once, got(&state, "net_a", never_answers()))
        .await
        .expect("a get answers without asking the leader");
    assert_eq!(got.map(|network| network.id).ok().as_deref(), Some("net_a"));
    let listed = tokio::time::timeout(
        at_once,
        listed(&state, &ListRequest::default(), never_answers()),
    )
    .await
    .expect("a list answers without asking the leader");
    assert_eq!(listed.len(), 1);
}

#[tokio::test]
async fn a_list_asks_the_leader_only_when_a_matching_network_is_connected() {
    let mut state = State::default();
    let Ok(_) = state.put::<Networks>(virtax_cluster::proto::KeptNetwork {
        id: String::from("net_own"),
        name: String::from("own"),
        ..Default::default()
    });
    let Ok(_) = state.put::<Networks>(virtax_cluster::proto::KeptNetwork {
        id: String::from("net_connected"),
        extern_: Some(virtax_machine::proto::Extern {
            kind: Some(virtax_machine::proto::extern_::Kind::Evpn(
                virtax_machine::proto::Evpn {
                    vni: 10_042,
                    import: vec![String::from("65000:1")],
                    export: vec![String::from("65000:2")],
                },
            )),
        }),
        ..Default::default()
    });
    let own = ListRequest {
        matching: Some(virtax_machine::proto::Matching {
            name: Some(String::from("own")),
            ..Default::default()
        }),
    };
    let answered = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        listed(&state, &own, never_answers()),
    )
    .await
    .expect("no matching network is connected: the leader is not asked");
    assert_eq!(answered.len(), 1);
    let asked = std::sync::atomic::AtomicBool::new(false);
    let all = listed(&state, &ListRequest::default(), async {
        asked.store(true, std::sync::atomic::Ordering::Relaxed);
        Figures::default()
    })
    .await;
    assert_eq!(all.len(), 2);
    assert!(
        asked.load(std::sync::atomic::Ordering::Relaxed),
        "a connected network among those listed asks the leader"
    );
}
