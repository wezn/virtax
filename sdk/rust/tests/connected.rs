#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use std::time::{Duration, UNIX_EPOCH};

use fake::Fake;
use virtax::{Conflict, Error, Evpn, EvpnChange, Extern, ExternChange, ExternSeen};
use virtax_client::api::network as api;
use virtax_machine::proto as model;

fn evpn(network: &virtax::Network) -> &virtax::EvpnSeen {
    match network.r#extern.as_ref().expect("a connected network") {
        ExternSeen::Evpn(evpn) => evpn,
        other => panic!("not evpn: {other:?}"),
    }
}

#[tokio::test]
async fn a_connected_network_is_made_with_its_fabric_and_read_back_with_what_the_hosts_said() {
    let (fake, client) = Fake::start().await;
    let made = client
        .networks()
        .create()
        .name("fabric")
        .range("10.200.0.0/24")
        .r#extern(Extern::Evpn(Evpn {
            vni: 10042,
            import: vec!["65000:10042".into(), "65000:1".into()],
            export: vec!["65000:10042".into()],
        }))
        .await
        .unwrap();
    let asked: Vec<api::CreateRequest> = fake.asked("Network.Create");
    assert_eq!(
        asked[0].extern_,
        Some(model::Extern {
            kind: Some(model::extern_::Kind::Evpn(model::Evpn {
                vni: 10042,
                import: vec!["65000:10042".into(), "65000:1".into()],
                export: vec!["65000:10042".into()],
            })),
        })
    );
    assert_eq!(asked[0].range.as_deref(), Some("10.200.0.0/24"));
    let seen = evpn(&made);
    assert_eq!(
        (seen.vni, seen.import.len(), seen.export.len()),
        (10042, 2, 1)
    );
    assert_eq!((seen.routes.learned, seen.routes.announced), (0, 0));
    assert_eq!((seen.sessions.up, seen.sessions.of), (0, 0));
    assert_eq!(seen.said, None, "no host has said anything yet");

    // What the hosts said, as control answers it once they have.
    let said = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    {
        let mut networks = fake::lock(&fake.state.networks);
        let kept = networks.get_mut("net_1").unwrap();
        let Some(model::ExternSeen {
            kind: Some(model::extern_seen::Kind::Evpn(evpn)),
        }) = kept.extern_.as_mut()
        else {
            panic!("kept connected");
        };
        evpn.routes = Some(model::Routes {
            learned: 12,
            announced: 3,
        });
        evpn.sessions = Some(model::Sessions { up: 3, of: 4 });
        evpn.said = Some(prost_types::Timestamp {
            seconds: 1_800_000_000,
            nanos: 0,
        });
    }
    let got = client.network("net_1").get().await.unwrap();
    let seen = evpn(&got);
    assert_eq!((seen.routes.learned, seen.routes.announced), (12, 3));
    assert_eq!((seen.sessions.up, seen.sessions.of), (3, 4));
    assert_eq!(seen.said, Some(said));

    let changed = client
        .network("net_1")
        .update()
        .r#extern(ExternChange::Evpn(EvpnChange {
            import: Some(vec!["65000:7".into()]),
            export: None,
        }))
        .await
        .unwrap();
    let asked: Vec<api::UpdateRequest> = fake.asked("Network.Update");
    assert_eq!(
        asked[0].extern_,
        Some(model::ExternChange {
            kind: Some(model::extern_change::Kind::Evpn(model::EvpnChange {
                import: Some(model::Targets {
                    targets: vec!["65000:7".into()],
                }),
                export: None,
            })),
        }),
        "the list not given is left out, so that it stays"
    );
    let seen = evpn(&changed);
    assert_eq!(seen.import, ["65000:7"]);
    assert_eq!(seen.export, ["65000:10042"]);
}

#[tokio::test]
async fn a_network_of_the_clusters_own_has_no_extern_and_its_targets_cannot_be_changed() {
    let (_fake, client) = Fake::start().await;
    let own = client.networks().create().await.unwrap();
    assert_eq!(own.r#extern, None);
    let refused = client
        .network("net_9")
        .update()
        .r#extern(ExternChange::Evpn(EvpnChange {
            import: None,
            export: Some(vec!["65000:1".into()]),
        }))
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, Error::Conflict(Conflict::NotConnected { network }) if network.as_str() == "net_9"),
        "{refused:?}"
    );
}

#[cfg(feature = "serde")]
#[tokio::test]
async fn a_connected_network_is_json_under_the_specs_names() {
    let (_fake, client) = Fake::start().await;
    let made = client
        .networks()
        .create()
        .range("10.200.0.0/24")
        .r#extern(Extern::Evpn(Evpn {
            vni: 10042,
            import: vec!["65000:10042".into()],
            export: vec!["65000:10042".into()],
        }))
        .await
        .unwrap();
    let json = serde_json::to_value(&made).unwrap();
    assert_eq!(
        json["extern"],
        serde_json::json!({
            "kind": "evpn",
            "evpn": {
                "vni": 10042,
                "import": ["65000:10042"],
                "export": ["65000:10042"],
                "routes": { "learned": 0, "announced": 0 },
                "sessions": { "up": 0, "of": 0 }
            }
        })
    );
    let own = client.networks().create().await.unwrap();
    assert!(serde_json::to_value(&own).unwrap().get("extern").is_none());
}

/// What a newer cluster sends of a network connected by a kind this build does not know: the extern is there, its
/// oneof member at a field number the build has none for, so it decodes to no kind.
pub fn unknown_kind() -> model::ExternSeen {
    use prost::Message;
    // Field 99, length-delimited, holding a message whose field 1 is 1.
    model::ExternSeen::decode(&[0x9a, 0x06, 0x02, 0x08, 0x01][..])
        .expect("an extern of a newer kind")
}

#[tokio::test]
async fn a_network_connected_by_a_kind_this_build_does_not_know_reads_as_unknown_not_as_unconnected()
 {
    let (fake, client) = Fake::start().await;
    let newer = unknown_kind();
    assert_eq!(newer.kind, None, "the build reads no kind it knows");
    fake::lock(&fake.state.networks).insert(
        "net_n".into(),
        model::Network {
            id: "net_n".into(),
            range: Some("10.200.0.0/24".into()),
            extern_: Some(newer),
            ..Default::default()
        },
    );
    let read = client.networks().get("net_n").await.unwrap();
    assert_eq!(read.r#extern, Some(ExternSeen::Unknown));
    #[cfg(feature = "serde")]
    assert_eq!(
        serde_json::to_value(&read).unwrap()["extern"],
        serde_json::json!({ "kind": "unknown" })
    );
}
