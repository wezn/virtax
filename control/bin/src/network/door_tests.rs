use super::*;
use crate::api::lagging::Lagging;
use virtax_cluster::proto;
use virtax_cluster::state::State;
use virtax_machine::proto as model;

fn at(rules: u32) -> Lagging {
    Lagging::level(State::from(proto::State {
        rules,
        ..Default::default()
    }))
}

fn evpn(import: &[&str]) -> model::Extern {
    model::Extern {
        kind: Some(model::extern_::Kind::Evpn(model::Evpn {
            vni: 10_042,
            import: import.iter().map(|target| String::from(*target)).collect(),
            export: vec![String::from("65000:2")],
        })),
    }
}

fn retarget(network: &str, kind: Option<model::extern_change::Kind>) -> UpdateRequest {
    UpdateRequest {
        network: String::from(network),
        described: None,
        extern_: Some(model::ExternChange { kind }),
    }
}

fn import(targets: &[&str]) -> Option<model::extern_change::Kind> {
    Some(model::extern_change::Kind::Evpn(model::EvpnChange {
        import: Some(model::Targets {
            targets: targets.iter().map(|target| String::from(*target)).collect(),
        }),
        export: None,
    }))
}

fn not_agreed(status: &Status) -> virtax_control_api::machine::RulesNotAgreed {
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    virtax_program::failure_detail(status, "virtax.control.machine.RulesNotAgreed")
        .expect("the rules not agreed, in its detail")
}

fn names(status: &Status, name: &str) -> bool {
    virtax_program::failure_detail::<model::NoRangeGiven>(status, name).is_some()
}

#[tokio::test]
async fn below_the_seventh_rules_the_door_refuses_a_connected_create_and_update_and_proposes_nothing()
 {
    let door = at(6);
    let controls = [String::from("ctl-0")];
    let refused = connected(
        &door,
        &controls,
        "10.64.0.0/10",
        &Reserved::default(),
        CreateRequest {
            described: None,
            range: Some(String::from("172.16.4.0/24")),
            extern_: Some(evpn(&["65000:1"])),
        },
    )
    .await
    .expect_err("refused");
    assert_eq!(not_agreed(&refused).needs, 7);
    let made: model::Network = door
        .propose(Change::CreateNetwork(CreateNetwork {
            id: String::from("net_own"),
            ..Default::default()
        }))
        .await
        .expect("a network of the cluster's own");
    let before = door.state().encode();
    let refused = updated(
        &door,
        &controls,
        &Reserved::default(),
        retarget(&made.id, import(&["65000:9"])),
    )
    .await
    .expect_err("refused");
    assert_eq!(not_agreed(&refused).needs, 7);
    assert!(
        door.state().encode() == before,
        "nothing proposed: no network made or changed"
    );
    let networks: Vec<String> = door
        .state()
        .table::<virtax_cluster::state::Networks>()
        .in_order()
        .map(|network| network.id.clone())
        .collect();
    assert_eq!(networks, ["net_own"], "no connected network made");
}

#[tokio::test]
async fn from_the_seventh_rules_a_change_of_targets_is_judged_where_it_comes_in_never_as_malformed()
{
    let door = at(7);
    let controls = [String::from("ctl-0")];
    let made = connected(
        &door,
        &controls,
        "10.64.0.0/10",
        &Reserved::default(),
        CreateRequest {
            described: None,
            range: Some(String::from("172.16.4.0/24")),
            extern_: Some(evpn(&["65000:1"])),
        },
    )
    .await
    .expect("connected");
    let before = door.state().encode();
    for (kind, failure) in [
        (import(&[]), "virtax.machine.NoTargets"),
        (import(&["nope"]), "virtax.machine.NotATarget"),
    ] {
        let refused = updated(
            &door,
            &controls,
            &Reserved::default(),
            retarget(&made.id, kind),
        )
        .await
        .expect_err("refused");
        assert!(names(&refused, failure), "{refused:?}");
    }
    assert!(
        door.state().encode() == before,
        "nothing proposed for a wrong form"
    );
    let same: model::Network = updated(
        &door,
        &controls,
        &Reserved::default(),
        retarget(&made.id, None),
    )
    .await
    .expect("a change of no kind gives neither list");
    let Some(model::extern_seen::Kind::Evpn(evpn)) = same.extern_.and_then(|extern_| extern_.kind)
    else {
        panic!("still connected");
    };
    assert_eq!(evpn.import, ["65000:1"], "its targets stay as they were");
}

#[tokio::test]
async fn a_routed_network_or_a_target_the_configuration_reserves_is_refused_at_the_door() {
    let door = at(7);
    let controls = [String::from("ctl-0")];
    let reserved: Reserved =
        toml::from_str("vnis = [10042]\ntargets = [\"65000:18\", \"65000:2\"]")
            .expect("a reserved list");
    let create = |vni: u32, import: &[&str]| CreateRequest {
        described: None,
        range: Some(String::from("172.16.4.0/24")),
        extern_: Some(model::Extern {
            kind: Some(model::extern_::Kind::Evpn(model::Evpn {
                vni,
                import: import.iter().map(|target| String::from(*target)).collect(),
                export: vec![String::from("65000:2")],
            })),
        }),
    };
    let reserved_in = |status: &Status| {
        assert_eq!(status.code(), tonic::Code::PermissionDenied, "{status:?}");
        virtax_program::failure_detail::<model::ReservedInTheFabric>(
            status,
            "virtax.machine.ReservedInTheFabric",
        )
        .expect("its detail")
    };
    let refused = connected(
        &door,
        &controls,
        "10.64.0.0/10",
        &reserved,
        create(10042, &["65000:1"]),
    )
    .await
    .expect_err("refused");
    let detail = reserved_in(&refused);
    assert_eq!(detail.vni, Some(10042));
    assert_eq!(detail.targets, ["65000:2"]);
    let refused = connected(
        &door,
        &controls,
        "10.64.0.0/10",
        &reserved,
        create(10043, &["65000:18", "65000:1", "65000:18"]),
    )
    .await
    .expect_err("refused");
    let detail = reserved_in(&refused);
    assert_eq!(detail.vni, None);
    assert_eq!(
        detail.targets,
        ["65000:18", "65000:2"],
        "each once, in the order named"
    );
    assert!(
        door.state()
            .table::<virtax_cluster::state::Networks>()
            .is_empty(),
        "nothing proposed"
    );
    let refused = connected(
        &door,
        &controls,
        "10.64.0.0/10",
        &reserved,
        create(10043, &["065000:18", "65000:1", "65000:018", "65000:18"]),
    )
    .await
    .expect_err("refused");
    assert_eq!(
        reserved_in(&refused).targets,
        ["065000:18", "65000:2"],
        "one target written three ways is named once, as it was first written"
    );
    let open: Reserved = toml::from_str("targets = [\"65000:18\"]").expect("a reserved list");
    let made = connected(
        &door,
        &controls,
        "10.64.0.0/10",
        &open,
        create(10043, &["65000:1"]),
    )
    .await
    .expect("nothing reserved named");
    let refused = updated(
        &door,
        &controls,
        &open,
        retarget(&made.id, import(&["65000:18"])),
    )
    .await
    .expect_err("refused");
    assert_eq!(reserved_in(&refused).targets, ["65000:18"]);
}
