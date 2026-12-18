use super::*;

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn evpn() -> model::Extern {
    model::Extern {
        kind: Some(model::extern_::Kind::Evpn(model::Evpn {
            vni: 10042,
            import: vec![String::from("65000:1")],
            export: vec![String::from("65000:2")],
        })),
    }
}

/// What applying `change` came to, and the state it left.
fn applied(state: &State, change: proto::Change) -> (String, Vec<u8>) {
    let mut state = state.clone();
    let said = match apply_to(&mut state, change) {
        Outcome::Done(answer) => format!("done {} {:?}", answer.type_name, answer.bytes),
        Outcome::Refused(refusal) => format!("refused {refusal:?}"),
    };
    (said, state.encode())
}

/// Below the rules that know a fabric, a change that says what a network is
/// connected to is applied as a build of the sixth rules applies it: that
/// build does not know the fields, drops them and applies the rest. So every
/// node of a cluster ends with one state whatever its build, and nothing of
/// a fabric is in any row. No such change is ever proposed below them: the
/// control API refuses it first (RulesNotAgreed).
#[test]
fn below_the_rules_that_know_a_fabric_its_fields_are_dropped_as_a_build_of_the_sixth_drops_them() {
    for rules in [5, 6] {
        let mut state = State::from(proto::State {
            rules,
            ..Default::default()
        });
        let plain = proto::CreateNetwork {
            id: String::from("n-1"),
            range: Some(String::from("10.70.4.0/24")),
            ..Default::default()
        };
        let connected = proto::CreateNetwork {
            extern_: Some(evpn()),
            own: Some(String::from("10.64.0.0/10")),
            ..plain.clone()
        };
        let made = applied(&state, change(Change::CreateNetwork(connected.clone())));
        let as_ever = applied(&state, change(Change::CreateNetwork(plain.clone())));
        assert_eq!(made, as_ever, "rules {rules}: made plain, answered as ever");
        for alone in [
            proto::CreateNetwork {
                own: Some(String::from("10.64.0.0/10")),
                ..plain.clone()
            },
            proto::CreateNetwork {
                extern_: Some(evpn()),
                ..plain.clone()
            },
        ] {
            assert_eq!(
                applied(&state, change(Change::CreateNetwork(alone))),
                as_ever,
                "rules {rules}: each of the two alone is dropped too"
            );
        }
        assert!(made.0.starts_with("done"), "rules {rules}: {}", made.0);
        let Outcome::Done(_) = apply_to(&mut state, change(Change::CreateNetwork(connected)))
        else {
            panic!("rules {rules}: made");
        };
        let row = state.table::<Networks>().get(&String::from("n-1")).cloned();
        assert_eq!(
            row.and_then(|row| row.extern_),
            None,
            "rules {rules}: nothing of a fabric in the row"
        );
        let update = proto::UpdateNetwork {
            network: String::from("n-1"),
            described: Some(model::Described {
                name: Some(String::from("front")),
                ..Default::default()
            }),
            extern_: None,
        };
        let reconnected = proto::UpdateNetwork {
            extern_: Some(model::ExternChange {
                kind: Some(model::extern_change::Kind::Evpn(model::EvpnChange {
                    import: Some(model::Targets {
                        targets: vec![String::from("65000:9")],
                    }),
                    export: None,
                })),
            }),
            ..update.clone()
        };
        let updated = applied(&state, change(Change::UpdateNetwork(reconnected)));
        assert_eq!(
            updated,
            applied(&state, change(Change::UpdateNetwork(update))),
            "rules {rules}: the update done without it"
        );
        assert!(
            updated.0.starts_with("done"),
            "rules {rules}: {}",
            updated.0
        );
    }
}
