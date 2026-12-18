//! Networks, ranges, ports, gateways and listeners held as tables: after
//! every change each index agrees with a scan, what the change touched turns
//! a copy of the rows before into the rows after, and a copy taken before
//! is left as it was; and every place where the order of the rows reaches an
//! outcome or the agreed bytes keeps the order the lists had.

use std::collections::BTreeMap;

use super::super::{Outcome, apply_noting};
use super::*;
use crate::state::table::{Field, Has, Index};
use crate::state::{
    GatewayByKey, GatewayByMachine, GatewayByRange, Gateways, Held, Kind, Listeners, Networks,
    PortByMachine, PortByRange, Ports, RangeByHolder, Ranges, Rows, State, Table, Touched,
};
use proto::change::Change;

#[allow(
    deprecated,
    clippy::duplicate_mod,
    reason = "the same_state generator, whole, as the node's own tests take it too"
)]
#[path = "../../../tests/same_state/generator.rs"]
mod generator;

/// Index `I` of `table` as a scan of every row works it out.
fn scanned<K: Kind, I: Index<K>>(table: &Table<K>) -> Vec<(I::Value, Vec<K::Key>)> {
    let mut by: BTreeMap<I::Value, Vec<K::Key>> = BTreeMap::new();
    for row in table.scan(..) {
        for value in I::values(row) {
            by.entry(value).or_default().push(K::key(row));
        }
    }
    for keys in by.values_mut() {
        keys.sort();
        keys.dedup();
    }
    by.into_iter().collect()
}

fn agrees<K: Kind, I: Index<K>>(table: &Table<K>, what: &str)
where
    K::Indexes: Has<K, I>,
{
    assert_eq!(
        table.entries::<I>(),
        scanned::<K, I>(table),
        "{what}: index {} against a scan",
        I::NAME
    );
}

/// A copy of `before`'s rows of `K`, kept by place, with what `touched`
/// says of `K` applied to it and nothing else, is `after`'s rows.
fn follows<K: Held>(before: &State, after: &State, touched: &Touched, what: &str) {
    follows_by_key::<K>(before, after, touched, what)
}

/// The rows of `K` by key: from the fifth rules a table's rows have no
/// place, so what a change touched is followed by key.
fn keyed<K: Held>(state: &State) -> BTreeMap<K::Key, K::Row> {
    state
        .table::<K>()
        .in_order()
        .map(|row| (K::key(row), row.clone()))
        .collect()
}

/// [`follows`] from the fifth rules: a copy of `before`'s rows of `K` by
/// key, with what `touched` says of `K` applied to it, is `after`'s rows.
fn follows_by_key<K: Held>(before: &State, after: &State, touched: &Touched, what: &str) {
    assert_eq!(
        touched.kinds().any(|kind| kind == K::FIELD),
        keyed::<K>(before) != keyed::<K>(after),
        "{what}: {} is listed as touched exactly when its rows changed",
        K::FIELD
    );
    let mut kept = keyed::<K>(before);
    match touched.of::<K>() {
        None => {}
        Some(Rows::Whole) => panic!("{what}: a change never takes {} in whole", K::FIELD),
        Some(Rows::Changed(changed)) => {
            for (key, wrote) in changed {
                match &wrote.after {
                    Some(made) => {
                        kept.insert(key.clone(), made.row.clone());
                    }
                    None => {
                        kept.remove(key);
                    }
                }
            }
        }
    }
    assert_eq!(
        kept,
        keyed::<K>(after),
        "{what}: {} followed by what it touched",
        K::FIELD
    );
}

fn holds(before: &State, after: &State, touched: &Touched, what: &str) {
    agrees::<Ports, PortByMachine>(after.table::<Ports>(), what);
    agrees::<Gateways, GatewayByMachine>(after.table::<Gateways>(), what);
    agrees::<Gateways, GatewayByKey>(after.table::<Gateways>(), what);
    agrees::<Ports, PortByAddress>(after.table::<Ports>(), what);
    agrees::<Gateways, GatewayByAddress>(after.table::<Gateways>(), what);
    agrees::<Ranges, RangeByAddress>(after.table::<Ranges>(), what);
    agrees::<Ranges, RangeByHolder>(after.table::<Ranges>(), what);
    agrees::<Ranges, RangeByUse>(after.table::<Ranges>(), what);
    agrees::<Ports, PortByRange>(after.table::<Ports>(), what);
    agrees::<Gateways, GatewayByRange>(after.table::<Gateways>(), what);
    agrees::<Listeners, ListenerByName>(after.table::<Listeners>(), what);
    agrees::<Listeners, ListenerByAddress>(after.table::<Listeners>(), what);
    follows::<Networks>(before, after, touched, what);
    follows::<Ranges>(before, after, touched, what);
    follows::<Ports>(before, after, touched, what);
    follows::<Gateways>(before, after, touched, what);
    follows::<Listeners>(before, after, touched, what);
}

/// `change` applied to `state` as a node applies it, held to every check.
fn applied(state: &mut State, change: Change) -> Outcome {
    let _ = state.take_touched();
    let before = state.clone();
    let kept = before.encode();
    let noted = apply_noting(
        state,
        proto::Change {
            change: Some(change),
        },
    );
    holds(&before, state, &noted.touched, "the change");
    assert_eq!(
        before.encode(),
        kept,
        "a copy taken before is left as it was"
    );
    noted.outcome
}

fn done<M: prost::Message + Default>(outcome: Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().unwrap(),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn refused(outcome: Outcome) -> Refusal {
    match outcome {
        Outcome::Done(answer) => panic!("done: {answer:?}"),
        Outcome::Refused(refusal) => refusal,
    }
}

#[test]
fn every_change_of_generated_logs_keeps_the_indexes_the_touched_rows_and_the_copies() {
    let mut written: BTreeMap<&'static str, usize> = BTreeMap::new();
    for seed in [1, 4, 6, 7] {
        let start = generator::start(5, seed);
        let mut state = State::decode(&start).expect("a start the harness wrote reads");
        for change in generator::generated(seed, 1_500, 5) {
            let _ = state.take_touched();
            let before = state.clone();
            let kept = before.encode();
            let noted = apply_noting(&mut state, change);
            holds(&before, &state, &noted.touched, &format!("seed {seed}"));
            assert_eq!(
                before.encode(),
                kept,
                "a copy taken before is left as it was"
            );
            for kind in noted.touched.kinds() {
                *written.entry(kind).or_default() += 1;
            }
        }
    }
    for kind in [
        Networks::FIELD,
        Ranges::FIELD,
        Ports::FIELD,
        Gateways::FIELD,
        Listeners::FIELD,
    ] {
        assert!(
            written.get(kind).is_some_and(|times| *times >= 10),
            "the logs write {kind} too seldom: {written:?}"
        );
    }
}

fn hold(node: &str, held: &[(&str, &str, proto::RangeUse)], dns: Option<(&str, &str)>) -> Change {
    Change::HoldAddresses(proto::HoldAddresses {
        node: String::from(node),
        held: held
            .iter()
            .map(|(range, address, r#use)| proto::RangeHeld {
                range: String::from(*range),
                address: String::from(*address),
                r#use: *r#use as i32,
                blocks: vec![format!("{address}/32")],
                only: Vec::new(),
            })
            .collect(),
        dns: dns.map(|(name, address)| proto::Dns {
            name: String::from(name),
            address: String::from(address),
        }),
    })
}

fn network(id: &str, range: Option<&str>) -> Change {
    Change::CreateNetwork(proto::CreateNetwork {
        extern_: None,
        own: None,
        id: String::from(id),
        made: None,
        described: None,
        range: range.map(String::from),
    })
}

fn ids<K: Held>(state: &State) -> Vec<K::Key> {
    state.table::<K>().in_order().map(K::key).collect()
}

#[test]
fn a_network_updated_keeps_its_place_and_one_removed_leaves_the_rest_in_theirs() {
    let mut state = State::default();
    for id in ["n-c", "n-a", "n-b"] {
        done::<model::Network>(applied(&mut state, network(id, None)));
    }
    done::<model::Network>(applied(
        &mut state,
        Change::UpdateNetwork(proto::UpdateNetwork {
            extern_: None,
            network: String::from("n-c"),
            described: Some(model::Described {
                name: Some(String::from("front")),
                ..Default::default()
            }),
        }),
    ));
    assert_eq!(ids::<Networks>(&state), ["n-c", "n-a", "n-b"]);
    done::<proto::Removed>(applied(
        &mut state,
        Change::RemoveNetwork(proto::RemoveNetwork {
            network: String::from("n-a"),
        }),
    ));
    assert_eq!(ids::<Networks>(&state), ["n-c", "n-b"]);
}

fn kept_gateway(id: &str, to: Option<&str>, keys: &[&str]) -> proto::KeptGateway {
    proto::KeptGateway {
        gateway: Some(proto::Gateway {
            id: String::from(id),
            to: to.map(String::from),
            keys: keys
                .iter()
                .map(|key| proto::SshKey {
                    id: String::from(*key),
                    fingerprint: format!("SHA256:{key}"),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }),
        host_key: vec![1],
    }
}

fn port(id: &str, machine: Option<&str>) -> proto::PublicPort {
    proto::PublicPort {
        id: String::from(id),
        to: machine.map(|machine| proto::Target {
            machine: String::from(machine),
            net: String::from("eth0"),
            port: 80,
        }),
        ..Default::default()
    }
}

#[test]
fn a_machine_forgotten_is_let_go_by_exactly_the_ports_and_gateways_that_pointed_at_it() {
    let mut state = State::default();
    for row in [
        port("p-c", Some("m-1")),
        port("p-a", Some("m-2")),
        port("p-b", Some("m-1")),
    ] {
        let Ok(_) = state.put::<Ports>(row);
    }
    for row in [
        kept_gateway("g-b", Some("m-1"), &[]),
        kept_gateway("g-a", Some("m-2"), &[]),
    ] {
        let Ok(_) = state.put::<Gateways>(row);
    }
    let _ = state.take_touched();
    let before = state.clone();
    forget_machine(&mut state, "m-1");
    let touched = state.take_touched();
    holds(&before, &state, &touched, "forgotten");
    let pointing = |state: &State| -> Vec<(String, Option<String>)> {
        state
            .table::<Ports>()
            .in_order()
            .map(|port| {
                (
                    port.id.clone(),
                    port.to.as_ref().map(|to| to.machine.clone()),
                )
            })
            .chain(state.table::<Gateways>().in_order().map(|kept| {
                let gateway = kept.gateway.clone().unwrap_or_default();
                (gateway.id, gateway.to)
            }))
            .collect()
    };
    assert_eq!(
        pointing(&state),
        [
            (String::from("p-c"), None),
            (String::from("p-a"), Some(String::from("m-2"))),
            (String::from("p-b"), None),
            (String::from("g-b"), None),
            (String::from("g-a"), Some(String::from("m-2"))),
        ]
    );
    let written = |kind: &str| touched.kinds().any(|touched| touched == kind);
    assert!(written(Ports::FIELD) && written(Gateways::FIELD));
}

#[test]
fn a_key_a_gateway_lets_in_is_an_id_no_new_thing_takes_and_goes_with_its_revoke() {
    let mut state = State::default();
    let Ok(_) = state.put::<Gateways>(kept_gateway("g-1", None, &["k-1", "k-2"]));
    assert!(fresh(&state, "g-1").is_err(), "the gateway's own id");
    assert!(fresh(&state, "k-2").is_err(), "a key it lets in");
    assert!(fresh(&state, "k-3").is_ok());
    done::<proto::SshKey>(applied(
        &mut state,
        Change::AuthorizeSshKey(proto::AuthorizeSshKey {
            gateway: String::from("g-1"),
            key: Some(proto::NewSshKey {
                id: String::from("k-3"),
                key: String::from("ssh-ed25519 three"),
                fingerprint: String::from("SHA256:k-3"),
                ..Default::default()
            }),
        }),
    ));
    assert!(fresh(&state, "k-3").is_err(), "a key authorized");
    let twice = refused(applied(
        &mut state,
        Change::AuthorizeSshKey(proto::AuthorizeSshKey {
            gateway: String::from("g-1"),
            key: Some(proto::NewSshKey {
                id: String::from("k-4"),
                key: String::from("ssh-ed25519 again"),
                fingerprint: String::from("SHA256:k-1"),
                ..Default::default()
            }),
        }),
    ));
    let detail: proto::KeyTwice = twice.decode().unwrap();
    assert_eq!(detail.key, "k-1");
    done::<proto::Revoked>(applied(
        &mut state,
        Change::RevokeSshKey(proto::RevokeSshKey {
            gateway: String::from("g-1"),
            key: String::from("k-2"),
        }),
    ));
    assert!(fresh(&state, "k-2").is_ok(), "a key revoked");
    let keys: Vec<String> = state
        .table::<Gateways>()
        .get(&String::from("g-1"))
        .map(|kept| {
            kept.gateway
                .iter()
                .flat_map(|gateway| gateway.keys.iter().map(|key| key.id.clone()))
                .collect()
        })
        .unwrap_or_default();
    assert_eq!(keys, ["k-1", "k-3"], "the keys stay in the order they came");
}

#[test]
fn a_port_and_a_gateway_written_in_place_keep_their_places() {
    let mut state = State::default();
    for row in [port("p-b", None), port("p-a", None)] {
        let Ok(_) = state.put::<Ports>(row);
    }
    done::<proto::PublicPort>(applied(
        &mut state,
        Change::AllowPort(proto::AllowPort {
            port: String::from("p-b"),
            from: Some(model::AddressBlocks {
                blocks: vec![String::from("10.0.0.0/8")],
            }),
        }),
    ));
    assert_eq!(ids::<Ports>(&state), ["p-b", "p-a"]);
    for row in [
        kept_gateway("g-b", None, &[]),
        kept_gateway("g-a", None, &[]),
    ] {
        let Ok(_) = state.put::<Gateways>(row);
    }
    done::<proto::Gateway>(applied(
        &mut state,
        Change::AllowGateway(proto::AllowGateway {
            gateway: String::from("g-b"),
            from: Some(model::AddressBlocks {
                blocks: vec![String::from("10.0.0.0/8")],
            }),
        }),
    ));
    assert_eq!(ids::<Gateways>(&state), ["g-b", "g-a"]);
    done::<proto::Removed>(applied(
        &mut state,
        Change::ReleasePort(proto::ReleasePort {
            port: String::from("p-b"),
        }),
    ));
    assert_eq!(ids::<Ports>(&state), ["p-a"]);
}

#[test]
fn a_kept_gateway_without_its_gateway_is_refused_in_words_when_a_state_is_taken_in() {
    let mut whole = prost::Message::encode_to_vec(&proto::State::default());
    prost::encoding::message::encode(8, &proto::KeptGateway::default(), &mut whole);
    let refused = State::decode(&whole).expect_err("a gateway without a key");
    assert_eq!(
        refused.to_string(),
        "the state lists rows no table holds: gateways: a row without a key"
    );
}

#[test]
fn a_copy_of_a_state_shares_its_networks_ranges_ports_gateways_and_listeners() {
    let mut state = State::default();
    for n in 0..200u32 {
        let id = format!("{n:03}");
        let Ok(_) = state.put::<Networks>(crate::proto::KeptNetwork {
            id: format!("n-{id}"),
            ..Default::default()
        });
        let Ok(_) = state.put::<Ports>(port(&format!("p-{id}"), Some(&format!("m-{id}"))));
        let Ok(_) = state.put::<Gateways>(kept_gateway(
            &format!("g-{id}"),
            Some(&format!("m-{id}")),
            &[&format!("k-{id}")],
        ));
        let Ok(_) = state.put::<Listeners>(proto::Listener {
            node: format!("i-{id}"),
            dns: Some(proto::Dns::default()),
        });
        let Ok(_) = state.put::<Ranges>(proto::Range {
            name: format!("r-{id}"),
            ..Default::default()
        });
    }
    let copied = crate::state::tests::allocations::counted(|| {
        let copy = state.clone();
        assert_eq!(copy.table::<Gateways>().len(), 200);
    });
    assert_eq!(copied, 0, "a copy shares every table and index");
}

#[test]
fn the_addresses_of_hosts_ranges_are_said_in_the_order_the_ranges_were_first_held() {
    let mut state = State::default();
    for (node, range, address) in [
        ("node-1", "zz", "198.51.100.9"),
        ("node-2", "aa", "198.51.100.1"),
    ] {
        done::<proto::Noted>(applied(
            &mut state,
            hold(node, &[(range, address, proto::RangeUse::Hosts)], None),
        ));
    }
    let said: Vec<String> = host_addresses(&state)
        .into_iter()
        .map(|address| address.to_string())
        .collect();
    assert_eq!(said, ["198.51.100.9", "198.51.100.1"]);
}

#[test]
fn a_port_pointed_elsewhere_keeps_its_place() {
    let mut state = State::default();
    for row in [port("p-b", Some("m-1")), port("p-a", Some("m-1"))] {
        let Ok(_) = state.put::<Ports>(row);
    }
    done::<proto::PublicPort>(applied(
        &mut state,
        Change::PointPort(proto::PointPort {
            port: String::from("p-b"),
            to: None,
        }),
    ));
    assert_eq!(ids::<Ports>(&state), ["p-b", "p-a"]);
    assert_eq!(
        state
            .table::<Ports>()
            .get(&String::from("p-b"))
            .map(|port| port.to.clone()),
        Some(None)
    );
}

fn named(name: &str) -> Option<model::Described> {
    Some(model::Described {
        name: Some(String::from(name)),
        ..Default::default()
    })
}

fn blocks() -> Option<model::AddressBlocks> {
    Some(model::AddressBlocks {
        blocks: vec![String::from("10.0.0.0/8")],
    })
}

/// A port, a gateway and a network to change, each held with something the
/// changes below set otherwise.
fn to_change() -> State {
    let mut state = State::default();
    let Ok(_) = state.put::<Ports>(port("p-1", Some("m-1")));
    let Ok(_) = state.put::<Gateways>(kept_gateway("g-1", Some("m-1"), &["k-1", "k-2"]));
    let Ok(_) = state.put::<Networks>(crate::proto::KeptNetwork {
        id: String::from("n-1"),
        ..Default::default()
    });
    state
}

fn port_row(state: &State) -> proto::PublicPort {
    state
        .table::<Ports>()
        .get(&String::from("p-1"))
        .cloned()
        .expect("the port")
}

fn gateway_row(state: &State) -> proto::Gateway {
    state
        .table::<Gateways>()
        .get(&String::from("g-1"))
        .and_then(|kept| kept.gateway.clone())
        .expect("the gateway")
}

/// Every write in place of a port, a gateway or a network answers the row
/// as the write left it, with each part the change sets.
#[test]
fn a_write_in_place_answers_the_row_it_wrote() {
    type Check = Box<dyn Fn(&State, Outcome)>;
    let cases: Vec<(&str, Change, Check)> = vec![
        (
            "update_port",
            Change::UpdatePort(proto::UpdatePort {
                port: String::from("p-1"),
                described: named("web"),
            }),
            Box::new(|state, outcome| {
                let answered: proto::PublicPort = done(outcome);
                assert_eq!(answered.name, "web");
                assert_eq!(answered, port_row(state));
            }),
        ),
        (
            "point_port",
            Change::PointPort(proto::PointPort {
                port: String::from("p-1"),
                to: None,
            }),
            Box::new(|state, outcome| {
                let answered: proto::PublicPort = done(outcome);
                assert_eq!(answered.to, None);
                assert_eq!(answered, port_row(state));
            }),
        ),
        (
            "allow_port",
            Change::AllowPort(proto::AllowPort {
                port: String::from("p-1"),
                from: blocks(),
            }),
            Box::new(|state, outcome| {
                let answered: proto::PublicPort = done(outcome);
                assert_eq!(answered.from, ["10.0.0.0/8"]);
                assert_eq!(answered, port_row(state));
            }),
        ),
        (
            "update_gateway",
            Change::UpdateGateway(proto::UpdateGateway {
                gateway: String::from("g-1"),
                described: named("shell"),
            }),
            Box::new(|state, outcome| {
                let answered: proto::Gateway = done(outcome);
                assert_eq!(answered.name, "shell");
                assert_eq!(answered, gateway_row(state));
            }),
        ),
        (
            "point_gateway",
            Change::PointGateway(proto::PointGateway {
                gateway: String::from("g-1"),
                to: None,
            }),
            Box::new(|state, outcome| {
                let answered: proto::Gateway = done(outcome);
                assert_eq!(answered.to, None);
                assert_eq!(answered, gateway_row(state));
            }),
        ),
        (
            "allow_gateway",
            Change::AllowGateway(proto::AllowGateway {
                gateway: String::from("g-1"),
                from: blocks(),
            }),
            Box::new(|state, outcome| {
                let answered: proto::Gateway = done(outcome);
                assert_eq!(answered.from, ["10.0.0.0/8"]);
                assert_eq!(answered, gateway_row(state));
            }),
        ),
        (
            "authorize",
            Change::AuthorizeSshKey(proto::AuthorizeSshKey {
                gateway: String::from("g-1"),
                key: Some(proto::NewSshKey {
                    id: String::from("k-3"),
                    key: String::from("ssh-ed25519 three"),
                    fingerprint: String::from("SHA256:k-3"),
                    users: vec![String::from("root")],
                    ..Default::default()
                }),
            }),
            Box::new(|state, outcome| {
                let answered: proto::SshKey = done(outcome);
                assert_eq!(answered.id, "k-3");
                assert_eq!(answered.users, ["root"]);
                assert_eq!(gateway_row(state).keys.last(), Some(&answered));
            }),
        ),
        (
            "revoke",
            Change::RevokeSshKey(proto::RevokeSshKey {
                gateway: String::from("g-1"),
                key: String::from("k-1"),
            }),
            Box::new(|state, outcome| {
                let answered: proto::Revoked = done(outcome);
                assert_eq!(answered.revoked, "k-1");
                let keys: Vec<String> = gateway_row(state)
                    .keys
                    .iter()
                    .map(|key| key.id.clone())
                    .collect();
                assert_eq!(keys, ["k-2"]);
            }),
        ),
        (
            "update_network",
            Change::UpdateNetwork(proto::UpdateNetwork {
                extern_: None,
                network: String::from("n-1"),
                described: named("front"),
            }),
            Box::new(|state, outcome| {
                let answered: model::Network = done(outcome);
                assert_eq!(answered.name, "front");
                assert_eq!(
                    Some(answered),
                    state
                        .table::<Networks>()
                        .get(&String::from("n-1"))
                        .map(crate::state::answered)
                );
            }),
        ),
    ];
    for (name, change, check) in cases {
        let mut state = to_change();
        let outcome = applied(&mut state, change);
        eprintln!("checking {name}");
        check(&state, outcome);
    }
}

/// A write in place of a port or a gateway that is not there is refused as
/// no such port or no such gateway, naming the id asked for, and writes
/// nothing.
#[test]
fn a_write_in_place_of_a_missing_port_or_gateway_is_refused_as_no_such_one() {
    let cases = [
        (
            Change::UpdatePort(proto::UpdatePort {
                port: String::from("p-9"),
                described: named("web"),
            }),
            no_such_port("p-9"),
        ),
        (
            Change::UpdateGateway(proto::UpdateGateway {
                gateway: String::from("g-9"),
                described: named("shell"),
            }),
            no_such_gateway("g-9"),
        ),
        (
            Change::RevokeSshKey(proto::RevokeSshKey {
                gateway: String::from("g-9"),
                key: String::from("k-1"),
            }),
            no_such_gateway("g-9"),
        ),
    ];
    for (change, refusal) in cases {
        let mut state = to_change();
        let kept = state.encode();
        let said = refused(applied(&mut state, change));
        assert_eq!(said, refusal);
        assert_eq!(state.encode(), kept, "nothing is written");
    }
}

/// The keys of the things of `K` in the order the cluster took them in.
fn taken_ids<K>(state: &State) -> Vec<String>
where
    K: crate::state::Ordered,
    crate::state::taken::Taken<K>: crate::state::taken::Beside<K>,
{
    state.taken_order::<K>().map(K::key).collect()
}

/// From the fifth rules the networks, ports and gateways stand in the order
/// of their keys, and the order they were made in is the number kept beside
/// each: each made after the others last, and one made again after it was
/// taken out last again.
#[test]
fn networks_ports_and_gateways_are_numbered_beside_them_from_the_fifth_rules() {
    let mut state = State::default();
    crate::rules::fifth::raised(&mut state);
    for id in ["n-b", "n-a"] {
        done::<model::Network>(applied(&mut state, network(id, None)));
    }
    for id in ["p-b", "p-a"] {
        let Ok(_) = state.put::<Ports>(port(id, None));
    }
    for id in ["g-b", "g-a"] {
        let Ok(_) = state.put::<Gateways>(kept_gateway(id, None, &[]));
    }
    assert_eq!(ids::<Networks>(&state), ["n-a", "n-b"]);
    assert_eq!(taken_ids::<Networks>(&state), ["n-b", "n-a"]);
    assert_eq!(taken_ids::<Ports>(&state), ["p-b", "p-a"]);
    assert_eq!(taken_ids::<Gateways>(&state), ["g-b", "g-a"]);
    done::<model::Network>(applied(&mut state, network("n-0", None)));
    let Ok(_) = state.put::<Ports>(port("p-0", None));
    let Ok(_) = state.put::<Gateways>(kept_gateway("g-0", None, &[]));
    assert_eq!(taken_ids::<Networks>(&state), ["n-b", "n-a", "n-0"]);
    assert_eq!(taken_ids::<Ports>(&state), ["p-b", "p-a", "p-0"]);
    assert_eq!(taken_ids::<Gateways>(&state), ["g-b", "g-a", "g-0"]);
    state.delete::<Networks>(&String::from("n-b"));
    state.delete::<Ports>(&String::from("p-b"));
    state.delete::<Gateways>(&String::from("g-b"));
    done::<model::Network>(applied(&mut state, network("n-b", None)));
    let Ok(_) = state.put::<Ports>(port("p-b", None));
    let Ok(_) = state.put::<Gateways>(kept_gateway("g-b", None, &[]));
    assert_eq!(taken_ids::<Networks>(&state), ["n-a", "n-0", "n-b"]);
    assert_eq!(taken_ids::<Ports>(&state), ["p-a", "p-0", "p-b"]);
    assert_eq!(taken_ids::<Gateways>(&state), ["g-a", "g-0", "g-b"]);
    let Ok(_) = state.put::<Ports>(port("p-a", Some("m-1")));
    assert_eq!(
        taken_ids::<Ports>(&state),
        ["p-a", "p-0", "p-b"],
        "a port written again keeps its number"
    );
}

/// From the fifth rules a range taken by two networks names the first of
/// them by key, as the spec's raise says, and no longer the one made first.
#[test]
fn a_range_taken_by_two_networks_names_the_first_by_key_from_the_fifth_rules() {
    let mut state = State::default();
    done::<model::Network>(applied(&mut state, network("n-z", Some("10.9.1.0/24"))));
    done::<model::Network>(applied(&mut state, network("n-a", Some("10.9.2.0/24"))));
    crate::rules::fifth::raised(&mut state);
    let taken = refused(applied(&mut state, network("n-m", Some("10.9.0.0/16"))));
    let detail: model::RangeTaken = taken.decode().unwrap();
    assert_eq!(detail.network.as_deref(), Some("n-a"));
}

/// From the fifth rules the addresses of one name server's records follow
/// the nodes' keys, not the order the nodes last held in.
#[test]
fn name_servers_answer_in_the_order_of_the_nodes_keys_from_the_fifth_rules() {
    let mut state = State::default();
    done::<proto::Zone>(applied(
        &mut state,
        Change::CreateZone(proto::CreateZone {
            id: String::from("z-1"),
            domain: String::from("example.com"),
            ..Default::default()
        }),
    ));
    crate::rules::fifth::raised(&mut state);
    for (node, address) in [("node-z", "192.0.2.9"), ("node-a", "192.0.2.1")] {
        done::<proto::Noted>(applied(
            &mut state,
            hold(node, &[], Some(("ns.example.com", address))),
        ));
    }
    let values = |state: &State| -> Vec<String> {
        state
            .table::<crate::state::Zones>()
            .in_order()
            .next()
            .expect("a zone")
            .records
            .iter()
            .filter(|record| record.name == "ns.example.com")
            .flat_map(|record| record.values.clone())
            .collect()
    };
    assert_eq!(ids::<Listeners>(&state), ["node-a", "node-z"]);
    assert_eq!(values(&state), ["192.0.2.1", "192.0.2.9"]);
    done::<proto::Noted>(applied(
        &mut state,
        hold("node-a", &[], Some(("ns.example.com", "192.0.2.1"))),
    ));
    assert_eq!(values(&state), ["192.0.2.1", "192.0.2.9"]);
    done::<proto::Noted>(applied(&mut state, hold("node-a", &[], None)));
    assert_eq!(ids::<Listeners>(&state), ["node-z"]);
    assert_eq!(values(&state), ["192.0.2.9"]);
}
