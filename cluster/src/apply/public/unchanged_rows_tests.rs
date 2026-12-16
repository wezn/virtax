use super::*;
use crate::state::State;
use crate::state::table::cost_of;

// The passes as they were before each looked at a row before writing it:
// every zone and every host handed to an update.
fn every_zone(state: &mut State, mut rewrite: impl FnMut(&mut proto::Zone)) {
    let ids: Vec<String> = state
        .table::<Zones>()
        .in_order()
        .map(|zone| zone.id.clone())
        .collect();
    for id in ids {
        change_zone(state, &id, &mut rewrite);
    }
}

fn name_servers_every_zone(state: &mut State, before: &[proto::Listener]) {
    let names = listener_names(state);
    for old in before.iter().filter_map(|listener| listener.dns.as_ref()) {
        let name = dns_name(&old.name);
        every_zone(state, |zone| {
            zone.records
                .retain(|record| !listener_record(record, &name) || record.by() != By::Cluster);
        });
    }
    for name in &names {
        let addresses: Vec<IpAddr> = state
            .table::<crate::state::Listeners>()
            .in_order()
            .filter_map(|listener| listener.dns.as_ref())
            .filter(|dns| dns_name(&dns.name) == *name)
            .filter_map(|dns| dns.address.parse().ok())
            .collect();
        let Some(zone) = zone_of(state, name).map(|zone| zone.id.clone()) else {
            continue;
        };
        if addresses.is_empty() {
            continue;
        }
        change_zone(state, &zone, |zone| {
            zone.records.retain(|record| !listener_record(record, name));
            zone.records.extend(address_records(name, &addresses));
        });
    }
    every_zone(state, |zone| zone.name_servers.clone_from(&names));
}

fn own_names_every_zone(state: &mut State, before: &[proto::OwnName]) {
    let addresses = host_addresses(state);
    for old in before {
        every_zone(state, |zone| {
            zone.records.retain(|record| {
                record.name != old.hostname
                    || record.by() != By::Cluster
                    || !matches!(
                        record.kind(),
                        proto::RecordKind::A | proto::RecordKind::Aaaa
                    )
            });
        });
    }
    let names: Vec<String> = state
        .table::<crate::state::OwnNames>()
        .in_order()
        .map(|own| own.hostname.clone())
        .collect();
    for name in names {
        let Some(zone) = zone_of(state, &name).map(|zone| zone.id.clone()) else {
            continue;
        };
        let records = address_records(&name, &addresses);
        change_zone(state, &zone, |zone| {
            zone.records.retain(|record| {
                record.name != name || !records.iter().any(|ours| ours.kind == record.kind)
            });
            zone.records.extend(records);
        });
    }
}

fn unprove_every_zone(state: &mut State, certificate: &str, hostnames: &[String]) {
    let proving: Vec<String> = state
        .table::<crate::state::Challenges>()
        .in_order()
        .filter(|challenge| challenge.certificate == certificate)
        .map(|challenge| challenge.token.clone())
        .collect();
    for token in &proving {
        state.delete::<crate::state::Challenges>(token);
    }
    let names: Vec<String> = hostnames.iter().map(|name| proof_name(name)).collect();
    every_zone(state, |zone| {
        zone.records.retain(|record| {
            !(names.contains(&record.name)
                && record.kind() == proto::RecordKind::Txt
                && record.by() == By::Cluster)
        });
    });
}

fn settle_every_host(state: &mut State) {
    let issued: HashSet<String> = certificates(state)
        .filter(|certificate| certificate.state() == proto::certificate::State::Issued)
        .map(|certificate| certificate.id.clone())
        .collect();
    let handed: HashSet<String> = state
        .table::<Zones>()
        .in_order()
        .filter(|zone| zone.delegated)
        .map(|zone| zone.id.clone())
        .collect();
    let ids: Vec<String> = state
        .table::<Hosts>()
        .in_order()
        .map(|host| host.id.clone())
        .collect();
    for id in ids {
        change_host(state, &id, |host| {
            if let Some(proto::host::Dns::Cluster(by)) = &host.dns {
                host.resolves = handed.contains(&by.zone);
            }
            let shown = host.mode() == proto::Mode::Pass
                || host
                    .certificate
                    .as_ref()
                    .is_some_and(|certificate| issued.contains(certificate));
            host.ready = host.resolves && shown;
        });
    }
}

struct Rolls(u64);

impl Rolls {
    fn roll(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % below
    }

    fn pick<'a>(&mut self, from: &[&'a str]) -> &'a str {
        from[usize::try_from(self.roll(from.len() as u64)).expect("small")]
    }

    fn yes(&mut self) -> bool {
        self.roll(2) == 0
    }
}

const NAMES: [&str; 6] = [
    "ns1.a.test",
    "api.a.test",
    "_acme-challenge.h1.a.test",
    "h1.a.test",
    "ns1.b.test",
    "api.b.test",
];

const ADDRESSES: [&str; 3] = ["203.0.113.1", "198.51.100.1", "2001:db8::1"];

fn rolled_record(dice: &mut Rolls) -> proto::DnsRecord {
    let kinds = [
        proto::RecordKind::A,
        proto::RecordKind::Aaaa,
        proto::RecordKind::Txt,
    ];
    let kind = kinds[usize::try_from(dice.roll(3)).expect("small")];
    let by = if dice.yes() { By::Cluster } else { By::Caller };
    let address = dice.pick(&ADDRESSES);
    proto::DnsRecord {
        name: String::from(dice.pick(&NAMES)),
        kind: kind as i32,
        values: vec![String::from(address)],
        ttl: if dice.yes() { HOST_RECORD_TTL } else { 60 },
        by: by as i32,
    }
}

fn listener(name: &str, address: &str) -> proto::Listener {
    proto::Listener {
        node: String::from("n"),
        dns: Some(proto::Dns {
            address: String::from(address),
            name: String::from(name),
        }),
    }
}

/// A state with zones of records of any names, kinds and makers in any
/// order (some already as a refresh leaves them), each zone with the
/// listeners' names as its name servers (as every change that alters them
/// or makes a zone leaves it), listeners and own names, and hosts in any
/// state of settling.
fn rolled(dice: &mut Rolls) -> State {
    let held = |address: &str| proto::range::Held {
        address: String::from(address),
        ..Default::default()
    };
    let listeners: Vec<proto::Listener> = (0..dice.roll(3))
        .map(|_| {
            listener(
                dice.pick(&["ns1.a.test", "ns1.b.test"]),
                dice.pick(&ADDRESSES),
            )
        })
        .collect();
    let own_names: Vec<proto::OwnName> = (0..dice.roll(3))
        .map(|_| proto::OwnName {
            hostname: String::from(dice.pick(&["api.a.test", "api.b.test"])),
            ..Default::default()
        })
        .collect();
    let mut state = {
        let mut state = State::from(proto::State {
            rules: 5,
            ..Default::default()
        });
        let Ok(_) = state.put::<crate::state::Ranges>(proto::Range {
            name: String::from("r"),
            r#use: proto::RangeUse::Hosts as i32,
            blocks: vec![String::from("203.0.113.0/28")],
            held: vec![held("203.0.113.1")],
            ..Default::default()
        });
        for row in listeners {
            let Ok(_) = state.put::<crate::state::Listeners>(row);
        }
        for row in own_names {
            let Ok(_) = state.put::<crate::state::OwnNames>(row);
        }
        state
    };
    if dice.yes() {
        refresh_hosts(&mut state);
        refresh_name_servers(&mut state, &[], None);
    }
    for zone in ["a", "b"] {
        let mut records: Vec<proto::DnsRecord> =
            (0..dice.roll(8)).map(|_| rolled_record(dice)).collect();
        in_key_order(&mut records);
        let name_servers = listener_names(&state);
        assert!(
            state
                .put::<Zones>(proto::Zone {
                    id: format!("z-{zone}"),
                    domain: format!("{zone}.test"),
                    delegated: dice.yes(),
                    name_servers,
                    records,
                    ..Default::default()
                })
                .is_ok()
        );
    }
    if dice.yes() {
        refresh_hosts(&mut state);
        refresh_name_servers(&mut state, &[], None);
    }
    for at in 0..dice.roll(4) {
        let id = format!("c-{at}");
        let issued = if dice.yes() {
            proto::certificate::State::Issued
        } else {
            proto::certificate::State::Pending
        };
        assert!(
            state
                .put::<Certificates>(proto::KeptCertificate {
                    certificate: Some(proto::Certificate {
                        id,
                        state: issued as i32,
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .is_ok()
        );
    }
    for at in 0..dice.roll(8) {
        let zone = dice.pick(&["z-a", "z-b", "z-c"]);
        let dns = match dice.roll(3) {
            0 => Some(Dns::Cluster(proto::host::ByCluster {
                zone: String::from(zone),
            })),
            1 => Some(Dns::Owner(proto::host::ByOwner::default())),
            _ => None,
        };
        let mode = if dice.yes() {
            proto::Mode::Pass
        } else {
            proto::Mode::Http
        };
        let certificate = dice
            .yes()
            .then(|| String::from(dice.pick(&["c-0", "c-1", "c-2", "c-9"])));
        state
            .put::<Hosts>(proto::Host {
                id: format!("h-{at}"),
                hostname: format!("h{at}.a.test"),
                mode: mode as i32,
                certificate,
                dns,
                resolves: dice.yes(),
                ready: dice.yes(),
                ..Default::default()
            })
            .expect("a fresh hostname");
    }
    drop(state.take_touched());
    state
}

fn rolled_listeners(dice: &mut Rolls) -> Vec<proto::Listener> {
    (0..dice.roll(3))
        .map(|_| listener(dice.pick(&NAMES), dice.pick(&ADDRESSES)))
        .collect()
}

/// Asserts that `pass` and `every` leave the same bytes and touch the same
/// rows of the same kinds, from many rolled states.
fn alike(
    name: &str,
    mut pass: impl FnMut(&mut State, &mut Rolls),
    mut every: impl FnMut(&mut State, &mut Rolls),
) {
    let mut dice = Rolls(0x9e37_79b9_7f4a_7c15);
    for round in 0..500 {
        let mut looked = rolled(&mut dice);
        let mut written = looked.clone();
        let seed = dice.roll(u64::MAX - 1) + 1;
        pass(&mut looked, &mut Rolls(seed));
        every(&mut written, &mut Rolls(seed));
        assert!(
            looked.encode() == written.encode(),
            "{name}, round {round}: the same bytes"
        );
        let (looked, written) = (looked.take_touched(), written.take_touched());
        assert_eq!(
            looked.kinds().collect::<Vec<_>>(),
            written.kinds().collect::<Vec<_>>(),
            "{name}, round {round}: the same kinds touched"
        );
        assert_eq!(
            looked.of::<Zones>(),
            written.of::<Zones>(),
            "{name}, round {round}: zones"
        );
        assert_eq!(
            looked.of::<Hosts>(),
            written.of::<Hosts>(),
            "{name}, round {round}: hosts"
        );
    }
}

/// Each pass that now looks at a row before it writes it leaves the bytes
/// and the touched rows that handing every row to an update left.
#[test]
fn each_pass_that_looks_first_leaves_what_updating_every_row_left() {
    alike(
        "settle_hosts",
        |state, _| settle_all_hosts(state),
        |state, _| settle_every_host(state),
    );
    alike(
        "refresh_name_servers",
        |state, dice| refresh_name_servers(state, &rolled_listeners(dice), None),
        |state, dice| name_servers_every_zone(state, &rolled_listeners(dice)),
    );
    let before = |dice: &mut Rolls| -> Vec<proto::OwnName> {
        (0..dice.roll(3))
            .map(|_| proto::OwnName {
                hostname: String::from(dice.pick(&NAMES)),
                ..Default::default()
            })
            .collect()
    };
    alike(
        "refresh_own_names",
        |state, dice| refresh_own_names(state, &before(dice)),
        |state, dice| own_names_every_zone(state, &before(dice)),
    );
    let hostnames = |dice: &mut Rolls| -> Vec<String> {
        (0..dice.roll(3))
            .map(|_| String::from(dice.pick(&["h1.a.test", "api.a.test", "ns1.b.test"])))
            .collect()
    };
    alike(
        "unprove",
        |state, dice| unprove(state, "c-0", &hostnames(dice)),
        |state, dice| unprove_every_zone(state, "c-0", &hostnames(dice)),
    );
}

/// `zones` zones of 100 records each and a host in each but the first (which
/// holds the own name), settled and refreshed, so that no pass has anything
/// left to change.
fn settled(zones: usize) -> State {
    let mut state = {
        let mut state = State::from(proto::State {
            rules: 5,
            ..Default::default()
        });
        let Ok(_) = state.put::<crate::state::Ranges>(proto::Range {
            name: String::from("r"),
            r#use: proto::RangeUse::Hosts as i32,
            blocks: vec![String::from("203.0.113.0/28")],
            held: vec![proto::range::Held {
                address: String::from("203.0.113.1"),
                ..Default::default()
            }],
            ..Default::default()
        });
        let Ok(_) = state.put::<crate::state::Listeners>(listener("ns1.z1.test", "198.51.100.1"));
        let Ok(_) = state.put::<crate::state::OwnNames>(proto::OwnName {
            hostname: String::from("api.z0.test"),
            ..Default::default()
        });
        state
    };
    for at in 0..zones {
        let records = (0..100)
            .map(|record| proto::DnsRecord {
                name: format!("r{record}.z{at}.test"),
                kind: proto::RecordKind::Txt as i32,
                values: vec![String::from("v")],
                ttl: 60,
                by: By::Caller as i32,
            })
            .collect();
        assert!(
            state
                .put::<Zones>(proto::Zone {
                    id: format!("z-{at}"),
                    domain: format!("z{at}.test"),
                    delegated: true,
                    records,
                    ..Default::default()
                })
                .is_ok()
        );
        if at == 0 {
            continue;
        }
        state
            .put::<Hosts>(proto::Host {
                id: format!("h-{at}"),
                hostname: format!("h.z{at}.test"),
                mode: proto::Mode::Pass as i32,
                dns: Some(Dns::Cluster(proto::host::ByCluster {
                    zone: format!("z-{at}"),
                })),
                ..Default::default()
            })
            .expect("a fresh hostname");
    }
    refresh_hosts(&mut state);
    refresh_name_servers(&mut state, &[], None);
    settle_hosts(&mut state);
    drop(state.take_touched());
    state
}

/// A pass with nothing to change reads and writes no row more for a
/// hundred zones and hosts than for two: it walks, reads by key only the
/// zone of each name it puts records in, with that name's listeners or the
/// ranges that hold addresses for hosts, and writes nothing.
#[test]
fn a_pass_with_nothing_to_change_costs_the_same_for_any_number_of_rows() {
    let gone = [listener("ns9.z0.test", "198.51.100.9")];
    let old = [proto::OwnName {
        hostname: String::from("old.z0.test"),
        ..Default::default()
    }];
    let hostnames = [String::from("h.z1.test")];
    type Pass = fn(&mut State, &[proto::Listener], &[proto::OwnName], &[String]);
    let passes: [(&str, Pass, u64, (u64, u64)); 4] = [
        (
            "settle_hosts",
            |state, _, _, _| settle_hosts(state),
            0,
            (0, 0),
        ),
        (
            "refresh_name_servers",
            |state, gone, _, _| refresh_name_servers(state, gone, None),
            2,
            (5, 201),
        ),
        (
            "refresh_own_names",
            |state, _, old, _| refresh_own_names(state, old),
            2,
            (3, 101),
        ),
        (
            "unprove",
            |state, _, _, hostnames| unprove(state, "c-9", hostnames),
            0,
            (2, 100),
        ),
    ];
    for (name, pass, looked_up, walked) in passes {
        let cost = |zones| {
            let mut state = settled(zones);
            let before = state.encode();
            let cost = cost_of(|| pass(&mut state, &gone, &old, &hostnames));
            assert!(state.encode() == before, "{name}: nothing changed");
            cost
        };
        let (few, many) = (cost(2), cost(100));
        assert_eq!(
            (few.walked, many.walked),
            walked,
            "{name}: the rows its walks go past, for 2 and for 100 zones and hosts: they grow with the zones, \
             and are held here only so that they grow no further"
        );
        let but_walked = |cost: crate::state::Cost| crate::state::Cost { walked: 0, ..cost };
        assert_eq!(but_walked(few), but_walked(many), "{name}");
        assert_eq!(many.written, 0, "{name}");
        assert_eq!(
            many.read, looked_up,
            "{name}: only the zones and listeners looked up by name"
        );
    }
}

/// From the fifth rules settling looks only at the hosts of what the
/// change touched (here a zone's records rewritten), and neither writes
/// nor hands to an update any of them whose resolves and ready still stand.
#[test]
fn from_the_fifth_rules_settling_writes_no_host_that_stands() {
    let mut state = settled(3);
    state.set_rules(5);
    let _ = state.update::<Zones, _>(&String::from("z-1"), |zone| zone.records.pop());
    let before = state.encode();
    let cost = cost_of(|| settle_hosts(&mut state));
    assert!(state.encode() == before, "nothing changed");
    assert_eq!(cost.written, 0, "the host of the zone touched still stands");
    assert_eq!(cost.handed, 0, "so it is not handed to an update either");
}
