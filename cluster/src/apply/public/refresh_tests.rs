use super::*;
use crate::state::State;
use crate::state::table::cost_of;

/// The refresh as it was before a zone was written once: host by host, in
/// the hosts' order.
fn refresh_host_by_host(state: &mut State) {
    refresh_own_names(state, &[]);
    let addresses = host_addresses(state);
    let hosts: Vec<(String, Option<String>)> = state
        .table::<Hosts>()
        .in_order()
        .map(|host| {
            let zone = match &host.dns {
                Some(Dns::Cluster(by)) => Some(by.zone.clone()),
                _ => None,
            };
            (host.hostname.clone(), zone)
        })
        .collect();
    for (hostname, zone) in hosts {
        match zone {
            Some(zone) => {
                change_zone(state, &zone, |zone| {
                    zone.records
                        .retain(|record| record.name != hostname || record.by() != By::Cluster);
                    zone.records.extend(address_records(&hostname, &addresses));
                });
            }
            None => {
                if let Some(id) = state
                    .table::<Hosts>()
                    .named(&hostname)
                    .map(|host| host.id.clone())
                {
                    change_host(state, &id, |host| {
                        host.dns = Some(Dns::Owner(proto::host::ByOwner {
                            addresses: addresses.iter().map(ToString::to_string).collect(),
                        }));
                    });
                }
            }
        }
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
}

fn record(name: &str, kind: proto::RecordKind, by: By, value: &str) -> proto::DnsRecord {
    proto::DnsRecord {
        name: String::from(name),
        kind: kind as i32,
        values: vec![String::from(value)],
        ttl: 60,
        by: by as i32,
    }
}

const KINDS: [proto::RecordKind; 3] = [
    proto::RecordKind::A,
    proto::RecordKind::Aaaa,
    proto::RecordKind::Txt,
];

/// A state of `hosts` hosts spread over three zones (one of them missing),
/// owners and none, with zones whose records of the cluster and of callers
/// lie in any order, some named for hosts, some for other names.
fn rolled(dice: &mut Rolls, hosts: u64) -> State {
    let held = |address: &str| proto::range::Held {
        address: String::from(address),
        ..Default::default()
    };
    let mut state = {
        let mut state = State::from(proto::State {
            ..Default::default()
        });
        let Ok(_) = state.put::<crate::state::Ranges>(proto::Range {
            name: String::from("r"),
            r#use: proto::RangeUse::Hosts as i32,
            blocks: vec![
                String::from("203.0.113.0/28"),
                String::from("2001:db8::/120"),
            ],
            held: vec![held("203.0.113.1"), held("2001:db8::1")],
            ..Default::default()
        });
        let Ok(_) = state.put::<crate::state::OwnNames>(proto::OwnName {
            hostname: String::from("api.a.test"),
            ..Default::default()
        });
        state
    };
    let zones = ["a", "b", "c"];
    for zone in zones.iter().take(2) {
        let mut records = Vec::new();
        for _ in 0..dice.roll(12) {
            let name = format!("h{}.{zone}.test", dice.roll(hosts + 3));
            let by = if dice.roll(2) == 0 {
                By::Cluster
            } else {
                By::Caller
            };
            let kind = KINDS[usize::try_from(dice.roll(3)).expect("small")];
            records.push(record(&name, kind, by, "198.51.100.9"));
        }
        assert!(
            state
                .put::<Zones>(proto::Zone {
                    id: format!("z-{zone}"),
                    domain: format!("{zone}.test"),
                    records,
                    ..Default::default()
                })
                .is_ok()
        );
    }
    for at in 0..hosts {
        let zone = zones[usize::try_from(dice.roll(3)).expect("small")];
        let dns = match dice.roll(3) {
            0 => Some(Dns::Cluster(proto::host::ByCluster {
                zone: format!("z-{zone}"),
            })),
            1 => Some(Dns::Owner(proto::host::ByOwner {
                addresses: vec![String::from("192.0.2.1")],
            })),
            _ => None,
        };
        state
            .put::<Hosts>(proto::Host {
                id: format!("host-{}", dice.roll(1_000_000)),
                hostname: format!("h{at}.{zone}.test"),
                dns,
                ..Default::default()
            })
            .expect("a fresh hostname");
    }
    state
}

/// The refresh writes every zone and host to the very bytes that writing
/// them host by host leaves, whatever order the zones' records lie in.
#[test]
fn a_refresh_leaves_the_bytes_a_refresh_host_by_host_leaves() {
    let mut dice = Rolls(0x2545_f491_4f6c_dd1d);
    for round in 0..300 {
        let hosts = dice.roll(12);
        let mut once = rolled(&mut dice, hosts);
        let mut host_by_host = once.clone();
        refresh_hosts(&mut once);
        refresh_host_by_host(&mut host_by_host);
        assert!(
            once.encode() == host_by_host.encode(),
            "round {round}: the same bytes"
        );
    }
}

fn hosts_in_one_zone(hosts: u64) -> State {
    let mut state = {
        let mut state = State::from(proto::State {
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
        state
    };
    assert!(
        state
            .put::<Zones>(proto::Zone {
                id: String::from("z-1"),
                domain: String::from("example.test"),
                ..Default::default()
            })
            .is_ok()
    );
    for at in 0..hosts {
        state
            .put::<Hosts>(proto::Host {
                id: format!("h-{at}"),
                hostname: format!("h{at}.example.test"),
                dns: Some(Dns::Cluster(proto::host::ByCluster {
                    zone: String::from("z-1"),
                })),
                ..Default::default()
            })
            .expect("a fresh hostname");
    }
    refresh_hosts(&mut state);
    state
}

/// A zone is written once however many hosts it holds: a refresh of a
/// thousand hosts in one zone writes what a refresh of ten does. It reads
/// the ranges that hold addresses for hosts and the zone, and walks the
/// hosts and the own names.
#[test]
fn a_refresh_writes_a_zone_once_however_many_hosts_it_holds() {
    let cost = |hosts| {
        let mut state = hosts_in_one_zone(hosts);
        cost_of(|| refresh_hosts(&mut state))
    };
    let (few, many) = (cost(10), cost(1_000));
    assert_eq!(
        (few.walked, many.walked),
        (10, 1_000),
        "the walk of the hosts goes past every host: it grows with them, and is held here only so that it grows no further"
    );
    let but_walked = |cost: crate::state::Cost| crate::state::Cost { walked: 0, ..cost };
    assert_eq!(but_walked(few), but_walked(many));
    assert!(many.fits(2, 2), "{many:?}");
}
