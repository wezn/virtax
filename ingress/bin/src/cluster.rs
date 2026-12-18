use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use virtax_cluster::configuration::SecretKey;
use virtax_cluster::proto::{self, learner};
use virtax_cluster::{NodeAddress, NodeName, Repository, kek};
use virtax_machine::proto::device;
use virtax_machine::{MachineId, Phase};

use crate::addresses::AddressBlock;
use crate::state::{
    Certificate, CertificateId, Challenge, DnsName, DnsRecord, Gateway, GatewayId, Held, Host,
    HostId, HostName, HostTarget, Learned, Machine, Mode, Net, NotAName, OwnName, PortTarget,
    Program, Protocol, PublicPort, Range, RangeConfig, RangeName, RangeUse, RecordKind, Span,
    SshKey, SshKeyId, View, Worker, Zone, ZoneId,
};

/// What the view made of each row of one kind, by the row's key.
struct Kept<T>(HashMap<String, Option<T>>);

impl<T> Default for Kept<T> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<T: Clone> Kept<T> {
    /// Forgets what was made of every row of `K` written from `before` to
    /// `now`.
    fn forget<K: virtax_cluster::state::Held<Key = String>>(
        &mut self,
        before: &virtax_cluster::state::State,
        now: &virtax_cluster::state::State,
    ) {
        let pairs = virtax_cluster::state::Table::paired(before.table::<K>(), now.table::<K>());
        for (key, _, _) in pairs.changed {
            self.0.remove(key);
        }
        for (key, _) in pairs.gone {
            self.0.remove(key);
        }
    }

    /// What each row of `K` in `state` makes, in the rows' order: kept, or
    /// made by `make` and kept.
    fn made<K: virtax_cluster::state::Held<Key = String>>(
        &mut self,
        state: &virtax_cluster::state::State,
        make: impl Fn(&K::Row) -> Option<T>,
    ) -> Vec<T> {
        state
            .table::<K>()
            .in_order()
            .filter_map(|row| {
                self.0
                    .entry(K::key(row))
                    .or_insert_with(|| make(row))
                    .clone()
            })
            .collect()
    }

    /// What each of `rows` of `K` makes, in the order given: kept, or made
    /// by `make` and kept.
    fn made_of<'r, K: virtax_cluster::state::Held<Key = String>>(
        &mut self,
        rows: impl Iterator<Item = &'r K::Row>,
        make: impl Fn(&K::Row) -> Option<T>,
    ) -> Vec<T>
    where
        K::Row: 'r,
    {
        rows.filter_map(|row| {
            self.0
                .entry(K::key(row))
                .or_insert_with(|| make(row))
                .clone()
        })
        .collect()
    }
}

/// What the view made of each row it shows, by kind and key, and the state
/// it made them from: a view of a later state makes again only the rows
/// written since, and every certificate when a store was written, as a
/// certificate kept in secrets is read from its store.
#[derive(Default)]
struct Made {
    from: Option<Arc<virtax_cluster::state::State>>,
    ranges: Kept<Range>,
    workers: Kept<Worker>,
    machines: Kept<Machine>,
    hosts: Kept<Host>,
    zones: Kept<Zone>,
    certificates: Kept<Certificate>,
    gateways: Kept<Gateway>,
    challenges: Kept<Challenge>,
    ports: Kept<PublicPort>,
    ingresses: Kept<Worker>,
    own_names: Kept<OwnName>,
}

impl Made {
    /// Forgets what was made of every row written from `before` to `now`.
    fn forget_written(
        &mut self,
        before: &virtax_cluster::state::State,
        now: &virtax_cluster::state::State,
    ) {
        use virtax_cluster::state::{
            Certificates, Challenges, Gateways, Hosts, Machines, Members, OwnNames, Ports, Ranges,
            Stores, Table, Zones,
        };
        self.ranges.forget::<Ranges>(before, now);
        self.workers.forget::<Members>(before, now);
        self.machines.forget::<Machines>(before, now);
        self.hosts.forget::<Hosts>(before, now);
        self.zones.forget::<Zones>(before, now);
        self.gateways.forget::<Gateways>(before, now);
        self.challenges.forget::<Challenges>(before, now);
        self.ports.forget::<Ports>(before, now);
        self.ingresses.forget::<Members>(before, now);
        self.own_names.forget::<OwnNames>(before, now);
        let stores = Table::paired(before.table::<Stores>(), now.table::<Stores>());
        if stores.changed.is_empty() && stores.gone.is_empty() {
            self.certificates.forget::<Certificates>(before, now);
        } else {
            self.certificates = Kept::default();
        }
    }

    fn clear(&mut self) {
        *self = Self::default();
    }
}

fn current(
    repository: &Repository,
    kek: Option<&SecretKey>,
    ranges: &[RangeConfig],
    made: &mut Made,
) -> View {
    let (at, _) = repository.agreed();
    let merged = repository.merged();
    match made.from.take() {
        Some(before) => made.forget_written(&before, &merged),
        None => made.clear(),
    }
    let view = made_view(&merged, kek, made);
    made.from = Some(merged);
    configured(View { at: at.0, ..view }, ranges)
}

pub fn configured(view: View, ranges: &[RangeConfig]) -> View {
    let ranges = ranges
        .iter()
        .map(|configured| Range {
            name: configured.name.clone(),
            range_use: configured.range_use,
            blocks: configured.blocks.clone(),
            only: configured.only.clone(),
            held: view
                .ranges
                .iter()
                .filter(|range| range.name == configured.name)
                .flat_map(|range| range.held.iter().cloned())
                .filter(|held| {
                    configured
                        .blocks
                        .iter()
                        .any(|block| block.contains(held.address))
                })
                .collect(),
        })
        .collect();
    View { ranges, ..view }
}

pub fn learn(
    repository: Arc<Repository>,
    kek: Option<SecretKey>,
    ranges: Vec<RangeConfig>,
    stop: CancellationToken,
) -> Learned {
    let mut made = Made::default();
    let (send, learned) = watch::channel(Arc::new(current(
        &repository,
        kek.as_ref(),
        &ranges,
        &mut made,
    )));
    let Some(mut moves) = repository.moves() else {
        return learned;
    };
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                moved = moves.moved() => if moved.is_none() {
                    return;
                },
            }
            let view = current(&repository, kek.as_ref(), &ranges, &mut made);
            tracing::info!(
                at = view.at,
                hosts = view.hosts.len(),
                gateways = view.gateways.len(),
                zones = view.zones.len(),
                machines = view.machines.len(),
                "learned the cluster's state"
            );
            send.send_replace(Arc::new(view));
        }
    });
    learned
}

pub fn view(state: &virtax_cluster::state::State, kek: Option<&SecretKey>) -> View {
    made_view(state, kek, &mut Made::default())
}

fn made_view(
    state: &virtax_cluster::state::State,
    kek: Option<&SecretKey>,
    made: &mut Made,
) -> View {
    use virtax_cluster::state::{
        Certificates, Challenges, Gateways, Hosts, Machines, Members, OwnNames, Ports, Ranges,
        Stores, Zones,
    };
    let stores = state.table::<Stores>();
    View {
        ranges: made.ranges.made::<Ranges>(state, range),
        workers: made.workers.made::<Members>(state, worker),
        machines: made
            .machines
            .made_of::<Machines>(state.taken_order::<Machines>(), |placed| {
                Some(machine(placed))
            }),
        hosts: made.hosts.made::<Hosts>(state, host),
        zones: made.zones.made::<Zones>(state, zone),
        certificates: made
            .certificates
            .made::<Certificates>(state, |kept| certificate(kept, stores, kek)),
        gateways: made
            .gateways
            .made::<Gateways>(state, |kept| gateway(kept, kek)),
        challenges: made.challenges.made::<Challenges>(state, |challenge| {
            Some(Challenge {
                token: challenge.token.clone(),
                answer: challenge.answer.clone(),
            })
        }),
        ports: made.ports.made::<Ports>(state, port),
        ingresses: made.ingresses.made::<Members>(state, ingress),
        own_names: made.own_names.made::<OwnNames>(state, own_name),
        at: 0,
        keyed: virtax_cluster::rules::fifth(state),
    }
}

fn own_name(own: &proto::OwnName) -> Option<OwnName> {
    let read = (|| {
        Ok::<_, String>(OwnName {
            program: match own.program() {
                proto::own_name::Program::Api => Program::Api,
                proto::own_name::Program::Console => Program::Console,
            },
            hostname: own
                .hostname
                .parse()
                .map_err(|error: NotAName| error.to_string())?,
            certificate: CertificateId::from(own.certificate.as_str()),
            from: from(&own.from).map_err(|error| error.to_string())?,
        })
    })();
    skipped("own name", &own.hostname, read)
}

fn ingress(member: &proto::Member) -> Option<Worker> {
    match member.node.as_ref()?.kind.as_ref()? {
        learner::Kind::Ingress(ingress) => Some(Worker {
            name: NodeName::from(ingress.name.clone()),
            at: NodeAddress::from(ingress.at.clone()),
        }),
        learner::Kind::Worker(_) => None,
    }
}

fn port(port: &proto::PublicPort) -> Option<PublicPort> {
    let read = (|| {
        Ok::<_, String>(PublicPort {
            address: address(&port.address)?,
            port: u16::try_from(port.port).map_err(|_| format!("not a port: {}", port.port))?,
            protocol: match port.protocol() {
                proto::Protocol::Tcp => Protocol::Tcp,
                proto::Protocol::Udp => Protocol::Udp,
            },
            to: port
                .to
                .as_ref()
                .map(|to| {
                    Ok::<_, String>(PortTarget {
                        machine: MachineId::from(to.machine.as_str()),
                        net: to.net.clone(),
                        port: u16::try_from(to.port)
                            .map_err(|_| format!("not a port: {}", to.port))?,
                    })
                })
                .transpose()?,
            from: from(&port.from).map_err(|error| error.to_string())?,
        })
    })();
    skipped("public port", &port.id, read)
}

fn skipped<T, E: std::fmt::Display>(what: &str, id: &str, read: Result<T, E>) -> Option<T> {
    read.map_err(|error| tracing::warn!(what, id, %error, "left out of what this node serves"))
        .ok()
}

fn blocks(written: &[String]) -> Result<Vec<AddressBlock>, crate::addresses::NotABlock> {
    written.iter().map(|block| block.parse()).collect()
}

fn from(written: &[String]) -> Result<Option<Vec<AddressBlock>>, crate::addresses::NotABlock> {
    match written {
        [] => Ok(None),
        written => blocks(written).map(Some),
    }
}

fn address(written: &str) -> Result<IpAddr, String> {
    written
        .parse()
        .map_err(|_| format!("not an address: {written}"))
}

fn range(range: &proto::Range) -> Option<Range> {
    let read = (|| {
        Ok::<_, String>(Range {
            name: RangeName::from(range.name.as_str()),
            range_use: match range.r#use() {
                proto::RangeUse::Ports => RangeUse::Ports,
                proto::RangeUse::Hosts => RangeUse::Hosts,
            },
            blocks: blocks(&range.blocks).map_err(|error| error.to_string())?,
            only: range
                .only
                .iter()
                .map(|span| {
                    Ok::<_, String>(Span {
                        from: u16::try_from(span.from)
                            .map_err(|_| format!("not a port: {}", span.from))?,
                        to: u16::try_from(span.to)
                            .map_err(|_| format!("not a port: {}", span.to))?,
                    })
                })
                .collect::<Result<_, _>>()?,
            held: range
                .held
                .iter()
                .map(|held| {
                    Ok(Held {
                        address: address(&held.address)?,
                        by: NodeName::from(held.by.clone()),
                    })
                })
                .collect::<Result<_, String>>()?,
        })
    })();
    skipped("range", &range.name, read)
}

fn worker(member: &proto::Member) -> Option<Worker> {
    match member.node.as_ref()?.kind.as_ref()? {
        learner::Kind::Worker(worker) => Some(Worker {
            name: NodeName::from(worker.name.clone()),
            at: NodeAddress::from(worker.at.clone()),
        }),
        learner::Kind::Ingress(_) => None,
    }
}

/// The machine `placed` as the ingress node sees it: with its nets of the
/// cluster's own scope alone. A net of a connected network is reached
/// through its fabric and never through an ingress node, which finds a net
/// by its address alone.
fn machine(placed: &proto::Placed) -> Machine {
    let nets: Vec<&virtax_machine::proto::NetDevice> = placed
        .shape
        .iter()
        .flat_map(|shape| &shape.devices)
        .filter_map(|device| match &device.kind {
            Some(device::Kind::Net(net)) if net.scope.is_none() => Some(net),
            _ => None,
        })
        .collect();
    let first = nets.first();
    Machine {
        id: MachineId::from(placed.id.as_str()),
        address: first
            .and_then(|net| net.address.as_deref())
            .and_then(|written| written.parse().ok()),
        on: placed.on.clone().map(NodeName::from),
        phase: match placed.phase() {
            virtax_machine::proto::Phase::Stopped => Phase::Stopped,
            virtax_machine::proto::Phase::Running => Phase::Running,
            virtax_machine::proto::Phase::Paused => Phase::Paused,
            virtax_machine::proto::Phase::Hibernated => Phase::Hibernated,
        },
        wanted: Some(match placed.wanted() {
            virtax_machine::proto::Phase::Stopped => Phase::Stopped,
            virtax_machine::proto::Phase::Running => Phase::Running,
            virtax_machine::proto::Phase::Paused => Phase::Paused,
            virtax_machine::proto::Phase::Hibernated => Phase::Hibernated,
        }),
        nets: nets
            .iter()
            .map(|net| Net {
                name: net.name.clone(),
                network: net.network.clone(),
                address: net
                    .address
                    .as_deref()
                    .and_then(|written| written.parse().ok()),
            })
            .collect(),
    }
}

fn host(host: &proto::Host) -> Option<Host> {
    let read = (|| {
        let certificate = || {
            host.certificate
                .as_deref()
                .map(CertificateId::from)
                .ok_or_else(|| "an http or tls host has no certificate".to_owned())
        };
        Ok::<_, String>(Host {
            id: HostId::from(host.id.as_str()),
            hostname: HostName::try_from(host.hostname.clone())
                .map_err(|error| error.to_string())?,
            mode: match host.mode() {
                proto::Mode::Http => Mode::Http {
                    certificate: certificate()?,
                },
                proto::Mode::Tls => Mode::Tls {
                    certificate: certificate()?,
                },
                proto::Mode::Pass => Mode::Pass,
            },
            to: host
                .to
                .as_ref()
                .map(|to| {
                    Ok::<_, String>(HostTarget {
                        machine: MachineId::from(to.machine.as_str()),
                        port: u16::try_from(to.port)
                            .map_err(|_| format!("not a port: {}", to.port))?,
                    })
                })
                .transpose()?,
            from: from(&host.from).map_err(|error| error.to_string())?,
            proxy_protocol: host.proxy_protocol.unwrap_or(false),
            wakes: host.wakes,
        })
    })();
    skipped("host", &host.id, read)
}

fn zone(zone: &proto::Zone) -> Option<Zone> {
    let read = (|| {
        Ok::<_, String>(Zone {
            id: ZoneId::from(zone.id.as_str()),
            domain: zone
                .domain
                .parse::<DnsName>()
                .map_err(|error| error.to_string())?,
            name_servers: zone
                .name_servers
                .iter()
                .map(|name| name.parse::<DnsName>().map_err(|error| error.to_string()))
                .collect::<Result<_, _>>()?,
            records: zone
                .records
                .iter()
                .map(|record| {
                    Ok(DnsRecord {
                        name: HostName::try_from(record.name.clone())
                            .map_err(|error| error.to_string())?,
                        kind: match record.kind() {
                            proto::RecordKind::A => RecordKind::A,
                            proto::RecordKind::Aaaa => RecordKind::Aaaa,
                            proto::RecordKind::Cname => RecordKind::Cname,
                            proto::RecordKind::Txt => RecordKind::Txt,
                            proto::RecordKind::Mx => RecordKind::Mx,
                            proto::RecordKind::Caa => RecordKind::Caa,
                        },
                        values: record.values.clone(),
                        ttl: u32::try_from(record.ttl).unwrap_or(u32::MAX),
                    })
                })
                .collect::<Result<_, String>>()?,
        })
    })();
    skipped("zone", &zone.id, read)
}

fn opened(kek: Option<&SecretKey>, sealed: &[u8]) -> Result<String, String> {
    let kek = kek.ok_or_else(|| "the configuration has no kek".to_owned())?;
    let plain = kek::open(kek, sealed).map_err(|error| error.to_string())?;
    String::from_utf8(plain).map_err(|_| "the key is not PEM".to_owned())
}

fn secret(
    stores: &virtax_cluster::state::Table<virtax_cluster::state::Stores>,
    kek: Option<&SecretKey>,
    reference: Option<&virtax_machine::proto::SecretRef>,
) -> Result<String, String> {
    let reference = reference.ok_or_else(|| "a secret is not named".to_owned())?;
    let sealed = stores
        .get(&reference.store)
        .and_then(|kept| kept.sealed.get(&reference.name))
        .ok_or_else(|| format!("no secret {}/{}", reference.store, reference.name))?;
    opened(kek, sealed)
}

fn certificate(
    kept: &proto::KeptCertificate,
    stores: &virtax_cluster::state::Table<virtax_cluster::state::Stores>,
    kek: Option<&SecretKey>,
) -> Option<Certificate> {
    let described = kept.certificate.as_ref()?;
    let read = (|| {
        let (chain, key) = match &described.source {
            Some(proto::certificate::Source::Secrets(secrets)) => (
                secret(stores, kek, secrets.certificate.as_ref())?,
                secret(stores, kek, secrets.key.as_ref())?,
            ),
            Some(proto::certificate::Source::Issuer(_)) | None => {
                if kept.chain.is_empty() || kept.key.is_empty() {
                    return Err("not issued".to_owned());
                }
                (kept.chain.clone(), opened(kek, &kept.key)?)
            }
        };
        Ok::<_, String>(Certificate {
            id: CertificateId::from(described.id.as_str()),
            hostnames: described
                .hostnames
                .iter()
                .map(|name| HostName::try_from(name.clone()).map_err(|error| error.to_string()))
                .collect::<Result<_, _>>()?,
            chain,
            key,
        })
    })();
    skipped("certificate", &described.id, read)
}

fn gateway(kept: &proto::KeptGateway, kek: Option<&SecretKey>) -> Option<Gateway> {
    let described = kept.gateway.as_ref()?;
    let read = (|| {
        Ok::<_, String>(Gateway {
            id: GatewayId::from(described.id.as_str()),
            address: address(&described.address)?,
            port: u16::try_from(described.port)
                .map_err(|_| format!("not a port: {}", described.port))?,
            to: described.to.as_deref().map(MachineId::from),
            from: from(&described.from).map_err(|error| error.to_string())?,
            host_key: opened(kek, &kept.host_key)?,
            keys: described
                .keys
                .iter()
                .map(|key| SshKey {
                    id: SshKeyId::from(key.id.as_str()),
                    key: key.key.clone(),
                    users: (!key.users.is_empty()).then(|| key.users.clone()),
                })
                .collect(),
        })
    })();
    skipped("gateway", &described.id, read)
}

#[cfg(test)]
mod nothing_tests;

#[cfg(test)]
mod made_tests;

#[cfg(test)]
mod tests {
    use virtax_machine::proto::{Device, NetDevice, Shape};

    use super::*;

    /// A state of `rest` with `members` put in their order.
    fn with_members(
        mut state: virtax_cluster::state::State,
        members: impl IntoIterator<Item = proto::Member>,
    ) -> virtax_cluster::state::State {
        for member in members {
            let Ok(_) = state.put::<virtax_cluster::state::Members>(member);
        }
        state
    }

    #[test]
    fn a_net_of_a_connected_network_is_no_part_of_what_the_ingress_node_sees() {
        let placed = proto::Placed {
            id: "m1".to_owned(),
            shape: Some(Shape {
                devices: vec![
                    Device {
                        kind: Some(device::Kind::Net(NetDevice {
                            name: "fabric".to_owned(),
                            address: Some("10.1.0.2".to_owned()),
                            scope: Some(10042),
                            ..Default::default()
                        })),
                    },
                    Device {
                        kind: Some(device::Kind::Net(NetDevice {
                            name: "eth0".to_owned(),
                            address: Some("10.64.0.9".to_owned()),
                            ..Default::default()
                        })),
                    },
                ],
                ..Default::default()
            }),
            on: Some("worker-0".to_owned()),
            ..Default::default()
        };
        let seen = machine(&placed);
        assert_eq!(
            seen.nets
                .iter()
                .map(|net| net.name.as_str())
                .collect::<Vec<_>>(),
            ["eth0"]
        );
        assert_eq!(seen.address, Some("10.64.0.9".parse().expect("an address")));
    }

    fn kek() -> SecretKey {
        toml::Value::String("kek".to_owned()).try_into().unwrap()
    }

    fn state() -> virtax_cluster::state::State {
        let mut state = without_machines();
        let Ok(_) = state.put::<virtax_cluster::state::Machines>(proto::Placed {
            id: "m1".to_owned(),
            shape: Some(Shape {
                devices: vec![Device {
                    kind: Some(device::Kind::Net(NetDevice {
                        name: "eth0".to_owned(),
                        address: Some("10.1.0.2".to_owned()),
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            }),
            on: Some("worker-0".to_owned()),
            phase: virtax_machine::proto::Phase::Running.into(),
            ..Default::default()
        });
        state
    }

    /// A state with no machines yet: its member put, the rest written out.
    fn without_machines() -> virtax_cluster::state::State {
        let kek = kek();
        let mut state = with_members(
            virtax_cluster::state::State::from(proto::State::default()),
            [proto::Member {
                node: Some(proto::Learner {
                    kind: Some(learner::Kind::Worker(proto::Worker {
                        name: "worker-0".to_owned(),
                        at: "10.0.0.7".to_owned(),
                    })),
                }),
                ..Default::default()
            }],
        );
        for host in [
            proto::Host {
                id: "h1".to_owned(),
                hostname: "*.app.example.test".to_owned(),
                mode: proto::Mode::Http.into(),
                to: Some(proto::HostTarget {
                    machine: "m1".to_owned(),
                    port: 8080,
                }),
                certificate: Some("c1".to_owned()),
                ..Default::default()
            },
            proto::Host {
                id: "h2".to_owned(),
                hostname: "broken.example.test".to_owned(),
                mode: proto::Mode::Tls.into(),
                ..Default::default()
            },
        ] {
            state.put::<virtax_cluster::state::Hosts>(host).unwrap();
        }
        let Ok(_) = state.put::<virtax_cluster::state::Certificates>(proto::KeptCertificate {
            certificate: Some(proto::Certificate {
                id: "c1".to_owned(),
                hostnames: vec!["*.app.example.test".to_owned()],
                ..Default::default()
            }),
            key: kek::seal(&kek, b"KEY PEM").unwrap(),
            chain: "CHAIN PEM".to_owned(),
            ..Default::default()
        });
        let Ok(_) = state.put::<virtax_cluster::state::Zones>(proto::Zone {
            id: "z1".to_owned(),
            domain: "example.test".to_owned(),
            name_servers: vec!["ns1.example.test".to_owned()],
            records: vec![proto::DnsRecord {
                name: "*.app.example.test".to_owned(),
                kind: proto::RecordKind::A.into(),
                values: vec!["198.51.100.1".to_owned()],
                ttl: 60,
                ..Default::default()
            }],
            ..Default::default()
        });
        let Ok(_) = state.put::<virtax_cluster::state::Challenges>(proto::Http01 {
            token: "t".to_owned(),
            answer: "t.print".to_owned(),
            hostname: "a.example.test".to_owned(),
            certificate: String::new(),
        });
        for own in [
            proto::OwnName {
                program: proto::own_name::Program::Api.into(),
                hostname: "api.example.test".to_owned(),
                certificate: "c1".to_owned(),
                from: vec!["192.0.2.0/24".to_owned()],
            },
            proto::OwnName {
                program: proto::own_name::Program::Console.into(),
                hostname: "not a name".to_owned(),
                certificate: "c1".to_owned(),
                from: Vec::new(),
            },
        ] {
            let Ok(_) = state.put::<virtax_cluster::state::OwnNames>(own);
        }
        let Ok(_) = state.put::<virtax_cluster::state::Ranges>(proto::Range {
            name: "web".to_owned(),
            r#use: proto::RangeUse::Hosts.into(),
            blocks: vec!["198.51.100.0/28".to_owned()],
            held: vec![proto::range::Held {
                address: "198.51.100.1".to_owned(),
                by: "ingress-0".to_owned(),
            }],
            only: Vec::new(),
        });
        let Ok(_) = state.put::<virtax_cluster::state::Gateways>(proto::KeptGateway {
            gateway: Some(proto::Gateway {
                id: "g1".to_owned(),
                address: "198.51.100.4".to_owned(),
                port: 2200,
                to: Some("m1".to_owned()),
                keys: vec![proto::SshKey {
                    id: "k1".to_owned(),
                    key: "ssh-ed25519 AAAA".to_owned(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            host_key: kek::seal(&kek, b"HOST KEY PEM").unwrap(),
        });
        state
    }

    /// Machines a control node agreed with their ids out of the order they
    /// were made in, read by the ingress's own reading of its repository.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_ingress_reads_the_machines_of_its_repository_in_the_order_they_were_made() {
        use virtax_cluster::proto::{Change, change::Change as C};
        let keep = tempfile::tempdir().unwrap();
        let at = virtax_program::testing::loopback();
        let common: virtax_cluster::Common = toml::from_str(&format!(
            "controls = [{{ name = \"ctl-0\", at = \"{at}\" }}]\nkek = \"kek\"\nnode_key = \"node key\""
        ))
        .unwrap();
        let cluster = virtax_cluster::Cluster::start(
            virtax_cluster::Node::Control(common.controls[0].clone()),
            common.clone(),
            keep.path(),
        )
        .await
        .unwrap();
        let serving = CancellationToken::new();
        for (port, service) in [
            (virtax_cluster::ports::NODES, true),
            (virtax_cluster::ports::REPLICA, false),
        ] {
            let address = std::net::SocketAddr::new(at.into(), port);
            let mut builder = tonic::transport::Server::builder();
            match service {
                true => tokio::spawn(virtax_program::serve_tcp(
                    builder.add_service(cluster.nodes()),
                    address,
                    serving.clone(),
                )),
                false => tokio::spawn(virtax_program::serve_tcp(
                    builder.add_service(cluster.replica()),
                    address,
                    serving.clone(),
                )),
            };
        }
        let propose = |what: C| {
            let proposer = std::sync::Arc::clone(cluster.proposer());
            async move {
                tokio::time::timeout(std::time::Duration::from_secs(20), async {
                    loop {
                        if let Ok((_, Some(virtax_cluster::apply::Outcome::Done(_)))) = proposer
                            .propose(Change {
                                change: Some(what.clone()),
                            })
                            .await
                        {
                            return;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                })
                .await
                .expect("the change is agreed");
            }
        };
        propose(C::Join(proto::JoinNode {
            name: "worker-0".to_owned(),
            at: "10.0.0.7".to_owned(),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(virtax_cluster::APPLIES),
        }))
        .await;
        for id in ["mch_z", "mch_m", "mch_a"] {
            let disk = format!("dsk_{id}");
            propose(C::CreateDisk(proto::CreateDisk {
                id: disk.clone(),
                size: 1 << 30,
                live: format!("{disk}-live"),
                base: format!("{disk}-base"),
                ..Default::default()
            }))
            .await;
            propose(C::Reported(proto::Reported {
                reported: Some(proto::reported::Reported::Ready(proto::ReadyDisk {
                    disk: disk.clone(),
                    size: 0,
                    says: None,
                })),
                ..Default::default()
            }))
            .await;
            propose(C::CreateMachine(proto::CreateMachine {
                id: id.to_owned(),
                start: Some(virtax_machine::proto::Start {
                    from: Some(virtax_machine::proto::start::From::Efi(
                        virtax_machine::proto::FromEfi {
                            disk,
                            size: Some(virtax_machine::proto::Size {
                                cpus: 1,
                                memory: 1 << 28,
                                most: None,
                            }),
                        },
                    )),
                }),
                on: "worker-0".to_owned(),
                ..Default::default()
            }))
            .await;
        }
        let view = current(cluster.repository(), None, &[], &mut Made::default());
        assert_eq!(
            view.machines
                .iter()
                .map(|machine| machine.id.as_str())
                .collect::<Vec<_>>(),
            ["mch_z", "mch_m", "mch_a"]
        );
        serving.cancel();
    }

    #[test]
    fn the_view_holds_the_machines_in_the_order_they_were_made_not_by_id() {
        let mut state = without_machines();
        for id in ["mch_z", "mch_m", "mch_a"] {
            let Ok(_) = state.put::<virtax_cluster::state::Machines>(proto::Placed {
                id: id.to_owned(),
                ..Default::default()
            });
        }
        let view = view(&state, None);
        assert_eq!(
            view.machines
                .iter()
                .map(|machine| machine.id.as_str())
                .collect::<Vec<_>>(),
            ["mch_z", "mch_m", "mch_a"]
        );
    }

    #[test]
    fn reads_what_the_ingress_serves_from_the_clusters_state() {
        let view = view(&state(), Some(&kek()));
        let node = NodeName::from("ingress-0".to_owned());
        assert_eq!(
            view.held_by(&node).collect::<Vec<_>>(),
            vec![("198.51.100.1".parse().unwrap(), RangeUse::Hosts)]
        );
        let machine = view.machine(&MachineId::from("m1")).unwrap();
        assert_eq!(machine.address, Some("10.1.0.2".parse().unwrap()));
        assert_eq!(machine.phase, Phase::Running);
        assert_eq!(
            view.worker(&NodeName::from("worker-0".to_owned()))
                .unwrap()
                .at
                .as_str(),
            "10.0.0.7"
        );
        assert_eq!(view.hosts.len(), 1);
        let host = view
            .host_for(&"b.app.example.test".parse().unwrap())
            .unwrap();
        assert_eq!(
            host.mode,
            Mode::Http {
                certificate: CertificateId::from("c1")
            }
        );
        let certificate = view.certificate(&CertificateId::from("c1")).unwrap();
        assert_eq!(certificate.key, "KEY PEM");
        assert_eq!(certificate.chain, "CHAIN PEM");
        assert_eq!(view.gateways[0].host_key, "HOST KEY PEM");
        assert_eq!(view.gateways[0].keys[0].users, None);
        assert_eq!(view.zones[0].records.len(), 1);
        assert_eq!(view.challenge("t").unwrap().answer, "t.print");
        let View { own_names, .. } = &view;
        assert_eq!(own_names.len(), 1);
        let api = &own_names[0];
        assert_eq!(api.program, Program::Api);
        assert_eq!(api.certificate, CertificateId::from("c1"));
        assert_eq!(api.from.as_ref().map(Vec::len), Some(1));
    }

    #[test]
    fn takes_what_a_range_is_from_the_configuration_and_only_who_holds_it_from_the_state() {
        let mut state = state();
        let mut range = state
            .table::<virtax_cluster::state::Ranges>()
            .get(&"web".to_owned())
            .cloned()
            .unwrap();
        range.r#use = proto::RangeUse::Ports.into();
        range.blocks.clear();
        range.held.push(proto::range::Held {
            address: "203.0.113.9".to_owned(),
            by: "ingress-0".to_owned(),
        });
        let Ok(_) = state.put::<virtax_cluster::state::Ranges>(range);
        let ranges = vec![RangeConfig {
            name: RangeName::from("web"),
            range_use: RangeUse::Hosts,
            blocks: vec!["198.51.100.0/28".parse().unwrap()],
            only: Vec::new(),
        }];
        let view = configured(view(&state, Some(&kek())), &ranges);
        let node = NodeName::from("ingress-0".to_owned());
        assert_eq!(
            view.held_by(&node).collect::<Vec<_>>(),
            vec![("198.51.100.1".parse().unwrap(), RangeUse::Hosts)]
        );
    }

    #[test]
    fn reads_a_certificate_made_elsewhere_from_its_secrets() {
        let kek = kek();
        let mut state = state();
        let mut kept = state
            .table::<virtax_cluster::state::Certificates>()
            .get(&"c1".to_owned())
            .cloned()
            .unwrap();
        kept.chain.clear();
        kept.key.clear();
        kept.certificate.as_mut().unwrap().source = Some(proto::certificate::Source::Secrets(
            proto::certificate::FromSecrets {
                certificate: Some(virtax_machine::proto::SecretRef {
                    store: "sto_1".to_owned(),
                    name: "cert".to_owned(),
                }),
                key: Some(virtax_machine::proto::SecretRef {
                    store: "sto_1".to_owned(),
                    name: "key".to_owned(),
                }),
            },
        ));
        let Ok(_) = state.put::<virtax_cluster::state::Certificates>(kept);
        let Ok(_) = state.put::<virtax_cluster::state::Stores>(proto::KeptStore {
            store: Some(virtax_machine::proto::SecretStore {
                id: "sto_1".to_owned(),
                ..Default::default()
            }),
            sealed: [
                ("cert".to_owned(), kek::seal(&kek, b"SECRET CHAIN").unwrap()),
                ("key".to_owned(), kek::seal(&kek, b"SECRET KEY").unwrap()),
            ]
            .into(),
            set: Default::default(),
        });
        let view = view(&state, Some(&kek));
        let certificate = view.certificate(&CertificateId::from("c1")).unwrap();
        assert_eq!(certificate.chain, "SECRET CHAIN");
        assert_eq!(certificate.key, "SECRET KEY");
    }

    #[test]
    fn leaves_out_keys_it_cannot_open() {
        let other: SecretKey = toml::Value::String("other".to_owned()).try_into().unwrap();
        let view = view(&state(), Some(&other));
        assert!(view.certificates.is_empty());
        assert!(view.gateways.is_empty());
        assert_eq!(view.hosts.len(), 1);
    }
}
