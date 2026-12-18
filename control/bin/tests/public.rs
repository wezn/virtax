mod common;

use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tonic::Code;
use tonic::transport::Channel;
use virtax_cluster::proto::certificate::State as CertificateState;
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{
    Change, HostTarget, KeyTwice, Learner, Mode, NotAKey, PortTaken, ProposeRequest, Protocol,
    ReadyDisk, RecordKind, Reported, Target, Worker, change, learner, reported,
};
use virtax_cluster::{configuration::NodeKey, ports, proof::NodeProof};
use virtax_control_api::certificate::certificate_client::CertificateClient;
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::disk::disk_client::DiskClient;
use virtax_control_api::gateway::gateway_client::GatewayClient;
use virtax_control_api::guest_service::guest_service_client::GuestServiceClient;
use virtax_control_api::host::host_client::HostClient;
use virtax_control_api::issuer::issuer_client::IssuerClient;
use virtax_control_api::machine::machine_client::MachineClient;
use virtax_control_api::network::network_client::NetworkClient;
use virtax_control_api::port::NotAPort;
use virtax_control_api::port::port_client::PortClient;
use virtax_control_api::range::range_client::RangeClient;
use virtax_control_api::zone::zone_client::ZoneClient;
use virtax_control_api::{
    PORT, certificate, cluster, disk, gateway, guest_service, host, issuer, machine, network, port,
    range, zone,
};
use virtax_machine::proto::{
    AddressBlocks, Described, Device, FromOci, Inside, NetDevice, PortOrRange, PortRange, Run,
    Size, Start, device, port_or_range, start,
};
use virtax_machine::refused::NotGiven;
use virtax_program::testing::{Running, loopback, tcp};

const PATIENCE: Duration = Duration::from_secs(20);
const KEY: &str = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJdBL44CUm9300laeu1jmBa6W4p7RkF0Uh43utAqf6Hk person@laptop";

fn configure(directory: &Path, address: Ipv4Addr) -> PathBuf {
    let config = directory.join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"
            name_servers = ["ns1.example.net"]
            default_issuer = "own"
            ranges = [
                {{ name = "edge", use = "ports", blocks = ["203.0.113.0/31"] }},
                {{ name = "web", use = "hosts", blocks = ["203.0.113.16"] }},
            ]

            [[common.issuers]]
            kind = "ca"
            name = "own"
            certificate = """{certificate}"""
            key = """{key}"""

            [[common.guest_services]]
            name = "agent"
            image = "registry.example.com/agent"
            command = ["agent"]
            hooks = ["after-wake"]

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            certificate = include_str!("fixtures/certificate.pem"),
            key = include_str!("fixtures/key.pem"),
            keep = directory.join("keep").display()
        ),
    )
    .expect("the configuration is written");
    config
}

async fn led(api: &Channel, proof: &virtax_control_api::proof::Proof) {
    let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let Ok(nodes) = cluster.nodes(cluster::NodesRequest {}).await
                && nodes.into_inner().leader.is_some()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a leader is elected in time");
}

fn named(name: &str) -> Option<Described> {
    Some(Described {
        name: Some(name.to_owned()),
        labels: None,
        tags: None,
    })
}

async fn machine(
    api: &Channel,
    proof: &virtax_control_api::proof::Proof,
    running: &mut Running,
    address: Ipv4Addr,
) -> String {
    let key: NodeKey = toml::Value::String("node-key".to_owned())
        .try_into()
        .expect("the machine is made");
    let nodes_at = tcp(running, SocketAddr::new(address.into(), ports::NODES)).await;
    let mut up = NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry());
    ClusterClient::with_interceptor(api.clone(), proof.clone())
        .join(cluster::JoinRequest {
            node: Some(Learner {
                kind: Some(learner::Kind::Worker(Worker {
                    name: "worker-0".to_owned(),
                    at: "127.0.0.1".to_owned(),
                })),
            }),
            applies: Some(virtax_cluster::APPLIES),
        })
        .await
        .expect("the machine is made");
    let network = NetworkClient::with_interceptor(api.clone(), proof.clone())
        .create(network::CreateRequest {
            extern_: None,
            described: named("front"),
            range: None,
        })
        .await
        .expect("the machine is made")
        .into_inner();
    let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
    let made = disks
        .create(disk::CreateRequest {
            size: 1 << 30,
            described: named("root"),
        })
        .await
        .expect("the machine is made")
        .into_inner();
    up.propose(ProposeRequest {
        from: "worker-0".to_owned(),
        change: Some(Change {
            change: Some(change::Change::Reported(Reported {
                reported: Some(reported::Reported::Ready(ReadyDisk {
                    disk: made.id.clone(),
                    size: 0,
                    says: None,
                })),
                ..Default::default()
            })),
        }),
        trace: None,
    })
    .await
    .expect("the machine is made");
    disks
        .ready(disk::ReadyRequest {
            disk: made.id.clone(),
        })
        .await
        .expect("the machine is made");
    MachineClient::with_interceptor(api.clone(), proof.clone())
        .create(machine::CreateRequest {
            start: Some(Start {
                from: Some(start::From::Oci(Box::new(FromOci {
                    disk: made.id,
                    size: Some(Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: None,
                    }),
                    inside: Some(Inside {
                        run: Some(Run {
                            command: vec!["sleep".to_owned(), "infinity".to_owned()],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                }))),
            }),
            described: named("app"),
            devices: vec![Device {
                kind: Some(device::Kind::Net(NetDevice {
                    scope: None,
                    name: "eth0".to_owned(),
                    network: network.id,
                    address: None,
                    egress: None,
                    names: Vec::new(),
                })),
            }],
            on: None,
        })
        .await
        .expect("the machine is made")
        .into_inner()
        .id
}

fn one(port: u32) -> Option<PortOrRange> {
    Some(PortOrRange {
        port_or_range: Some(port_or_range::PortOrRange::Port(port)),
    })
}

#[tokio::test]
async fn ports_gateways_zones_and_hosts_are_kept_by_the_cluster_and_refused_as_the_spec_says() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let app = machine(&api, &proof, &mut running, address).await;

        let mut ranges = RangeClient::with_interceptor(api.clone(), proof.clone());
        let listed = ranges
            .list(range::ListRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(listed.ranges.len(), 2);
        let missing = ranges
            .get(range::GetRequest {
                range: "nowhere".to_owned(),
            })
            .await
            .unwrap_err();
        assert_eq!(missing.code(), Code::NotFound);

        let mut ports = PortClient::with_interceptor(api.clone(), proof.clone());
        let asking = || port::AllocateRequest {
            range: "edge".to_owned(),
            protocol: Protocol::Tcp as i32,
            address: Some("203.0.113.1".to_owned()),
            port: one(443),
            to: Some(Target {
                machine: app.clone(),
                net: "eth0".to_owned(),
                port: 8443,
            }),
            from: Some(AddressBlocks {
                blocks: vec!["198.51.100.0/24".to_owned()],
            }),
            described: named("https"),
        };
        let allocated = ports.allocate(asking()).await.unwrap().into_inner();
        assert_eq!(
            (allocated.address.as_str(), allocated.port),
            ("203.0.113.1", 443)
        );
        assert_eq!(allocated.name, "https");
        let taken = ports.allocate(asking()).await.unwrap_err();
        assert_eq!(taken.code(), Code::FailedPrecondition);
        let detail: PortTaken =
            virtax_program::failure_detail(&taken, "virtax.cluster.PortTaken").unwrap();
        assert_eq!(detail.port, 443);
        assert_eq!(detail.address.as_deref(), Some("203.0.113.1"));
        let hosts_only = ports
            .allocate(port::AllocateRequest {
                range: "web".to_owned(),
                ..asking()
            })
            .await
            .unwrap_err();
        assert_eq!(hosts_only.code(), Code::InvalidArgument);
        let listed = ports
            .list(port::ListRequest {
                machine: Some(app.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(listed.ports, vec![allocated.clone()]);

        let mut gateways = GatewayClient::with_interceptor(api.clone(), proof.clone());
        let not_a_key = gateways
            .create(gateway::CreateRequest {
                range: "edge".to_owned(),
                keys: vec![gateway::GatewayKey {
                    key: "not a key".to_owned(),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .await
            .unwrap_err();
        virtax_program::failure_detail::<NotAKey>(&not_a_key, "virtax.cluster.NotAKey").unwrap();
        let made = gateways
            .create(gateway::CreateRequest {
                range: "edge".to_owned(),
                address: Some("203.0.113.1".to_owned()),
                port: one(443),
                to: Some(app.clone()),
                described: named("shell"),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(made.code(), Code::FailedPrecondition);
        let made = gateways
            .create(gateway::CreateRequest {
                range: "edge".to_owned(),
                port: one(2222),
                to: Some(app.clone()),
                described: named("shell"),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(made.port, 2222);
        let host_key = made.host_key.clone().unwrap();
        assert!(host_key.key.starts_with("ssh-ed25519 "));
        assert!(host_key.fingerprint.starts_with("SHA256:"));
        let authorizing = || gateway::AuthorizeRequest {
            gateway: made.id.clone(),
            key: KEY.to_owned(),
            users: vec!["root".to_owned()],
            described: named("laptop"),
        };
        let key = gateways
            .authorize(authorizing())
            .await
            .unwrap()
            .into_inner();
        assert!(key.fingerprint.starts_with("SHA256:"));
        assert_eq!(key.users, ["root"]);
        let twice = gateways.authorize(authorizing()).await.unwrap_err();
        let detail: KeyTwice =
            virtax_program::failure_detail(&twice, "virtax.cluster.KeyTwice").unwrap();
        assert_eq!(detail.key, key.id);
        let kept = gateways
            .get(gateway::GetRequest {
                gateway: made.id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(kept.keys, vec![key.clone()]);
        assert_eq!(kept.host_key, Some(host_key));

        let mut zones = ZoneClient::with_interceptor(api.clone(), proof.clone());
        let example = zones
            .create(zone::CreateRequest {
                domain: "example.com".to_owned(),
                described: named("example"),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(example.name_servers.is_empty());
        let inside = zones
            .create(zone::CreateRequest {
                domain: "app.example.com".to_owned(),
                described: None,
            })
            .await
            .unwrap_err();
        assert_eq!(inside.code(), Code::FailedPrecondition);
        let with_record = zones
            .set(zone::SetRequest {
                zone: example.id.clone(),
                name: "www.example.com".to_owned(),
                kind: RecordKind::Cname as i32,
                values: vec!["app.example.com".to_owned()],
                ttl: 300,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(with_record.records.len(), 1);
        let elsewhere = zones
            .set(zone::SetRequest {
                zone: example.id.clone(),
                name: "www.example.org".to_owned(),
                kind: RecordKind::Cname as i32,
                values: vec!["app.example.com".to_owned()],
                ttl: 300,
            })
            .await
            .unwrap_err();
        assert_eq!(elsewhere.code(), Code::InvalidArgument);

        let mut hosts = HostClient::with_interceptor(api.clone(), proof.clone());
        let creating = || host::CreateRequest {
            hostname: "app.example.com".to_owned(),
            mode: None,
            to: Some(HostTarget {
                machine: app.clone(),
                port: 8080,
            }),
            certificate: None,
            from: None,
            proxy_protocol: None,
            described: named("app"),
            wakes: None,
        };
        let made = hosts.create(creating()).await.unwrap().into_inner();
        assert_eq!(made.mode, Mode::Http as i32);
        assert!(made.certificate.is_some());
        assert!(!made.ready);
        let issued = CertificateClient::with_interceptor(api.clone(), proof.clone())
            .ready(certificate::ReadyRequest {
                certificate: made.certificate.clone().unwrap(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(issued.state(), CertificateState::Issued);
        assert_eq!(issued.hostnames, vec!["app.example.com".to_owned()]);
        let taken = hosts.create(creating()).await.unwrap_err();
        assert_eq!(taken.code(), Code::FailedPrecondition);
        let passing = hosts
            .create(host::CreateRequest {
                hostname: "pass.example.com".to_owned(),
                mode: Some(Mode::Pass as i32),
                certificate: Some(host::CertificateChoice {
                    choice: Some(host::certificate_choice::Choice::Issuer("own".to_owned())),
                }),
                ..creating()
            })
            .await
            .unwrap_err();
        assert_eq!(passing.code(), Code::InvalidArgument);
        let in_use = zones
            .remove(zone::RemoveRequest {
                zone: example.id.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(in_use.code(), Code::FailedPrecondition);
        hosts
            .remove(host::RemoveRequest {
                host: made.id.clone(),
            })
            .await
            .unwrap();
        zones
            .remove(zone::RemoveRequest {
                zone: example.id.clone(),
            })
            .await
            .unwrap();

        let issuers = IssuerClient::with_interceptor(api.clone(), proof.clone())
            .list(issuer::ListRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(issuers.default.as_deref(), Some("own"));
        assert_eq!(issuers.issuers.len(), 1);
        let agents = GuestServiceClient::with_interceptor(api.clone(), proof.clone())
            .list(guest_service::ListRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(agents.guest_services[0].name, "agent");

        drop((ranges, ports, gateways, zones, hosts));
        drop(api);
        assert!(running.stop().await.success());
    })
    .await
    .expect("the test finishes within two minutes");
}

fn span(from: u32, to: u32) -> Option<PortOrRange> {
    Some(PortOrRange {
        port_or_range: Some(port_or_range::PortOrRange::Ports(PortRange { from, to })),
    })
}

fn not_a_port<T: std::fmt::Debug>(answered: Result<tonic::Response<T>, tonic::Status>) -> NotAPort {
    let refused = answered.expect_err("a number that is not a port is refused");
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert_eq!(
        refused.message(),
        "this is not a port, or not a span of ports"
    );
    virtax_program::failure_detail::<NotAPort>(&refused, "virtax.control.port.NotAPort")
        .expect("the refusal carries what was asked")
}

fn not_given<T: std::fmt::Debug>(answered: Result<tonic::Response<T>, tonic::Status>) -> String {
    let refused = answered.expect_err("a port of nothing is refused");
    virtax_program::failure_detail::<NotGiven>(&refused, "virtax.NotGiven")
        .expect("a port of nothing is not given")
        .field
}

fn lone(port: u32) -> NotAPort {
    NotAPort {
        port: Some(port),
        ports: None,
    }
}

fn spanned(from: u32, to: u32) -> NotAPort {
    NotAPort {
        port: None,
        ports: Some(PortRange { from, to }),
    }
}

async fn agreed(api: &Channel, proof: &virtax_control_api::proof::Proof) -> u64 {
    let made = NetworkClient::with_interceptor(api.clone(), proof.clone())
        .create(network::CreateRequest {
            extern_: None,
            described: None,
            range: None,
        })
        .await
        .expect("a network")
        .into_inner();
    let mut events = ClusterClient::with_interceptor(api.clone(), proof.clone())
        .events(cluster::EventsRequest {
            after: Some(0),
            ..Default::default()
        })
        .await
        .expect("the events")
        .into_inner();
    loop {
        let event = events
            .message()
            .await
            .expect("an event")
            .expect("the events go on");
        if let Some(cluster::event::What::NetworkCreated(created)) = &event.what
            && created.network == made.id
        {
            return event.at;
        }
    }
}

#[tokio::test]
async fn a_number_that_is_not_a_port_is_refused_where_it_arrives_and_nothing_is_proposed() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let app = machine(&api, &proof, &mut running, address).await;
        let mut ports = PortClient::with_interceptor(api.clone(), proof.clone());
        let mut gateways = GatewayClient::with_interceptor(api.clone(), proof.clone());
        let mut hosts = HostClient::with_interceptor(api.clone(), proof.clone());
        let target = |port: u32| {
            Some(Target {
                machine: app.clone(),
                net: "eth0".to_owned(),
                port,
            })
        };
        let host_target = |port: u32| {
            Some(HostTarget {
                machine: app.clone(),
                port,
            })
        };
        let allocating = |port: Option<PortOrRange>, to: Option<Target>| port::AllocateRequest {
            range: "edge".to_owned(),
            protocol: Protocol::Tcp as i32,
            port,
            to,
            ..Default::default()
        };
        let creating = |port: Option<PortOrRange>| gateway::CreateRequest {
            range: "edge".to_owned(),
            port,
            ..Default::default()
        };
        let hosting = |to: Option<HostTarget>| host::CreateRequest {
            hostname: "app.example.com".to_owned(),
            to,
            ..Default::default()
        };
        let public = ports
            .allocate(allocating(one(8080), target(80)))
            .await
            .unwrap()
            .into_inner();
        let host = hosts
            .create(hosting(host_target(8080)))
            .await
            .unwrap()
            .into_inner();
        let pointing = |to: Option<Target>| port::PointRequest {
            port: public.id.clone(),
            to,
        };
        let repointing = |to: Option<HostTarget>| host::PointRequest {
            host: host.id.clone(),
            to,
        };

        let before = agreed(&api, &proof).await;
        let asked = [
            (one(65536), lone(65536)),
            (one(70000), lone(70000)),
            (span(100, 50), spanned(100, 50)),
            (span(65000, 65536), spanned(65000, 65536)),
        ];
        for (port, refused) in asked {
            assert_eq!(
                not_a_port(ports.allocate(allocating(port, target(80))).await),
                refused
            );
            assert_eq!(not_a_port(gateways.create(creating(port)).await), refused);
        }
        for number in [65536, 70000] {
            assert_eq!(
                not_a_port(ports.allocate(allocating(None, target(number))).await),
                lone(number)
            );
            assert_eq!(
                not_a_port(ports.point(pointing(target(number))).await),
                lone(number)
            );
            assert_eq!(
                not_a_port(hosts.create(hosting(host_target(number))).await),
                lone(number)
            );
            assert_eq!(
                not_a_port(hosts.point(repointing(host_target(number))).await),
                lone(number)
            );
        }
        assert_eq!(
            not_a_port(
                hosts
                    .create(host::CreateRequest {
                        mode: Some(Mode::Pass as i32),
                        certificate: Some(host::CertificateChoice {
                            choice: Some(host::certificate_choice::Choice::Issuer(
                                "nobody".to_owned()
                            )),
                        }),
                        to: Some(HostTarget {
                            machine: "mch_none".to_owned(),
                            port: 70000,
                        }),
                        ..hosting(None)
                    })
                    .await
            ),
            lone(70000)
        );
        assert_eq!(
            not_given(ports.allocate(allocating(one(0), target(80))).await),
            "port.port"
        );
        assert_eq!(
            not_given(ports.allocate(allocating(one(70000), target(0))).await),
            "to.port"
        );
        assert_eq!(
            not_given(gateways.create(creating(span(0, 70000))).await),
            "port.ports.from"
        );
        assert_eq!(not_given(ports.point(pointing(target(0))).await), "to.port");
        assert_eq!(
            not_given(hosts.create(hosting(host_target(0))).await),
            "to.port"
        );
        assert_eq!(
            not_given(hosts.point(repointing(host_target(0))).await),
            "to.port"
        );
        let after = agreed(&api, &proof).await;
        assert_eq!(after, before + 1, "nothing refused was proposed");

        ports
            .allocate(allocating(span(65000, 65535), target(65535)))
            .await
            .unwrap();
        ports.point(pointing(target(65535))).await.unwrap();
        gateways.create(creating(one(65535))).await.unwrap();
        hosts
            .create(host::CreateRequest {
                hostname: "edge.example.com".to_owned(),
                ..hosting(host_target(65535))
            })
            .await
            .unwrap();
        hosts.point(repointing(host_target(1))).await.unwrap();
    })
    .await
    .expect("the test ends in time");
}

fn over(
    answered: Result<impl std::fmt::Debug, tonic::Status>,
    what: virtax_machine::proto::over_limit::What,
    operation: &str,
) {
    let refused = answered.expect_err(operation);
    let detail: virtax_machine::proto::OverLimit =
        virtax_program::failure_detail(&refused, "virtax.machine.OverLimit")
            .unwrap_or_else(|| panic!("{operation}: {refused:?}"));
    assert_eq!(detail.what(), what, "{operation}");
}

#[tokio::test]
async fn every_operation_that_takes_a_name_or_blocks_of_addresses_refuses_what_is_over_the_limit() {
    use virtax_control_api::point::point_client::PointClient;
    use virtax_control_api::registry::registry_credential_client::RegistryCredentialClient as RegistryClient;
    use virtax_control_api::secret::secret_client::SecretClient;
    use virtax_control_api::{point, registry, secret};
    use virtax_machine::proto::over_limit::What;
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let app = machine(&api, &proof, &mut running, address).await;
        let long = || named(&"n".repeat(129));
        let blocks = || {
            Some(AddressBlocks {
                blocks: (0..17).map(|at| format!("192.0.2.{at}")).collect(),
            })
        };

        let mut networks = NetworkClient::with_interceptor(api.clone(), proof.clone());
        let network = networks
            .create(network::CreateRequest {
                extern_: None,
                described: named("ok"),
                range: None,
            })
            .await
            .unwrap()
            .into_inner();
        over(
            networks
                .create(network::CreateRequest {
                    extern_: None,
                    described: long(),
                    range: None,
                })
                .await,
            What::Name,
            "network.create",
        );
        over(
            networks
                .update(network::UpdateRequest {
                    extern_: None,
                    network: network.id.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "network.update",
        );

        let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
        let mut machines = MachineClient::with_interceptor(api.clone(), proof.clone());
        let placed = machines
            .get(machine::GetRequest {
                machine: app.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        let boot = placed
            .shape
            .unwrap()
            .devices
            .into_iter()
            .find_map(|device| match device.kind {
                Some(device::Kind::Block(block)) => Some(block.disk),
                _ => None,
            })
            .unwrap();
        over(
            disks
                .create(disk::CreateRequest {
                    size: 1 << 30,
                    described: long(),
                })
                .await,
            What::Name,
            "disk.create",
        );
        over(
            disks
                .from_image(disk::FromImageRequest {
                    image: "docker.io/library/alpine:3".into(),
                    described: long(),
                    ..Default::default()
                })
                .await,
            What::Name,
            "disk.fromImage",
        );
        over(
            disks
                .from_url(disk::FromUrlRequest {
                    url: "https://example.com/disk.raw".into(),
                    described: long(),
                })
                .await,
            What::Name,
            "disk.fromUrl",
        );
        over(
            disks
                .copy(disk::CopyRequest {
                    disk: boot.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "disk.copy",
        );
        over(
            disks
                .update(disk::UpdateRequest {
                    disk: boot.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "disk.update",
        );

        over(
            machines
                .update(machine::UpdateRequest {
                    machine: app.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "machine.update",
        );
        over(
            machines
                .capture(machine::CaptureRequest {
                    machine: app.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "machine.capture",
        );
        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .unwrap();
        let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
        NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry())
            .propose(ProposeRequest {
                from: "worker-0".to_owned(),
                change: Some(Change {
                    change: Some(change::Change::Reported(Reported {
                        reported: Some(reported::Reported::Transition(
                            virtax_cluster::proto::Transition {
                                machine: app.clone(),
                                to: virtax_machine::proto::Phase::Running as i32,
                                on: String::new(),
                            },
                        )),
                        ..Default::default()
                    })),
                }),
                trace: None,
            })
            .await
            .unwrap();
        let point = machines
            .capture(machine::CaptureRequest {
                machine: app.clone(),
                described: named("ok"),
            })
            .await
            .unwrap()
            .into_inner();
        over(
            PointClient::with_interceptor(api.clone(), proof.clone())
                .update(point::UpdateRequest {
                    point: point.id.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "point.update",
        );

        let mut ports = PortClient::with_interceptor(api.clone(), proof.clone());
        let asking =
            |described: Option<Described>, from: Option<AddressBlocks>| port::AllocateRequest {
                range: "edge".to_owned(),
                protocol: Protocol::Tcp as i32,
                described,
                from,
                ..Default::default()
            };
        over(
            ports.allocate(asking(long(), None)).await,
            What::Name,
            "port.allocate",
        );
        over(
            ports.allocate(asking(None, blocks())).await,
            What::From,
            "port.allocate",
        );
        let port = ports
            .allocate(asking(named("ok"), None))
            .await
            .unwrap()
            .into_inner();
        over(
            ports
                .update(port::UpdateRequest {
                    port: port.id.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "port.update",
        );
        over(
            ports
                .allow(port::AllowRequest {
                    port: port.id.clone(),
                    from: blocks(),
                })
                .await,
            What::From,
            "port.allow",
        );

        let mut gateways = GatewayClient::with_interceptor(api.clone(), proof.clone());
        let opening =
            |described: Option<Described>, from: Option<AddressBlocks>| gateway::CreateRequest {
                range: "edge".to_owned(),
                port: one(2222),
                described,
                from,
                ..Default::default()
            };
        over(
            gateways.create(opening(long(), None)).await,
            What::Name,
            "gateway.create",
        );
        over(
            gateways.create(opening(None, blocks())).await,
            What::From,
            "gateway.create",
        );
        over(
            gateways
                .create(gateway::CreateRequest {
                    keys: vec![gateway::GatewayKey {
                        key: KEY.to_owned(),
                        name: Some("n".repeat(129)),
                        ..Default::default()
                    }],
                    ..opening(None, None)
                })
                .await,
            What::Name,
            "gateway.create keys",
        );
        let made = gateways
            .create(opening(named("ok"), None))
            .await
            .unwrap()
            .into_inner();
        over(
            gateways
                .update(gateway::UpdateRequest {
                    gateway: made.id.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "gateway.update",
        );
        over(
            gateways
                .allow(gateway::AllowRequest {
                    gateway: made.id.clone(),
                    from: blocks(),
                })
                .await,
            What::From,
            "gateway.allow",
        );
        over(
            gateways
                .authorize(gateway::AuthorizeRequest {
                    gateway: made.id.clone(),
                    key: KEY.to_owned(),
                    users: Vec::new(),
                    described: long(),
                })
                .await,
            What::Name,
            "gateway.authorize",
        );

        let mut zones = ZoneClient::with_interceptor(api.clone(), proof.clone());
        over(
            zones
                .create(zone::CreateRequest {
                    domain: "limits.example".into(),
                    described: long(),
                })
                .await,
            What::Name,
            "zone.create",
        );
        let zone = zones
            .create(zone::CreateRequest {
                domain: "limits.example".into(),
                described: named("ok"),
            })
            .await
            .unwrap()
            .into_inner();
        over(
            zones
                .update(zone::UpdateRequest {
                    zone: zone.id.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "zone.update",
        );

        let mut hosts = HostClient::with_interceptor(api.clone(), proof.clone());
        let hosting =
            |described: Option<Described>, from: Option<AddressBlocks>| host::CreateRequest {
                hostname: "h.limits.example".to_owned(),
                to: Some(HostTarget {
                    machine: app.clone(),
                    port: 80,
                }),
                described,
                from,
                ..Default::default()
            };
        over(
            hosts.create(hosting(long(), None)).await,
            What::Name,
            "host.create",
        );
        over(
            hosts.create(hosting(None, blocks())).await,
            What::From,
            "host.create",
        );
        let host = hosts
            .create(hosting(named("ok"), None))
            .await
            .unwrap()
            .into_inner();
        over(
            hosts
                .update(host::UpdateRequest {
                    host: host.id.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "host.update",
        );
        over(
            hosts
                .allow(host::AllowRequest {
                    host: host.id.clone(),
                    from: blocks(),
                })
                .await,
            What::From,
            "host.allow",
        );

        let mut certificates = CertificateClient::with_interceptor(api.clone(), proof.clone());
        over(
            certificates
                .issue(certificate::IssueRequest {
                    hostnames: vec!["c.limits.example".into()],
                    issuer: "own".into(),
                    described: long(),
                })
                .await,
            What::Name,
            "certificate.issue",
        );
        let issued = certificates
            .issue(certificate::IssueRequest {
                hostnames: vec!["c.limits.example".into()],
                issuer: "own".into(),
                described: named("ok"),
            })
            .await
            .unwrap()
            .into_inner();
        over(
            certificates
                .update(certificate::UpdateRequest {
                    certificate: issued.id.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "certificate.update",
        );

        let mut secrets = SecretClient::with_interceptor(api.clone(), proof.clone());
        over(
            secrets
                .create_store(secret::CreateStoreRequest {
                    secrets: Default::default(),
                    described: long(),
                })
                .await,
            What::Name,
            "secret.createStore",
        );
        let store = secrets
            .create_store(secret::CreateStoreRequest {
                secrets: [
                    (
                        "cert".to_owned(),
                        include_bytes!("fixtures/certificate.pem").to_vec(),
                    ),
                    (
                        "key".to_owned(),
                        include_bytes!("fixtures/key.pem").to_vec(),
                    ),
                    ("password".to_owned(), b"p".to_vec()),
                ]
                .into(),
                described: named("ok"),
            })
            .await
            .unwrap()
            .into_inner();
        over(
            secrets
                .update_store(secret::UpdateStoreRequest {
                    store: store.id.clone(),
                    described: long(),
                })
                .await,
            What::Name,
            "secret.updateStore",
        );
        let reference = |name: &str| {
            Some(virtax_machine::proto::SecretRef {
                store: store.id.clone(),
                name: name.to_owned(),
            })
        };
        over(
            certificates
                .given(certificate::GivenRequest {
                    certificate: reference("cert"),
                    key: reference("key"),
                    described: long(),
                })
                .await,
            What::Name,
            "certificate.given",
        );

        let mut registries = RegistryClient::with_interceptor(api.clone(), proof.clone());
        let crediting = |described: Option<Described>| registry::CreateRequest {
            registry: "registry.example.com".into(),
            username: "u".into(),
            password: Some(registry::create_request::Password::Secret(
                virtax_machine::proto::SecretRef {
                    store: store.id.clone(),
                    name: "password".into(),
                },
            )),
            described,
        };
        over(
            registries.create(crediting(long())).await,
            What::Name,
            "registryCredential.create",
        );
        let credential = registries
            .create(crediting(named("ok")))
            .await
            .unwrap()
            .into_inner();
        over(
            registries
                .update(registry::UpdateRequest {
                    credential: credential.id.clone(),
                    described: long(),
                    ..Default::default()
                })
                .await,
            What::Name,
            "registryCredential.update",
        );
    })
    .await
    .expect("the test ends in time");
}

#[tokio::test]
async fn a_given_certificate_is_read_from_its_two_secrets_and_refused_when_they_are_no_certificate_and_key()
 {
    use virtax_cluster::proto::NotACertificate;
    use virtax_control_api::secret;
    use virtax_control_api::secret::secret_client::SecretClient;
    use virtax_machine::proto::{NoSuchSecret, SecretRef};
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let store = SecretClient::with_interceptor(api.clone(), proof.clone())
            .create_store(secret::CreateStoreRequest {
                secrets: [
                    (
                        "cert".to_owned(),
                        include_bytes!("fixtures/certificate.pem").to_vec(),
                    ),
                    (
                        "key".to_owned(),
                        include_bytes!("fixtures/key.pem").to_vec(),
                    ),
                    ("nonsense".to_owned(), b"nonsense".to_vec()),
                    (
                        "another-key".to_owned(),
                        include_bytes!("fixtures/given/p256.key.pem").to_vec(),
                    ),
                    (
                        "rsa-key".to_owned(),
                        include_bytes!("fixtures/given/rsa.key.pem").to_vec(),
                    ),
                ]
                .into(),
                described: None,
            })
            .await
            .unwrap()
            .into_inner();
        let reference = |store: &str, name: &str| SecretRef {
            store: store.to_owned(),
            name: name.to_owned(),
        };
        let mut certificates = CertificateClient::with_interceptor(api.clone(), proof.clone());
        let mut given = async |certificate: SecretRef, key: SecretRef| {
            certificates
                .given(certificate::GivenRequest {
                    certificate: Some(certificate),
                    key: Some(key),
                    described: None,
                })
                .await
        };

        let made = given(reference(&store.id, "cert"), reference(&store.id, "key"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(made.hostnames, ["app.example.com", "*.preview.example.com"]);
        assert_eq!(made.expires.unwrap().seconds, 2_111_447_210);

        for (certificate, key) in [
            ("key", "key"),
            ("cert", "cert"),
            ("nonsense", "key"),
            ("cert", "another-key"),
            ("cert", "rsa-key"),
        ] {
            let refused = given(reference(&store.id, certificate), reference(&store.id, key))
                .await
                .expect_err("no certificate and key");
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
            assert_eq!(
                refused.message(),
                "the secrets do not hold a certificate and the key that goes with it"
            );
            assert_eq!(
                virtax_program::failure_detail::<NotACertificate>(
                    &refused,
                    "virtax.cluster.NotACertificate"
                ),
                Some(NotACertificate {
                    certificate: Some(reference(&store.id, certificate)),
                    key: Some(reference(&store.id, key)),
                })
            );
        }

        for (certificate, key, missing) in [
            (
                reference(&store.id, "cert"),
                reference(&store.id, "none"),
                reference(&store.id, "none"),
            ),
            (
                reference("sto_none", "cert"),
                reference(&store.id, "key"),
                reference("sto_none", "cert"),
            ),
            (
                reference(&store.id, "nonsense"),
                reference(&store.id, "none"),
                reference(&store.id, "none"),
            ),
        ] {
            let refused = given(certificate, key).await.expect_err("no such secret");
            assert_eq!(refused.code(), Code::NotFound, "{refused:?}");
            assert_eq!(refused.message(), "no such secret");
            assert_eq!(
                virtax_program::failure_detail::<NoSuchSecret>(
                    &refused,
                    "virtax.machine.NoSuchSecret"
                ),
                Some(NoSuchSecret {
                    secret: Some(missing),
                })
            );
        }
    })
    .await
    .unwrap();
}

fn rule(
    action: i32,
    to: &str,
    protocol: Option<i32>,
    ports: &[&str],
) -> virtax_machine::proto::Rule {
    virtax_machine::proto::Rule {
        action,
        to: to.to_owned(),
        protocol,
        ports: ports
            .iter()
            .map(|port| PortOrRange {
                port_or_range: match port.split_once('-') {
                    _ if *port == "unset" => None,
                    Some((from, to)) => Some(port_or_range::PortOrRange::Ports(PortRange {
                        from: from.parse().expect("a number"),
                        to: to.parse().expect("a number"),
                    })),
                    None => Some(port_or_range::PortOrRange::Port(
                        port.parse().expect("a number"),
                    )),
                },
            })
            .collect(),
    }
}

fn good(count: u32) -> Vec<virtax_machine::proto::Rule> {
    (0..count)
        .map(|at| rule(0, "10.0.0.0/8", None, &[&(1000 + at).to_string()]))
        .collect()
}

fn counted(count: usize, extra: &[&str]) -> Vec<String> {
    (0..count)
        .map(|at| format!("n{at}.internal"))
        .chain(extra.iter().map(|name| (*name).to_owned()))
        .collect()
}

fn long(length: usize) -> String {
    let mut name = String::new();
    while name.len() < length {
        if !name.is_empty() {
            name.push('.');
        }
        let left = (length - name.len()).min(63);
        name.push_str(&"a".repeat(left));
    }
    name
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

fn label(length: usize) -> String {
    format!("{}.internal", "a".repeat(length))
}

/// What control answered, written as the fake's twin test writes it.
fn answered(status: &tonic::Status) -> String {
    use virtax_machine::proto::{NoSuchMachine, NotAName, OverLimit, RuleNotRead};
    let shown = |name: &str| {
        if name.chars().count() > 40 {
            name.chars().count().to_string()
        } else {
            name.to_owned()
        }
    };
    if let Some(it) =
        virtax_program::failure_detail::<RuleNotRead>(status, "virtax.machine.RuleNotRead")
    {
        let what = it
            .what()
            .as_str_name()
            .trim_start_matches("WHAT_")
            .to_lowercase();
        return format!("rule-not-read:{}:{what}", it.rule);
    }
    if let Some(it) =
        virtax_program::failure_detail::<OverLimit>(status, "virtax.machine.OverLimit")
    {
        return format!(
            "over-limit:{}",
            it.what()
                .as_str_name()
                .trim_start_matches("WHAT_")
                .to_lowercase()
        );
    }
    if let Some(it) = virtax_program::failure_detail::<NotAName>(status, "virtax.machine.NotAName")
    {
        return format!("not-a-name:{}", shown(&it.name));
    }
    if let Some(it) = virtax_program::failure_detail::<NotGiven>(status, "virtax.NotGiven") {
        return format!("not-given:{}", it.field);
    }
    if virtax_program::failure_detail::<NoSuchMachine>(status, "virtax.machine.NoSuchMachine")
        .is_some()
    {
        return "no-such-machine".to_owned();
    }
    format!("{:?}: {}", status.code(), status.message())
}

/// The pairs of a net's rules and names: control's answers here, the TypeScript fake's in
/// sdk/typescript/test/fake-as-control.test.ts, one table in both, row for row in the same order.
#[allow(clippy::type_complexity)]
fn pairs() -> Vec<(
    &'static str,
    &'static str,
    Vec<(Vec<virtax_machine::proto::Rule>, Vec<String>)>,
    usize,
    &'static str,
)> {
    vec![
        (
            "create: rule 1 is no rule x 17 names",
            "create",
            vec![(
                [
                    vec![rule(0, "10.8.0.0/16", None, &[])],
                    vec![rule(0, "nope", None, &[])],
                ]
                .concat(),
                counted(17, &[]),
            )],
            0,
            "rule-not-read:1:to",
        ),
        (
            "plug: rule 1 is no rule x 17 names",
            "plug",
            vec![(
                [
                    vec![rule(0, "10.8.0.0/16", None, &[])],
                    vec![rule(0, "nope", None, &[])],
                ]
                .concat(),
                counted(17, &[]),
            )],
            0,
            "rule-not-read:1:to",
        ),
        (
            "plug on none: rule 1 is no rule x 17 names",
            "plug-none",
            vec![(
                [
                    vec![rule(0, "10.8.0.0/16", None, &[])],
                    vec![rule(0, "nope", None, &[])],
                ]
                .concat(),
                counted(17, &[]),
            )],
            0,
            "rule-not-read:1:to",
        ),
        (
            "create: net 1 has 17 names, net 2 a rule that is no rule",
            "create",
            vec![
                (Vec::new(), counted(17, &[])),
                ([vec![rule(0, "nope", None, &[])]].concat(), counted(0, &[])),
            ],
            0,
            "over-limit:names",
        ),
        (
            "create: 16 names with a_b x a 129-long machine name",
            "create",
            vec![(Vec::new(), counted(15, &["a_b"]))],
            129,
            "not-a-name:a_b",
        ),
        (
            "egress: 33 rules",
            "egress",
            vec![([good(33)].concat(), Vec::new())],
            0,
            "over-limit:rules",
        ),
        (
            "plug: action 7 x to nope",
            "plug",
            vec![([vec![rule(7, "nope", None, &[])]].concat(), counted(0, &[]))],
            0,
            "rule-not-read:0:action",
        ),
        (
            "plug-none: action 7 x to nope",
            "plug-none",
            vec![([vec![rule(7, "nope", None, &[])]].concat(), counted(0, &[]))],
            0,
            "rule-not-read:0:action",
        ),
        (
            "egress: action 7 x to nope",
            "egress",
            vec![([vec![rule(7, "nope", None, &[])]].concat(), counted(0, &[]))],
            0,
            "rule-not-read:0:action",
        ),
        (
            "egress-none: action 7 x to nope",
            "egress-none",
            vec![([vec![rule(7, "nope", None, &[])]].concat(), counted(0, &[]))],
            0,
            "rule-not-read:0:action",
        ),
        (
            "plug: to nope x protocol 9",
            "plug",
            vec![(
                [vec![rule(0, "nope", Some(9), &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "plug-none: to nope x protocol 9",
            "plug-none",
            vec![(
                [vec![rule(0, "nope", Some(9), &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "egress: to nope x protocol 9",
            "egress",
            vec![(
                [vec![rule(0, "nope", Some(9), &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "egress-none: to nope x protocol 9",
            "egress-none",
            vec![(
                [vec![rule(0, "nope", Some(9), &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "plug: protocol 9 x port 70000",
            "plug",
            vec![(
                [vec![rule(0, "10.0.0.0/8", Some(9), &["70000"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:protocol",
        ),
        (
            "plug-none: protocol 9 x port 70000",
            "plug-none",
            vec![(
                [vec![rule(0, "10.0.0.0/8", Some(9), &["70000"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:protocol",
        ),
        (
            "egress: protocol 9 x port 70000",
            "egress",
            vec![(
                [vec![rule(0, "10.0.0.0/8", Some(9), &["70000"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:protocol",
        ),
        (
            "egress-none: protocol 9 x port 70000",
            "egress-none",
            vec![(
                [vec![rule(0, "10.0.0.0/8", Some(9), &["70000"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:protocol",
        ),
        (
            "plug: port 0",
            "plug",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["0"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "plug-none: port 0",
            "plug-none",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["0"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "egress: port 0",
            "egress",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["0"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "egress-none: port 0",
            "egress-none",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["0"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "plug: span 9-3",
            "plug",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["9-3"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "plug-none: span 9-3",
            "plug-none",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["9-3"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "egress: span 9-3",
            "egress",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["9-3"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "egress-none: span 9-3",
            "egress-none",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["9-3"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "plug: a port that is neither",
            "plug",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["unset"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "plug-none: a port that is neither",
            "plug-none",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["unset"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "egress: a port that is neither",
            "egress",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["unset"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "egress-none: a port that is neither",
            "egress-none",
            vec![(
                [vec![rule(0, "10.0.0.0/8", None, &["unset"])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:ports",
        ),
        (
            "plug: 32 good and a 33rd that is no rule",
            "plug",
            vec![(
                [good(32), vec![rule(0, "nope", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:32:to",
        ),
        (
            "plug-none: 32 good and a 33rd that is no rule",
            "plug-none",
            vec![(
                [good(32), vec![rule(0, "nope", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:32:to",
        ),
        (
            "egress: 32 good and a 33rd that is no rule",
            "egress",
            vec![(
                [good(32), vec![rule(0, "nope", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:32:to",
        ),
        (
            "egress-none: 32 good and a 33rd that is no rule",
            "egress-none",
            vec![(
                [good(32), vec![rule(0, "nope", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:32:to",
        ),
        (
            "plug: 33 good x names with a_b",
            "plug",
            vec![([good(33)].concat(), counted(1, &["a_b"]))],
            0,
            "over-limit:rules",
        ),
        (
            "plug-none: 33 good x names with a_b",
            "plug-none",
            vec![([good(33)].concat(), counted(1, &["a_b"]))],
            0,
            "over-limit:rules",
        ),
        (
            "egress: 33 good x names with a_b",
            "egress",
            vec![([good(33)].concat(), counted(0, &[]))],
            0,
            "over-limit:rules",
        ),
        (
            "egress-none: 33 good x names with a_b",
            "egress-none",
            vec![([good(33)].concat(), counted(0, &[]))],
            0,
            "over-limit:rules",
        ),
        (
            "plug: an IPv6 zone",
            "plug",
            vec![(
                [vec![rule(0, "fe80::1%eth0", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "plug-none: an IPv6 zone",
            "plug-none",
            vec![(
                [vec![rule(0, "fe80::1%eth0", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "egress: an IPv6 zone",
            "egress",
            vec![(
                [vec![rule(0, "fe80::1%eth0", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "egress-none: an IPv6 zone",
            "egress-none",
            vec![(
                [vec![rule(0, "fe80::1%eth0", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "plug: a prefix of 33",
            "plug",
            vec![(
                [vec![rule(0, "10.0.0.0/33", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "plug-none: a prefix of 33",
            "plug-none",
            vec![(
                [vec![rule(0, "10.0.0.0/33", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "egress: a prefix of 33",
            "egress",
            vec![(
                [vec![rule(0, "10.0.0.0/33", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "egress-none: a prefix of 33",
            "egress-none",
            vec![(
                [vec![rule(0, "10.0.0.0/33", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "plug: a leading zero",
            "plug",
            vec![(
                [vec![rule(0, "010.0.0.1", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "plug-none: a leading zero",
            "plug-none",
            vec![(
                [vec![rule(0, "010.0.0.1", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "egress: a leading zero",
            "egress",
            vec![(
                [vec![rule(0, "010.0.0.1", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "egress-none: a leading zero",
            "egress-none",
            vec![(
                [vec![rule(0, "010.0.0.1", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "rule-not-read:0:to",
        ),
        (
            "plug: a prefix with a plus",
            "plug",
            vec![(
                [vec![rule(0, "10.0.0.0/+8", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "ok",
        ),
        (
            "plug-none: a prefix with a plus",
            "plug-none",
            vec![(
                [vec![rule(0, "10.0.0.0/+8", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "no-such-machine",
        ),
        (
            "egress: a prefix with a plus",
            "egress",
            vec![(
                [vec![rule(0, "10.0.0.0/+8", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "ok",
        ),
        (
            "egress-none: a prefix with a plus",
            "egress-none",
            vec![(
                [vec![rule(0, "10.0.0.0/+8", None, &[])]].concat(),
                counted(0, &[]),
            )],
            0,
            "no-such-machine",
        ),
        (
            "plug: 17 names with a_b",
            "plug",
            vec![(Vec::new(), counted(16, &["a_b"]))],
            0,
            "over-limit:names",
        ),
        (
            "plug-none: 17 names with a_b",
            "plug-none",
            vec![(Vec::new(), counted(16, &["a_b"]))],
            0,
            "over-limit:names",
        ),
        (
            "names: 17 names with a_b",
            "names",
            vec![(Vec::new(), counted(16, &["a_b"]))],
            0,
            "over-limit:names",
        ),
        (
            "names-none: 17 names with a_b",
            "names-none",
            vec![(Vec::new(), counted(16, &["a_b"]))],
            0,
            "over-limit:names",
        ),
        (
            "plug: a name of 253",
            "plug",
            vec![(Vec::new(), vec![long(253)])],
            0,
            "ok",
        ),
        (
            "plug-none: a name of 253",
            "plug-none",
            vec![(Vec::new(), vec![long(253)])],
            0,
            "no-such-machine",
        ),
        (
            "names: a name of 253",
            "names",
            vec![(Vec::new(), vec![long(253)])],
            0,
            "ok",
        ),
        (
            "names-none: a name of 253",
            "names-none",
            vec![(Vec::new(), vec![long(253)])],
            0,
            "no-such-machine",
        ),
        (
            "plug: a name of 254",
            "plug",
            vec![(Vec::new(), vec![long(254)])],
            0,
            "not-a-name:254",
        ),
        (
            "plug-none: a name of 254",
            "plug-none",
            vec![(Vec::new(), vec![long(254)])],
            0,
            "not-a-name:254",
        ),
        (
            "names: a name of 254",
            "names",
            vec![(Vec::new(), vec![long(254)])],
            0,
            "not-a-name:254",
        ),
        (
            "names-none: a name of 254",
            "names-none",
            vec![(Vec::new(), vec![long(254)])],
            0,
            "not-a-name:254",
        ),
        (
            "plug: a label of 63",
            "plug",
            vec![(Vec::new(), vec![label(63)])],
            0,
            "ok",
        ),
        (
            "plug-none: a label of 63",
            "plug-none",
            vec![(Vec::new(), vec![label(63)])],
            0,
            "no-such-machine",
        ),
        (
            "names: a label of 63",
            "names",
            vec![(Vec::new(), vec![label(63)])],
            0,
            "ok",
        ),
        (
            "names-none: a label of 63",
            "names-none",
            vec![(Vec::new(), vec![label(63)])],
            0,
            "no-such-machine",
        ),
        (
            "plug: a label of 64",
            "plug",
            vec![(Vec::new(), vec![label(64)])],
            0,
            "not-a-name:73",
        ),
        (
            "plug-none: a label of 64",
            "plug-none",
            vec![(Vec::new(), vec![label(64)])],
            0,
            "not-a-name:73",
        ),
        (
            "names: a label of 64",
            "names",
            vec![(Vec::new(), vec![label(64)])],
            0,
            "not-a-name:73",
        ),
        (
            "names-none: a label of 64",
            "names-none",
            vec![(Vec::new(), vec![label(64)])],
            0,
            "not-a-name:73",
        ),
        (
            "plug: x.internal..",
            "plug",
            vec![(Vec::new(), names(&["x.internal.."]))],
            0,
            "not-a-name:x.internal..",
        ),
        (
            "plug-none: x.internal..",
            "plug-none",
            vec![(Vec::new(), names(&["x.internal.."]))],
            0,
            "not-a-name:x.internal..",
        ),
        (
            "names: x.internal..",
            "names",
            vec![(Vec::new(), names(&["x.internal.."]))],
            0,
            "not-a-name:x.internal..",
        ),
        (
            "names-none: x.internal..",
            "names-none",
            vec![(Vec::new(), names(&["x.internal.."]))],
            0,
            "not-a-name:x.internal..",
        ),
        (
            "plug: -a.internal",
            "plug",
            vec![(Vec::new(), names(&["-a.internal"]))],
            0,
            "ok",
        ),
        (
            "plug-none: -a.internal",
            "plug-none",
            vec![(Vec::new(), names(&["-a.internal"]))],
            0,
            "no-such-machine",
        ),
        (
            "names: -a.internal",
            "names",
            vec![(Vec::new(), names(&["-a.internal"]))],
            0,
            "ok",
        ),
        (
            "names-none: -a.internal",
            "names-none",
            vec![(Vec::new(), names(&["-a.internal"]))],
            0,
            "no-such-machine",
        ),
        (
            "plug: é.internal",
            "plug",
            vec![(Vec::new(), names(&["é.internal"]))],
            0,
            "not-a-name:é.internal",
        ),
        (
            "plug-none: é.internal",
            "plug-none",
            vec![(Vec::new(), names(&["é.internal"]))],
            0,
            "not-a-name:é.internal",
        ),
        (
            "names: é.internal",
            "names",
            vec![(Vec::new(), names(&["é.internal"]))],
            0,
            "not-a-name:é.internal",
        ),
        (
            "names-none: é.internal",
            "names-none",
            vec![(Vec::new(), names(&["é.internal"]))],
            0,
            "not-a-name:é.internal",
        ),
        (
            "plug: an empty name",
            "plug",
            vec![(Vec::new(), names(&["x.internal", ""]))],
            0,
            "not-given:device.net.names[1]",
        ),
        (
            "plug-none: an empty name",
            "plug-none",
            vec![(Vec::new(), names(&["x.internal", ""]))],
            0,
            "not-given:device.net.names[1]",
        ),
        (
            "names: an empty name",
            "names",
            vec![(Vec::new(), names(&["x.internal", ""]))],
            0,
            "not-given:names[1]",
        ),
        (
            "names-none: an empty name",
            "names-none",
            vec![(Vec::new(), names(&["x.internal", ""]))],
            0,
            "not-given:names[1]",
        ),
        (
            "create: an empty name",
            "create",
            vec![(Vec::new(), names(&["x.internal", ""]))],
            0,
            "not-given:devices[1].net.names[1]",
        ),
        (
            "create: names are kept lowered and without the dot",
            "create-kept",
            vec![(Vec::new(), names(&["Web.Internal.", "x.internal"]))],
            0,
            "kept:web.internal,x.internal",
        ),
        (
            "plug: names are kept lowered and without the dot",
            "plug",
            vec![(Vec::new(), names(&["Web.Internal.", "x.internal"]))],
            0,
            "kept:web.internal,x.internal",
        ),
        (
            "names: names are kept lowered and without the dot",
            "names",
            vec![(Vec::new(), names(&["Web.Internal.", "x.internal"]))],
            0,
            "kept:web.internal,x.internal",
        ),
    ]
}

#[tokio::test]
async fn a_nets_rules_and_names_are_answered_as_the_typescript_fake_answers_them_row_for_row() {
    use virtax_machine::proto::{Egress, Rules, egress};
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let app = machine(&api, &proof, &mut running, address).await;
        let mut machines = MachineClient::with_interceptor(api.clone(), proof.clone());
        let placed = machines
            .get(machine::GetRequest {
                machine: app.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        let network = placed
            .shape
            .as_ref()
            .unwrap()
            .devices
            .iter()
            .find_map(|device| match &device.kind {
                Some(device::Kind::Net(net)) => Some(net.network.clone()),
                _ => None,
            })
            .unwrap();
        let net =
            |name: String, rules: Vec<virtax_machine::proto::Rule>, names: Vec<String>| Device {
                kind: Some(device::Kind::Net(NetDevice {
                    scope: None,
                    name,
                    network: network.clone(),
                    address: None,
                    egress: (!rules.is_empty()).then_some(Egress {
                        egress: Some(egress::Egress::Rules(Rules { rules })),
                    }),
                    names,
                })),
            };
        let start = |disk: String| {
            Some(Start {
                from: Some(start::From::Oci(Box::new(FromOci {
                    disk,
                    size: Some(Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: None,
                    }),
                    inside: Some(Inside {
                        run: Some(Run {
                            command: vec!["sleep".to_owned(), "infinity".to_owned()],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                }))),
            })
        };
        let names_of = |placed: &virtax_cluster::proto::Placed, name: &str| {
            placed
                .shape
                .iter()
                .flat_map(|shape| &shape.devices)
                .find_map(|device| match &device.kind {
                    Some(device::Kind::Net(net)) if net.name == name => Some(net.names.join(",")),
                    _ => None,
                })
                .unwrap_or_default()
        };
        let mut answers = Vec::new();
        for (at, (label, call, nets, name, _)) in pairs().into_iter().enumerate() {
            let plugged = format!("p{at}");
            let machine_of = |call: &str| {
                if call.ends_with("-none") {
                    "mch_none".to_owned()
                } else {
                    app.clone()
                }
            };
            let (rules, names) = nets[0].clone();
            let answer = match call {
                "create" | "create-kept" => {
                    let disk = if call == "create-kept" {
                        ready_disk(&api, &proof, &mut running, address).await
                    } else {
                        "dsk_none".to_owned()
                    };
                    let mut devices = vec![net("eth0".to_owned(), Vec::new(), Vec::new())];
                    devices.extend(
                        nets.into_iter()
                            .enumerate()
                            .map(|(k, (rules, names))| net(format!("c{k}"), rules, names)),
                    );
                    machines
                        .create(machine::CreateRequest {
                            start: start(disk),
                            described: (name > 0).then(|| "n".repeat(name)).map(|name| Described {
                                name: Some(name),
                                labels: None,
                                tags: None,
                            }),
                            devices,
                            on: None,
                        })
                        .await
                        .map(|made| format!("kept:{}", names_of(made.get_ref(), "c0")))
                }
                "plug" | "plug-none" => machines
                    .plug(machine::PlugRequest {
                        machine: machine_of(call),
                        device: Some(net(plugged.clone(), rules, names)),
                    })
                    .await
                    .map(|made| format!("kept:{}", names_of(made.get_ref(), &plugged))),
                "names" | "names-none" => machines
                    .names(machine::NamesRequest {
                        machine: machine_of(call),
                        net: "eth0".to_owned(),
                        names,
                    })
                    .await
                    .map(|made| format!("kept:{}", names_of(made.get_ref(), "eth0"))),
                _ => machines
                    .egress(machine::EgressRequest {
                        machine: machine_of(call),
                        net: "eth0".to_owned(),
                        egress: Some(Egress {
                            egress: Some(egress::Egress::Rules(Rules { rules })),
                        }),
                    })
                    .await
                    .map(|_| "ok".to_owned()),
            };
            answers.push((
                label,
                match answer {
                    Ok(kept) => kept,
                    Err(status) => answered(&status),
                },
            ));
        }
        let expected: Vec<(&str, String)> = pairs()
            .into_iter()
            .map(|(label, _, _, _, expect)| (label, expect.to_owned()))
            .collect();
        let answers: Vec<(&str, String)> = answers
            .into_iter()
            .zip(&expected)
            .map(|((label, answer), (_, expect))| {
                (
                    label,
                    if answer.starts_with("kept:") && !expect.starts_with("kept:") {
                        "ok".to_owned()
                    } else {
                        answer
                    },
                )
            })
            .collect();
        assert_eq!(answers, expected);
    })
    .await
    .expect("the test ends in time");
}

async fn ready_disk(
    api: &Channel,
    proof: &virtax_control_api::proof::Proof,
    running: &mut Running,
    address: Ipv4Addr,
) -> String {
    let key: NodeKey = toml::Value::String("node-key".to_owned())
        .try_into()
        .expect("the disk is made");
    let nodes_at = tcp(running, SocketAddr::new(address.into(), ports::NODES)).await;
    let mut up = NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry());
    let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
    let made = disks
        .create(disk::CreateRequest {
            size: 1 << 30,
            described: named("kept"),
        })
        .await
        .expect("the disk is made")
        .into_inner();
    up.propose(ProposeRequest {
        from: "worker-0".to_owned(),
        change: Some(Change {
            change: Some(change::Change::Reported(Reported {
                reported: Some(reported::Reported::Ready(ReadyDisk {
                    disk: made.id.clone(),
                    size: 0,
                    says: None,
                })),
                ..Default::default()
            })),
        }),
        trace: None,
    })
    .await
    .expect("the disk is made");
    disks
        .ready(disk::ReadyRequest {
            disk: made.id.clone(),
        })
        .await
        .expect("the disk is made");
    made.id
}

/// What control answers of networks, ranges, ports and gateways comes from
/// the tables of the state it holds: two of each made, each got by its id
/// and listed in the order made, and a range's holder from the state.
#[tokio::test]
async fn networks_ranges_ports_and_gateways_are_answered_from_the_state_held() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;

        let mut networks = NetworkClient::with_interceptor(api.clone(), proof.clone());
        let mut made = Vec::new();
        for name in ["first", "second", "third"] {
            let network = networks
                .create(network::CreateRequest {
                    extern_: None,
                    described: named(name),
                    range: None,
                })
                .await
                .unwrap()
                .into_inner();
            made.push(network.id);
        }
        let listed: Vec<String> = networks
            .list(network::ListRequest::default())
            .await
            .unwrap()
            .into_inner()
            .networks
            .into_iter()
            .map(|network| network.id)
            .collect();
        assert_eq!(listed, made, "networks in the order made");
        for id in &made {
            let got = networks
                .get(network::GetRequest {
                    network: id.clone(),
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(&got.id, id);
        }

        let mut ports = PortClient::with_interceptor(api.clone(), proof.clone());
        let mut allocated = Vec::new();
        for (address, number) in [("203.0.113.1", 443), ("203.0.113.0", 80)] {
            let port = ports
                .allocate(port::AllocateRequest {
                    range: "edge".to_owned(),
                    protocol: Protocol::Tcp as i32,
                    address: Some(address.to_owned()),
                    port: one(number),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            allocated.push(port.id);
        }
        let listed: Vec<String> = ports
            .list(port::ListRequest::default())
            .await
            .unwrap()
            .into_inner()
            .ports
            .into_iter()
            .map(|port| port.id)
            .collect();
        assert_eq!(listed, allocated, "ports in the order allocated");
        for id in &allocated {
            let got = ports
                .get(port::GetRequest { port: id.clone() })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(&got.id, id);
        }

        let mut gateways = GatewayClient::with_interceptor(api.clone(), proof.clone());
        let mut opened = Vec::new();
        for number in [2222, 2223] {
            let gateway = gateways
                .create(gateway::CreateRequest {
                    range: "edge".to_owned(),
                    port: one(number),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            opened.push(gateway.id);
        }
        let listed: Vec<String> = gateways
            .list(gateway::ListRequest::default())
            .await
            .unwrap()
            .into_inner()
            .gateways
            .into_iter()
            .map(|gateway| gateway.id)
            .collect();
        assert_eq!(listed, opened, "gateways in the order made");
        for id in &opened {
            let got = gateways
                .get(gateway::GetRequest {
                    gateway: id.clone(),
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(&got.id, id);
        }

        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .expect("the node key");
        let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
        let mut up = NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry());
        up.propose(ProposeRequest {
            from: "ctl-0".to_owned(),
            trace: None,
            change: Some(Change {
                change: Some(change::Change::HoldAddresses(
                    virtax_cluster::proto::HoldAddresses {
                        node: "ingress-0".to_owned(),
                        held: vec![virtax_cluster::proto::RangeHeld {
                            range: "edge".to_owned(),
                            address: "203.0.113.1".to_owned(),
                            r#use: virtax_cluster::proto::RangeUse::Ports as i32,
                            blocks: vec!["203.0.113.0/31".to_owned()],
                            only: Vec::new(),
                        }],
                        dns: None,
                    },
                )),
            }),
        })
        .await
        .expect("the hold is agreed");
        let mut ranges = RangeClient::with_interceptor(api.clone(), proof.clone());
        let edge = tokio::time::timeout(PATIENCE, async {
            loop {
                let edge = ranges
                    .get(range::GetRequest {
                        range: "edge".to_owned(),
                    })
                    .await
                    .unwrap()
                    .into_inner();
                if !edge.held.is_empty() {
                    return edge;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the range's holder is answered from the state");
        let held: Vec<(String, String)> = edge
            .held
            .iter()
            .map(|held| (held.address.clone(), held.by.clone()))
            .collect();
        assert_eq!(held, [("203.0.113.1".to_owned(), "ingress-0".to_owned())]);
        let listed = ranges
            .list(range::ListRequest {})
            .await
            .unwrap()
            .into_inner();
        let listed_held: Vec<(String, String)> = listed
            .ranges
            .iter()
            .filter(|range| range.name == "edge")
            .flat_map(|range| &range.held)
            .map(|held| (held.address.clone(), held.by.clone()))
            .collect();
        assert_eq!(
            listed_held,
            [("203.0.113.1".to_owned(), "ingress-0".to_owned())],
            "the list holds the holder too"
        );
    })
    .await
    .expect("the test finishes within two minutes");
}

/// A network connected to a fabric through the control API: what the
/// caller says of the fabric is judged for its form where the request comes
/// in and nothing is proposed for a wrong one; a range is needed and is
/// judged by the cluster; the network is answered with what is seen of it,
/// nothing yet; its targets change; a network of the cluster's own is never
/// connected afterwards.
#[tokio::test]
async fn a_network_is_connected_to_a_fabric_through_the_api_and_judged_where_the_spec_says() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let mut networks = NetworkClient::with_interceptor(api.clone(), proof.clone());
        let evpn = |vni: u32, import: &str| virtax_machine::proto::Extern {
            kind: Some(virtax_machine::proto::extern_::Kind::Evpn(
                virtax_machine::proto::Evpn {
                    vni,
                    import: vec![import.to_owned()],
                    export: vec!["65000:10042".to_owned()],
                },
            )),
        };
        let create = |extern_, range: Option<&str>| network::CreateRequest {
            described: None,
            range: range.map(str::to_owned),
            extern_: Some(extern_),
        };
        let names = |status: &tonic::Status, name: &str| {
            virtax_program::failure_detail::<virtax_machine::proto::NoRangeGiven>(status, name)
                .is_some()
        };
        for (request, failure) in [
            (
                create(evpn(0, "65000:1"), Some("172.16.4.0/24")),
                "virtax.machine.NotAVni",
            ),
            (
                create(evpn(10042, "nope"), Some("172.16.4.0/24")),
                "virtax.machine.NotATarget",
            ),
        ] {
            let refused = networks.create(request).await.expect_err("refused");
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
            assert!(names(&refused, failure), "{refused:?}");
        }
        let none = networks
            .list(network::ListRequest::default())
            .await
            .expect("the networks")
            .into_inner();
        assert!(
            none.networks.is_empty(),
            "nothing was proposed for a wrong form"
        );
        let refused = networks
            .create(create(evpn(10042, "65000:1"), None))
            .await
            .expect_err("a connected network needs a range");
        assert!(
            names(&refused, "virtax.machine.NoRangeGiven"),
            "{refused:?}"
        );
        let made = networks
            .create(create(evpn(10042, "65000:1"), Some("172.16.4.0/24")))
            .await
            .expect("connected")
            .into_inner();
        let read = networks
            .get(network::GetRequest {
                network: made.id.clone(),
            })
            .await
            .expect("read back")
            .into_inner();
        let Some(virtax_machine::proto::extern_seen::Kind::Evpn(seen)) =
            read.extern_.and_then(|extern_| extern_.kind)
        else {
            panic!("read as connected");
        };
        assert_eq!(seen.vni, 10042);
        assert_eq!(
            seen.routes,
            Some(virtax_machine::proto::Routes::default()),
            "no host has spoken of it: 0 routes"
        );
        assert_eq!(seen.said, None, "and no time");
        let retarget = |network: String| network::UpdateRequest {
            network,
            described: None,
            extern_: Some(virtax_machine::proto::ExternChange {
                kind: Some(virtax_machine::proto::extern_change::Kind::Evpn(
                    virtax_machine::proto::EvpnChange {
                        import: Some(virtax_machine::proto::Targets {
                            targets: vec!["65000:7".to_owned()],
                        }),
                        export: None,
                    },
                )),
            }),
        };
        networks
            .update(retarget(made.id.clone()))
            .await
            .expect("its targets change");
        let own = networks
            .create(network::CreateRequest::default())
            .await
            .expect("a network of the cluster's own")
            .into_inner();
        let refused = networks
            .update(retarget(own.id.clone()))
            .await
            .expect_err("never connected afterwards");
        assert!(
            names(&refused, "virtax.machine.NotConnected"),
            "{refused:?}"
        );
        drop(running);
    })
    .await
    .expect("within two minutes");
}
