#![cfg(feature = "serde")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use fake::{Fake, lock};
use prost::Message;
use virtax_client::shape;
use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

fn at() -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp {
        seconds: 1_796_000_592,
        nanos: 250_000_000,
    })
}

fn shape_of_everything() -> model::Shape {
    model::Shape {
        cpus: 2,
        memory: 1 << 30,
        most: Some(model::Most { cpus: 4, memory: 0 }),
        kind: model::Kind::Oci.into(),
        devices: vec![
            model::Device {
                kind: Some(model::device::Kind::Block(model::BlockDevice {
                    name: "boot".into(),
                    disk: "dsk_1".into(),
                    mount_at: Some("/data".into()),
                })),
            },
            model::Device {
                kind: Some(model::device::Kind::Net(model::NetDevice {
                    scope: None,
                    name: "main".into(),
                    network: "net_1".into(),
                    address: Some("10.0.0.2".into()),
                    egress: Some(model::Egress {
                        egress: Some(model::egress::Egress::Rules(model::Rules {
                            rules: vec![model::Rule {
                                action: model::rule::Action::Deny.into(),
                                to: "0.0.0.0/0".into(),
                                protocol: Some(model::rule::Protocol::Tcp.into()),
                                ports: vec![
                                    model::PortOrRange {
                                        port_or_range: Some(
                                            model::port_or_range::PortOrRange::Port(22),
                                        ),
                                    },
                                    model::PortOrRange {
                                        port_or_range: Some(
                                            model::port_or_range::PortOrRange::Ports(
                                                model::PortRange { from: 80, to: 90 },
                                            ),
                                        ),
                                    },
                                ],
                            }],
                        })),
                    }),
                    names: vec!["db".into()],
                })),
            },
            model::Device {
                kind: Some(model::device::Kind::Net(model::NetDevice {
                    scope: None,
                    name: "out".into(),
                    network: "net_2".into(),
                    address: None,
                    egress: Some(model::Egress {
                        egress: Some(model::egress::Egress::Everything(false)),
                    }),
                    names: vec![],
                })),
            },
        ],
    }
}

fn inside_of_everything() -> model::Inside {
    model::Inside {
        run: Some(model::Run {
            command: vec!["nginx".into()],
            args: vec![],
            workdir: Some("/app".into()),
            user: None,
            when_it_ends: Some(model::WhenItEnds::RestartOnFailure.into()),
            stop_signal: Some("QUIT".into()),
        }),
        environment: Some(model::Environment {
            env: [
                (
                    "A".to_owned(),
                    model::EnvValue {
                        env_value: Some(model::env_value::EnvValue::Value("1".into())),
                    },
                ),
                (
                    "K".to_owned(),
                    model::EnvValue {
                        env_value: Some(model::env_value::EnvValue::Secret(model::SecretRef {
                            store: "sto_1".into(),
                            name: "KEY".into(),
                        })),
                    },
                ),
            ]
            .into(),
            env_from: vec!["sto_2".into()],
            files: vec![model::SecretFile {
                path: "/run/s".into(),
                secret: Some(model::SecretRef {
                    store: "sto_1".into(),
                    name: "F".into(),
                }),
                mode: Some(0o400),
                user: None,
            }],
        }),
        services: vec![model::UsesService {
            service: "metrics".into(),
            config: Some("{\"a\":1}".into()),
        }],
    }
}

fn machines() -> Vec<cluster::Placed> {
    let everything = cluster::Placed {
        arriving: None,
        id: "mch_1".into(),
        name: "web".into(),
        labels: [("team".to_owned(), "web".to_owned())].into(),
        tags: vec!["blue".into()],
        made: at(),
        shape: Some(shape_of_everything()),
        inside: Some(inside_of_everything()),
        ended: Some(cluster::placed::Ended::Code(3)),
        on: Some("worker-1".into()),
        phase: model::Phase::Running.into(),
        wanted: model::Phase::Hibernated.into(),
        from: Some("pnt_1".into()),
        waiting: Some("its memory".into()),
        moving: Some("worker-2".into()),
        gently: Some(10),
        called_off: Some(cluster::LastCalledOff {
            doing: cluster::Doing::Hibernation.into(),
            why: "no room".into(),
            at: at(),
        }),
        held_still_at_most: None,
    };
    let mut efi = everything.clone();
    efi.id = "mch_2".into();
    efi.inside = None;
    efi.ended = Some(cluster::placed::Ended::Signal("KILL".into()));
    efi.labels.clear();
    efi.tags.clear();
    efi.on = None;
    efi.called_off = None;
    efi.made = None;
    efi.name = String::new();
    let efi_shape = efi.shape.as_mut().unwrap();
    efi_shape.most = None;
    efi_shape.kind = model::Kind::Efi.into();
    vec![
        everything,
        efi,
        fake::placed("mch_3", model::Phase::Stopped),
    ]
}

fn compare(sdk: serde_json::Value, wire: &impl Message, name: &str) {
    let shaped = shape::answer(wire, name);
    assert_eq!(sdk, shaped, "\n sdk: {sdk}\nwire: {shaped}");
}

#[tokio::test]
async fn a_machine_is_the_same_json_as_the_apis() {
    let (fake, client) = Fake::start().await;
    for placed in machines() {
        fake.state.put(placed.clone());
        let machine = client.machines().get(placed.id.as_str()).await.unwrap();
        compare(
            serde_json::to_value(&machine).unwrap(),
            &placed,
            "virtax.cluster.Placed",
        );
    }
    fake.state.put(machines()[0].clone());
    let wanted = client.machine("mch_1").stop().await.unwrap();
    let mut json = serde_json::to_value(&wanted).unwrap();
    assert_eq!(json["wanted"], "stopped");
    json["gently"] = 10.into();
    compare(
        json,
        &cluster::Wanted {
            machine: "mch_1".into(),
            wanted: model::Phase::Stopped.into(),
            gently: Some(10),
        },
        "virtax.cluster.Wanted",
    );
}

#[tokio::test]
async fn a_disk_a_network_and_a_point_are_the_same_json_as_the_apis() {
    let (fake, client) = Fake::start().await;
    let disks = [
        model::Disk {
            id: "dsk_1".into(),
            size: 20 << 30,
            ready: false,
            frozen: true,
            says: Some(model::ImageSays {
                image: "nginx".into(),
                command: vec!["nginx".into()],
                args: vec![],
                env: [("PATH".to_owned(), "/bin".to_owned())].into(),
                workdir: None,
                user: Some("www".into()),
                stop_signal: None,
            }),
            failed: Some("the image does not exist".into()),
            name: "web".into(),
            labels: [("a".to_owned(), "b".to_owned())].into(),
            tags: vec!["t".into()],
            made: at(),
            waiting: None,
            doubtful: Some("a layer it shares names another layer's place".into()),
        },
        model::Disk {
            id: "dsk_2".into(),
            ready: false,
            waiting: Some("fetching".into()),
            ..Default::default()
        },
        model::Disk {
            id: "dsk_3".into(),
            ready: true,
            size: 1 << 30,
            ..Default::default()
        },
    ];
    for disk in disks {
        lock(&fake.state.disks).insert(disk.id.clone(), disk.clone());
        let got = client.disks().get(disk.id.as_str()).await.unwrap();
        compare(
            serde_json::to_value(&got).unwrap(),
            &disk,
            "virtax.machine.Disk",
        );
    }

    let network = model::Network {
        extern_: None,
        id: "net_1".into(),
        name: "n".into(),
        labels: Default::default(),
        tags: vec![],
        made: at(),
        range: None,
    };
    lock(&fake.state.networks).insert(network.id.clone(), network.clone());
    let got = client.networks().get("net_1").await.unwrap();
    compare(
        serde_json::to_value(&got).unwrap(),
        &network,
        "virtax.machine.Network",
    );

    let points = [
        model::Point {
            id: "pnt_1".into(),
            of: "mch_1".into(),
            shape: Some(shape_of_everything()),
            disks: vec![model::PointDisk {
                name: "boot".into(),
                disk: "dsk_f".into(),
            }],
            ready: true,
            name: "p".into(),
            labels: Default::default(),
            tags: vec![],
            made: at(),
            inside: Some(inside_of_everything()),
            failed: None,
            doubtful: Some("a layer it shares names another layer's place".into()),
        },
        model::Point {
            id: "pnt_2".into(),
            of: "mch_1".into(),
            shape: Some(shape_of_everything()),
            failed: Some("its machine stopped".into()),
            ..Default::default()
        },
    ];
    for point in points {
        lock(&fake.state.points).insert(point.id.clone(), point.clone());
        let got = client.points().get(point.id.as_str()).await.unwrap();
        compare(
            serde_json::to_value(&got).unwrap(),
            &point,
            "virtax.machine.Point",
        );
    }
}

#[tokio::test]
async fn a_failure_is_its_class_its_sentence_and_its_fields() {
    let (fake, client) = Fake::start().await;
    fake.fail(
        "Network.Get",
        fake::failure(
            tonic::Code::FailedPrecondition,
            "the machine cannot do this in the phase it is in",
            "virtax.machine.WrongPhase",
            model::WrongPhase {
                phase: model::Phase::Paused.into(),
                toward: Some(model::Phase::Running.into()),
            }
            .encode_to_vec(),
        ),
    );
    let error = client.networks().get("net_1").await.unwrap_err();
    assert_eq!(
        serde_json::to_value(&error).unwrap(),
        serde_json::json!({
            "failure": "conflict",
            "reason": "the machine cannot do this in the phase it is in",
            "phase": "paused",
            "toward": "running",
        })
    );
}

#[tokio::test]
async fn a_number_that_is_not_a_port_comes_back_as_it_was_asked() {
    let (fake, client) = Fake::start().await;
    let refused = |port: Option<u32>, ports: Option<model::PortRange>| {
        fake::failure(
            tonic::Code::InvalidArgument,
            "this is not a port, or not a span of ports",
            "virtax.control.port.NotAPort",
            virtax_client::api::port::NotAPort { port, ports }.encode_to_vec(),
        )
    };
    fake.fail("Network.Get", refused(Some(70000), None));
    let error = client.networks().get("net_1").await.unwrap_err();
    assert_eq!(
        serde_json::to_value(&error).unwrap(),
        serde_json::json!({
            "failure": "invalid",
            "reason": "this is not a port, or not a span of ports",
            "port": 70000,
        })
    );
    fake.fail(
        "Network.Get",
        refused(
            None,
            Some(model::PortRange {
                from: 65000,
                to: 65536,
            }),
        ),
    );
    let error = client.networks().get("net_1").await.unwrap_err();
    assert_eq!(
        serde_json::to_value(&error).unwrap(),
        serde_json::json!({
            "failure": "invalid",
            "reason": "this is not a port, or not a span of ports",
            "ports": { "from": 65000, "to": 65536 },
        })
    );
}

#[tokio::test]
async fn a_not_a_port_that_names_neither_a_port_nor_a_span_is_the_apis_own_failure_and_one_with_both_keeps_the_port()
 {
    let (fake, client) = Fake::start().await;
    let refused = |port: Option<u32>, ports: Option<model::PortRange>| {
        fake::failure(
            tonic::Code::InvalidArgument,
            "this is not a port, or not a span of ports",
            "virtax.control.port.NotAPort",
            virtax_client::api::port::NotAPort { port, ports }.encode_to_vec(),
        )
    };
    fake.fail("Network.Get", refused(None, None));
    let error = client.networks().get("net_1").await.unwrap_err();
    assert!(
        matches!(&error, virtax::Error::Invalid(virtax::Invalid::Other { name, reason })
            if name == "virtax.control.port.NotAPort" && reason == "this is not a port, or not a span of ports"),
        "{error:?}"
    );
    fake.fail(
        "Network.Get",
        refused(Some(70000), Some(model::PortRange { from: 1, to: 2 })),
    );
    let error = client.networks().get("net_1").await.unwrap_err();
    assert!(
        matches!(
            error,
            virtax::Error::Invalid(virtax::Invalid::NotAPort {
                asked: virtax::AskedPort::Port(70000)
            })
        ),
        "{error:?}"
    );
}
