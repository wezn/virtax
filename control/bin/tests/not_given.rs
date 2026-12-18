//! Every operation of the API refuses a request that leaves out a field it
//! needs, or holds a default its type does not allow, as NotGiven naming the
//! field by its path from the top of the request, before anything else is
//! looked at: each case leaves out one field and gives every field before it.

mod common;

use std::net::SocketAddr;

use tonic::Code;
use tonic::transport::Channel;
use virtax_cluster::proto as cl;
use virtax_control_api::proof::Proof;
use virtax_control_api::{
    PORT, access, certificate, cluster, disk, fs, gateway, guest_service, host, host_service,
    inside, issuer, machine, network, point, port, range, registry, secret, zone,
};
use virtax_machine::proto as model;
use virtax_program::testing::{Running, loopback, tcp};

struct Bench {
    api: Channel,
    proof: Proof,
    _running: Running,
    _directory: tempfile::TempDir,
}

async fn bench() -> Bench {
    let directory = tempfile::tempdir().expect("a directory");
    let address = loopback();
    let config = directory.path().join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"
            ranges = [{{ name = "ports", use = "ports", blocks = ["10.99.0.0/30"] }}]

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            keep = directory.path().join("keep").display()
        ),
    )
    .expect("the configuration is written");
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().expect("the path is UTF-8")],
    );
    let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
    let proof = common::operator(&config).await;
    Bench {
        api,
        proof,
        _running: running,
        _directory: directory,
    }
}

#[track_caller]
fn not_given(field: &str, refused: tonic::Status) {
    assert_eq!(
        refused.code(),
        Code::InvalidArgument,
        "{field}: {refused:?}"
    );
    assert_eq!(
        refused.message(),
        format!("the request leaves out {field}"),
        "{refused:?}"
    );
    let detail: virtax_machine::refused::NotGiven =
        virtax_program::failure_detail(&refused, "virtax.NotGiven")
            .expect("the refusal names the field");
    assert_eq!(detail.field, field);
}

macro_rules! case {
    ($field:expr, $call:expr) => {
        not_given($field, $call.await.expect_err($field))
    };
}

fn s(text: &str) -> String {
    text.to_owned()
}

fn secret_ref(store: &str, name: &str) -> Option<model::SecretRef> {
    Some(model::SecretRef {
        store: s(store),
        name: s(name),
    })
}

fn size(cpus: u32, memory: u64) -> Option<model::Size> {
    Some(model::Size {
        cpus,
        memory,
        most: None,
    })
}

fn oci(size: Option<model::Size>, inside: Option<model::Inside>) -> Option<model::Start> {
    Some(model::Start {
        from: Some(model::start::From::Oci(Box::new(model::FromOci {
            disk: s("dsk_x"),
            size,
            inside,
        }))),
    })
}

fn environment(environment: model::Environment) -> Option<model::Inside> {
    Some(model::Inside {
        environment: Some(environment),
        ..Default::default()
    })
}

fn value(value: &str) -> model::EnvValue {
    model::EnvValue {
        env_value: Some(model::env_value::EnvValue::Value(s(value))),
    }
}

fn file(path: &str, secret: Option<model::SecretRef>, user: Option<&str>) -> model::SecretFile {
    model::SecretFile {
        path: s(path),
        secret,
        mode: None,
        user: user.map(s),
    }
}

fn net(name: &str, network: &str, address: Option<&str>) -> model::NetDevice {
    model::NetDevice {
        scope: None,
        name: s(name),
        network: s(network),
        address: address.map(s),
        egress: None,
        names: Vec::new(),
    }
}

fn devices(kind: Option<model::device::Kind>) -> model::Device {
    model::Device { kind }
}

/// The device cases, each a device that leaves out one field, with the path
/// under `at` it is refused for.
fn device_cases(at: &str) -> Vec<(String, model::Device)> {
    use model::device::Kind;
    let block = |name: &str, disk: &str| {
        devices(Some(Kind::Block(model::BlockDevice {
            name: s(name),
            disk: s(disk),
            mount_at: None,
        })))
    };
    vec![
        (format!("{at}.kind"), devices(None)),
        (format!("{at}.block.name"), block("", "dsk_x")),
        (format!("{at}.block.disk"), block("data", "")),
        (
            format!("{at}.net.name"),
            devices(Some(Kind::Net(net("", "net_x", None)))),
        ),
        (
            format!("{at}.net.network"),
            devices(Some(Kind::Net(net("eth0", "", None)))),
        ),
        (
            format!("{at}.net.address"),
            devices(Some(Kind::Net(net("eth0", "net_x", Some(""))))),
        ),
        (
            format!("{at}.net.egress.egress"),
            devices(Some(Kind::Net(model::NetDevice {
                egress: Some(model::Egress { egress: None }),
                ..net("eth0", "net_x", None)
            }))),
        ),
        (
            format!("{at}.net.names[0]"),
            devices(Some(Kind::Net(model::NetDevice {
                names: vec![s("")],
                ..net("eth0", "net_x", None)
            }))),
        ),
    ]
}

/// The environment cases under `at`, each with the path it is refused for.
fn environment_cases(at: &str) -> Vec<(String, model::Environment)> {
    let with_env = |value: model::EnvValue| model::Environment {
        env: [(s("A"), value)].into(),
        ..Default::default()
    };
    let with_file = |file: model::SecretFile| model::Environment {
        files: vec![file],
        ..Default::default()
    };
    vec![
        (
            format!(r#"{at}.env["A"].env_value"#),
            with_env(model::EnvValue { env_value: None }),
        ),
        (
            format!(r#"{at}.env[""]"#),
            model::Environment {
                env: [(s(""), value("1"))].into(),
                ..Default::default()
            },
        ),
        (
            format!(r#"{at}.env["A"].secret.store"#),
            with_env(model::EnvValue {
                env_value: Some(model::env_value::EnvValue::Secret(model::SecretRef {
                    store: s(""),
                    name: s("N"),
                })),
            }),
        ),
        (
            format!(r#"{at}.env["A"].secret.name"#),
            with_env(model::EnvValue {
                env_value: Some(model::env_value::EnvValue::Secret(model::SecretRef {
                    store: s("sto_x"),
                    name: s(""),
                })),
            }),
        ),
        (
            format!("{at}.env_from[0]"),
            model::Environment {
                env: [(s("A"), value("1"))].into(),
                env_from: vec![s("")],
                ..Default::default()
            },
        ),
        (
            format!("{at}.files[0].path"),
            with_file(file("", secret_ref("sto_x", "F"), None)),
        ),
        (
            format!("{at}.files[0].secret"),
            with_file(file("/run/f", None, None)),
        ),
        (
            format!("{at}.files[0].secret.store"),
            with_file(file("/run/f", secret_ref("", "F"), None)),
        ),
        (
            format!("{at}.files[0].secret.name"),
            with_file(file("/run/f", secret_ref("sto_x", ""), None)),
        ),
        (
            format!("{at}.files[0].user"),
            with_file(file("/run/f", secret_ref("sto_x", "F"), Some(""))),
        ),
    ]
}

#[tokio::test]
async fn machine_requests_name_what_they_leave_out() {
    use machine::machine_client::MachineClient;
    let bench = bench().await;
    let mut m = MachineClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let create = |start: Option<model::Start>| machine::CreateRequest {
        start,
        described: None,
        devices: Vec::new(),
        on: None,
    };

    case!("start", m.create(create(None)));
    case!(
        "start.from",
        m.create(create(Some(model::Start { from: None })))
    );
    case!(
        "start.oci.disk",
        m.create(create(Some(model::Start {
            from: Some(model::start::From::Oci(Box::new(model::FromOci {
                disk: s(""),
                size: size(1, 1 << 30),
                inside: None,
            }))),
        })))
    );
    case!("start.oci.size", m.create(create(oci(None, None))));
    case!(
        "start.oci.size.cpus",
        m.create(create(oci(size(0, 1 << 30), None)))
    );
    case!(
        "start.oci.size.memory",
        m.create(create(oci(size(1, 0), None)))
    );
    for (field, most) in [
        (
            "start.oci.size.most.cpus",
            model::MostGiven {
                cpus: Some(0),
                memory: None,
            },
        ),
        (
            "start.oci.size.most.memory",
            model::MostGiven {
                cpus: None,
                memory: Some(0),
            },
        ),
    ] {
        case!(
            field,
            m.create(create(oci(
                Some(model::Size {
                    cpus: 1,
                    memory: 1 << 30,
                    most: Some(most),
                }),
                None,
            )))
        );
    }
    case!(
        "start.oci.inside.run.user",
        m.create(create(oci(
            size(1, 1 << 30),
            Some(model::Inside {
                run: Some(model::Run {
                    user: Some(s("")),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )))
    );
    for (field, given) in environment_cases("start.oci.inside.environment") {
        case!(
            &field,
            m.create(create(oci(size(1, 1 << 30), environment(given))))
        );
    }
    case!(
        "start.oci.inside.services[0].service",
        m.create(create(oci(
            size(1, 1 << 30),
            Some(model::Inside {
                services: vec![model::UsesService {
                    service: s(""),
                    config: None,
                }],
                ..Default::default()
            }),
        )))
    );
    let efi = |disk: &str, size: Option<model::Size>| {
        create(Some(model::Start {
            from: Some(model::start::From::Efi(model::FromEfi {
                disk: s(disk),
                size,
            })),
        }))
    };
    case!("start.efi.disk", m.create(efi("", size(1, 1 << 30))));
    case!("start.efi.size", m.create(efi("dsk_x", None)));
    case!(
        "start.efi.size.cpus",
        m.create(efi("dsk_x", size(0, 1 << 30)))
    );
    case!("start.efi.size.memory", m.create(efi("dsk_x", size(1, 0))));
    let from_point = |point: &str, disk: &str| {
        create(Some(model::Start {
            from: Some(model::start::From::Point(model::FromPoint {
                point: s(point),
                disk: s(disk),
            })),
        }))
    };
    case!("start.point.point", m.create(from_point("", "dsk_x")));
    case!("start.point.disk", m.create(from_point("pnt_x", "")));
    for (field, device) in device_cases("devices[1]") {
        let given = devices(Some(model::device::Kind::Net(net("eth9", "net_x", None))));
        case!(
            &field,
            m.create(machine::CreateRequest {
                devices: vec![given, device],
                ..create(oci(size(1, 1 << 30), None))
            })
        );
    }
    case!(
        "on",
        m.create(machine::CreateRequest {
            on: Some(s("")),
            ..create(oci(size(1, 1 << 30), None))
        })
    );

    case!(
        "on",
        m.list(machine::ListRequest {
            on: Some(s("")),
            ..Default::default()
        })
    );
    case!(
        "network",
        m.list(machine::ListRequest {
            network: Some(s("")),
            ..Default::default()
        })
    );
    case!(
        "disk",
        m.list(machine::ListRequest {
            disk: Some(s("")),
            ..Default::default()
        })
    );

    case!("machine", m.get(machine::GetRequest::default()));
    case!("machine", m.update(machine::UpdateRequest::default()));
    case!("machine", m.remove(machine::RemoveRequest::default()));
    case!("machine", m.start(machine::StartRequest::default()));
    case!("machine", m.stop(machine::StopRequest::default()));
    case!("machine", m.pause(machine::PauseRequest::default()));
    case!("machine", m.resume(machine::ResumeRequest::default()));
    case!("machine", m.hibernate(machine::HibernateRequest::default()));
    case!("machine", m.wake(machine::WakeRequest::default()));
    case!("machine", m.capture(machine::CaptureRequest::default()));
    case!("machine", m.back(machine::BackRequest::default()));
    case!("machine", m.moving(machine::MovingRequest::default()));
    case!("machine", m.r#move(machine::MoveRequest::default()));
    case!(
        "to",
        m.r#move(machine::MoveRequest {
            machine: s("mch_x"),
            to: Some(s("")),
            held_still_at_most: None,
        })
    );
    case!("machine", m.resize(machine::ResizeRequest::default()));
    case!(
        "cpus",
        m.resize(machine::ResizeRequest {
            machine: s("mch_x"),
            cpus: Some(0),
            memory: None,
        })
    );
    case!(
        "memory",
        m.resize(machine::ResizeRequest {
            machine: s("mch_x"),
            cpus: None,
            memory: Some(0),
        })
    );
    case!("machine", m.plug(machine::PlugRequest::default()));
    case!(
        "device",
        m.plug(machine::PlugRequest {
            machine: s("mch_x"),
            device: None,
        })
    );
    for (field, device) in device_cases("device") {
        case!(
            &field,
            m.plug(machine::PlugRequest {
                machine: s("mch_x"),
                device: Some(device),
            })
        );
    }
    case!("machine", m.unplug(machine::UnplugRequest::default()));
    case!(
        "name",
        m.unplug(machine::UnplugRequest {
            machine: s("mch_x"),
            name: s(""),
        })
    );
    case!("machine", m.names(machine::NamesRequest::default()));
    case!(
        "net",
        m.names(machine::NamesRequest {
            machine: s("mch_x"),
            ..Default::default()
        })
    );
    case!(
        "names[1]",
        m.names(machine::NamesRequest {
            machine: s("mch_x"),
            net: s("eth0"),
            names: vec![s("db"), s("")],
        })
    );
    case!("machine", m.egress(machine::EgressRequest::default()));
    case!(
        "net",
        m.egress(machine::EgressRequest {
            machine: s("mch_x"),
            ..Default::default()
        })
    );
    for (field, egress) in [
        ("egress", None),
        ("egress.egress", Some(model::Egress { egress: None })),
    ] {
        case!(
            field,
            m.egress(machine::EgressRequest {
                machine: s("mch_x"),
                net: s("eth0"),
                egress,
            })
        );
    }
}

#[tokio::test]
async fn inside_and_file_requests_name_what_they_leave_out() {
    use fs::fs_client::FsClient;
    use inside::inside_client::InsideClient;
    let bench = bench().await;
    let mut i = InsideClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut f = FsClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut console_client = machine::machine_client::MachineClient::with_interceptor(
        bench.api.clone(),
        bench.proof.clone(),
    );
    let console = |requests: Vec<machine::ConsoleRequest>| tokio_stream::iter(requests);
    case!(
        "machine",
        console_client.console(console(vec![machine::ConsoleRequest {
            request: Some(machine::console_request::Request::Typed(machine::Chunk {
                bytes: b"ls".to_vec(),
            })),
        }]))
    );
    case!(
        "machine",
        console_client.console(console(vec![machine::ConsoleRequest {
            request: Some(machine::console_request::Request::Machine(s(""))),
        }]))
    );

    let exec = |start: Option<inside::ExecStart>| {
        tokio_stream::iter(vec![inside::ExecRequest {
            request: start.map(inside::exec_request::Request::Start),
        }])
    };
    let command = |command: Vec<String>, user: Option<&str>| inside::Exec {
        command,
        user: user.map(s),
        ..Default::default()
    };
    case!("start", i.exec(exec(None)));
    case!(
        "start",
        i.exec(tokio_stream::iter(vec![inside::ExecRequest {
            request: Some(inside::exec_request::Request::Typed(inside::Typed {
                typed: Some(inside::typed::Typed::End(true)),
            })),
        }]))
    );
    case!(
        "start.machine",
        i.exec(exec(Some(inside::ExecStart {
            machine: s(""),
            exec: Some(command(vec![s("ls")], None)),
        })))
    );
    case!(
        "start.exec",
        i.exec(exec(Some(inside::ExecStart {
            machine: s("mch_x"),
            exec: None,
        })))
    );
    case!(
        "start.exec.command",
        i.exec(exec(Some(inside::ExecStart {
            machine: s("mch_x"),
            exec: Some(command(Vec::new(), None)),
        })))
    );
    case!(
        "start.exec.user",
        i.exec(exec(Some(inside::ExecStart {
            machine: s("mch_x"),
            exec: Some(command(vec![s("ls")], Some(""))),
        })))
    );
    case!(
        r#"start.exec.env[""]"#,
        i.exec(exec(Some(inside::ExecStart {
            machine: s("mch_x"),
            exec: Some(inside::Exec {
                env: [(s(""), s("1")), (s("A"), s("2"))].into(),
                ..command(vec![s("ls")], None)
            }),
        })))
    );

    let tunnel = |start: Option<inside::TunnelStart>| {
        tokio_stream::iter(vec![inside::TunnelRequest {
            request: start.map(inside::tunnel_request::Request::Start),
        }])
    };
    let to_port = |port: u32, address: Option<&str>| {
        Some(inside::tunnel_start::To::Port(inside::Port {
            port,
            address: address.map(s),
        }))
    };
    case!("start", i.tunnel(tunnel(None)));
    case!(
        "start.machine",
        i.tunnel(tunnel(Some(inside::TunnelStart {
            machine: s(""),
            to: to_port(80, None),
        })))
    );
    case!(
        "start.to",
        i.tunnel(tunnel(Some(inside::TunnelStart {
            machine: s("mch_x"),
            to: None,
        })))
    );
    case!(
        "start.port.port",
        i.tunnel(tunnel(Some(inside::TunnelStart {
            machine: s("mch_x"),
            to: to_port(0, None),
        })))
    );
    case!(
        "start.port.address",
        i.tunnel(tunnel(Some(inside::TunnelStart {
            machine: s("mch_x"),
            to: to_port(80, Some("")),
        })))
    );
    case!(
        "start.socket",
        i.tunnel(tunnel(Some(inside::TunnelStart {
            machine: s("mch_x"),
            to: Some(inside::tunnel_start::To::Socket(s(""))),
        })))
    );

    let call = |start: Option<inside::CallStart>| {
        tokio_stream::iter(vec![inside::CallRequest {
            request: start.map(inside::call_request::Request::Start),
        }])
    };
    let started = |machine: &str, service: &str, method: &str| inside::CallStart {
        machine: s(machine),
        service: s(service),
        method: s(method),
    };
    case!("start", i.call(call(None)));
    case!(
        "start.machine",
        i.call(call(Some(started("", "agent", "Ping"))))
    );
    case!(
        "start.service",
        i.call(call(Some(started("mch_x", "", "Ping"))))
    );
    case!(
        "start.method",
        i.call(call(Some(started("mch_x", "agent", ""))))
    );

    case!("machine", i.logs(inside::LogsRequest::default()));
    case!(
        "machine",
        i.environment(inside::EnvironmentRequest::default())
    );
    for (field, given) in environment_cases("environment") {
        case!(
            &field,
            i.environment(inside::EnvironmentRequest {
                machine: s("mch_x"),
                environment: Some(given),
            })
        );
    }
    case!("machine", i.services(inside::ServicesRequest::default()));
    case!(
        "services[0].service",
        i.services(inside::ServicesRequest {
            machine: s("mch_x"),
            services: vec![model::UsesService {
                service: s(""),
                config: None,
            }],
        })
    );

    macro_rules! paths {
        ($method:ident, $request:ident) => {
            case!("machine", f.$method(fs::$request::default()));
            case!(
                "path",
                f.$method(fs::$request {
                    machine: s("mch_x"),
                    ..Default::default()
                })
            );
            case!(
                "user",
                f.$method({
                    let mut request = fs::$request::default();
                    request.machine = s("mch_x");
                    request.path = b"/etc".to_vec();
                    request.user = Some(s(""));
                    request
                })
            );
        };
    }
    paths!(read, ReadRequest);
    paths!(stat, StatRequest);
    paths!(list, ListRequest);
    paths!(mkdir, MkdirRequest);
    paths!(remove, RemoveRequest);
    paths!(realpath, RealpathRequest);
    case!("machine", f.rename(fs::RenameRequest::default()));
    case!(
        "from",
        f.rename(fs::RenameRequest {
            machine: s("mch_x"),
            ..Default::default()
        })
    );
    case!(
        "to",
        f.rename(fs::RenameRequest {
            machine: s("mch_x"),
            from: b"/a".to_vec(),
            ..Default::default()
        })
    );
    case!(
        "user",
        f.rename(fs::RenameRequest {
            machine: s("mch_x"),
            from: b"/a".to_vec(),
            to: b"/b".to_vec(),
            user: Some(s("")),
            ..Default::default()
        })
    );
    let write = |start: Option<fs::WriteStart>| {
        tokio_stream::iter(vec![fs::WriteRequest {
            request: start.map(fs::write_request::Request::Start),
        }])
    };
    case!("start", f.write(write(None)));
    case!(
        "start",
        f.write(tokio_stream::iter(vec![fs::WriteRequest {
            request: Some(fs::write_request::Request::Chunk(fs::Chunk {
                bytes: b"x".to_vec(),
            })),
        }]))
    );
    case!(
        "start.machine",
        f.write(write(Some(fs::WriteStart::default())))
    );
    case!(
        "start.path",
        f.write(write(Some(fs::WriteStart {
            machine: s("mch_x"),
            ..Default::default()
        })))
    );
    case!(
        "start.user",
        f.write(write(Some(fs::WriteStart {
            machine: s("mch_x"),
            path: b"/a".to_vec(),
            user: Some(s("")),
            ..Default::default()
        })))
    );
}

#[tokio::test]
async fn host_gateway_port_range_and_zone_requests_name_what_they_leave_out() {
    use gateway::gateway_client::GatewayClient;
    use host::host_client::HostClient;
    use port::port_client::PortClient;
    use range::range_client::RangeClient;
    use zone::zone_client::ZoneClient;
    let bench = bench().await;
    let mut h = HostClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut g = GatewayClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut p = PortClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut r = RangeClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut z = ZoneClient::with_interceptor(bench.api.clone(), bench.proof.clone());

    let host_target = |machine: &str, port: u32| {
        Some(cl::HostTarget {
            machine: s(machine),
            port,
        })
    };
    let choice =
        |choice: Option<host::certificate_choice::Choice>| Some(host::CertificateChoice { choice });
    let create = |hostname: &str| host::CreateRequest {
        hostname: s(hostname),
        ..Default::default()
    };
    case!("hostname", h.create(create("")));
    case!(
        "to.machine",
        h.create(host::CreateRequest {
            to: host_target("", 80),
            ..create("a.example.com")
        })
    );
    case!(
        "to.port",
        h.create(host::CreateRequest {
            to: host_target("mch_x", 0),
            ..create("a.example.com")
        })
    );
    for (field, given) in [
        ("certificate.choice", choice(None)),
        (
            "certificate.certificate",
            choice(Some(host::certificate_choice::Choice::Certificate(s("")))),
        ),
        (
            "certificate.issuer",
            choice(Some(host::certificate_choice::Choice::Issuer(s("")))),
        ),
    ] {
        case!(
            field,
            h.create(host::CreateRequest {
                certificate: given.clone(),
                ..create("a.example.com")
            })
        );
        case!(
            field,
            h.certify(host::CertifyRequest {
                host: s("hst_x"),
                certificate: given,
            })
        );
    }
    case!("host", h.get(host::GetRequest::default()));
    case!("host", h.update(host::UpdateRequest::default()));
    case!("host", h.allow(host::AllowRequest::default()));
    case!(
        "host",
        h.proxy_protocol(host::ProxyProtocolRequest::default())
    );
    case!("host", h.ready(host::ReadyRequest::default()));
    case!("host", h.remove(host::RemoveRequest::default()));
    case!(
        "machine",
        h.list(host::ListRequest {
            machine: Some(s("")),
            ..Default::default()
        })
    );
    case!(
        "certificate",
        h.list(host::ListRequest {
            certificate: Some(s("")),
            ..Default::default()
        })
    );
    case!("host", h.point(host::PointRequest::default()));
    case!(
        "to.machine",
        h.point(host::PointRequest {
            host: s("hst_x"),
            to: host_target("", 80),
        })
    );
    case!(
        "to.port",
        h.point(host::PointRequest {
            host: s("hst_x"),
            to: host_target("mch_x", 0),
        })
    );
    case!("host", h.certify(host::CertifyRequest::default()));
    case!(
        "certificate",
        h.certify(host::CertifyRequest {
            host: s("hst_x"),
            certificate: None,
        })
    );

    let ports = |port_or_range: Option<model::port_or_range::PortOrRange>| {
        Some(model::PortOrRange { port_or_range })
    };
    let span = |from: u32, to: u32| {
        Some(model::port_or_range::PortOrRange::Ports(model::PortRange {
            from,
            to,
        }))
    };
    let port_cases = [
        ("port.port_or_range", ports(None)),
        (
            "port.port",
            ports(Some(model::port_or_range::PortOrRange::Port(0))),
        ),
        ("port.ports.from", ports(span(0, 80))),
        ("port.ports.to", ports(span(80, 0))),
    ];
    let gateway = || gateway::CreateRequest {
        range: s("ports"),
        ..Default::default()
    };
    case!("range", g.create(gateway::CreateRequest::default()));
    case!(
        "address",
        g.create(gateway::CreateRequest {
            address: Some(s("")),
            ..gateway()
        })
    );
    for (field, port) in port_cases {
        case!(
            field,
            g.create(gateway::CreateRequest { port, ..gateway() })
        );
    }
    case!(
        "to",
        g.create(gateway::CreateRequest {
            to: Some(s("")),
            ..gateway()
        })
    );
    case!(
        "keys[0].key",
        g.create(gateway::CreateRequest {
            keys: vec![gateway::GatewayKey::default()],
            ..gateway()
        })
    );
    case!(
        "keys[0].users[0]",
        g.create(gateway::CreateRequest {
            keys: vec![gateway::GatewayKey {
                key: s("ssh-ed25519 AAAA"),
                users: vec![s("")],
                name: None,
            }],
            ..gateway()
        })
    );
    case!("gateway", g.get(gateway::GetRequest::default()));
    case!("gateway", g.update(gateway::UpdateRequest::default()));
    case!("gateway", g.allow(gateway::AllowRequest::default()));
    case!("gateway", g.remove(gateway::RemoveRequest::default()));
    case!(
        "range",
        g.list(gateway::ListRequest {
            range: Some(s("")),
            ..Default::default()
        })
    );
    case!(
        "machine",
        g.list(gateway::ListRequest {
            machine: Some(s("")),
            ..Default::default()
        })
    );
    case!("gateway", g.point(gateway::PointRequest::default()));
    case!(
        "to",
        g.point(gateway::PointRequest {
            gateway: s("gtw_x"),
            to: Some(s("")),
        })
    );
    case!("gateway", g.authorize(gateway::AuthorizeRequest::default()));
    case!(
        "key",
        g.authorize(gateway::AuthorizeRequest {
            gateway: s("gtw_x"),
            ..Default::default()
        })
    );
    case!(
        "users[0]",
        g.authorize(gateway::AuthorizeRequest {
            gateway: s("gtw_x"),
            key: s("ssh-ed25519 AAAA"),
            users: vec![s("")],
            described: None,
        })
    );
    case!("gateway", g.revoke(gateway::RevokeRequest::default()));
    case!(
        "key",
        g.revoke(gateway::RevokeRequest {
            gateway: s("gtw_x"),
            key: s(""),
        })
    );

    let target = |machine: &str, net: &str, port: u32| {
        Some(cl::Target {
            machine: s(machine),
            net: s(net),
            port,
        })
    };
    let target_cases = [
        ("to.machine", target("", "eth0", 80)),
        ("to.net", target("mch_x", "", 80)),
        ("to.port", target("mch_x", "eth0", 0)),
    ];
    let allocate = || port::AllocateRequest {
        range: s("ports"),
        ..Default::default()
    };
    case!("range", p.allocate(port::AllocateRequest::default()));
    case!(
        "address",
        p.allocate(port::AllocateRequest {
            address: Some(s("")),
            ..allocate()
        })
    );
    for (field, port) in port_cases {
        case!(
            field,
            p.allocate(port::AllocateRequest { port, ..allocate() })
        );
    }
    for (field, to) in target_cases.clone() {
        case!(
            field,
            p.allocate(port::AllocateRequest { to, ..allocate() })
        );
    }
    case!("port", p.get(port::GetRequest::default()));
    case!("port", p.update(port::UpdateRequest::default()));
    case!("port", p.allow(port::AllowRequest::default()));
    case!("port", p.release(port::ReleaseRequest::default()));
    case!(
        "range",
        p.list(port::ListRequest {
            range: Some(s("")),
            ..Default::default()
        })
    );
    case!(
        "machine",
        p.list(port::ListRequest {
            machine: Some(s("")),
            ..Default::default()
        })
    );
    case!("port", p.point(port::PointRequest::default()));
    for (field, to) in target_cases {
        case!(
            field,
            p.point(port::PointRequest {
                port: s("prt_x"),
                to,
            })
        );
    }

    case!("range", r.get(range::GetRequest::default()));

    case!("domain", z.create(zone::CreateRequest::default()));
    case!("zone", z.get(zone::GetRequest::default()));
    case!("zone", z.update(zone::UpdateRequest::default()));
    case!("zone", z.remove(zone::RemoveRequest::default()));
    case!("zone", z.set(zone::SetRequest::default()));
    case!(
        "name",
        z.set(zone::SetRequest {
            zone: s("zon_x"),
            ..Default::default()
        })
    );
    case!(
        "values",
        z.set(zone::SetRequest {
            zone: s("zon_x"),
            name: s("www"),
            ttl: 60,
            ..Default::default()
        })
    );
    case!(
        "ttl",
        z.set(zone::SetRequest {
            zone: s("zon_x"),
            name: s("www"),
            values: vec![s("192.0.2.1")],
            ..Default::default()
        })
    );
    case!("zone", z.unset(zone::UnsetRequest::default()));
    case!(
        "name",
        z.unset(zone::UnsetRequest {
            zone: s("zon_x"),
            ..Default::default()
        })
    );
}

#[tokio::test]
async fn certificate_network_point_and_disk_requests_name_what_they_leave_out() {
    use certificate::certificate_client::CertificateClient;
    use disk::disk_client::DiskClient;
    use issuer::issuer_client::IssuerClient;
    use network::network_client::NetworkClient;
    use point::point_client::PointClient;
    let bench = bench().await;
    let mut c = CertificateClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut i = IssuerClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut n = NetworkClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut p = PointClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut d = DiskClient::with_interceptor(bench.api.clone(), bench.proof.clone());

    for (field, request) in [
        ("certificate", certificate::GivenRequest::default()),
        (
            "certificate.store",
            certificate::GivenRequest {
                certificate: secret_ref("", "CERT"),
                ..Default::default()
            },
        ),
        (
            "certificate.name",
            certificate::GivenRequest {
                certificate: secret_ref("sto_x", ""),
                ..Default::default()
            },
        ),
        (
            "key",
            certificate::GivenRequest {
                certificate: secret_ref("sto_x", "CERT"),
                ..Default::default()
            },
        ),
        (
            "key.store",
            certificate::GivenRequest {
                certificate: secret_ref("sto_x", "CERT"),
                key: secret_ref("", "KEY"),
                described: None,
            },
        ),
        (
            "key.name",
            certificate::GivenRequest {
                certificate: secret_ref("sto_x", "CERT"),
                key: secret_ref("sto_x", ""),
                described: None,
            },
        ),
    ] {
        case!(field, c.given(request));
    }
    case!("hostnames", c.issue(certificate::IssueRequest::default()));
    case!(
        "hostnames[1]",
        c.issue(certificate::IssueRequest {
            hostnames: vec![s("a.example.com"), s("")],
            ..Default::default()
        })
    );
    case!(
        "issuer",
        c.issue(certificate::IssueRequest {
            hostnames: vec![s("a.example.com")],
            ..Default::default()
        })
    );
    case!("certificate", c.get(certificate::GetRequest::default()));
    case!(
        "certificate",
        c.update(certificate::UpdateRequest::default())
    );
    case!("certificate", c.ready(certificate::ReadyRequest::default()));
    case!("certificate", c.renew(certificate::RenewRequest::default()));
    case!(
        "certificate",
        c.remove(certificate::RemoveRequest::default())
    );
    case!(
        "issuer",
        c.list(certificate::ListRequest {
            issuer: Some(s("")),
            ..Default::default()
        })
    );
    case!(
        "covering",
        c.list(certificate::ListRequest {
            covering: Some(s("")),
            ..Default::default()
        })
    );
    case!("issuer", i.get(issuer::GetRequest::default()));

    case!(
        "range",
        n.create(network::CreateRequest {
            extern_: None,
            described: None,
            range: Some(s("")),
        })
    );
    case!("network", n.get(network::GetRequest::default()));
    case!("network", n.update(network::UpdateRequest::default()));
    case!("network", n.remove(network::RemoveRequest::default()));

    case!("point", p.get(point::GetRequest::default()));
    case!("point", p.update(point::UpdateRequest::default()));
    case!("point", p.ready(point::ReadyRequest::default()));
    case!("point", p.remove(point::RemoveRequest::default()));
    case!(
        "of",
        p.list(point::ListRequest {
            of: Some(s("")),
            matching: None,
        })
    );

    case!("size", d.create(disk::CreateRequest::default()));
    let image =
        |credentials: Option<disk::Credentials>, credential: Option<&str>| disk::FromImageRequest {
            image: s("docker.io/library/alpine:3"),
            credentials,
            credential: credential.map(s),
            described: None,
        };
    let credentials = |username: &str, password: Option<disk::credentials::Password>| {
        Some(disk::Credentials {
            username: s(username),
            password,
        })
    };
    let secret_password = |store: &str, name: &str| {
        Some(disk::credentials::Password::Secret(model::SecretRef {
            store: s(store),
            name: s(name),
        }))
    };
    case!("image", d.from_image(disk::FromImageRequest::default()));
    for (field, request) in [
        (
            "credentials.username",
            image(
                credentials("", Some(disk::credentials::Password::Text(s("pw")))),
                None,
            ),
        ),
        (
            "credentials.password",
            image(credentials("ada", None), None),
        ),
        (
            "credentials.secret.store",
            image(credentials("ada", secret_password("", "PW")), None),
        ),
        (
            "credentials.secret.name",
            image(credentials("ada", secret_password("sto_x", "")), None),
        ),
        ("credential", image(None, Some(""))),
    ] {
        case!(field, d.from_image(request));
    }
    case!("url", d.from_url(disk::FromUrlRequest::default()));
    case!("disk", d.copy(disk::CopyRequest::default()));
    case!("disk", d.get(disk::GetRequest::default()));
    case!("disk", d.update(disk::UpdateRequest::default()));
    case!("disk", d.ready(disk::ReadyRequest::default()));
    case!("disk", d.remove(disk::RemoveRequest::default()));
    case!("disk", d.grow(disk::GrowRequest::default()));
    case!(
        "size",
        d.grow(disk::GrowRequest {
            disk: s("dsk_x"),
            size: 0,
        })
    );
}

#[tokio::test]
async fn secret_registry_access_cluster_and_service_requests_name_what_they_leave_out() {
    use access::access_client::AccessClient;
    use cluster::cluster_client::ClusterClient;
    use guest_service::guest_service_client::GuestServiceClient;
    use host_service::host_service_client::HostServiceClient;
    use registry::registry_credential_client::RegistryCredentialClient;
    use secret::secret_client::SecretClient;
    let bench = bench().await;
    let mut st = SecretClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut rc = RegistryCredentialClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut a = AccessClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut cs = ClusterClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut hs = HostServiceClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut gs = GuestServiceClient::with_interceptor(bench.api.clone(), bench.proof.clone());

    case!(
        r#"secrets[""]"#,
        st.create_store(secret::CreateStoreRequest {
            secrets: [(s("A"), b"1".to_vec()), (s(""), b"2".to_vec())].into(),
            described: None,
        })
    );
    case!("store", st.get_store(secret::GetStoreRequest::default()));
    case!(
        "store",
        st.update_store(secret::UpdateStoreRequest::default())
    );
    case!(
        "store",
        st.remove_store(secret::RemoveStoreRequest::default())
    );
    case!("store", st.list(secret::ListRequest::default()));
    case!("store", st.set_all(secret::SetAllRequest::default()));
    case!(
        "secrets",
        st.set_all(secret::SetAllRequest {
            store: s("sto_x"),
            secrets: Default::default(),
        })
    );
    case!(
        r#"secrets[""]"#,
        st.set_all(secret::SetAllRequest {
            store: s("sto_x"),
            secrets: [(s(""), b"2".to_vec())].into(),
        })
    );
    let refs = [
        ("secret", None),
        ("secret.store", secret_ref("", "N")),
        ("secret.name", secret_ref("sto_x", "")),
    ];
    for (field, secret) in refs.clone() {
        case!(
            field,
            st.set(secret::SetRequest {
                secret: secret.clone(),
                value: b"v".to_vec(),
            })
        );
        case!(
            field,
            st.remove(secret::RemoveRequest {
                secret: secret.clone()
            })
        );
        case!(field, st.get(secret::GetRequest { secret }));
    }

    let password =
        |secret: Option<model::SecretRef>| secret.map(registry::create_request::Password::Secret);
    case!("registry", rc.create(registry::CreateRequest::default()));
    case!(
        "username",
        rc.create(registry::CreateRequest {
            registry: s("ghcr.io"),
            ..Default::default()
        })
    );
    case!(
        "password",
        rc.create(registry::CreateRequest {
            registry: s("ghcr.io"),
            username: s("ada"),
            password: None,
            described: None,
        })
    );
    for (field, secret) in [
        ("secret.store", secret_ref("", "PW")),
        ("secret.name", secret_ref("sto_x", "")),
    ] {
        case!(
            field,
            rc.create(registry::CreateRequest {
                registry: s("ghcr.io"),
                username: s("ada"),
                password: password(secret.clone()),
                described: None,
            })
        );
        case!(
            field,
            rc.update(registry::UpdateRequest {
                credential: s("rgc_x"),
                username: None,
                password: secret.map(registry::update_request::Password::Secret),
                described: None,
            })
        );
    }
    case!("credential", rc.get(registry::GetRequest::default()));
    case!("credential", rc.remove(registry::RemoveRequest::default()));
    case!("credential", rc.update(registry::UpdateRequest::default()));
    case!(
        "username",
        rc.update(registry::UpdateRequest {
            credential: s("rgc_x"),
            username: Some(s("")),
            ..Default::default()
        })
    );
    case!(
        "registry",
        rc.list(registry::ListRequest {
            matching: None,
            registry: Some(s("")),
        })
    );

    case!("attempt", a.finish(access::FinishRequest::default()));
    case!(
        "answer",
        a.finish(access::FinishRequest {
            attempt: s("att_x"),
            answer: s(""),
        })
    );
    case!("pairing", a.paired(access::PairedRequest::default()));
    case!("key", a.get_key(access::GetKeyRequest::default()));

    let worker = |name: &str, at: &str| {
        Some(cl::Learner {
            kind: Some(cl::learner::Kind::Worker(cl::Worker {
                name: s(name),
                at: s(at),
            })),
        })
    };
    let ingress = |name: &str, at: &str| {
        Some(cl::Learner {
            kind: Some(cl::learner::Kind::Ingress(cl::Ingress {
                name: s(name),
                at: s(at),
            })),
        })
    };
    let applies = |from: u32, to: u32| Some(cl::Applies { from, to });
    for (field, node, applied) in [
        ("node", None, None),
        ("node.kind", Some(cl::Learner { kind: None }), None),
        ("node.worker.name", worker("", "10.0.0.9"), None),
        ("node.worker.at", worker("worker-9", ""), None),
        ("node.ingress.name", ingress("", "10.0.0.9"), None),
        ("node.ingress.at", ingress("ingress-9", ""), None),
        (
            "applies.from",
            worker("worker-9", "10.0.0.9"),
            applies(0, 2),
        ),
        ("applies.to", worker("worker-9", "10.0.0.9"), applies(1, 0)),
    ] {
        case!(
            field,
            cs.join(cluster::JoinRequest {
                node,
                applies: applied,
            })
        );
    }
    case!("node", cs.drain(cluster::DrainRequest::default()));
    case!("node", cs.exclude(cluster::ExcludeRequest::default()));
    case!("node", cs.include(cluster::IncludeRequest::default()));
    case!("node", cs.leave(cluster::LeaveRequest::default()));
    case!("node", cs.node(cluster::NodeRequest::default()));
    case!("node", cs.undrain(cluster::UndrainRequest::default()));
    case!(
        "machine",
        cs.events(cluster::EventsRequest {
            machine: Some(s("")),
            ..Default::default()
        })
    );
    case!(
        "node",
        cs.events(cluster::EventsRequest {
            node: Some(s("")),
            ..Default::default()
        })
    );

    case!("service", hs.get(host_service::GetRequest::default()));
    case!("service", gs.get(guest_service::GetRequest::default()));
}

fn passes<T>(
    refused: &mut Vec<String>,
    operation: &str,
    answered: Result<tonic::Response<T>, tonic::Status>,
) {
    if let Err(answer) = answered
        && virtax_program::failure_detail::<virtax_machine::refused::NotGiven>(
            &answer,
            "virtax.NotGiven",
        )
        .is_some()
    {
        refused.push(format!("{operation}: {}", answer.message()));
    }
}

macro_rules! lawful {
    ($refused:expr, $operation:expr, $call:expr) => {
        passes(&mut $refused, $operation, $call.await)
    };
}

#[tokio::test]
async fn a_lawful_request_that_leaves_out_only_what_it_may_gets_past_what_must_be_given() {
    use access::access_client::AccessClient;
    use certificate::certificate_client::CertificateClient;
    use cluster::cluster_client::ClusterClient;
    use disk::disk_client::DiskClient;
    use fs::fs_client::FsClient;
    use gateway::gateway_client::GatewayClient;
    use host::host_client::HostClient;
    use inside::inside_client::InsideClient;
    use machine::machine_client::MachineClient;
    use network::network_client::NetworkClient;
    use point::point_client::PointClient;
    use port::port_client::PortClient;
    use registry::registry_credential_client::RegistryCredentialClient;
    use secret::secret_client::SecretClient;
    use zone::zone_client::ZoneClient;
    let bench = bench().await;
    let (api, proof) = (bench.api.clone(), bench.proof.clone());
    let mut m = MachineClient::with_interceptor(api.clone(), proof.clone());
    let mut i = InsideClient::with_interceptor(api.clone(), proof.clone());
    let mut h = HostClient::with_interceptor(api.clone(), proof.clone());
    let mut g = GatewayClient::with_interceptor(api.clone(), proof.clone());
    let mut p = PortClient::with_interceptor(api.clone(), proof.clone());
    let mut z = ZoneClient::with_interceptor(api.clone(), proof.clone());
    let mut c = CertificateClient::with_interceptor(api.clone(), proof.clone());
    let mut n = NetworkClient::with_interceptor(api.clone(), proof.clone());
    let mut pt = PointClient::with_interceptor(api.clone(), proof.clone());
    let mut d = DiskClient::with_interceptor(api.clone(), proof.clone());
    let mut st = SecretClient::with_interceptor(api.clone(), proof.clone());
    let mut rc = RegistryCredentialClient::with_interceptor(api.clone(), proof.clone());
    let mut a = AccessClient::with_interceptor(api.clone(), proof.clone());
    let mut cs = ClusterClient::with_interceptor(api.clone(), proof.clone());
    let mut f = FsClient::with_interceptor(api.clone(), proof.clone());

    let mut refused = Vec::new();
    let unnamed = || {
        Some(model::Described {
            name: Some(s("")),
            labels: None,
            tags: None,
        })
    };
    let loose = || {
        Some(model::Matching {
            name: Some(s("")),
            labels: [(s("team"), s(""))].into(),
            tags: vec![s("")],
        })
    };

    lawful!(
        refused,
        "Machine.Create",
        m.create(machine::CreateRequest {
            start: oci(size(1, 1 << 30), None),
            described: unnamed(),
            devices: vec![devices(Some(model::device::Kind::Net(net(
                "eth0", "net_x", None
            ))))],
            on: None,
        })
    );
    lawful!(
        refused,
        "Machine.List",
        m.list(machine::ListRequest {
            matching: loose(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Machine.Update",
        m.update(machine::UpdateRequest {
            machine: s("mch_x"),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Machine.Stop",
        m.stop(machine::StopRequest {
            machine: s("mch_x"),
            force: None,
            grace: None,
        })
    );
    lawful!(
        refused,
        "Machine.Move",
        m.r#move(machine::MoveRequest {
            machine: s("mch_x"),
            to: None,
            held_still_at_most: None,
        })
    );
    lawful!(
        refused,
        "Machine.Resize",
        m.resize(machine::ResizeRequest {
            machine: s("mch_x"),
            cpus: None,
            memory: None,
        })
    );
    lawful!(
        refused,
        "Machine.Back",
        m.back(machine::BackRequest {
            machine: s("mch_x"),
            silent: None,
        })
    );
    lawful!(
        refused,
        "Machine.Names",
        m.names(machine::NamesRequest {
            machine: s("mch_x"),
            net: s("eth0"),
            names: Vec::new(),
        })
    );
    lawful!(
        refused,
        "Inside.Environment",
        i.environment(inside::EnvironmentRequest {
            machine: s("mch_x"),
            environment: None,
        })
    );
    lawful!(
        refused,
        "Inside.Services",
        i.services(inside::ServicesRequest {
            machine: s("mch_x"),
            services: Vec::new(),
        })
    );

    lawful!(
        refused,
        "Host.Create",
        h.create(host::CreateRequest {
            hostname: s("a.example.com"),
            described: unnamed(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Host.Point",
        h.point(host::PointRequest {
            host: s("hst_x"),
            to: None,
        })
    );
    lawful!(
        refused,
        "Host.ProxyProtocol",
        h.proxy_protocol(host::ProxyProtocolRequest {
            host: s("hst_x"),
            on: false,
        })
    );
    lawful!(
        refused,
        "Host.Update",
        h.update(host::UpdateRequest {
            host: s("hst_x"),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Host.List",
        h.list(host::ListRequest {
            matching: loose(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Gateway.Create",
        g.create(gateway::CreateRequest {
            range: s("ports"),
            keys: vec![gateway::GatewayKey {
                key: s("ssh-ed25519 AAAA"),
                users: Vec::new(),
                name: Some(s("")),
            }],
            described: unnamed(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Gateway.Point",
        g.point(gateway::PointRequest {
            gateway: s("gtw_x"),
            to: None,
        })
    );
    lawful!(
        refused,
        "Gateway.Update",
        g.update(gateway::UpdateRequest {
            gateway: s("gtw_x"),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Port.Allocate",
        p.allocate(port::AllocateRequest {
            range: s("ports"),
            protocol: cl::Protocol::Tcp as i32,
            described: unnamed(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Port.Point",
        p.point(port::PointRequest {
            port: s("prt_x"),
            to: None,
        })
    );
    lawful!(
        refused,
        "Port.Update",
        p.update(port::UpdateRequest {
            port: s("prt_x"),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Zone.Set",
        z.set(zone::SetRequest {
            zone: s("zon_x"),
            name: s("www"),
            kind: cl::RecordKind::A as i32,
            values: vec![s("192.0.2.1")],
            ttl: 60,
        })
    );
    lawful!(
        refused,
        "Zone.Unset",
        z.unset(zone::UnsetRequest {
            zone: s("zon_x"),
            name: s("www"),
            kind: cl::RecordKind::A as i32,
        })
    );
    lawful!(
        refused,
        "Zone.Update",
        z.update(zone::UpdateRequest {
            zone: s("zon_x"),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Certificate.Update",
        c.update(certificate::UpdateRequest {
            certificate: s("crt_x"),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Certificate.List",
        c.list(certificate::ListRequest {
            matching: loose(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Network.Create",
        n.create(network::CreateRequest {
            extern_: None,
            described: unnamed(),
            range: None,
        })
    );
    lawful!(
        refused,
        "Network.Update",
        n.update(network::UpdateRequest {
            extern_: None,
            network: s("net_x"),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Point.Update",
        pt.update(point::UpdateRequest {
            point: s("pnt_x"),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Disk.Update",
        d.update(disk::UpdateRequest {
            disk: s("dsk_x"),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Disk.FromImage",
        d.from_image(disk::FromImageRequest {
            image: s("docker.io/library/alpine:3"),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Secret.CreateStore",
        st.create_store(secret::CreateStoreRequest {
            secrets: Default::default(),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Secret.UpdateStore",
        st.update_store(secret::UpdateStoreRequest {
            store: s("sto_x"),
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Secret.Set",
        st.set(secret::SetRequest {
            secret: secret_ref("sto_x", "N"),
            value: Vec::new(),
        })
    );
    lawful!(
        refused,
        "Registry.Update",
        rc.update(registry::UpdateRequest {
            credential: s("rgc_x"),
            described: unnamed(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Access.CreateKey",
        a.create_key(access::CreateKeyRequest {
            expires: None,
            described: unnamed(),
        })
    );
    lawful!(
        refused,
        "Cluster.Join",
        cs.join(cluster::JoinRequest {
            node: Some(cl::Learner {
                kind: Some(cl::learner::Kind::Worker(cl::Worker {
                    name: s("worker-9"),
                    at: s("10.0.0.9"),
                })),
            }),
            applies: Some(virtax_cluster::APPLIES),
        })
    );
    lawful!(
        refused,
        "Inside.Exec",
        i.exec(tokio_stream::iter(vec![inside::ExecRequest {
            request: Some(inside::exec_request::Request::Start(inside::ExecStart {
                machine: s("mch_x"),
                exec: Some(inside::Exec {
                    command: vec![s("ls")],
                    env: [(s("A"), s(""))].into(),
                    ..Default::default()
                }),
            })),
        }]))
    );
    lawful!(
        refused,
        "Inside.Environment with a secret file",
        i.environment(inside::EnvironmentRequest {
            machine: s("mch_x"),
            environment: Some(model::Environment {
                files: vec![file("/run/key", secret_ref("sto_x", "N"), None)],
                ..Default::default()
            }),
        })
    );
    lawful!(
        refused,
        "Fs.Read",
        f.read(fs::ReadRequest {
            machine: s("mch_x"),
            path: b"/etc/hostname".to_vec(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Fs.Stat",
        f.stat(fs::StatRequest {
            machine: s("mch_x"),
            path: b"/etc".to_vec(),
            user: None,
        })
    );
    lawful!(
        refused,
        "Fs.List",
        f.list(fs::ListRequest {
            machine: s("mch_x"),
            path: b"/etc".to_vec(),
            user: None,
        })
    );
    lawful!(
        refused,
        "Fs.Mkdir",
        f.mkdir(fs::MkdirRequest {
            machine: s("mch_x"),
            path: b"/srv/new".to_vec(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Fs.Remove",
        f.remove(fs::RemoveRequest {
            machine: s("mch_x"),
            path: b"/srv/old".to_vec(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Fs.Realpath",
        f.realpath(fs::RealpathRequest {
            machine: s("mch_x"),
            path: b"/etc/../etc".to_vec(),
            user: None,
        })
    );
    lawful!(
        refused,
        "Fs.Rename",
        f.rename(fs::RenameRequest {
            machine: s("mch_x"),
            from: b"/srv/a".to_vec(),
            to: b"/srv/b".to_vec(),
            ..Default::default()
        })
    );
    lawful!(
        refused,
        "Point.List",
        pt.list(point::ListRequest {
            of: None,
            matching: None,
        })
    );
    lawful!(
        refused,
        "Registry.List",
        rc.list(registry::ListRequest {
            matching: None,
            registry: None,
        })
    );
    lawful!(
        refused,
        "Gateway.List",
        g.list(gateway::ListRequest {
            range: None,
            machine: None,
            matching: None,
        })
    );
    lawful!(
        refused,
        "Port.List",
        p.list(port::ListRequest {
            range: None,
            machine: None,
            matching: None,
        })
    );
    assert!(
        refused.is_empty(),
        "lawful requests refused as not given:\n{}",
        refused.join("\n")
    );
}

#[tokio::test]
async fn a_join_under_a_name_longer_than_a_name_in_dns_is_refused_in_words() {
    use cluster::cluster_client::ClusterClient;
    let bench = bench().await;
    let mut cs = ClusterClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let refused = cs
        .join(cluster::JoinRequest {
            node: Some(cl::Learner {
                kind: Some(cl::learner::Kind::Worker(cl::Worker {
                    name: "w".repeat(254),
                    at: s("10.0.0.9"),
                })),
            }),
            applies: None,
        })
        .await
        .expect_err("a name of 254 bytes is refused");
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(refused.message(), "a node's name is at most 253 bytes");
    let detail: cl::NodeNameTooLong =
        virtax_program::failure_detail(&refused, "virtax.cluster.NodeNameTooLong")
            .expect("the refusal says the length");
    assert_eq!((detail.length, detail.most), (254, 253));
}
