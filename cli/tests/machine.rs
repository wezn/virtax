use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::{Output, Stdio};

use std::sync::Mutex;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::BoxStream;

use tonic::{Code, Request, Response, Status, Streaming, async_trait};
use virtax_cluster_proto::{Placed, Wanted};
use virtax_control_api::cluster as c;
use virtax_control_api::disk as d;
use virtax_control_api::fs as f;
use virtax_control_api::inside as i;
use virtax_control_api::machine as m;
use virtax_machine::proto as model;

const CLI: &str = env!("CARGO_BIN_EXE_vx");

fn no_such_machine(machine: &str) -> Status {
    virtax_program::failure(
        Code::NotFound,
        "no such machine",
        "virtax.machine.NoSuchMachine",
        &model::NoSuchMachine {
            machine: machine.to_owned(),
        },
    )
}

fn placed() -> Placed {
    Placed {
        arriving: None,
        id: "m-1".to_owned(),
        name: "web".to_owned(),
        waiting: None,
        called_off: None,
        from: None,
        moving: None,
        gently: None,
        shape: Some(model::Shape {
            cpus: 2,
            memory: 2 << 30,
            most: Some(model::Most {
                cpus: 4,
                memory: 4 << 30,
            }),
            kind: model::Kind::Oci.into(),
            devices: vec![
                model::Device {
                    kind: Some(model::device::Kind::Block(model::BlockDevice {
                        name: "boot".to_owned(),
                        disk: "d-1".to_owned(),
                        mount_at: None,
                    })),
                },
                model::Device {
                    kind: Some(model::device::Kind::Net(model::NetDevice {
                        scope: None,
                        name: "eth0".to_owned(),
                        network: "n-1".to_owned(),
                        address: Some("10.0.0.2".to_owned()),
                        egress: Some(model::Egress {
                            egress: Some(model::egress::Egress::Everything(false)),
                        }),
                        names: Vec::new(),
                    })),
                },
            ],
        }),
        inside: Some(model::Inside {
            run: Some(model::Run {
                command: vec!["nginx".to_owned()],
                args: vec!["-g".to_owned(), "daemon off;".to_owned()],
                workdir: None,
                user: Some("www".to_owned()),
                when_it_ends: Some(model::WhenItEnds::Restart.into()),
                ..Default::default()
            }),
            environment: Some(model::Environment {
                env: HashMap::from([(
                    "PORT".to_owned(),
                    model::EnvValue {
                        env_value: Some(model::env_value::EnvValue::Value("80".to_owned())),
                    },
                )]),
                env_from: Vec::new(),
                files: Vec::new(),
            }),
            services: Vec::new(),
        }),
        ended: None,
        on: Some("worker-1".to_owned()),
        phase: model::Phase::Stopped.into(),
        wanted: model::Phase::Running.into(),
        labels: HashMap::from([("team".to_owned(), "web".to_owned())]),
        tags: Vec::new(),
        made: None,
        held_still_at_most: None,
    }
}

const TITLE: &str = "\x1b]0;owned\x07";
const CLIPBOARD: &str = "\x1b]52;c;cm0gLXJmIH4=\x1b\\";
const CSI: &str = "\u{9b}2J";

fn hostile() -> Placed {
    let mut placed = placed();
    placed.id = "m-hostile".to_owned();
    placed.name = format!("web{TITLE}");
    placed.labels = HashMap::from([("team".to_owned(), format!("web{CLIPBOARD}"))]);
    if let Some(inside) = placed.inside.as_mut()
        && let Some(environment) = inside.environment.as_mut()
    {
        environment.env = HashMap::from([(
            "PORT".to_owned(),
            model::EnvValue {
                env_value: Some(model::env_value::EnvValue::Value(format!("80{CSI}"))),
            },
        )]);
    }
    placed
}

fn entry(name: &str, kind: f::EntryType, size: u64) -> f::Entry {
    f::Entry {
        name: name.as_bytes().to_vec(),
        path: format!("/srv/{name}").into_bytes(),
        r#type: kind.into(),
        target: Some(kind.into()),
        size,
        mode: 0o644,
        modified: Some(prost_types::Timestamp {
            seconds: 1_796_083_200,
            nanos: 0,
        }),
        uid: 0,
        gid: 0,
        symlink: None,
    }
}

struct Fake;

type Stopped = (String, Option<bool>, Option<u64>);

static STOPPED: Mutex<Vec<Stopped>> = Mutex::new(Vec::new());
static ORDER: Mutex<Vec<String>> = Mutex::new(Vec::new());
static ARRIVED: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn note(list: &Mutex<Vec<String>>, what: String) {
    list.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(what);
}

fn has(list: &Mutex<Vec<String>>, what: &str) -> bool {
    list.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .any(|one| one == what)
}

/// The machines each command that has --wait waits on under --json: the
/// phase each is in before its wait arrives, and the one it is wanted in.
fn json_wait(machine: &str) -> Option<(model::Phase, model::Phase)> {
    use model::Phase::{Hibernated, Paused, Running, Stopped};
    match machine {
        "m-json-start" => Some((Stopped, Running)),
        "m-json-stop" => Some((Running, Stopped)),
        "m-json-pause" => Some((Running, Paused)),
        "m-json-resume" => Some((Paused, Running)),
        "m-json-hibernate" => Some((Running, Hibernated)),
        "m-json-wake" => Some((Hibernated, Running)),
        "m-json-move" => Some((Running, Running)),
        _ => None,
    }
}

fn waited_for(machine: &str) -> Option<Placed> {
    let arrived = has(&ARRIVED, machine);
    let (phase, wanted, on, moving) = match (machine, arrived) {
        ("m-sleep" | "m-late", false) => (
            model::Phase::Running,
            model::Phase::Hibernated,
            Some("worker-1"),
            None,
        ),
        ("m-sleep" | "m-late", true) => (
            model::Phase::Hibernated,
            model::Phase::Hibernated,
            None,
            None,
        ),
        ("m-off", _) => (
            model::Phase::Running,
            model::Phase::Running,
            Some("worker-1"),
            None,
        ),
        ("m-go", false) => (
            model::Phase::Running,
            model::Phase::Running,
            Some("worker-1"),
            Some("worker-2"),
        ),
        ("m-go-paused", false) => (
            model::Phase::Paused,
            model::Phase::Paused,
            Some("worker-1"),
            Some("worker-2"),
        ),
        ("m-go-paused", true) => (
            model::Phase::Paused,
            model::Phase::Paused,
            Some("worker-2"),
            None,
        ),
        ("m-go", true) => (
            model::Phase::Running,
            model::Phase::Running,
            Some("worker-2"),
            None,
        ),
        (name, arrived) if json_wait(name).is_some() => {
            let (from, to) = json_wait(name)?;
            let at = if arrived { to } else { from };
            let on = (at != model::Phase::Stopped && at != model::Phase::Hibernated).then_some(
                if arrived && name == "m-json-move" {
                    "worker-2"
                } else {
                    "worker-1"
                },
            );
            let moving = (name == "m-json-move" && !arrived).then_some("worker-2");
            (at, to, on, moving)
        }
        ("m-new", false) => (model::Phase::Stopped, model::Phase::Running, None, None),
        ("m-new", true) => (
            model::Phase::Running,
            model::Phase::Running,
            Some("worker-1"),
            None,
        ),
        _ => return None,
    };
    Some(Placed {
        id: machine.to_owned(),
        phase: phase.into(),
        wanted: wanted.into(),
        on: on.map(str::to_owned),
        moving: moving.map(str::to_owned),
        waiting: (machine == "m-sleep" && !arrived).then(|| "its memory to be put away".to_owned()),
        ..placed()
    })
}

#[async_trait]
impl c::cluster_server::Cluster for Fake {
    async fn events(
        &self,
        request: Request<c::EventsRequest>,
    ) -> Result<Response<BoxStream<c::Event>>, Status> {
        let machine = request
            .into_inner()
            .machine
            .unwrap_or_else(|| "m-new".to_owned());
        note(&ORDER, format!("events {machine}"));
        if machine == "m-late" {
            tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
            note(&ORDER, "events started m-late".to_owned());
        }
        let (send, receive) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let event = |at: u64, what: c::event::What| c::Event {
                at,
                time: None,
                what: Some(what),
            };
            let events = match machine.as_str() {
                "m-sleep" | "m-late" => vec![event(
                    7,
                    c::event::What::MachinePhase(c::MachinePhase {
                        machine: machine.clone(),
                        from: model::Phase::Running.into(),
                        to: model::Phase::Hibernated.into(),
                    }),
                )],
                "m-off" => vec![event(
                    7,
                    c::event::What::MachineCalledOff(c::MachineCalledOff {
                        machine: machine.clone(),
                        doing: c::machine_called_off::Doing::Hibernation.into(),
                        why: "the pool has no room for its memory".to_owned(),
                    }),
                )],
                "m-new" => vec![
                    event(
                        6,
                        c::event::What::MachinePhase(c::MachinePhase {
                            machine: "m-other".to_owned(),
                            from: model::Phase::Stopped.into(),
                            to: model::Phase::Running.into(),
                        }),
                    ),
                    event(
                        7,
                        c::event::What::MachinePhase(c::MachinePhase {
                            machine: "m-new".to_owned(),
                            from: model::Phase::Stopped.into(),
                            to: model::Phase::Running.into(),
                        }),
                    ),
                ],
                "m-json-move" => vec![event(
                    7,
                    c::event::What::MachineMoved(c::MachineMoved {
                        machine: machine.clone(),
                        from: "worker-1".to_owned(),
                        to: "worker-2".to_owned(),
                    }),
                )],
                name if json_wait(name).is_some() => {
                    let (from, to) =
                        json_wait(name).unwrap_or((model::Phase::Stopped, model::Phase::Stopped));
                    vec![event(
                        7,
                        c::event::What::MachinePhase(c::MachinePhase {
                            machine: machine.clone(),
                            from: from.into(),
                            to: to.into(),
                        }),
                    )]
                }
                "m-go" | "m-go-paused" => vec![event(
                    7,
                    c::event::What::MachineMoved(c::MachineMoved {
                        machine: machine.clone(),
                        from: "worker-1".to_owned(),
                        to: "worker-2".to_owned(),
                    }),
                )],
                _ => Vec::new(),
            };
            note(&ARRIVED, machine.clone());
            for one in events {
                if send.send(Ok(one)).await.is_err() {
                    return;
                }
            }
            std::future::pending::<()>().await;
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(receive),
        )))
    }
}

#[async_trait]
impl m::machine_server::Machine for Fake {
    async fn remove(
        &self,
        request: Request<m::RemoveRequest>,
    ) -> Result<Response<m::RemoveAnswer>, Status> {
        let request = request.into_inner();
        note(&ORDER, format!("remove {}", request.machine));
        let left = if request.machine == "m-old" {
            Vec::new()
        } else {
            vec!["d-1".to_owned(), "d-2".to_owned()]
        };
        Ok(Response::new(m::RemoveAnswer {
            removed: request.machine,
            left,
        }))
    }

    async fn get(&self, request: Request<m::GetRequest>) -> Result<Response<Placed>, Status> {
        let machine = request.into_inner().machine;
        if let Some(placed) = waited_for(&machine) {
            Ok(Response::new(placed))
        } else if machine == "m-1" {
            Ok(Response::new(placed()))
        } else if machine == "m-hostile" {
            Ok(Response::new(hostile()))
        } else if machine == "m-waiting" {
            Ok(Response::new(Placed {
                id: machine,
                waiting: Some("no worker has room for it".to_owned()),
                ..placed()
            }))
        } else if machine == "m-called-off" {
            Ok(Response::new(Placed {
                id: machine,
                called_off: Some(virtax_cluster_proto::LastCalledOff {
                    doing: virtax_cluster_proto::Doing::Hibernation.into(),
                    why: "the pool has no room for its memory".to_owned(),
                    at: Some(prost_types::Timestamp {
                        seconds: 1_798_761_600,
                        nanos: 0,
                    }),
                }),
                ..placed()
            }))
        } else if machine == "m-moving" {
            Ok(Response::new(Placed {
                id: machine,
                moving: Some("worker-2".to_owned()),
                ..placed()
            }))
        } else {
            Err(no_such_machine(&machine))
        }
    }

    async fn list(
        &self,
        request: Request<m::ListRequest>,
    ) -> Result<Response<m::ListAnswer>, Status> {
        let machines = match request.into_inner().phase {
            Some(_) => Vec::new(),
            None => vec![placed()],
        };
        Ok(Response::new(m::ListAnswer { machines }))
    }

    async fn create(&self, request: Request<m::CreateRequest>) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        if request
            .described
            .as_ref()
            .and_then(|described| described.name.as_deref())
            == Some("new")
        {
            note(&ORDER, "create m-new".to_owned());
            return Ok(Response::new(waited_for("m-new").unwrap_or_else(placed)));
        }
        let mut machine = placed();
        if let Some(shape) = machine.shape.as_mut() {
            shape.devices = request.devices;
        }
        if let Some(model::start::From::Oci(oci)) = request.start.and_then(|start| start.from)
            && let (Some(inside), Some(given)) = (machine.inside.as_mut(), oci.inside)
        {
            inside.run = given.run;
            inside.environment = given.environment;
        }
        Ok(Response::new(machine))
    }

    async fn plug(&self, request: Request<m::PlugRequest>) -> Result<Response<Placed>, Status> {
        let mut machine = placed();
        if let Some(shape) = machine.shape.as_mut() {
            shape.devices.extend(request.into_inner().device);
        }
        Ok(Response::new(machine))
    }

    async fn names(&self, request: Request<m::NamesRequest>) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        let mut machine = placed();
        for device in machine
            .shape
            .iter_mut()
            .flat_map(|shape| shape.devices.iter_mut())
        {
            if let Some(model::device::Kind::Net(net)) = device.kind.as_mut()
                && net.name == request.net
            {
                net.names.clone_from(&request.names);
            }
        }
        Ok(Response::new(machine))
    }

    async fn hibernate(
        &self,
        request: Request<m::HibernateRequest>,
    ) -> Result<Response<Wanted>, Status> {
        let machine = request.into_inner().machine;
        note(&ORDER, format!("hibernate {machine}"));
        Ok(Response::new(Wanted {
            machine,
            wanted: model::Phase::Hibernated.into(),
            gently: None,
        }))
    }

    async fn r#move(&self, request: Request<m::MoveRequest>) -> Result<Response<Placed>, Status> {
        let machine = request.into_inner().machine;
        note(&ORDER, format!("move {machine}"));
        Ok(Response::new(waited_for(&machine).unwrap_or_else(placed)))
    }

    async fn stop(&self, request: Request<m::StopRequest>) -> Result<Response<Wanted>, Status> {
        let request = request.into_inner();
        STOPPED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((request.machine.clone(), request.force, request.grace));
        Ok(Response::new(Wanted {
            machine: request.machine,
            wanted: model::Phase::Stopped.into(),
            gently: None,
        }))
    }

    async fn resize(&self, _: Request<m::ResizeRequest>) -> Result<Response<Placed>, Status> {
        let what = "changing a running machine's processors and memory is not built yet";
        Err(virtax_program::failure(
            Code::Unavailable,
            what,
            "virtax.control.machine.NotBuilt",
            &m::NotBuilt {
                what: what.to_owned(),
            },
        ))
    }

    async fn start(&self, request: Request<m::StartRequest>) -> Result<Response<Wanted>, Status> {
        Ok(Response::new(Wanted {
            machine: request.into_inner().machine,
            wanted: model::Phase::Running.into(),
            gently: None,
        }))
    }

    async fn pause(&self, request: Request<m::PauseRequest>) -> Result<Response<Wanted>, Status> {
        Ok(Response::new(Wanted {
            machine: request.into_inner().machine,
            wanted: model::Phase::Paused.into(),
            gently: None,
        }))
    }

    async fn resume(&self, request: Request<m::ResumeRequest>) -> Result<Response<Wanted>, Status> {
        Ok(Response::new(Wanted {
            machine: request.into_inner().machine,
            wanted: model::Phase::Running.into(),
            gently: None,
        }))
    }

    async fn wake(&self, request: Request<m::WakeRequest>) -> Result<Response<Wanted>, Status> {
        Ok(Response::new(Wanted {
            machine: request.into_inner().machine,
            wanted: model::Phase::Running.into(),
            gently: None,
        }))
    }
}

fn written(written: i::written::Written) -> Result<i::Written, Status> {
    Ok(i::Written {
        written: Some(written),
    })
}

#[async_trait]
impl d::disk_server::Disk for Fake {
    async fn remove(
        &self,
        request: Request<d::RemoveRequest>,
    ) -> Result<Response<d::RemoveAnswer>, Status> {
        let disk = request.into_inner().disk;
        note(&ORDER, format!("remove {disk}"));
        Ok(Response::new(d::RemoveAnswer { removed: disk }))
    }
}

#[async_trait]
impl i::inside_server::Inside for Fake {
    async fn call(
        &self,
        request: Request<Streaming<i::CallRequest>>,
    ) -> Result<Response<BoxStream<i::Chunk>>, Status> {
        let mut said = request.into_inner();
        let Some(i::CallRequest {
            request: Some(i::call_request::Request::Start(start)),
        }) = said.message().await?
        else {
            return Err(Status::invalid_argument("start first"));
        };
        let mut heard = Vec::new();
        while let Some(message) = said.message().await? {
            if let Some(i::call_request::Request::Chunk(chunk)) = message.request {
                heard.extend(chunk.bytes);
            }
        }
        let answer = format!("{} {} heard {}", start.service, start.method, text(&heard));
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(
            i::Chunk {
                bytes: answer.into_bytes(),
            },
        )]))))
    }

    async fn exec(
        &self,
        request: Request<Streaming<i::ExecRequest>>,
    ) -> Result<Response<BoxStream<i::Written>>, Status> {
        let mut typed = request.into_inner();
        let Some(i::ExecRequest {
            request: Some(i::exec_request::Request::Start(start)),
        }) = typed.message().await?
        else {
            return Err(Status::invalid_argument("start first"));
        };
        let command = start.exec.map(|exec| exec.command).unwrap_or_default();
        let (sender, receiver) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            let mut input = Vec::new();
            while let Ok(Some(message)) = typed.message().await {
                match message.request {
                    Some(i::exec_request::Request::Typed(i::Typed {
                        typed: Some(i::typed::Typed::Bytes(bytes)),
                    })) => input.extend(bytes),
                    Some(i::exec_request::Request::Typed(i::Typed {
                        typed: Some(i::typed::Typed::End(_)),
                    })) => break,
                    _ => {}
                }
            }
            let mut output = command.join(" ").into_bytes();
            output.push(b':');
            output.extend(input);
            for answer in [
                written(i::written::Written::Output(output)),
                written(i::written::Written::Errors(b"oops".to_vec())),
                written(i::written::Written::Exited(i::Exited {
                    exited: Some(i::exited::Exited::Code(3)),
                })),
            ] {
                let _ = sender.send(answer).await;
            }
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(receiver),
        )))
    }

    async fn logs(
        &self,
        request: Request<i::LogsRequest>,
    ) -> Result<Response<BoxStream<i::Line>>, Status> {
        let hostile = request.into_inner().machine == "m-hostile";
        let line = |stream: i::line::Stream, line: &str| {
            Ok(i::Line {
                at: None,
                stream: stream.into(),
                line: line.to_owned(),
            })
        };
        let answers = if hostile {
            vec![
                line(i::line::Stream::Output, &format!("listening\t{TITLE}")),
                line(i::line::Stream::Errors, &format!("warning{CLIPBOARD}\r")),
            ]
        } else {
            vec![
                line(i::line::Stream::Output, "listening"),
                line(i::line::Stream::Errors, "warning"),
            ]
        };
        Ok(Response::new(Box::pin(tokio_stream::iter(answers))))
    }

    async fn tunnel(
        &self,
        request: Request<Streaming<i::TunnelRequest>>,
    ) -> Result<Response<BoxStream<i::Chunk>>, Status> {
        let mut sent = request.into_inner();
        let (sender, receiver) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            while let Ok(Some(message)) = sent.message().await {
                if let Some(i::tunnel_request::Request::Chunk(chunk)) = message.request {
                    let bytes = chunk.bytes.to_ascii_uppercase();
                    let _ = sender.send(Ok(i::Chunk { bytes })).await;
                }
            }
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(receiver),
        )))
    }
}

fn read(read: f::read::Read) -> Result<f::Read, Status> {
    Ok(f::Read { read: Some(read) })
}

#[async_trait]
impl f::fs_server::Fs for Fake {
    async fn read(
        &self,
        request: Request<f::ReadRequest>,
    ) -> Result<Response<BoxStream<f::Read>>, Status> {
        let short = request.into_inner().path == b"short.txt";
        let mut answers = vec![
            read(f::read::Read::Entry(entry(
                "hello.txt",
                f::EntryType::File,
                11,
            ))),
            read(f::read::Read::Bytes(b"hello ".to_vec())),
        ];
        if !short {
            answers.push(read(f::read::Read::Bytes(b"world".to_vec())));
            answers.push(read(f::read::Read::End(f::End { sent: 11 })));
        }
        Ok(Response::new(Box::pin(tokio_stream::iter(answers))))
    }

    async fn list(
        &self,
        request: Request<f::ListRequest>,
    ) -> Result<Response<BoxStream<f::Entry>>, Status> {
        if request.into_inner().path == b"/hostile" {
            let answers = vec![
                Ok(entry(&format!("a{TITLE}"), f::EntryType::File, 2048)),
                Ok(entry("plain.txt", f::EntryType::File, 2048)),
            ];
            return Ok(Response::new(Box::pin(tokio_stream::iter(answers))));
        }
        let answers = vec![
            Ok(entry("b.txt", f::EntryType::File, 2048)),
            Ok(entry("a", f::EntryType::Directory, 4096)),
        ];
        Ok(Response::new(Box::pin(tokio_stream::iter(answers))))
    }
}

async fn serve(last: u8) -> Ipv4Addr {
    let address = Ipv4Addr::new(127, 77, 0, last);
    let listener = TcpListener::bind(SocketAddr::from((address, 7400)))
        .await
        .expect("a loopback address to listen on");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(m::machine_server::MachineServer::new(Fake))
            .add_service(d::disk_server::DiskServer::new(Fake))
            .add_service(c::cluster_server::ClusterServer::new(Fake))
            .add_service(i::inside_server::InsideServer::new(Fake))
            .add_service(f::fs_server::FsServer::new(Fake))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    address
}

fn home(name: &str) -> PathBuf {
    let home = std::env::temp_dir().join(format!("vx-machine-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&home).expect("a home for vx");
    home
}

async fn vx(api: Ipv4Addr, words: &[&str], input: &[u8]) -> Output {
    let mut child = Command::new(CLI)
        .args(words)
        .env("VIRTAX_API", api.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", home("home"))
        .env_remove("NO_COLOR")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("vx to start");
    let mut stdin = child.stdin.take().expect("vx's standard input");
    stdin.write_all(input).await.expect("vx to read its input");
    drop(stdin);
    child.wait_with_output().await.expect("vx to end")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("text")
}

fn offline(words: &[&str]) -> Output {
    std::process::Command::new(CLI)
        .args(words)
        .env_remove("VIRTAX_API")
        .env_remove("VIRTAX_API_KEY")
        .env("HOME", home("offline"))
        .stdin(Stdio::null())
        .output()
        .expect("vx to run")
}

#[test]
fn the_group_lists_its_commands() {
    let output = offline(&["machine", "--help"]);
    assert!(output.status.success());
    let usage = text(&output.stdout);
    for command in [
        "create",
        "get",
        "list",
        "update",
        "remove",
        "start",
        "stop",
        "pause",
        "resume",
        "hibernate",
        "wake",
        "capture",
        "move",
        "resize",
        "plug",
        "unplug",
        "egress",
        "names",
        "console",
        "exec",
        "logs",
        "tunnel",
        "fs",
        "call",
        "env",
        "services",
    ] {
        assert!(usage.contains(&format!("  {command} ")), "{command}");
    }
    let fs = text(&offline(&["machine", "fs", "--help"]).stdout);
    for command in [
        "read", "write", "stat", "list", "mkdir", "remove", "rename", "realpath",
    ] {
        assert!(fs.contains(&format!("  {command} ")), "{command}");
    }
}

#[test]
fn a_command_says_its_words() {
    let usage = text(&offline(&["machine", "exec", "--help"]).stdout);
    assert!(usage.contains("--no-terminal"));
    assert!(
        usage.contains("the command and its arguments; put -- before them when one starts with -")
    );
    let usage = text(&offline(&["machine", "create", "--help"]).stdout);
    assert!(usage.contains("restart-on-failure"));
    assert!(!usage.contains("idle"));
}

#[test]
fn a_machine_from_a_point_takes_no_size() {
    let output = offline(&["machine", "create", "d-1", "--point", "p-1", "--cpus", "2"]);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        text(&output.stderr),
        "error: a machine made from a point takes its kind, its size and what it runs from the point\n  flag: --cpus\n"
    );
}

#[test]
fn an_efi_machine_runs_nothing_of_virtax() {
    let output = offline(&["machine", "create", "d-1", "--kind", "efi", "--", "-x"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(text(&output.stderr).contains("  flag: -x\n"));
}

#[test]
fn what_a_net_may_send_out_is_refused_for_a_block() {
    for flag in [["--none", ""], ["--rule", "deny 0.0.0.0/0"]] {
        let mut words = vec!["machine", "plug", "m-1", "block", "data", "d-1", flag[0]];
        if !flag[1].is_empty() {
            words.push(flag[1]);
        }
        let output = offline(&words);
        assert_eq!(output.status.code(), Some(2), "{}", text(&output.stderr));
        assert_eq!(
            text(&output.stderr),
            format!("error: {} is for a net\n", flag[0])
        );
    }
}

#[test]
fn a_flag_for_the_other_kind_of_device_is_refused_first_in_the_specs_order() {
    let refused = |words: &[&str], said: &str| {
        let mut all = vec!["machine", "plug", "m-1"];
        all.extend(words);
        let output = offline(&all);
        assert_eq!(output.status.code(), Some(2), "{}", text(&output.stderr));
        assert_eq!(text(&output.stderr), format!("error: {said}\n"));
    };
    refused(
        &["block", "data", "d-1", "--address", "10.0.0.5"],
        "--address is for a net",
    );
    refused(
        &[
            "block",
            "data",
            "d-1",
            "--known-as",
            "db",
            "--address",
            "10.0.0.5",
        ],
        "--address is for a net",
    );
    refused(
        &["block", "data", "d-1", "--rule", "deny 0.0.0.0/0", "--none"],
        "--none is for a net",
    );
    refused(
        &["net", "eth1", "n-2", "--mount", "/data"],
        "--mount is for a block",
    );
}

#[test]
fn egress_takes_exactly_one() {
    let output = offline(&["machine", "egress", "m-1", "eth0", "--all", "--none"]);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        text(&output.stderr),
        "error: give exactly one of --all, --none and --rule\n"
    );
}

#[test]
fn exec_without_a_command_exits_125() {
    let output = offline(&["machine", "exec", "m-1"]);
    assert_eq!(output.status.code(), Some(125));
    assert_eq!(text(&output.stderr), "error: give the command to run\n");
}

#[test]
fn an_unknown_flag_calls_nothing() {
    let output = offline(&["machine", "stop", "m-1", "--soon"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(text(&output.stderr).starts_with("error: "));
}

#[test]
fn a_config_must_be_json() {
    let output = offline(&["machine", "services", "m-1", "web", "--config", "web={"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(text(&output.stderr).contains("is not JSON"));
}

#[tokio::test(flavor = "multi_thread")]
async fn get_shows_a_machine() {
    let api = serve(1).await;
    let output = vx(api, &["machine", "get", "m-1"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "          ID: m-1
        Name: web
        Kind: oci
       Phase: stopped → running
      Worker: worker-1
  Processors: 2 of at most 4
      Memory: 2 GiB of at most 4 GiB
     Devices: boot  block  d-1
              eth0  net  n-1  10.0.0.2  out: nothing
     Command: nginx -g daemon off;
        User: www
When it ends: restart
   Variables: PORT=80
      Labels: team=web

"
    );
    let output = vx(api, &["machine", "get", "m-1", "--json"], b"").await;
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(json["id"], "m-1");
    assert_eq!(json["wanted"], "running");
    assert_eq!(json["shape"]["kind"], "oci");
    assert_eq!(json["shape"]["devices"][0]["kind"], "block");
    assert_eq!(json["shape"]["most"]["cpus"], 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_a_machine_says_is_shown_inert_in_get_fs_list_and_logs() {
    let api = serve(65).await;
    let output = vx(api, &["machine", "get", "m-hostile"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let shown = text(&output.stdout);
    assert!(!shown.contains(['\x1b', '\x07', '\u{9b}']), "{shown:?}");
    assert!(
        shown.contains("        Name: web\\x1b]0;owned\\x07\n"),
        "{shown}"
    );
    assert!(
        shown.contains("   Variables: PORT=80\\u{9b}2J\n"),
        "{shown}"
    );
    assert!(
        shown.contains("      Labels: team=web\\x1b]52;c;cm0gLXJmIH4=\\x1b\\\n"),
        "{shown}"
    );
    assert!(
        shown.contains("     Command: nginx -g daemon off;\n"),
        "{shown}"
    );

    let output = vx(api, &["machine", "get", "m-hostile", "--json"], b"").await;
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).expect("json");
    assert_eq!(json["name"], format!("web{TITLE}"));

    let output = vx(
        api,
        &["machine", "fs", "list", "m-hostile", "/hostile"],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "NAME               TYPE  SIZE   MODE  MODIFIED\n\
         a\\x1b]0;owned\\x07  file  2 KiB  0644  2026-12-01 00:00:00Z\n\
         plain.txt          file  2 KiB  0644  2026-12-01 00:00:00Z\n"
    );

    let output = vx(api, &["machine", "logs", "m-hostile"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(text(&output.stdout), "listening\t\\x1b]0;owned\\x07\n");
    assert_eq!(
        text(&output.stderr),
        "warning\\x1b]52;c;cm0gLXJmIH4=\\x1b\\\\x0d\n"
    );

    let output = vx(
        api,
        &["machine", "exec", "m-hostile", "--", "printf", TITLE],
        b"",
    )
    .await;
    assert_eq!(
        output.stdout,
        format!("printf {TITLE}:").into_bytes(),
        "a piped exec stays the command's own bytes"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_machine_is_missing() {
    let api = serve(2).await;
    let output = vx(api, &["machine", "get", "m-9"], b"").await;
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(
        text(&output.stderr),
        "error: no such machine\n  machine: m-9\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn list_and_start() {
    let api = serve(3).await;
    let output = vx(api, &["machine", "list"], b"").await;
    assert_eq!(
        text(&output.stdout),
        "ID   NAME  KIND  PHASE              CPUS  MEMORY  WORKER\nm-1  web   oci   stopped → running  2     2 GiB   worker-1\n"
    );
    let output = vx(api, &["machine", "list", "--phase", "paused"], b"").await;
    assert_eq!(text(&output.stdout), "No machines.\n");
    let output = vx(api, &["machine", "start", "m-1"], b"").await;
    assert_eq!(text(&output.stdout), "Starting machine m-1\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn exec_passes_bytes_and_exits_as_the_command() {
    let api = serve(4).await;
    let output = vx(
        api,
        &["machine", "exec", "m-1", "--input", "--", "cat", "-n"],
        b"typed",
    )
    .await;
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(text(&output.stdout), "cat -n:typed");
    assert_eq!(text(&output.stderr), "oops");
    let output = vx(api, &["machine", "exec", "m-1", "--json", "true"], b"").await;
    assert_eq!(output.status.code(), Some(3));
    let lines: Vec<serde_json::Value> = text(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[1]["errors"], "b29wcw==");
    assert_eq!(lines[2]["exited"]["code"], 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn fs_reads_lists_and_saves() {
    let api = serve(5).await;
    let output = vx(api, &["machine", "fs", "read", "m-1", "hello.txt"], b"").await;
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(text(&output.stdout), "hello world");
    let directory = home("saved");
    let to = directory.to_str().unwrap();
    let output = vx(
        api,
        &["machine", "fs", "read", "m-1", "hello.txt", "--output", to],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        format!("Saved 11 B of hello.txt in the machine m-1 to {to}.\n")
    );
    assert_eq!(
        std::fs::read(directory.join("hello.txt")).unwrap(),
        b"hello world"
    );
    let cut = directory.join("cut.txt");
    let output = vx(
        api,
        &[
            "machine",
            "fs",
            "read",
            "m-1",
            "short.txt",
            "--output",
            cut.to_str().unwrap(),
        ],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(7));
    assert!(!cut.exists());
    let output = vx(api, &["machine", "fs", "list", "m-1", "/srv"], b"").await;
    assert_eq!(
        text(&output.stdout),
        "NAME   TYPE       SIZE   MODE  MODIFIED\na      directory  4 KiB  0644  2026-12-01 00:00:00Z\nb.txt  file       2 KiB  0644  2026-12-01 00:00:00Z\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn logs_and_a_tunnel_on_standard_streams() {
    let api = serve(6).await;
    let output = vx(api, &["machine", "logs", "m-1"], b"").await;
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(text(&output.stdout), "listening\n");
    assert_eq!(text(&output.stderr), "warning\n");
    let output = vx(api, &["machine", "tunnel", "m-1", "22"], b"ssh-2.0").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(text(&output.stdout), "SSH-2.0");
}

#[tokio::test(flavor = "multi_thread")]
async fn names_are_given_shown_and_taken_away() {
    let api = serve(41).await;
    let output = vx(
        api,
        &[
            "machine",
            "names",
            "m-1",
            "eth0",
            "db",
            "db.backend.internal",
        ],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "The names of the machine m-1: eth0: db, db.backend.internal\n"
    );
    let output = vx(api, &["machine", "names", "m-1", "eth0"], b"").await;
    assert_eq!(text(&output.stdout), "The machine m-1 has no names.\n");

    let output = vx(
        api,
        &[
            "--json",
            "machine",
            "create",
            "d-1",
            "--net",
            "eth0=n-1",
            "--known-as",
            "eth0=db",
            "--known-as",
            "eth0=api",
        ],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        json["shape"]["devices"][0]["names"],
        serde_json::json!(["db", "api"])
    );

    let output = vx(
        api,
        &[
            "machine",
            "plug",
            "m-1",
            "net",
            "eth1",
            "n-2",
            "--known-as",
            "cache",
        ],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let output = vx(
        api,
        &[
            "--json",
            "machine",
            "plug",
            "m-1",
            "net",
            "eth1",
            "n-2",
            "--known-as",
            "cache",
            "--known-as",
            "kv",
        ],
        b"",
    )
    .await;
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        json["shape"]["devices"][2]["names"],
        serde_json::json!(["cache", "kv"])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn get_shows_a_nets_names() {
    let api = serve(42).await;
    let output = vx(
        api,
        &[
            "machine",
            "create",
            "d-1",
            "--net",
            "eth0=n-1",
            "--known-as",
            "eth0=db",
            "--known-as",
            "eth0=api",
        ],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stdout).contains("eth0  net  n-1  out: everything  names: db, api\n"),
        "{}",
        text(&output.stdout)
    );
}

#[test]
fn known_as_names_a_net_the_machine_is_given() {
    let output = offline(&[
        "machine",
        "create",
        "d-1",
        "--net",
        "eth0=n-1",
        "--known-as",
        "eth1=db",
    ]);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        text(&output.stderr),
        "error: --known-as names a net that no --net gives\n  net: eth1\n"
    );
    let output = offline(&[
        "machine",
        "plug",
        "m-1",
        "block",
        "data",
        "d-2",
        "--known-as",
        "db",
    ]);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(text(&output.stderr), "error: --known-as is for a net\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_sends_force_and_grace() {
    let api = serve(43).await;
    for words in [
        &["machine", "stop", "m-stop-1"][..],
        &["machine", "stop", "m-stop-2", "--force"],
        &["machine", "stop", "m-stop-3", "--grace", "1m30s"],
    ] {
        let output = vx(api, words, b"").await;
        assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
        assert_eq!(
            text(&output.stdout),
            format!("Stopping machine {}\n", words[2])
        );
    }
    let stopped = STOPPED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    for expected in [
        ("m-stop-1".to_owned(), None, None),
        ("m-stop-2".to_owned(), Some(true), None),
        ("m-stop-3".to_owned(), None, Some(90)),
    ] {
        assert!(stopped.contains(&expected), "{expected:?} in {stopped:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn get_shows_where_a_machine_is_moving_to() {
    let api = serve(44).await;
    let output = vx(api, &["machine", "get", "m-moving"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stdout).contains("Worker: worker-1\n   Moving to: worker-2\n"),
        "{}",
        text(&output.stdout)
    );
    let output = vx(api, &["machine", "get", "m-1"], b"").await;
    assert!(!text(&output.stdout).contains("Moving to"));
}

#[tokio::test(flavor = "multi_thread")]
async fn get_says_what_a_machine_is_waiting_for() {
    let api = serve(45).await;
    let output = vx(api, &["machine", "get", "m-waiting"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stdout)
            .contains("Phase: stopped → running\n Waiting for: no worker has room for it\n"),
        "{}",
        text(&output.stdout)
    );
    let output = vx(api, &["machine", "get", "m-1"], b"").await;
    assert!(!text(&output.stdout).contains("Waiting for"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_whose_field_says_its_reason_is_said_once() {
    let api = serve(46).await;
    let output = vx(api, &["machine", "resize", "m-1", "--memory", "2G"], b"").await;
    assert_eq!(output.status.code(), Some(7));
    assert_eq!(
        text(&output.stderr),
        "error: changing a running machine's processors and memory is not built yet\n"
    );
    let output = vx(
        api,
        &["--json", "machine", "resize", "m-1", "--memory", "2G"],
        b"",
    )
    .await;
    let json: serde_json::Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(
        json["what"],
        "changing a running machine's processors and memory is not built yet"
    );
}

#[tokio::test]
async fn call_sends_what_it_reads_before_it_waits_for_an_answer() {
    let api = serve(47).await;
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        vx(
            api,
            &[
                "machine",
                "call",
                "mch_1",
                "try-echo",
                "/virtax.echo.Echo/Say",
            ],
            b"said",
        ),
    )
    .await
    .expect("vx answers a call whose service answers only once the request has ended");
    assert!(output.status.success(), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "try-echo /virtax.echo.Echo/Say heard said"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_machine_is_made_with_a_stop_signal_and_get_shows_it() {
    let api = serve(49).await;
    let output = vx(
        api,
        &[
            "machine",
            "create",
            "d-1",
            "--stop-signal",
            "RTMIN+3",
            "--",
            "/sbin/init",
        ],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stdout).contains("\nStop signal: RTMIN+3\n"),
        "{}",
        text(&output.stdout)
    );
    let refused = offline(&[
        "machine",
        "create",
        "d-1",
        "--point",
        "p-1",
        "--stop-signal",
        "TERM",
    ]);
    assert_eq!(refused.status.code(), Some(2));
    assert!(
        text(&refused.stderr).contains("--stop-signal"),
        "{}",
        text(&refused.stderr)
    );
    let usage = text(&offline(&["machine", "create", "--help"]).stdout);
    assert!(usage.contains("--stop-signal <SIGNAL>"));
    assert!(usage.contains("root when neither names one"));
}

#[tokio::test(flavor = "multi_thread")]
async fn get_says_what_was_last_called_off() {
    let api = serve(50).await;
    let output = vx(api, &["machine", "get", "m-called-off"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stdout).contains(
            "Phase: stopped → running\n  Called off: hibernation, 2027-01-01 00:00:00Z: the pool has no room for its memory\n      Worker: worker-1\n"
        ),
        "{}",
        text(&output.stdout)
    );
    let output = vx(api, &["--json", "machine", "get", "m-called-off"], b"").await;
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(answer["calledOff"]["doing"], "hibernation");
    let output = vx(api, &["machine", "get", "m-1"], b"").await;
    assert!(!text(&output.stdout).contains("Called off"));
}

#[tokio::test(flavor = "multi_thread")]
async fn hibernate_waits_for_the_machines_own_event_followed_from_before_it_asks() {
    let api = serve(52).await;
    let output = vx(api, &["machine", "hibernate", "m-sleep", "--wait"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(text(&output.stdout), "The machine m-sleep is hibernated.\n");
    let said = text(&output.stderr);
    assert!(said.contains("Hibernating machine m-sleep\n"), "{said}");
    assert!(
        said.contains("Waiting for: its memory to be put away\n"),
        "{said}"
    );
    let order = ORDER
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let events = order.iter().position(|one| one == "events m-sleep");
    let asked = order.iter().position(|one| one == "hibernate m-sleep");
    assert!(events.is_some() && events < asked, "{order:?}");
    let output = vx(
        api,
        &["--json", "machine", "hibernate", "m-sleep", "--wait"],
        b"",
    )
    .await;
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(
        answer,
        serde_json::json!({"machine": "m-sleep", "phase": "hibernated"})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hibernation_called_off_ends_the_wait_in_its_own_words() {
    let api = serve(53).await;
    let output = vx(api, &["machine", "hibernate", "m-off", "--wait"], b"").await;
    assert_eq!(output.status.code(), Some(4));
    assert!(output.stdout.is_empty());
    assert!(
        text(&output.stderr).ends_with(
            "error: the operation was called off\n  machine: m-off\n  doing: hibernation\n  why: the pool has no room for its memory\n"
        ),
        "{}",
        text(&output.stderr)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_move_waited_for_says_where_the_machine_is() {
    let api = serve(54).await;
    let output = vx(api, &["machine", "move", "m-go", "--wait"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(text(&output.stdout), "The machine m-go is on worker-2.\n");
    assert!(text(&output.stderr).contains("Moving machine m-go\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn without_wait_nothing_changes() {
    let api = serve(55).await;
    let output = vx(api, &["machine", "hibernate", "m-1"], b"").await;
    assert_eq!(text(&output.stdout), "Hibernating machine m-1\n");
    assert!(output.stderr.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn create_waits_until_the_machine_it_made_runs() {
    let api = serve(56).await;
    let output = vx(
        api,
        &["machine", "create", "d-1", "--name", "new", "--wait"],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let shown = text(&output.stdout);
    assert!(shown.contains("ID: m-new\n"), "{shown}");
    assert!(shown.contains("Phase: running\n"), "{shown}");
    assert!(shown.contains("Worker: worker-1\n"), "{shown}");
    assert!(text(&output.stderr).contains("Creating machine m-new\n"));
    let order = ORDER
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let events = order.iter().position(|one| one == "events m-new");
    let asked = order.iter().position(|one| one == "create m-new");
    assert!(events.is_some() && events < asked, "{order:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_whose_stream_starts_late_asks_at_once_and_still_arrives() {
    let api = serve(57).await;
    let output = vx(api, &["machine", "hibernate", "m-late", "--wait"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(text(&output.stdout), "The machine m-late is hibernated.\n");
    let order = ORDER
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let asked = order.iter().position(|one| one == "hibernate m-late");
    let started = order.iter().position(|one| one == "events started m-late");
    assert!(asked.is_some() && asked < started, "{order:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paused_machine_moved_with_wait_ends_once_it_is_there_as_it_was() {
    let api = serve(58).await;
    let output = vx(api, &["machine", "move", "m-go-paused", "--wait"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "The machine m-go-paused is on worker-2.\n"
    );
}

/// With --json, standard output holds the answer and nothing else, on every
/// command that has --wait: what it says while it waits goes to standard error.
#[tokio::test(flavor = "multi_thread")]
async fn every_wait_under_json_prints_one_json_value_and_its_words_on_standard_error() {
    let api = serve(59).await;
    let commands: [&[&str]; 8] = [
        &["machine", "create", "d-1", "--name", "new", "--wait"],
        &["machine", "start", "m-json-start", "--wait"],
        &["machine", "stop", "m-json-stop", "--wait"],
        &["machine", "pause", "m-json-pause", "--wait"],
        &["machine", "resume", "m-json-resume", "--wait"],
        &["machine", "hibernate", "m-json-hibernate", "--wait"],
        &["machine", "wake", "m-json-wake", "--wait"],
        &["machine", "move", "m-json-move", "--wait"],
    ];
    for words in commands {
        let words: Vec<&str> = std::iter::once("--json")
            .chain(words.iter().copied())
            .collect();
        let output = vx(api, &words, b"").await;
        let said = format!("vx {}: stderr {}", words.join(" "), text(&output.stderr));
        assert_eq!(output.status.code(), Some(0), "{said}");
        let mut values =
            serde_json::Deserializer::from_slice(&output.stdout).into_iter::<serde_json::Value>();
        let first = values.next();
        assert!(
            matches!(first, Some(Ok(_))),
            "{said}; stdout is not JSON: {:?}",
            text(&output.stdout)
        );
        assert!(
            values.next().is_none(),
            "{said}; stdout holds more than one JSON value: {:?}",
            text(&output.stdout)
        );
        assert!(
            !text(&output.stdout).contains('\u{2502}'),
            "{said}; a status line is on stdout"
        );
        assert!(
            text(&output.stderr).contains('\u{2502}'),
            "{said}; what it said while it waited is on stderr"
        );
    }
}

#[tokio::test]
async fn egress_is_said_at_create_for_each_net_and_at_plug() {
    let api = serve(40).await;
    let output = vx(
        api,
        &[
            "--json",
            "machine",
            "create",
            "d-1",
            "--net",
            "eth0=n-1",
            "--net",
            "eth1=n-2",
            "--net",
            "eth2=n-3",
            "--egress",
            "eth0=none",
            "--egress",
            "eth1=deny 0.0.0.0/0 tcp 25",
            "--egress",
            "eth1=allow 10.0.0.0/8",
        ],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let devices = &json["shape"]["devices"];
    assert_eq!(devices[0]["egress"], serde_json::json!(false));
    assert_eq!(devices[1]["egress"].as_array().map(Vec::len), Some(2));
    assert_eq!(devices[1]["egress"][0]["action"], "deny");
    assert_eq!(devices[2]["egress"], serde_json::json!(true));

    for wrong in [
        ["--egress", "eth9=none", "--egress", "eth0=none"],
        ["--egress", "eth0=none", "--egress", "eth0=deny 0.0.0.0/0"],
    ] {
        let mut words = vec!["machine", "create", "d-1", "--net", "eth0=n-1"];
        words.extend(wrong);
        let output = vx(api, &words, b"").await;
        assert_eq!(output.status.code(), Some(2), "{}", text(&output.stderr));
        assert!(
            text(&output.stderr).starts_with(
                "error: --egress names a net the machine is not given, or mixes all or none with rules for one net\n"
            ),
            "{}",
            text(&output.stderr)
        );
    }

    let plugged = |words: &'static [&'static str]| {
        let mut all = vec!["--json", "machine", "plug", "m-1", "net", "eth1", "n-2"];
        all.extend(words);
        all
    };
    let output = vx(api, &plugged(&["--none"]), b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        json["shape"]["devices"][2]["egress"],
        serde_json::json!(false)
    );
    let output = vx(
        api,
        &plugged(&[
            "--rule",
            "deny 0.0.0.0/0 tcp 25",
            "--rule",
            "allow 10.0.0.0/8",
        ]),
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        json["shape"]["devices"][2]["egress"]
            .as_array()
            .map(Vec::len),
        Some(2)
    );
    let output = vx(
        api,
        &[
            "machine",
            "plug",
            "m-1",
            "net",
            "eth1",
            "n-2",
            "--none",
            "--rule",
            "allow 10.0.0.0/8",
        ],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        text(&output.stderr),
        "error: give --none or --rule, not both\n"
    );
}

#[tokio::test]
async fn without_input_exec_gives_the_command_none_and_leaves_vx_standard_input_unread() {
    let api = serve(60).await;
    let output = vx(
        api,
        &["machine", "exec", "m-1", "--", "cat", "-n"],
        b"typed",
    )
    .await;
    assert_eq!(output.status.code(), Some(3), "{}", text(&output.stderr));
    assert_eq!(text(&output.stdout), "cat -n:");

    let script =
        format!("printf 'rest\\n' | {{ '{CLI}' machine exec m-1 -- cat -n; echo '|'; cat; }}");
    let output = Command::new("sh")
        .args(["-c", &script])
        .env("VIRTAX_API", api.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", home("loop"))
        .output()
        .await
        .expect("sh to run");
    assert_eq!(
        text(&output.stdout),
        "cat -n:|\nrest\n",
        "{}",
        text(&output.stderr)
    );
}

#[tokio::test]
async fn a_secret_file_can_say_its_mode_in_octal() {
    let api = serve(61).await;
    let output = vx(
        api,
        &[
            "--json",
            "machine",
            "create",
            "d-1",
            "--file",
            "/run/secrets/db=sto_1/DB:0400",
            "--file",
            "/run/secrets/key=sto_1/KEY",
        ],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let files = &json["inside"]["files"];
    assert_eq!(files[0]["path"], "/run/secrets/db");
    assert_eq!(files[0]["secret"]["name"], "DB");
    assert_eq!(files[0]["mode"], 0o400);
    assert_eq!(files[1]["secret"]["name"], "KEY");
    assert!(files[1].get("mode").is_none(), "{files}");

    let output = vx(
        api,
        &[
            "machine",
            "create",
            "d-1",
            "--file",
            "/run/secrets/db=sto_1/DB:rw",
        ],
        b"",
    )
    .await;
    assert_eq!(output.status.code(), Some(2), "{}", text(&output.stderr));
    assert!(
        text(&output.stderr)
            .contains("'rw' in '/run/secrets/db=sto_1/DB:rw' is not a mode in octal"),
        "{}",
        text(&output.stderr)
    );
}

#[tokio::test]
async fn remove_says_the_disks_it_leaves_and_removes_them_when_asked() {
    let api = serve(62).await;
    let output = vx(api, &["machine", "remove", "m-1"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "Removed the machine m-1.\nIts disks stay: d-1, d-2.\n"
    );
    let output = vx(api, &["machine", "remove", "m-1", "--disks", "boot"], b"").await;
    assert_eq!(
        text(&output.stdout),
        "Removed the machine m-1.\nRemoved its disks d-1.\nIts disks stay: d-2.\n"
    );
    let output = vx(
        api,
        &["--json", "machine", "remove", "m-1", "--disks", "all"],
        b"",
    )
    .await;
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        json,
        serde_json::json!({ "removed": "m-1", "disks": ["d-1", "d-2"], "left": [] })
    );
    assert!(has(&ORDER, "remove d-2"));
    let output = vx(api, &["machine", "remove", "m-1", "--disks", "some"], b"").await;
    assert_eq!(output.status.code(), Some(2));

    let output = vx(api, &["machine", "remove", "m-old"], b"").await;
    assert_eq!(text(&output.stdout), "Removed the machine m-old.\n");
    let output = vx(api, &["machine", "remove", "m-old", "--disks", "all"], b"").await;
    assert_eq!(output.status.code(), Some(7), "{}", text(&output.stderr));
    assert!(
        text(&output.stderr).contains(
            "the control node did not say which disks the machine had, so none of them was removed"
        ),
        "{}",
        text(&output.stderr)
    );
    assert!(!has(&ORDER, "remove d-old"));
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_waits_for_a_phase_without_asking_and_shows_the_machine() {
    let api = serve(63).await;
    let output = vx(api, &["machine", "wait", "m-json-stop", "stopped"], b"").await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let shown = text(&output.stdout);
    assert!(shown.contains("ID: m-json-stop\n"), "{shown}");
    assert!(shown.contains("Phase: stopped\n"), "{shown}");
    assert!(
        text(&output.stderr).contains("Waiting for the machine m-json-stop to be stopped"),
        "{}",
        text(&output.stderr)
    );
    let output = vx(api, &["machine", "wait", "m-1", "sleeping"], b"").await;
    assert_eq!(output.status.code(), Some(2));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_for_a_phase_nothing_brings_ends_only_when_interrupted() {
    let api = serve(64).await;
    let child = Command::new(CLI)
        .args(["machine", "wait", "m-off", "stopped"])
        .env("VIRTAX_API", api.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", home("interrupted"))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("vx to start");
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id().expect("a pid")).expect("a pid"));
    nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).expect("the signal is sent");
    let output = child.wait_with_output().await.expect("vx to end");
    assert_eq!(output.status.code(), Some(130), "{}", text(&output.stderr));
    assert!(output.stdout.is_empty());
}
