//! A fixture of the SDK's own tests: it answers what a test puts in, and judges nothing but Zone.Set's not-given.
//! The model of control is the TypeScript SDK's testing fake.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::{BroadcastStream, TcpListenerStream};
use tonic::codegen::BoxStream;
use tonic::{Code, Request, Response, Status, async_trait};
use virtax::{Api, ApiKey, Client};
use virtax_client::api::{
    self as api, cluster as c, disk as d, inside as i, machine as m, network as n, point as p,
};
use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

static NEXT: AtomicU8 = AtomicU8::new(1);

/// What the fake does with a lifecycle call besides answering it.
#[derive(Clone, Debug, Default)]
pub struct Behaviour {
    /// The machine never gets where it is wanted.
    pub stuck: bool,
    /// A hibernation, a move or a start is called off with these words.
    pub call_off: Option<String>,
    /// A move is answered and nothing more: the test changes the machine and tells of it itself.
    pub quiet: bool,
}

#[derive(Default)]
pub struct State {
    pub calls: Mutex<Vec<(String, Vec<u8>)>>,
    pub machines: Mutex<HashMap<String, cluster::Placed>>,
    pub failures: Mutex<HashMap<String, Status>>,
    pub always: Mutex<HashMap<String, fn() -> Status>>,
    pub canned: Mutex<HashMap<String, Vec<u8>>>,
    pub behaviour: Mutex<Behaviour>,
    pub disks: Mutex<HashMap<String, model::Disk>>,
    pub networks: Mutex<HashMap<String, model::Network>>,
    pub points: Mutex<HashMap<String, model::Point>>,
    pub zones: Mutex<HashMap<String, cluster::Zone>>,
    /// What a streaming answer of this method sends, each message encoded, in order.
    pub streams: Mutex<HashMap<String, Vec<Vec<u8>>>>,
    /// The failure a streaming answer of this method ends with, after what it sends.
    pub ends: Mutex<HashMap<String, fn() -> Status>>,
    /// The methods that answer at once and hold their answers open until the caller ends its side, as control 0.1.7 did.
    pub held_open: Mutex<std::collections::HashSet<String>>,
    /// The methods whose caller has ended its side.
    pub closed: Mutex<Vec<String>>,
    at: AtomicU64,
    events: Mutex<Option<broadcast::Sender<c::Event>>>,
}

pub fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl State {
    fn sender(&self) -> broadcast::Sender<c::Event> {
        lock(&self.events)
            .get_or_insert_with(|| broadcast::channel(64).0)
            .clone()
    }

    fn asked(&self, method: &str, request: &impl Message) -> Result<(), Status> {
        lock(&self.calls).push((method.to_owned(), request.encode_to_vec()));
        let failure = lock(&self.failures).remove(method);
        if let Some(status) = failure {
            return Err(status);
        }
        let always = lock(&self.always).get(method).copied();
        match always {
            Some(status) => Err(status()),
            None => Ok(()),
        }
    }

    pub fn emit(&self, what: c::event::What) {
        let at = self.at.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = self.sender().send(c::Event {
            at,
            time: None,
            what: Some(what),
        });
    }

    pub fn machine(&self, id: &str) -> Option<cluster::Placed> {
        lock(&self.machines).get(id).cloned()
    }

    pub fn put(&self, placed: cluster::Placed) {
        lock(&self.machines).insert(placed.id.clone(), placed);
    }

    fn change(
        &self,
        id: &str,
        change: impl FnOnce(&mut cluster::Placed),
    ) -> Option<cluster::Placed> {
        let mut machines = lock(&self.machines);
        let placed = machines.get_mut(id)?;
        change(placed);
        Some(placed.clone())
    }
}

/// A control plane at the wire, on its own loopback address.
#[derive(Clone)]
pub struct Fake {
    pub state: Arc<State>,
    at: Ipv4Addr,
}

impl Fake {
    pub async fn start() -> (Fake, Client) {
        let last = NEXT.fetch_add(1, Ordering::SeqCst);
        let at = Ipv4Addr::new(127, 81, std::process::id() as u8, last);
        let listener = TcpListener::bind(SocketAddr::from((at, 7400)))
            .await
            .expect("a loopback address to listen on");
        let fake = Fake {
            state: Arc::new(State::default()),
            at,
        };
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(c::cluster_server::ClusterServer::new(fake.clone()))
                .add_service(m::machine_server::MachineServer::new(fake.clone()))
                .add_service(d::disk_server::DiskServer::new(fake.clone()))
                .add_service(n::network_server::NetworkServer::new(fake.clone()))
                .add_service(p::point_server::PointServer::new(fake.clone()))
                .add_service(i::inside_server::InsideServer::new(fake.clone()))
                .add_service(api::range::range_server::RangeServer::new(fake.clone()))
                .add_service(api::port::port_server::PortServer::new(fake.clone()))
                .add_service(api::host::host_server::HostServer::new(fake.clone()))
                .add_service(api::gateway::gateway_server::GatewayServer::new(
                    fake.clone(),
                ))
                .add_service(api::fs::fs_server::FsServer::new(fake.clone()))
                .add_service(api::access::access_server::AccessServer::new(fake.clone()))
                .add_service(
                    api::guest_service::guest_service_server::GuestServiceServer::new(fake.clone()),
                )
                .add_service(
                    api::host_service::host_service_server::HostServiceServer::new(fake.clone()),
                )
                .add_service(api::zone::zone_server::ZoneServer::new(fake.clone()))
                .add_service(api::issuer::issuer_server::IssuerServer::new(fake.clone()))
                .add_service(
                    api::certificate::certificate_server::CertificateServer::new(fake.clone()),
                )
                .add_service(api::secret::secret_server::SecretServer::new(fake.clone()))
                .add_service(
                    api::registry::registry_credential_server::RegistryCredentialServer::new(
                        fake.clone(),
                    ),
                )
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let api: Api = at.to_string().parse().expect("an address is an API");
        let key: ApiKey = "secret".parse().expect("a key");
        let client = Client::connect(&api, key)
            .await
            .expect("the fake is reached");
        (fake, client)
    }

    /// The loopback address it listens on, port 7400, as an API names it.
    pub fn at(&self) -> Ipv4Addr {
        self.at
    }

    /// The calls made so far of this method, decoded.
    pub fn asked<T: Message + Default>(&self, method: &str) -> Vec<T> {
        lock(&self.state.calls)
            .iter()
            .filter(|(name, _)| name == method)
            .map(|(_, bytes)| T::decode(bytes.as_slice()).expect("a request the fake recorded"))
            .collect()
    }

    /// Every call made so far but the client's own leadership following, in order.
    pub fn methods(&self) -> Vec<String> {
        lock(&self.state.calls)
            .iter()
            .map(|(name, _)| name.clone())
            .filter(|name| name != "Cluster.Leadership")
            .collect()
    }

    /// The next call of this method fails with this status.
    pub fn fail(&self, method: &str, status: Status) {
        lock(&self.state.failures).insert(method.to_owned(), status);
    }

    /// Every call of this method from now on fails with what `status` makes.
    /// Every call of this method from now on answers with this message.
    pub fn answer(&self, method: &str, message: &impl Message) {
        lock(&self.state.canned).insert(method.to_owned(), message.encode_to_vec());
    }

    fn answered<T: Message + Default>(
        &self,
        method: &str,
        request: &Request<impl Message>,
    ) -> Result<Response<T>, Status> {
        self.state.asked(method, request.get_ref())?;
        Ok(Response::new(self.canned(method)))
    }

    fn canned<T: Message + Default>(&self, method: &str) -> T {
        lock(&self.state.canned)
            .get(method)
            .and_then(|bytes| T::decode(bytes.as_slice()).ok())
            .unwrap_or_default()
    }

    pub fn fail_always(&self, method: &str, status: fn() -> Status) {
        lock(&self.state.always).insert(method.to_owned(), status);
    }

    pub fn behave(&self, behaviour: Behaviour) {
        *lock(&self.state.behaviour) = behaviour;
    }

    /// Waits until the fake has seen what a test needs before its next step, such as a call that has arrived or a
    /// machine wanted in a phase; never longer than five seconds.
    pub async fn seen(&self, what: impl Fn(&Self) -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !what(self) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the fake sees it in time");
    }

    pub fn forget_calls(&self) {
        lock(&self.state.calls).clear();
    }
}

/// A failure as the control API sends one: its class's code, its sentence, and the failure's message as the detail.
pub fn failure(code: Code, reason: &str, name: &str, detail: Vec<u8>) -> Status {
    #[derive(Clone, PartialEq, Message)]
    struct Any {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<Any>,
    }
    let details = RpcStatus {
        code: code as i32,
        message: reason.to_owned(),
        details: vec![Any {
            type_url: format!("type.googleapis.com/{name}"),
            value: detail,
        }],
    }
    .encode_to_vec();
    Status::with_details(code, reason, details.into())
}

pub fn placed(id: &str, phase: model::Phase) -> cluster::Placed {
    cluster::Placed {
        id: id.to_owned(),
        name: "web".to_owned(),
        shape: Some(model::Shape {
            cpus: 2,
            memory: 1 << 30,
            most: None,
            kind: model::Kind::Oci.into(),
            devices: vec![
                model::Device {
                    kind: Some(model::device::Kind::Block(model::BlockDevice {
                        name: "boot".to_owned(),
                        disk: "dsk_boot".to_owned(),
                        mount_at: None,
                    })),
                },
                model::Device {
                    kind: Some(model::device::Kind::Net(model::NetDevice {
                        scope: None,
                        name: "main".to_owned(),
                        network: "net_1".to_owned(),
                        address: Some("10.0.0.2".to_owned()),
                        egress: Some(model::Egress {
                            egress: Some(model::egress::Egress::Everything(true)),
                        }),
                        names: Vec::new(),
                    })),
                },
            ],
        }),
        inside: Some(model::Inside {
            run: Some(model::Run {
                command: vec!["nginx".to_owned()],
                ..Default::default()
            }),
            environment: Some(model::Environment::default()),
            services: Vec::new(),
        }),
        phase: phase.into(),
        wanted: phase.into(),
        on: (phase == model::Phase::Running).then(|| "worker-1".to_owned()),
        ..Default::default()
    }
}

fn not_found(id: &str) -> Status {
    failure(
        Code::NotFound,
        "no such machine",
        "virtax.machine.NoSuchMachine",
        model::NoSuchMachine {
            machine: id.to_owned(),
        }
        .encode_to_vec(),
    )
}

impl Fake {
    fn wanted(
        &self,
        id: &str,
        to: model::Phase,
        doing: cluster::Doing,
    ) -> Result<cluster::Wanted, Status> {
        let placed = self
            .state
            .change(id, |placed| {
                placed.wanted = to.into();
                placed.called_off = None;
            })
            .ok_or_else(|| not_found(id))?;
        self.state.emit(c::event::What::Changed(c::Changed {
            of: c::changed::Of::Machine.into(),
            id: id.to_owned(),
            gone: false,
        }));
        let behaviour = lock(&self.state.behaviour).clone();
        let state = self.state.clone();
        let id = id.to_owned();
        let from = placed.phase();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            if behaviour.stuck {
                return;
            }
            if let Some(why) = behaviour.call_off {
                state.change(&id, |placed| {
                    placed.wanted = from.into();
                    placed.called_off = Some(cluster::LastCalledOff {
                        doing: doing.into(),
                        why: why.clone(),
                        at: None,
                    });
                });
                state.emit(c::event::What::MachineCalledOff(c::MachineCalledOff {
                    machine: id,
                    doing: match doing {
                        cluster::Doing::Move => c::machine_called_off::Doing::Move,
                        cluster::Doing::Hibernation => c::machine_called_off::Doing::Hibernation,
                        cluster::Doing::Start => c::machine_called_off::Doing::Start,
                    }
                    .into(),
                    why,
                }));
                return;
            }
            state.change(&id, |placed| {
                placed.phase = to.into();
                placed.on = matches!(to, model::Phase::Running | model::Phase::Paused)
                    .then(|| "worker-1".to_owned());
            });
            state.emit(c::event::What::MachinePhase(c::MachinePhase {
                machine: id,
                from: from.into(),
                to: to.into(),
            }));
        });
        Ok(cluster::Wanted {
            machine: placed.id,
            wanted: to.into(),
            gently: None,
        })
    }
}

#[async_trait]
impl c::cluster_server::Cluster for Fake {
    async fn join(
        &self,
        request: Request<c::JoinRequest>,
    ) -> Result<Response<cluster::Member>, Status> {
        self.answered("Cluster.Join", &request)
    }

    async fn drain(
        &self,
        request: Request<c::DrainRequest>,
    ) -> Result<Response<cluster::Member>, Status> {
        self.answered("Cluster.Drain", &request)
    }

    async fn exclude(
        &self,
        request: Request<c::ExcludeRequest>,
    ) -> Result<Response<cluster::Member>, Status> {
        self.answered("Cluster.Exclude", &request)
    }

    async fn include(
        &self,
        request: Request<c::IncludeRequest>,
    ) -> Result<Response<cluster::Member>, Status> {
        self.answered("Cluster.Include", &request)
    }

    async fn leave(
        &self,
        request: Request<c::LeaveRequest>,
    ) -> Result<Response<c::LeaveAnswer>, Status> {
        self.answered("Cluster.Leave", &request)
    }

    async fn nodes(
        &self,
        request: Request<c::NodesRequest>,
    ) -> Result<Response<c::NodesAnswer>, Status> {
        self.answered("Cluster.Nodes", &request)
    }

    async fn node(
        &self,
        request: Request<c::NodeRequest>,
    ) -> Result<Response<c::NodeAnswer>, Status> {
        self.answered("Cluster.Node", &request)
    }

    async fn undrain(
        &self,
        request: Request<c::UndrainRequest>,
    ) -> Result<Response<cluster::Member>, Status> {
        self.answered("Cluster.Undrain", &request)
    }

    async fn pool(
        &self,
        request: Request<c::PoolRequest>,
    ) -> Result<Response<c::PoolAnswer>, Status> {
        self.answered("Cluster.Pool", &request)
    }

    async fn totals(
        &self,
        request: Request<c::TotalsRequest>,
    ) -> Result<Response<c::Totals>, Status> {
        self.answered("Cluster.Totals", &request)
    }

    async fn leadership(
        &self,
        request: Request<c::LeadershipRequest>,
    ) -> Result<Response<BoxStream<c::LeadershipAnswer>>, Status> {
        self.state.asked("Cluster.Leadership", request.get_ref())?;
        let answer = c::LeadershipAnswer {
            leader: Some(cluster::Control {
                name: "ctl-0".to_owned(),
                at: self.at.to_string(),
                ..Default::default()
            }),
        };
        let held = tokio_stream::iter([Ok(answer)]).chain(tokio_stream::pending());
        Ok(Response::new(Box::pin(held)))
    }

    async fn events(
        &self,
        request: Request<c::EventsRequest>,
    ) -> Result<Response<BoxStream<c::Event>>, Status> {
        self.state.asked("Cluster.Events", request.get_ref())?;
        let machine = request.into_inner().machine;
        let events =
            BroadcastStream::new(self.state.sender().subscribe()).filter_map(move |event| {
                let event = event.ok()?;
                let about = match &event.what {
                    Some(c::event::What::MachinePhase(one)) => Some(one.machine.clone()),
                    Some(c::event::What::MachineCalledOff(one)) => Some(one.machine.clone()),
                    Some(c::event::What::MachineMoved(one)) => Some(one.machine.clone()),
                    Some(c::event::What::MachineRemoved(one)) => Some(one.machine.clone()),
                    Some(c::event::What::MachineCreated(one)) => Some(one.machine.clone()),
                    Some(c::event::What::Changed(one)) => Some(one.id.clone()),
                    _ => None,
                };
                match (&machine, about) {
                    (Some(wanted), Some(about)) if *wanted != about => None,
                    _ => Some(Ok(event)),
                }
            });
        Ok(Response::new(Box::pin(events)))
    }
}

#[async_trait]
impl m::machine_server::Machine for Fake {
    async fn moving(
        &self,
        request: Request<m::MovingRequest>,
    ) -> Result<Response<BoxStream<m::MoveProgress>>, Status> {
        self.state.asked("Machine.Moving", request.get_ref())?;
        Ok(Response::new(self.streamed("Machine.Moving")))
    }

    async fn console(
        &self,
        request: Request<tonic::Streaming<m::ConsoleRequest>>,
    ) -> Result<Response<BoxStream<m::Chunk>>, Status> {
        let mut incoming = request.into_inner();
        while let Some(message) = incoming.message().await? {
            self.state.asked("Machine.Console", &message)?;
        }
        Ok(Response::new(self.streamed("Machine.Console")))
    }

    async fn create(
        &self,
        request: Request<m::CreateRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Machine.Create", request.get_ref())?;
        let count = lock(&self.state.machines).len();
        let id = format!("mch_{count}");
        let mut made = placed(&id, model::Phase::Stopped);
        made.wanted = model::Phase::Running.into();
        self.state.put(made.clone());
        self.state
            .emit(c::event::What::MachineCreated(c::MachineCreated {
                machine: id.clone(),
            }));
        self.wanted(&id, model::Phase::Running, cluster::Doing::Start)?;
        Ok(Response::new(self.state.machine(&id).unwrap_or(made)))
    }

    async fn get(
        &self,
        request: Request<m::GetRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Machine.Get", request.get_ref())?;
        let id = request.into_inner().machine;
        self.state
            .machine(&id)
            .map(Response::new)
            .ok_or_else(|| not_found(&id))
    }

    async fn list(
        &self,
        request: Request<m::ListRequest>,
    ) -> Result<Response<m::ListAnswer>, Status> {
        self.state.asked("Machine.List", request.get_ref())?;
        let mut machines: Vec<cluster::Placed> =
            lock(&self.state.machines).values().cloned().collect();
        machines.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(Response::new(m::ListAnswer { machines }))
    }

    async fn update(
        &self,
        request: Request<m::UpdateRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Machine.Update", request.get_ref())?;
        let id = request.into_inner().machine;
        self.state
            .machine(&id)
            .map(Response::new)
            .ok_or_else(|| not_found(&id))
    }

    async fn remove(
        &self,
        request: Request<m::RemoveRequest>,
    ) -> Result<Response<m::RemoveAnswer>, Status> {
        self.state.asked("Machine.Remove", request.get_ref())?;
        let id = request.into_inner().machine;
        let removed = lock(&self.state.machines)
            .remove(&id)
            .ok_or_else(|| not_found(&id))?;
        let mut blocks: Vec<(bool, String)> = removed
            .shape
            .iter()
            .flat_map(|shape| &shape.devices)
            .filter_map(|device| match &device.kind {
                Some(model::device::Kind::Block(block)) => {
                    Some((block.name != "boot", block.disk.clone()))
                }
                _ => None,
            })
            .collect();
        blocks.sort_by_key(|(after_boot, _)| *after_boot);
        let left: Vec<String> = blocks.into_iter().map(|(_, disk)| disk).collect();
        self.state
            .emit(c::event::What::MachineRemoved(c::MachineRemoved {
                machine: id.clone(),
            }));
        Ok(Response::new(m::RemoveAnswer { removed: id, left }))
    }

    async fn start(
        &self,
        request: Request<m::StartRequest>,
    ) -> Result<Response<cluster::Wanted>, Status> {
        self.state.asked("Machine.Start", request.get_ref())?;
        let id = request.into_inner().machine;
        self.wanted(&id, model::Phase::Running, cluster::Doing::Start)
            .map(Response::new)
    }

    async fn stop(
        &self,
        request: Request<m::StopRequest>,
    ) -> Result<Response<cluster::Wanted>, Status> {
        self.state.asked("Machine.Stop", request.get_ref())?;
        let id = request.into_inner().machine;
        self.wanted(&id, model::Phase::Stopped, cluster::Doing::Start)
            .map(Response::new)
    }

    async fn pause(
        &self,
        request: Request<m::PauseRequest>,
    ) -> Result<Response<cluster::Wanted>, Status> {
        self.state.asked("Machine.Pause", request.get_ref())?;
        let id = request.into_inner().machine;
        self.wanted(&id, model::Phase::Paused, cluster::Doing::Start)
            .map(Response::new)
    }

    async fn resume(
        &self,
        request: Request<m::ResumeRequest>,
    ) -> Result<Response<cluster::Wanted>, Status> {
        self.state.asked("Machine.Resume", request.get_ref())?;
        let id = request.into_inner().machine;
        self.wanted(&id, model::Phase::Running, cluster::Doing::Start)
            .map(Response::new)
    }

    async fn hibernate(
        &self,
        request: Request<m::HibernateRequest>,
    ) -> Result<Response<cluster::Wanted>, Status> {
        self.state.asked("Machine.Hibernate", request.get_ref())?;
        let id = request.into_inner().machine;
        self.wanted(&id, model::Phase::Hibernated, cluster::Doing::Hibernation)
            .map(Response::new)
    }

    async fn wake(
        &self,
        request: Request<m::WakeRequest>,
    ) -> Result<Response<cluster::Wanted>, Status> {
        self.state.asked("Machine.Wake", request.get_ref())?;
        let id = request.into_inner().machine;
        self.wanted(&id, model::Phase::Running, cluster::Doing::Start)
            .map(Response::new)
    }

    async fn capture(
        &self,
        request: Request<m::CaptureRequest>,
    ) -> Result<Response<model::Point>, Status> {
        self.state.asked("Machine.Capture", request.get_ref())?;
        let request = request.into_inner();
        Ok(Response::new(model::Point {
            id: "pnt_1".to_owned(),
            of: request.machine,
            name: request
                .described
                .and_then(|described| described.name)
                .unwrap_or_default(),
            disks: vec![model::PointDisk {
                name: "boot".to_owned(),
                disk: "dsk_frozen".to_owned(),
            }],
            ..Default::default()
        }))
    }

    async fn r#move(
        &self,
        request: Request<m::MoveRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Machine.Move", request.get_ref())?;
        let request = request.into_inner();
        let to = request.to.unwrap_or_else(|| "worker-2".to_owned());
        let id = request.machine;
        let placed = self
            .state
            .change(&id, |placed| {
                placed.moving = Some(to.clone());
                placed.called_off = None;
            })
            .ok_or_else(|| not_found(&id))?;
        let behaviour = lock(&self.state.behaviour).clone();
        let state = self.state.clone();
        tokio::spawn(async move {
            if behaviour.quiet {
                return;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            if let Some(why) = behaviour.call_off {
                state.change(&id, |placed| {
                    placed.moving = None;
                    placed.called_off = Some(cluster::LastCalledOff {
                        doing: cluster::Doing::Move.into(),
                        why: why.clone(),
                        at: None,
                    });
                });
                state.emit(c::event::What::MachineCalledOff(c::MachineCalledOff {
                    machine: id,
                    doing: c::machine_called_off::Doing::Move.into(),
                    why,
                }));
                return;
            }
            let from = state.change(&id, |placed| {
                placed.moving = None;
                placed.on = Some(to.clone());
            });
            state.emit(c::event::What::MachineMoved(c::MachineMoved {
                machine: id,
                from: from.and_then(|placed| placed.on).unwrap_or_default(),
                to,
            }));
        });
        Ok(Response::new(placed))
    }

    async fn resize(
        &self,
        request: Request<m::ResizeRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Machine.Resize", request.get_ref())?;
        let request = request.into_inner();
        self.state
            .change(&request.machine, |placed| {
                let shape = placed.shape.get_or_insert_default();
                if let Some(cpus) = request.cpus {
                    shape.cpus = cpus;
                }
                if let Some(memory) = request.memory {
                    shape.memory = memory;
                }
            })
            .map(Response::new)
            .ok_or_else(|| not_found(&request.machine))
    }

    async fn plug(
        &self,
        request: Request<m::PlugRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Machine.Plug", request.get_ref())?;
        let request = request.into_inner();
        self.state
            .change(&request.machine, |placed| {
                placed
                    .shape
                    .get_or_insert_default()
                    .devices
                    .extend(request.device.clone());
            })
            .map(Response::new)
            .ok_or_else(|| not_found(&request.machine))
    }

    async fn unplug(
        &self,
        request: Request<m::UnplugRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Machine.Unplug", request.get_ref())?;
        let id = request.into_inner().machine;
        self.state
            .machine(&id)
            .map(Response::new)
            .ok_or_else(|| not_found(&id))
    }

    async fn egress(
        &self,
        request: Request<m::EgressRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Machine.Egress", request.get_ref())?;
        let id = request.into_inner().machine;
        self.state
            .machine(&id)
            .map(Response::new)
            .ok_or_else(|| not_found(&id))
    }

    async fn names(
        &self,
        request: Request<m::NamesRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Machine.Names", request.get_ref())?;
        let id = request.into_inner().machine;
        self.state
            .machine(&id)
            .map(Response::new)
            .ok_or_else(|| not_found(&id))
    }
}

#[async_trait]
impl i::inside_server::Inside for Fake {
    async fn exec(
        &self,
        request: Request<tonic::Streaming<i::ExecRequest>>,
    ) -> Result<Response<BoxStream<i::Written>>, Status> {
        if lock(&self.state.held_open).contains("Inside.Exec") {
            return Ok(Response::new(
                self.held("Inside.Exec", request.into_inner()),
            ));
        }
        let mut incoming = request.into_inner();
        while let Some(message) = incoming.message().await? {
            self.state.asked("Inside.Exec", &message)?;
        }
        Ok(Response::new(self.streamed("Inside.Exec")))
    }

    async fn join(
        &self,
        request: Request<tonic::Streaming<i::JoinRequest>>,
    ) -> Result<Response<BoxStream<i::Written>>, Status> {
        if lock(&self.state.held_open).contains("Inside.Join") {
            return Ok(Response::new(
                self.held("Inside.Join", request.into_inner()),
            ));
        }
        let mut incoming = request.into_inner();
        while let Some(message) = incoming.message().await? {
            self.state.asked("Inside.Join", &message)?;
        }
        Ok(Response::new(self.streamed("Inside.Join")))
    }

    async fn tunnel(
        &self,
        request: Request<tonic::Streaming<i::TunnelRequest>>,
    ) -> Result<Response<BoxStream<i::Chunk>>, Status> {
        let mut incoming = request.into_inner();
        while let Some(message) = incoming.message().await? {
            self.state.asked("Inside.Tunnel", &message)?;
        }
        Ok(Response::new(self.streamed("Inside.Tunnel")))
    }

    async fn logs(
        &self,
        request: Request<i::LogsRequest>,
    ) -> Result<Response<BoxStream<i::Line>>, Status> {
        self.state.asked("Inside.Logs", request.get_ref())?;
        Ok(Response::new(self.streamed("Inside.Logs")))
    }

    async fn call(
        &self,
        request: Request<tonic::Streaming<i::CallRequest>>,
    ) -> Result<Response<BoxStream<i::Chunk>>, Status> {
        let mut incoming = request.into_inner();
        while let Some(message) = incoming.message().await? {
            self.state.asked("Inside.Call", &message)?;
        }
        Ok(Response::new(self.streamed("Inside.Call")))
    }

    async fn environment(
        &self,
        request: Request<i::EnvironmentRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Inside.Environment", request.get_ref())?;
        let request = request.into_inner();
        self.state
            .change(&request.machine, |placed| {
                placed.inside.get_or_insert_default().environment = request.environment.clone();
            })
            .map(Response::new)
            .ok_or_else(|| not_found(&request.machine))
    }

    async fn services(
        &self,
        request: Request<i::ServicesRequest>,
    ) -> Result<Response<cluster::Placed>, Status> {
        self.state.asked("Inside.Services", request.get_ref())?;
        let request = request.into_inner();
        self.state
            .change(&request.machine, |placed| {
                placed.inside.get_or_insert_default().services = request.services.clone();
            })
            .map(Response::new)
            .ok_or_else(|| not_found(&request.machine))
    }
}

fn disk(id: &str) -> model::Disk {
    model::Disk {
        id: id.to_owned(),
        size: 1 << 30,
        ready: true,
        ..Default::default()
    }
}

#[async_trait]
impl d::disk_server::Disk for Fake {
    async fn create(
        &self,
        request: Request<d::CreateRequest>,
    ) -> Result<Response<model::Disk>, Status> {
        self.state.asked("Disk.Create", request.get_ref())?;
        Ok(Response::new(disk("dsk_1")))
    }

    async fn from_image(
        &self,
        request: Request<d::FromImageRequest>,
    ) -> Result<Response<model::Disk>, Status> {
        self.state.asked("Disk.FromImage", request.get_ref())?;
        Ok(Response::new(model::Disk {
            ready: false,
            waiting: Some("the image is being fetched".to_owned()),
            ..disk("dsk_image")
        }))
    }

    async fn from_url(
        &self,
        request: Request<d::FromUrlRequest>,
    ) -> Result<Response<model::Disk>, Status> {
        self.state.asked("Disk.FromUrl", request.get_ref())?;
        Ok(Response::new(disk("dsk_url")))
    }

    async fn copy(
        &self,
        request: Request<d::CopyRequest>,
    ) -> Result<Response<model::Disk>, Status> {
        self.state.asked("Disk.Copy", request.get_ref())?;
        Ok(Response::new(disk("dsk_copy")))
    }

    async fn grow(
        &self,
        request: Request<d::GrowRequest>,
    ) -> Result<Response<model::Disk>, Status> {
        self.state.asked("Disk.Grow", request.get_ref())?;
        let request = request.into_inner();
        Ok(Response::new(model::Disk {
            size: request.size,
            ..disk(&request.disk)
        }))
    }

    async fn get(&self, request: Request<d::GetRequest>) -> Result<Response<model::Disk>, Status> {
        self.state.asked("Disk.Get", request.get_ref())?;
        let id = request.into_inner().disk;
        let kept = lock(&self.state.disks).get(&id).cloned();
        Ok(Response::new(kept.unwrap_or_else(|| disk(&id))))
    }

    async fn list(
        &self,
        request: Request<d::ListRequest>,
    ) -> Result<Response<d::ListAnswer>, Status> {
        self.state.asked("Disk.List", request.get_ref())?;
        Ok(Response::new(d::ListAnswer {
            disks: vec![disk("dsk_1"), disk("dsk_2")],
        }))
    }

    async fn update(
        &self,
        request: Request<d::UpdateRequest>,
    ) -> Result<Response<model::Disk>, Status> {
        self.state.asked("Disk.Update", request.get_ref())?;
        Ok(Response::new(disk(&request.into_inner().disk)))
    }

    async fn ready(
        &self,
        request: Request<d::ReadyRequest>,
    ) -> Result<Response<model::Disk>, Status> {
        self.state.asked("Disk.Ready", request.get_ref())?;
        Ok(Response::new(disk(&request.into_inner().disk)))
    }

    async fn remove(
        &self,
        request: Request<d::RemoveRequest>,
    ) -> Result<Response<d::RemoveAnswer>, Status> {
        self.state.asked("Disk.Remove", request.get_ref())?;
        Ok(Response::new(d::RemoveAnswer {
            removed: request.into_inner().disk,
        }))
    }
}

fn network(id: &str) -> model::Network {
    model::Network {
        id: id.to_owned(),
        ..Default::default()
    }
}

#[async_trait]
impl n::network_server::Network for Fake {
    async fn create(
        &self,
        request: Request<n::CreateRequest>,
    ) -> Result<Response<model::Network>, Status> {
        self.state.asked("Network.Create", request.get_ref())?;
        let request = request.into_inner();
        let Some(model::Extern {
            kind: Some(model::extern_::Kind::Evpn(evpn)),
        }) = request.extern_
        else {
            return Ok(Response::new(network("net_1")));
        };
        // A connected network, as control answers it before any host has said anything of it.
        let made = model::Network {
            id: "net_1".to_owned(),
            range: request.range,
            extern_: Some(model::ExternSeen {
                kind: Some(model::extern_seen::Kind::Evpn(model::EvpnSeen {
                    vni: evpn.vni,
                    import: evpn.import,
                    export: evpn.export,
                    routes: Some(model::Routes::default()),
                    sessions: Some(model::Sessions::default()),
                    said: None,
                })),
            }),
            ..Default::default()
        };
        lock(&self.state.networks).insert(made.id.clone(), made.clone());
        Ok(Response::new(made))
    }

    async fn get(
        &self,
        request: Request<n::GetRequest>,
    ) -> Result<Response<model::Network>, Status> {
        self.state.asked("Network.Get", request.get_ref())?;
        let id = request.into_inner().network;
        let kept = lock(&self.state.networks).get(&id).cloned();
        Ok(Response::new(kept.unwrap_or_else(|| network(&id))))
    }

    async fn list(
        &self,
        request: Request<n::ListRequest>,
    ) -> Result<Response<n::ListAnswer>, Status> {
        self.state.asked("Network.List", request.get_ref())?;
        Ok(Response::new(n::ListAnswer {
            networks: vec![network("net_1")],
        }))
    }

    async fn update(
        &self,
        request: Request<n::UpdateRequest>,
    ) -> Result<Response<model::Network>, Status> {
        self.state.asked("Network.Update", request.get_ref())?;
        let request = request.into_inner();
        let Some(model::ExternChange {
            kind: Some(model::extern_change::Kind::Evpn(change)),
        }) = request.extern_
        else {
            return Ok(Response::new(network(&request.network)));
        };
        let mut networks = lock(&self.state.networks);
        let connected = networks.get_mut(&request.network).and_then(|kept| {
            match kept.extern_.as_mut()?.kind.as_mut()? {
                model::extern_seen::Kind::Evpn(evpn) => Some(evpn),
            }
        });
        let Some(evpn) = connected else {
            return Err(failure(
                Code::FailedPrecondition,
                "the network is not connected to anything outside the cluster",
                "virtax.machine.NotConnected",
                model::NotConnected {
                    network: request.network,
                }
                .encode_to_vec(),
            ));
        };
        if let Some(import) = change.import {
            evpn.import = import.targets;
        }
        if let Some(export) = change.export {
            evpn.export = export.targets;
        }
        Ok(Response::new(networks[&request.network].clone()))
    }

    async fn remove(
        &self,
        request: Request<n::RemoveRequest>,
    ) -> Result<Response<n::RemoveAnswer>, Status> {
        self.state.asked("Network.Remove", request.get_ref())?;
        Ok(Response::new(n::RemoveAnswer {
            removed: request.into_inner().network,
        }))
    }
}

fn point(id: &str) -> model::Point {
    model::Point {
        id: id.to_owned(),
        of: "mch_0".to_owned(),
        ready: true,
        ..Default::default()
    }
}

#[async_trait]
impl p::point_server::Point for Fake {
    async fn get(&self, request: Request<p::GetRequest>) -> Result<Response<model::Point>, Status> {
        self.state.asked("Point.Get", request.get_ref())?;
        let id = request.into_inner().point;
        let kept = lock(&self.state.points).get(&id).cloned();
        Ok(Response::new(kept.unwrap_or_else(|| point(&id))))
    }

    async fn list(
        &self,
        request: Request<p::ListRequest>,
    ) -> Result<Response<p::ListAnswer>, Status> {
        self.state.asked("Point.List", request.get_ref())?;
        Ok(Response::new(p::ListAnswer {
            points: vec![point("pnt_1")],
        }))
    }

    async fn update(
        &self,
        request: Request<p::UpdateRequest>,
    ) -> Result<Response<model::Point>, Status> {
        self.state.asked("Point.Update", request.get_ref())?;
        Ok(Response::new(point(&request.into_inner().point)))
    }

    async fn ready(
        &self,
        request: Request<p::ReadyRequest>,
    ) -> Result<Response<model::Point>, Status> {
        self.state.asked("Point.Ready", request.get_ref())?;
        let id = request.into_inner().point;
        let kept = lock(&self.state.points).get(&id).cloned();
        Ok(Response::new(kept.unwrap_or_else(|| point(&id))))
    }

    async fn remove(
        &self,
        request: Request<p::RemoveRequest>,
    ) -> Result<Response<p::RemoveAnswer>, Status> {
        self.state.asked("Point.Remove", request.get_ref())?;
        Ok(Response::new(p::RemoveAnswer {
            removed: request.into_inner().point,
        }))
    }
}

macro_rules! canned {
    ($service:path, $name:literal => { $($method:ident($request:ty) -> $answer:ty, $wire:literal;)* }) => {
        #[async_trait]
        impl $service for Fake {
            $(
                async fn $method(&self, request: Request<$request>) -> Result<Response<$answer>, Status> {
                    self.state.asked(concat!($name, ".", $wire), request.get_ref())?;
                    Ok(Response::new(self.canned(concat!($name, ".", $wire))))
                }
            )*
        }
    };
}

canned!(api::range::range_server::Range, "Range" => {
    get(api::range::GetRequest) -> cluster::Range, "Get";
    list(api::range::ListRequest) -> api::range::ListAnswer, "List";
});

canned!(api::port::port_server::Port, "Port" => {
    allocate(api::port::AllocateRequest) -> cluster::PublicPort, "Allocate";
    get(api::port::GetRequest) -> cluster::PublicPort, "Get";
    list(api::port::ListRequest) -> api::port::ListAnswer, "List";
    update(api::port::UpdateRequest) -> cluster::PublicPort, "Update";
    point(api::port::PointRequest) -> cluster::PublicPort, "Point";
    allow(api::port::AllowRequest) -> cluster::PublicPort, "Allow";
    release(api::port::ReleaseRequest) -> api::port::ReleaseAnswer, "Release";
});

canned!(api::access::access_server::Access, "Access" => {
    provider(api::access::ProviderRequest) -> api::access::ProviderAnswer, "Provider";
    begin(api::access::BeginRequest) -> api::access::BeginAnswer, "Begin";
    finish(api::access::FinishRequest) -> api::access::Session, "Finish";
    pair(api::access::PairRequest) -> api::access::PairAnswer, "Pair";
    pairing(api::access::PairingRequest) -> api::access::PairingAnswer, "Pairing";
    approve(api::access::ApproveRequest) -> api::access::ApproveAnswer, "Approve";
    paired(api::access::PairedRequest) -> api::access::Session, "Paired";
    me(api::access::MeRequest) -> api::access::MeAnswer, "Me";
    sign_out(api::access::SignOutRequest) -> api::access::SignOutAnswer, "SignOut";
    create_key(api::access::CreateKeyRequest) -> api::access::CreateKeyAnswer, "CreateKey";
    get_key(api::access::GetKeyRequest) -> cluster::ApiKey, "GetKey";
    list_keys(api::access::ListKeysRequest) -> api::access::ListKeysAnswer, "ListKeys";
    update_key(api::access::UpdateKeyRequest) -> cluster::ApiKey, "UpdateKey";
    revoke_key(api::access::RevokeKeyRequest) -> api::access::RevokeKeyAnswer, "RevokeKey";
});

canned!(api::guest_service::guest_service_server::GuestService, "GuestService" => {
    get(api::guest_service::GetRequest) -> cluster::GuestService, "Get";
    list(api::guest_service::ListRequest) -> api::guest_service::ListAnswer, "List";
});

canned!(api::host_service::host_service_server::HostService, "HostService" => {
    get(api::host_service::GetRequest) -> cluster::HostService, "Get";
    list(api::host_service::ListRequest) -> api::host_service::ListAnswer, "List";
});

canned!(api::gateway::gateway_server::Gateway, "Gateway" => {
    create(api::gateway::CreateRequest) -> cluster::Gateway, "Create";
    get(api::gateway::GetRequest) -> cluster::Gateway, "Get";
    list(api::gateway::ListRequest) -> api::gateway::ListAnswer, "List";
    update(api::gateway::UpdateRequest) -> cluster::Gateway, "Update";
    point(api::gateway::PointRequest) -> cluster::Gateway, "Point";
    allow(api::gateway::AllowRequest) -> cluster::Gateway, "Allow";
    authorize(api::gateway::AuthorizeRequest) -> cluster::SshKey, "Authorize";
    revoke(api::gateway::RevokeRequest) -> api::gateway::RevokeAnswer, "Revoke";
    remove(api::gateway::RemoveRequest) -> api::gateway::RemoveAnswer, "Remove";
});

canned!(api::host::host_server::Host, "Host" => {
    create(api::host::CreateRequest) -> cluster::Host, "Create";
    get(api::host::GetRequest) -> cluster::Host, "Get";
    list(api::host::ListRequest) -> api::host::ListAnswer, "List";
    update(api::host::UpdateRequest) -> cluster::Host, "Update";
    point(api::host::PointRequest) -> cluster::Host, "Point";
    certify(api::host::CertifyRequest) -> cluster::Host, "Certify";
    allow(api::host::AllowRequest) -> cluster::Host, "Allow";
    proxy_protocol(api::host::ProxyProtocolRequest) -> cluster::Host, "ProxyProtocol";
    ready(api::host::ReadyRequest) -> cluster::Host, "Ready";
    remove(api::host::RemoveRequest) -> api::host::RemoveAnswer, "Remove";
});

#[async_trait]
impl api::zone::zone_server::Zone for Fake {
    async fn create(
        &self,
        request: Request<api::zone::CreateRequest>,
    ) -> Result<Response<cluster::Zone>, Status> {
        self.answered("Zone.Create", &request)
    }

    async fn get(
        &self,
        request: Request<api::zone::GetRequest>,
    ) -> Result<Response<cluster::Zone>, Status> {
        self.state.asked("Zone.Get", request.get_ref())?;
        let kept = lock(&self.state.zones)
            .get(&request.get_ref().zone)
            .cloned();
        Ok(Response::new(
            kept.unwrap_or_else(|| self.canned("Zone.Get")),
        ))
    }

    async fn list(
        &self,
        request: Request<api::zone::ListRequest>,
    ) -> Result<Response<api::zone::ListAnswer>, Status> {
        self.answered("Zone.List", &request)
    }

    async fn update(
        &self,
        request: Request<api::zone::UpdateRequest>,
    ) -> Result<Response<cluster::Zone>, Status> {
        self.answered("Zone.Update", &request)
    }

    async fn set(
        &self,
        request: Request<api::zone::SetRequest>,
    ) -> Result<Response<cluster::Zone>, Status> {
        let set = request.into_inner();
        self.state.asked("Zone.Set", &set)?;
        let left_out = [
            ("zone", set.zone.is_empty()),
            ("name", set.name.is_empty()),
            ("values", set.values.is_empty()),
            ("ttl", set.ttl == 0),
        ]
        .into_iter()
        .find_map(|(field, missing)| missing.then_some(field));
        if let Some(field) = left_out {
            return Err(failure(
                Code::InvalidArgument,
                &format!("the request leaves out {field}"),
                "virtax.NotGiven",
                virtax_machine::refused::NotGiven {
                    field: field.into(),
                }
                .encode_to_vec(),
            ));
        }
        let fresh = cluster::Zone {
            id: set.zone.clone(),
            ..self.canned("Zone.Set")
        };
        let mut zones = lock(&self.state.zones);
        let zone = zones.entry(set.zone.clone()).or_insert(fresh);
        let kind = set.kind;
        zone.records
            .retain(|record| !(record.name == set.name && record.kind == kind));
        zone.records.push(cluster::DnsRecord {
            name: set.name,
            kind,
            values: set.values,
            ttl: set.ttl,
            by: cluster::dns_record::By::Caller.into(),
        });
        Ok(Response::new(zone.clone()))
    }

    async fn unset(
        &self,
        request: Request<api::zone::UnsetRequest>,
    ) -> Result<Response<cluster::Zone>, Status> {
        self.answered("Zone.Unset", &request)
    }

    async fn remove(
        &self,
        request: Request<api::zone::RemoveRequest>,
    ) -> Result<Response<api::zone::RemoveAnswer>, Status> {
        self.answered("Zone.Remove", &request)
    }
}

canned!(api::issuer::issuer_server::Issuer, "Issuer" => {
    get(api::issuer::GetRequest) -> api::issuer::GetAnswer, "Get";
    list(api::issuer::ListRequest) -> api::issuer::ListAnswer, "List";
});

canned!(api::certificate::certificate_server::Certificate, "Certificate" => {
    given(api::certificate::GivenRequest) -> cluster::Certificate, "Given";
    issue(api::certificate::IssueRequest) -> cluster::Certificate, "Issue";
    get(api::certificate::GetRequest) -> cluster::Certificate, "Get";
    list(api::certificate::ListRequest) -> api::certificate::ListAnswer, "List";
    update(api::certificate::UpdateRequest) -> cluster::Certificate, "Update";
    ready(api::certificate::ReadyRequest) -> cluster::Certificate, "Ready";
    renew(api::certificate::RenewRequest) -> cluster::Certificate, "Renew";
    remove(api::certificate::RemoveRequest) -> api::certificate::RemoveAnswer, "Remove";
});

canned!(api::secret::secret_server::Secret, "Secret" => {
    create_store(api::secret::CreateStoreRequest) -> model::SecretStore, "CreateStore";
    get_store(api::secret::GetStoreRequest) -> model::SecretStore, "GetStore";
    list_stores(api::secret::ListStoresRequest) -> api::secret::ListStoresAnswer, "ListStores";
    update_store(api::secret::UpdateStoreRequest) -> model::SecretStore, "UpdateStore";
    set(api::secret::SetRequest) -> model::SecretStore, "Set";
    set_all(api::secret::SetAllRequest) -> model::SecretStore, "SetAll";
    remove(api::secret::RemoveRequest) -> model::SecretStore, "Remove";
    remove_store(api::secret::RemoveStoreRequest) -> api::secret::RemoveStoreAnswer, "RemoveStore";
    get(api::secret::GetRequest) -> api::secret::SecretSeen, "Get";
    list(api::secret::ListRequest) -> api::secret::ListAnswer, "List";
});

canned!(api::registry::registry_credential_server::RegistryCredential, "RegistryCredential" => {
    create(api::registry::CreateRequest) -> model::RegistryCredential, "Create";
    get(api::registry::GetRequest) -> model::RegistryCredential, "Get";
    list(api::registry::ListRequest) -> api::registry::ListAnswer, "List";
    update(api::registry::UpdateRequest) -> model::RegistryCredential, "Update";
    remove(api::registry::RemoveRequest) -> api::registry::RemoveAnswer, "Remove";
});

impl Fake {
    /// A streaming answer of this method sends these messages, then ends.
    pub fn stream(&self, method: &str, messages: &[impl Message]) {
        lock(&self.state.streams).insert(
            method.to_owned(),
            messages.iter().map(Message::encode_to_vec).collect(),
        );
    }

    /// This method answers at once and holds its answers open until the caller ends its side.
    pub fn hold_open(&self, method: &str) {
        lock(&self.state.held_open).insert(method.to_owned());
    }

    /// Whether the caller of this method has ended its side.
    pub fn closed(&self, method: &str) -> bool {
        lock(&self.state.closed)
            .iter()
            .any(|closed| closed == method)
    }

    fn held<A, T>(&self, method: &'static str, mut incoming: tonic::Streaming<A>) -> BoxStream<T>
    where
        A: Message + Default + 'static,
        T: Message + Default + Send + 'static,
    {
        let (ended, open) = tokio::sync::mpsc::channel::<Result<T, Status>>(1);
        let state = Arc::clone(&self.state);
        tokio::spawn(async move {
            while let Ok(Some(message)) = incoming.message().await {
                let _ = state.asked(method, &message);
            }
            lock(&state.closed).push(method.to_owned());
            drop(ended);
        });
        Box::pin(
            self.streamed::<T>(method)
                .chain(tokio_stream::wrappers::ReceiverStream::new(open)),
        )
    }

    /// A streaming answer of this method ends with this failure, after what it sends.
    pub fn end_with(&self, method: &str, status: fn() -> Status) {
        lock(&self.state.ends).insert(method.to_owned(), status);
    }

    fn streamed<T: Message + Default + 'static>(&self, method: &str) -> BoxStream<T> {
        let sent: Vec<Result<T, Status>> = lock(&self.state.streams)
            .get(method)
            .map(|messages| {
                messages
                    .iter()
                    .filter_map(|bytes| T::decode(bytes.as_slice()).ok())
                    .map(Ok)
                    .collect()
            })
            .unwrap_or_default();
        let end = lock(&self.state.ends)
            .get(method)
            .map(|status| Err(status()));
        Box::pin(tokio_stream::iter(sent.into_iter().chain(end)))
    }
}

#[async_trait]
impl api::fs::fs_server::Fs for Fake {
    async fn read(
        &self,
        request: Request<api::fs::ReadRequest>,
    ) -> Result<Response<BoxStream<api::fs::Read>>, Status> {
        self.state.asked("Fs.Read", request.get_ref())?;
        Ok(Response::new(self.streamed("Fs.Read")))
    }

    async fn write(
        &self,
        request: Request<tonic::Streaming<api::fs::WriteRequest>>,
    ) -> Result<Response<api::fs::Entry>, Status> {
        let mut incoming = request.into_inner();
        while let Some(message) = incoming.message().await? {
            self.state.asked("Fs.Write", &message)?;
        }
        Ok(Response::new(self.canned("Fs.Write")))
    }

    async fn stat(
        &self,
        request: Request<api::fs::StatRequest>,
    ) -> Result<Response<api::fs::Entry>, Status> {
        self.answered("Fs.Stat", &request)
    }

    async fn list(
        &self,
        request: Request<api::fs::ListRequest>,
    ) -> Result<Response<BoxStream<api::fs::Entry>>, Status> {
        self.state.asked("Fs.List", request.get_ref())?;
        Ok(Response::new(self.streamed("Fs.List")))
    }

    async fn mkdir(
        &self,
        request: Request<api::fs::MkdirRequest>,
    ) -> Result<Response<api::fs::Entry>, Status> {
        self.answered("Fs.Mkdir", &request)
    }

    async fn remove(
        &self,
        request: Request<api::fs::RemoveRequest>,
    ) -> Result<Response<api::fs::RemoveAnswer>, Status> {
        self.answered("Fs.Remove", &request)
    }

    async fn rename(
        &self,
        request: Request<api::fs::RenameRequest>,
    ) -> Result<Response<api::fs::Entry>, Status> {
        self.answered("Fs.Rename", &request)
    }

    async fn realpath(
        &self,
        request: Request<api::fs::RealpathRequest>,
    ) -> Result<Response<api::fs::RealpathAnswer>, Status> {
        self.answered("Fs.Realpath", &request)
    }
}
