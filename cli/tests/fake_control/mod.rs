#![allow(dead_code, reason = "each test file uses its own part of the fake")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Output, Stdio};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::AsyncWriteExt;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::BoxStream;
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};
use virtax_cluster_proto::{
    ApiKey, Control, Health, Ingress, Learner, Member, Membership, Overcommit, Person, Placement,
    Worker, learner, overcommit,
};
use virtax_control_api::access::access_server::{Access, AccessServer};
use virtax_control_api::access::{
    CreateKeyAnswer, CreateKeyRequest, MeAnswer, MeRequest, PairAnswer, PairRequest, PairedRequest,
    Session, SignOutAnswer, SignOutRequest, me_answer,
};
use virtax_control_api::cluster::cluster_server::{Cluster, ClusterServer};
use virtax_control_api::cluster::{
    DiskReady, DrainRequest, Event, EventsRequest, LeadershipAnswer, LeadershipRequest,
    MachineCalledOff, MachinePhase, NodeAnswer, NodeRequest, NodesAnswer, NodesRequest,
    PointFailed, PoolAnswer, PoolHandedTo, PoolRequest, PoolVolumeSeen, Raise, RaiseWaitsFor,
    VersionAnswer, VersionRequest, event, machine_called_off, node_answer,
};
use virtax_control_api::disk::disk_server::{Disk, DiskServer};
use virtax_control_api::disk::{
    FromImageRequest, GetRequest, ListAnswer, ListRequest, ReadyRequest, credentials,
};
use virtax_control_api::network::network_server::{Network, NetworkServer};
use virtax_control_api::network::{self as networks};
use virtax_control_api::point::point_server::{Point, PointServer};
use virtax_control_api::registry::registry_credential_server::{
    RegistryCredential, RegistryCredentialServer,
};
use virtax_control_api::registry::{self as registries, create_request, update_request};
use virtax_machine::proto::{self as model, ImageSays, Phase, PointDisk, Shape};

pub const SECOND: i64 = 1_798_761_600;

pub fn moment(seconds: i64) -> prost_types::Timestamp {
    prost_types::Timestamp { seconds, nanos: 0 }
}

static BROKEN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

pub struct Fake {
    pub at: String,
    pub home: PathBuf,
    pub heard: Heard,
}

pub type Heard = Arc<Mutex<Vec<String>>>;

#[derive(Clone)]
struct Answers {
    at: String,
    heard: Heard,
}

impl Answers {
    fn heard(&self, what: String) {
        self.heard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(what);
    }
}

fn control(name: &str, at: &str) -> Control {
    Control {
        name: name.to_owned(),
        at: at.to_owned(),
        ..Default::default()
    }
}

fn member(kind: learner::Kind, membership: Membership, placement: Option<Placement>) -> Member {
    Member {
        node: Some(Learner { kind: Some(kind) }),
        membership: membership.into(),
        placement: placement.map(Into::into),
        health: Health::Alive.into(),
        ..Default::default()
    }
}

fn worker(name: &str) -> learner::Kind {
    learner::Kind::Worker(Worker {
        name: name.to_owned(),
        at: format!("{name}.example"),
    })
}

fn no_such_disk(disk: &str) -> Status {
    virtax_program::failure(
        Code::NotFound,
        "no such disk",
        "virtax.machine.NoSuchDisk",
        &virtax_machine::proto::NoSuchDisk {
            disk: disk.to_owned(),
        },
    )
}

#[tonic::async_trait]
impl Cluster for Answers {
    async fn version(&self, _: Request<VersionRequest>) -> Result<Response<VersionAnswer>, Status> {
        Ok(Response::new(VersionAnswer {
            build: "b-1".to_owned(),
            differing: vec!["w-2".to_owned(), "i-1".to_owned()],
            rules: 1,
            raise: Some(Raise {
                to: 2,
                waits_for: vec![
                    RaiseWaitsFor {
                        node: "w-2".to_owned(),
                        applies: Some(virtax_cluster_proto::Applies { from: 1, to: 1 }),
                    },
                    RaiseWaitsFor {
                        node: "i-1".to_owned(),
                        applies: None,
                    },
                ],
                due: None,
            }),
        }))
    }

    async fn pool(&self, _: Request<PoolRequest>) -> Result<Response<PoolAnswer>, Status> {
        if self.at == "127.42.0.34" {
            return Err(Status::unimplemented("Not yet implemented"));
        }
        let worker = |node: &str, handed: u64, used: u64| PoolHandedTo {
            node: node.to_owned(),
            handed,
            used,
        };
        Ok(Response::new(PoolAnswer {
            volumes: vec![
                PoolVolumeSeen {
                    volume: "vast-0".to_owned(),
                    size: 4 << 40,
                    used: 100 << 30,
                    handed: 128 << 30,
                    by: vec![
                        worker("w-1", 64 << 30, 60 << 30),
                        worker("w-2", 64 << 30, 40 << 30),
                    ],
                },
                PoolVolumeSeen {
                    volume: "vast-1".to_owned(),
                    size: 4 << 40,
                    used: 0,
                    handed: 0,
                    by: Vec::new(),
                },
            ],
            reserve: 256 << 30,
        }))
    }

    async fn leadership(
        &self,
        _: Request<LeadershipRequest>,
    ) -> Result<Response<BoxStream<LeadershipAnswer>>, Status> {
        let leader = LeadershipAnswer {
            leader: Some(control("c-1", &self.at)),
        };
        let leaders =
            tokio_stream::StreamExt::chain(tokio_stream::once(Ok(leader)), tokio_stream::pending());
        Ok(Response::new(Box::pin(leaders)))
    }

    async fn nodes(&self, _: Request<NodesRequest>) -> Result<Response<NodesAnswer>, Status> {
        Ok(Response::new(NodesAnswer {
            controls: vec![control("c-2", "10.0.0.2"), control("c-1", &self.at)],
            members: vec![
                member(
                    worker("w-2"),
                    Membership::Draining,
                    Some(Placement::Excluded),
                ),
                member(
                    learner::Kind::Ingress(Ingress {
                        name: "i-1".to_owned(),
                        at: "i-1.example".to_owned(),
                    }),
                    Membership::Serving,
                    None,
                ),
                member(
                    worker("w-1"),
                    Membership::Serving,
                    Some(Placement::Included),
                ),
            ],
            leader: Some("c-1".to_owned()),
        }))
    }

    async fn node(&self, request: Request<NodeRequest>) -> Result<Response<NodeAnswer>, Status> {
        let name = request.into_inner().node;
        let mut found = member(
            worker(&name),
            Membership::Serving,
            Some(Placement::Included),
        );
        if name == "w-1" {
            found.cpus = Some(8);
            found.memory_total = Some(32 << 30);
            found.memory_in_use = Some(10 << 30);
            found.memory_reclaimable = Some(3 << 30);
            found.memory_given = Some(40 << 30);
            found.pool = Some(64 << 30);
            found.pool_free = Some(48 << 30);
            found.memory_put_away = Some(2 << 30);
            found.put_away_room = Some(30 << 30);
            found.disk = Some(1 << 40);
            found.disk_used = Some(200 << 30);
            found.disk_unpushed = Some(12 << 30);
            found.disk_cached = Some(150 << 30);
            found.held = Some("its own disk has no room for the cluster's changes".to_owned());
            found.overcommit = Some(Overcommit {
                most: Some(overcommit::Most::Times(1.5)),
            });
        }
        if name == "w-4" {
            found.endpoint = Some(virtax_cluster_proto::EndpointSeen {
                r#as: 4_200_001_021,
                endpoint: "192.0.2.21".to_owned(),
                links: vec![
                    virtax_cluster_proto::LinkSeen {
                        link: "ens6f0np0".to_owned(),
                        up: true,
                    },
                    virtax_cluster_proto::LinkSeen {
                        link: "ens6f1np1".to_owned(),
                        up: false,
                    },
                ],
            });
        }
        if name == "w-3" {
            found.overcommit = Some(Overcommit {
                most: Some(overcommit::Most::Disabled(true)),
            });
        }
        Ok(Response::new(NodeAnswer {
            node: Some(node_answer::Node::Member(found)),
        }))
    }

    async fn drain(&self, request: Request<DrainRequest>) -> Result<Response<Member>, Status> {
        let name = request.into_inner().node;
        Ok(Response::new(member(
            worker(&name),
            Membership::Draining,
            Some(Placement::Included),
        )))
    }

    async fn events(
        &self,
        request: Request<EventsRequest>,
    ) -> Result<Response<BoxStream<Event>>, Status> {
        let request = request.into_inner();
        let after = request.after.unwrap_or(0);
        let breaks = self.at == "127.42.0.36" && BROKEN.fetch_add(1, Ordering::SeqCst) == 0;
        let follows = request.follow != Some(false);
        let events = vec![
            Ok(Event {
                at: after + 1,
                time: Some(moment(SECOND)),
                what: Some(event::What::MachinePhase(MachinePhase {
                    machine: "m-1".to_owned(),
                    from: Phase::Stopped.into(),
                    to: Phase::Running.into(),
                })),
            }),
            Ok(Event {
                at: after + 2,
                time: Some(moment(SECOND + 1)),
                what: Some(event::What::DiskReady(DiskReady {
                    disk: "d-1".to_owned(),
                })),
            }),
            Ok(Event {
                at: after + 3,
                time: Some(moment(SECOND + 2)),
                what: Some(event::What::MachineCalledOff(MachineCalledOff {
                    machine: "m-1".to_owned(),
                    doing: machine_called_off::Doing::Hibernation.into(),
                    why: "the pool has no room for its memory".to_owned(),
                })),
            }),
            Ok(Event {
                at: after + 4,
                time: Some(moment(SECOND + 3)),
                what: Some(event::What::PointFailed(PointFailed {
                    point: "p-1".to_owned(),
                    of: "m-1".to_owned(),
                    why: "its machine stopped before all of the point was kept".to_owned(),
                })),
            }),
        ];
        let (send, receive) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            for event in events {
                if send.send(event).await.is_err() {
                    return;
                }
            }
            if breaks {
                let _ = send
                    .send(Err(Status::unavailable("the connection broke")))
                    .await;
                return;
            }
            if follows {
                send.closed().await;
            }
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(receive),
        )))
    }
}

pub fn disk(id: &str) -> model::Disk {
    model::Disk {
        id: id.to_owned(),
        size: 20 << 30,
        ready: true,
        frozen: false,
        says: Some(ImageSays {
            image: "docker.io/library/nginx:1.29".to_owned(),
            command: vec!["nginx".to_owned()],
            args: vec!["-g".to_owned(), "daemon off;".to_owned()],
            env: HashMap::from([("PATH".to_owned(), "/bin".to_owned())]),
            workdir: None,
            user: None,
            ..Default::default()
        }),
        failed: None,
        waiting: None,
        doubtful: None,
        name: "web".to_owned(),
        labels: HashMap::from([("team".to_owned(), "edge".to_owned())]),
        tags: Vec::new(),
        made: Some(moment(SECOND)),
    }
}

#[tonic::async_trait]
impl Disk for Answers {
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<model::Disk>, Status> {
        match request.into_inner().disk.as_str() {
            "d-1" => Ok(Response::new(disk("d-1"))),
            "d-4" => Ok(Response::new(model::Disk {
                ready: false,
                waiting: Some("the pool has no room for its layer".to_owned()),
                says: None,
                ..disk("d-4")
            })),
            other => Err(no_such_disk(other)),
        }
    }

    async fn list(&self, _: Request<ListRequest>) -> Result<Response<ListAnswer>, Status> {
        Ok(Response::new(ListAnswer { disks: Vec::new() }))
    }

    async fn from_image(
        &self,
        request: Request<FromImageRequest>,
    ) -> Result<Response<model::Disk>, Status> {
        let request = request.into_inner();
        let inline = request.credentials.map(|given| {
            let password = match given.password {
                Some(credentials::Password::Text(text)) => format!("text {text:?}"),
                Some(credentials::Password::Secret(secret)) => {
                    format!("secret {}/{}", secret.store, secret.name)
                }
                None => "none".to_owned(),
            };
            format!("{} {password}", given.username)
        });
        self.heard(format!(
            "disk.from_image {} credential={:?} inline={inline:?}",
            request.image, request.credential
        ));
        match request.credential.as_deref() {
            Some("rgc-other") => Err(virtax_program::failure(
                Code::InvalidArgument,
                "the credential is for another registry than the image's",
                "virtax.machine.OtherRegistry",
                &model::OtherRegistry {
                    credential: "rgc-other".to_owned(),
                    registry: "quay.io".to_owned(),
                    image: request.image,
                },
            )),
            _ => Ok(Response::new(disk("d-8"))),
        }
    }

    async fn ready(&self, request: Request<ReadyRequest>) -> Result<Response<model::Disk>, Status> {
        let id = request.into_inner().disk;
        Ok(Response::new(model::Disk {
            ready: false,
            failed: Some("the image does not exist".to_owned()),
            says: None,
            ..disk(&id)
        }))
    }
}

#[tonic::async_trait]
impl Point for Answers {
    async fn get(
        &self,
        request: Request<virtax_control_api::point::GetRequest>,
    ) -> Result<Response<model::Point>, Status> {
        Ok(Response::new(a_point(request.into_inner().point)))
    }

    async fn ready(
        &self,
        request: Request<virtax_control_api::point::ReadyRequest>,
    ) -> Result<Response<model::Point>, Status> {
        Ok(Response::new(a_point(request.into_inner().point)))
    }
}

fn a_point(id: String) -> model::Point {
    let failed = (id == "p-failed")
        .then(|| "its machine stopped before all of the point was kept".to_owned());
    {
        model::Point {
            failed,
            id,
            of: "m-1".to_owned(),
            shape: Some(Shape {
                cpus: 2,
                memory: 1 << 30,
                most: None,
                kind: model::Kind::Oci.into(),
                devices: Vec::new(),
            }),
            disks: vec![PointDisk {
                name: "boot".to_owned(),
                disk: "d-7".to_owned(),
            }],
            ready: false,
            name: String::new(),
            labels: HashMap::new(),
            tags: vec!["nightly".to_owned()],
            made: Some(moment(SECOND)),
            ..Default::default()
        }
    }
}

fn person() -> Person {
    Person {
        id: "p-1".to_owned(),
        email: "ada@example.com".to_owned(),
        name: Some("Ada".to_owned()),
    }
}

#[tonic::async_trait]
impl Access for Answers {
    async fn pair(&self, request: Request<PairRequest>) -> Result<Response<PairAnswer>, Status> {
        let what = request.into_inner().what.unwrap_or_default();
        if !what.starts_with("vx") {
            return Err(Status::invalid_argument("what is asking is not vx"));
        }
        Ok(Response::new(PairAnswer {
            pairing: "pr-1".to_owned(),
            code: "ABCD-1234".to_owned(),
            at: "https://console.example/pair".to_owned(),
        }))
    }

    async fn paired(&self, request: Request<PairedRequest>) -> Result<Response<Session>, Status> {
        if request.metadata().get("authorization").is_some() {
            return Err(Status::invalid_argument("pairing carries no proof"));
        }
        Ok(Response::new(Session {
            token: "session-token".to_owned(),
            person: Some(person()),
            until: Some(moment(SECOND + 30 * 86_400)),
        }))
    }

    async fn me(&self, request: Request<MeRequest>) -> Result<Response<MeAnswer>, Status> {
        let with = match request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
        {
            Some("Bearer session-token") => me_answer::With::Session(true),
            _ => me_answer::With::Key("k-1".to_owned()),
        };
        Ok(Response::new(MeAnswer {
            person: Some(person()),
            with: Some(with),
        }))
    }

    async fn sign_out(
        &self,
        _: Request<SignOutRequest>,
    ) -> Result<Response<SignOutAnswer>, Status> {
        Ok(Response::new(SignOutAnswer {
            signed_out: "p-1".to_owned(),
        }))
    }

    async fn create_key(
        &self,
        request: Request<CreateKeyRequest>,
    ) -> Result<Response<CreateKeyAnswer>, Status> {
        let request = request.into_inner();
        let described = request.described.unwrap_or_default();
        Ok(Response::new(CreateKeyAnswer {
            key: Some(ApiKey {
                id: "k-2".to_owned(),
                of: "p-1".to_owned(),
                made: Some(moment(SECOND)),
                expires: request.expires,
                used: None,
                name: described.name.unwrap_or_default(),
                labels: described
                    .labels
                    .map(|labels| labels.labels)
                    .unwrap_or_default(),
                tags: described.tags.map(|tags| tags.tags).unwrap_or_default(),
            }),
            secret: "vxk_secret".to_owned(),
        }))
    }
}

fn no_such_credential(credential: &str) -> Status {
    virtax_program::failure(
        Code::NotFound,
        "no such registry credential",
        "virtax.machine.NoSuchCredential",
        &model::NoSuchCredential {
            credential: credential.to_owned(),
        },
    )
}

pub fn credential(id: &str, registry: &str) -> model::RegistryCredential {
    model::RegistryCredential {
        id: id.to_owned(),
        registry: registry.to_owned(),
        username: "robot".to_owned(),
        secret: None,
        name: String::new(),
        labels: HashMap::new(),
        tags: Vec::new(),
        made: Some(moment(SECOND)),
    }
}

fn password_heard(text: Option<String>, secret: Option<model::SecretRef>) -> String {
    match (text, secret) {
        (Some(text), _) => format!("text {text:?}"),
        (None, Some(secret)) => format!("secret {}/{}", secret.store, secret.name),
        (None, None) => "none".to_owned(),
    }
}

#[tonic::async_trait]
impl RegistryCredential for Answers {
    async fn create(
        &self,
        request: Request<registries::CreateRequest>,
    ) -> Result<Response<model::RegistryCredential>, Status> {
        let request = request.into_inner();
        let (text, secret) = match request.password {
            Some(create_request::Password::Text(text)) => (Some(text), None),
            Some(create_request::Password::Secret(secret)) => (None, Some(secret)),
            None => (None, None),
        };
        self.heard(format!(
            "registry.create {} {} {}",
            request.registry,
            request.username,
            password_heard(text, secret.clone())
        ));
        let described = request.described.unwrap_or_default();
        Ok(Response::new(model::RegistryCredential {
            username: request.username,
            secret,
            name: described.name.unwrap_or_default(),
            labels: described
                .labels
                .map(|labels| labels.labels)
                .unwrap_or_default(),
            tags: described.tags.map(|tags| tags.tags).unwrap_or_default(),
            ..credential("rgc-1", &request.registry)
        }))
    }

    async fn get(
        &self,
        request: Request<registries::GetRequest>,
    ) -> Result<Response<model::RegistryCredential>, Status> {
        match request.into_inner().credential.as_str() {
            "rgc-1" => Ok(Response::new(model::RegistryCredential {
                secret: Some(model::SecretRef {
                    store: "sto-1".to_owned(),
                    name: "ghcr".to_owned(),
                }),
                name: "builds".to_owned(),
                ..credential("rgc-1", "ghcr.io")
            })),
            other => Err(no_such_credential(other)),
        }
    }

    async fn list(
        &self,
        request: Request<registries::ListRequest>,
    ) -> Result<Response<registries::ListAnswer>, Status> {
        let registry = request.into_inner().registry;
        let credentials = [
            credential("rgc-1", "ghcr.io"),
            credential("rgc-2", "docker.io"),
        ]
        .into_iter()
        .filter(|one| registry.as_ref().is_none_or(|only| &one.registry == only))
        .collect();
        Ok(Response::new(registries::ListAnswer { credentials }))
    }

    async fn update(
        &self,
        request: Request<registries::UpdateRequest>,
    ) -> Result<Response<model::RegistryCredential>, Status> {
        let request = request.into_inner();
        let (text, secret) = match request.password {
            Some(update_request::Password::Text(text)) => (Some(text), None),
            Some(update_request::Password::Secret(secret)) => (None, Some(secret)),
            None => (None, None),
        };
        self.heard(format!(
            "registry.update {} {:?} {}",
            request.credential,
            request.username,
            password_heard(text, secret.clone())
        ));
        Ok(Response::new(model::RegistryCredential {
            username: request.username.unwrap_or_else(|| "robot".to_owned()),
            secret,
            ..credential(&request.credential, "ghcr.io")
        }))
    }

    async fn remove(
        &self,
        request: Request<registries::RemoveRequest>,
    ) -> Result<Response<registries::RemoveAnswer>, Status> {
        Ok(Response::new(registries::RemoveAnswer {
            removed: request.into_inner().credential,
        }))
    }
}

/// A network: n-c is connected to a routed network of an EVPN fabric and its
/// hosts have said what they learned and announced; n-u is connected by a kind
/// of a newer cluster, its oneof member at a field number this build has none
/// for; every other is the cluster's own.
pub fn network(id: &str) -> model::Network {
    let mut network = model::Network {
        id: id.to_owned(),
        name: "office".to_owned(),
        ..Default::default()
    };
    if id == "n-c" {
        network.name = "fabric".to_owned();
        network.range = Some("10.200.0.0/24".to_owned());
        network.extern_ = Some(model::ExternSeen {
            kind: Some(model::extern_seen::Kind::Evpn(model::EvpnSeen {
                vni: 10042,
                import: vec!["65000:10042".to_owned(), "65000:1".to_owned()],
                export: vec!["65000:10042".to_owned()],
                routes: Some(model::Routes {
                    learned: 12,
                    announced: 3,
                }),
                sessions: Some(model::Sessions { up: 3, of: 4 }),
                said: Some(moment(1_800_000_000)),
            })),
        });
    }
    if id == "n-u" {
        use prost::Message;
        network.name = "newer".to_owned();
        network.range = Some("10.201.0.0/24".to_owned());
        // Field 99, length-delimited, holding a message whose field 1 is 1.
        network.extern_ = Some(
            model::ExternSeen::decode(&[0x9a, 0x06, 0x02, 0x08, 0x01][..])
                .expect("an extern of a newer kind"),
        );
    }
    network
}

#[tonic::async_trait]
impl Network for Answers {
    async fn create(
        &self,
        request: Request<networks::CreateRequest>,
    ) -> Result<Response<model::Network>, Status> {
        let request = request.into_inner();
        self.heard(format!(
            "network.create {:?} {:?}",
            request.range, request.extern_
        ));
        let mut made = network("n-new");
        made.range = request.range;
        // As control answers a connected network before any host has said anything of it.
        made.extern_ = request.extern_.map(|connected| model::ExternSeen {
            kind: connected.kind.map(|model::extern_::Kind::Evpn(evpn)| {
                model::extern_seen::Kind::Evpn(model::EvpnSeen {
                    vni: evpn.vni,
                    import: evpn.import,
                    export: evpn.export,
                    routes: Some(model::Routes::default()),
                    sessions: Some(model::Sessions::default()),
                    said: None,
                })
            }),
        });
        Ok(Response::new(made))
    }

    async fn get(
        &self,
        request: Request<networks::GetRequest>,
    ) -> Result<Response<model::Network>, Status> {
        Ok(Response::new(network(&request.into_inner().network)))
    }

    async fn list(
        &self,
        _: Request<networks::ListRequest>,
    ) -> Result<Response<networks::ListAnswer>, Status> {
        Ok(Response::new(networks::ListAnswer {
            networks: vec![network("n-1"), network("n-c"), network("n-u")],
        }))
    }

    async fn update(
        &self,
        request: Request<networks::UpdateRequest>,
    ) -> Result<Response<model::Network>, Status> {
        let request = request.into_inner();
        self.heard(format!(
            "network.update {} {:?}",
            request.network, request.extern_
        ));
        let mut found = network(&request.network);
        let Some(model::ExternChange {
            kind: Some(model::extern_change::Kind::Evpn(change)),
        }) = request.extern_
        else {
            return Ok(Response::new(found));
        };
        let Some(model::ExternSeen {
            kind: Some(model::extern_seen::Kind::Evpn(evpn)),
        }) = found.extern_.as_mut()
        else {
            return Err(virtax_program::failure(
                Code::FailedPrecondition,
                "the network is not connected to anything outside the cluster",
                "virtax.machine.NotConnected",
                &model::NotConnected {
                    network: request.network,
                },
            ));
        };
        if let Some(import) = change.import {
            evpn.import = import.targets;
        }
        if let Some(export) = change.export {
            evpn.export = export.targets;
        }
        Ok(Response::new(found))
    }

    async fn remove(
        &self,
        request: Request<networks::RemoveRequest>,
    ) -> Result<Response<networks::RemoveAnswer>, Status> {
        Ok(Response::new(networks::RemoveAnswer {
            removed: request.into_inner().network,
        }))
    }
}

pub async fn serve(at: &str) -> Fake {
    let address: SocketAddr = format!("{at}:7400").parse().expect("an address");
    let listener = TcpListener::bind(address).await.expect("a free address");
    let heard = Heard::default();
    let answers = Answers {
        at: at.to_owned(),
        heard: heard.clone(),
    };
    tokio::spawn(
        Server::builder()
            .add_service(ClusterServer::new(answers.clone()))
            .add_service(DiskServer::new(answers.clone()))
            .add_service(PointServer::new(answers.clone()))
            .add_service(NetworkServer::new(answers.clone()))
            .add_service(RegistryCredentialServer::new(answers.clone()))
            .add_service(AccessServer::new(answers))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let home = std::env::temp_dir().join(format!("vx-fake-{at}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&home);
    std::fs::create_dir_all(&home).expect("a home");
    Fake {
        at: at.to_owned(),
        home,
        heard,
    }
}

impl Fake {
    pub fn command(&self, words: &[&str]) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_vx"));
        command
            .args(words)
            .env("VIRTAX_API", &self.at)
            .env("VIRTAX_API_KEY", "a-key")
            .env("HOME", &self.home)
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("NO_COLOR")
            .kill_on_drop(true);
        command
    }

    pub fn heard(&self) -> Vec<String> {
        self.heard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub async fn vx_in(&self, words: &[&str], input: &[u8]) -> Output {
        let mut command = self.command(words);
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().expect("vx runs");
        let mut stdin = child.stdin.take().expect("stdin");
        stdin.write_all(input).await.expect("stdin takes the input");
        drop(stdin);
        tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
            .await
            .expect("vx answers in time")
            .expect("vx ends")
    }

    /// Runs vx until it has written `lines` lines, then ends it: for a command that follows for ever.
    pub async fn vx_lines(&self, words: &[&str], lines: usize) -> String {
        use tokio::io::AsyncBufReadExt;
        let mut child = self
            .command(words)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("vx runs");
        let mut out = tokio::io::BufReader::new(child.stdout.take().expect("stdout")).lines();
        let mut seen = String::new();
        let read = async {
            for _ in 0..lines {
                match out.next_line().await {
                    Ok(Some(line)) => {
                        seen.push_str(&line);
                        seen.push('\n');
                    }
                    _ => break,
                }
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(20), read).await;
        let _ = child.kill().await;
        seen
    }

    pub async fn vx(&self, words: &[&str]) -> Output {
        let run = self.command(words).output();
        tokio::time::timeout(Duration::from_secs(20), run)
            .await
            .expect("vx answers in time")
            .expect("vx runs")
    }
}

pub fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("text")
}
