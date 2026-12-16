use super::super::{
    Create,
    catalog::{Catalog, Disk, MIB, Machine, Process},
};
use super::{
    Answer, Local, machine as api, made, matches, mib, model, reply, requested,
    resources::point_wire, run,
};
use anyhow::{Context, Result, bail, ensure};
use model::{Phase, device::Kind};
use tonic::Request;
use virtax_cluster_proto::{Placed, Wanted};

const NODE: &str = "local";

pub(super) fn shape(m: &Machine, address: Option<String>, internet: bool) -> model::Shape {
    let mut devices = Vec::new();
    for (name, disk, path) in std::iter::once(("boot", &m.disk, None))
        .chain(m.data.iter().map(|id| ("data", id, Some("/data".into()))))
    {
        devices.push(model::Device {
            kind: Some(Kind::Block(model::BlockDevice {
                name: name.into(),
                disk: disk.clone(),
                mount_at: path,
            })),
        });
    }
    devices.push(model::Device {
        kind: Some(Kind::Net(model::NetDevice {
            name: "eth0".into(),
            network: m.network.clone(),
            address,
            egress: Some(model::Egress {
                egress: Some(model::egress::Egress::Everything(internet)),
            }),
            ..Default::default()
        })),
    });
    model::Shape {
        cpus: m.cpus,
        memory: m.memory_mib * MIB,
        devices,
        kind: model::Kind::Oci.into(),
        most: Some(model::Most {
            cpus: m.cpus,
            memory: m.memory_mib * MIB,
        }),
    }
}
pub(super) fn inside(m: &Machine, disk: &Disk) -> model::Inside {
    let img = disk.image.as_ref();
    let process = &m.process;
    let run = model::Run {
        command: if m.command.is_empty() {
            img.map(|i| i.command.clone()).unwrap_or_default()
        } else {
            m.command.clone()
        },
        workdir: process
            .workdir
            .clone()
            .or_else(|| img.and_then(|i| i.workdir.clone())),
        user: process
            .user
            .clone()
            .or_else(|| img.and_then(|i| i.user.clone())),
        stop_signal: process
            .stop_signal
            .clone()
            .or_else(|| img.and_then(|i| i.stop_signal.clone())),
        when_it_ends: Some(process.restart),
        ..Default::default()
    };
    let env = process
        .env
        .iter()
        .map(|(k, v)| {
            (
                k.clone(),
                model::EnvValue {
                    env_value: Some(model::env_value::EnvValue::Value(v.clone())),
                },
            )
        })
        .collect();
    model::Inside {
        run: Some(run),
        environment: Some(model::Environment {
            env,
            ..Default::default()
        }),
        ..Default::default()
    }
}
async fn placed(store: &Catalog, m: &Machine) -> Result<Placed> {
    let phase = match run::phase(&store.socket(&m.name)?).await? {
        "running" => Phase::Running,
        "paused" => Phase::Paused,
        "hibernated" => Phase::Hibernated,
        "stopped" => Phase::Stopped,
        _ => bail!("machine is starting"),
    };
    let network = store.network(&m.network)?;
    Ok(Placed {
        id: m.name.clone(),
        name: m.name.clone(),
        made: made(m.created),
        shape: Some(shape(m, Some(network.ip(m.host)), network.internet)),
        inside: Some(inside(m, &store.disk(&m.disk)?)),
        on: Some(NODE.into()),
        phase: phase.into(),
        wanted: phase.into(),
        from: m.origin.clone(),
        ..Default::default()
    })
}
fn create(store: &Catalog, name: String, q: api::CreateRequest) -> Result<Machine> {
    ensure!(
        q.on.as_deref().is_none_or(|n| n == NODE),
        "the local worker is named local"
    );
    let mut data = None;
    let mut network = None;
    for d in q.devices {
        match d.kind {
            Some(Kind::Block(b))
                if data.is_none() && b.name == "data" && b.mount_at.as_deref() == Some("/data") =>
            {
                data = Some(b.disk)
            }
            Some(Kind::Net(n))
                if network.is_none()
                    && n.name == "eth0"
                    && n.address.is_none()
                    && n.egress.as_ref().is_none_or(|e| {
                        !matches!(e.egress, Some(model::egress::Egress::Rules(_)))
                    })
                    && n.names.is_empty() =>
            {
                if matches!(
                    n.egress.and_then(|e| e.egress),
                    Some(model::egress::Egress::Everything(false))
                ) {
                    ensure!(
                        !store.network(&n.network)?.internet,
                        "choose a private network for a guest without egress"
                    );
                }
                network = Some(n.network)
            }
            _ => bail!(
                "local devices are eth0 with automatic addressing and one data disk mounted at /data"
            ),
        }
    }
    match q
        .start
        .and_then(|s| s.from)
        .context("boot source required")?
    {
        model::start::From::Oci(oci) => {
            let size = oci.size.context("machine size required")?;
            if let Some(most) = size.most {
                ensure!(
                    most.cpus.unwrap_or(size.cpus) == size.cpus
                        && most.memory.unwrap_or(size.memory) == size.memory,
                    "local ARM64 machines use a fixed shape"
                );
            }
            let inside = oci.inside.unwrap_or_default();
            ensure!(
                inside.services.is_empty(),
                "guest services require a cluster"
            );
            let env = inside.environment.unwrap_or_default();
            ensure!(
                env.env_from.is_empty() && env.files.is_empty(),
                "local mode does not provide cluster secrets"
            );
            let run = inside.run.unwrap_or_default();
            let mut process = Process {
                user: run.user,
                workdir: run.workdir,
                stop_signal: run.stop_signal,
                restart: run.when_it_ends.unwrap_or_default(),
                ..Default::default()
            };
            for (k, v) in env.env {
                let Some(model::env_value::EnvValue::Value(value)) = v.env_value else {
                    bail!("local mode does not provide cluster secrets");
                };
                process.env.insert(k, value);
            }
            let mut command = run.command;
            if command.is_empty() && !run.args.is_empty() {
                let image = store
                    .disk(&oci.disk)?
                    .image
                    .context("expected an OCI disk")?;
                command.extend(image.command.into_iter().take(image.entrypoint));
            }
            command.extend(run.args);
            store.create(Create {
                name,
                disk: Some(oci.disk),
                cpus: Some(size.cpus),
                memory_mib: Some(mib(size.memory)?),
                network,
                data,
                command: Some(command),
                process,
                ..Default::default()
            })
        }
        model::start::From::Point(p) => {
            ensure!(data.is_none(), "a point already includes its data disk");
            store.clone_point(&p.point, &name, network, None, Some(p.disk))?;
            store.machine(&name)
        }
        model::start::From::Efi(_) => {
            bail!("local ARM64 machines boot OCI images with a direct kernel")
        }
    }
}

impl Local {
    async fn transition(
        &self,
        id: String,
        want: Phase,
        force: bool,
        grace: Option<u64>,
    ) -> Answer<Wanted> {
        self.change(move |store| async move {
            let _ = store.machine(&id)?;
            let phase = run::phase(&store.socket(&id)?).await?;
            match (want, phase) {
                (Phase::Running, "stopped") => store.start(&id).await?,
                (Phase::Running, "paused") => store.resume(&id).await?,
                (Phase::Paused, "running") => store.pause(&id).await?,
                (Phase::Stopped, _) => store.shutdown(&id, force, grace.unwrap_or(3)).await?,
                (Phase::Running, "running") | (Phase::Paused, "paused") => (),
                _ => bail!("cannot perform the requested transition from {phase}"),
            }
            Ok(Wanted {
                machine: id,
                wanted: want.into(),
                gently: grace,
            })
        })
        .await
    }
}

#[tonic::async_trait]
impl api::machine_server::Machine for Local {
    async fn console(
        &self,
        req: Request<tonic::Streaming<api::ConsoleRequest>>,
    ) -> Answer<tonic::codegen::BoxStream<api::Chunk>> {
        use api::console_request::Request as Part;
        use tokio_stream::StreamExt;
        let mut stream = req.into_inner();
        let Some(Part::Machine(id)) = stream.message().await?.and_then(|m| m.request) else {
            return Err(tonic::Status::invalid_argument("missing machine"));
        };
        let socket = self.0.store.socket(&id).map_err(super::status)?;
        let requests = stream.map_while(|q| match q.ok()?.request? {
            Part::Typed(c) => Some(virtax_vmm::ConsoleRequest {
                typed: Some(virtax_vmm::Characters { bytes: c.bytes }),
            }),
            _ => None,
        });
        let replies = crate::vmm::orders(&socket)
            .console(requests)
            .await?
            .into_inner();
        Ok(tonic::Response::new(Box::pin(
            replies.map(|p| Ok(api::Chunk { bytes: p?.bytes })),
        )))
    }
    async fn create(&self, req: Request<api::CreateRequest>) -> Answer<Placed> {
        let mut q = req.into_inner();
        self.change(move |store| async move {
            let name = requested(q.described.take(), "vm")?;
            let clone = store.clone();
            let m = tokio::task::spawn_blocking(move || create(&clone, name, q)).await??;
            store.start(&m.name).await?;
            placed(&store, &m).await
        })
        .await
    }
    async fn list(&self, req: Request<api::ListRequest>) -> Answer<api::ListAnswer> {
        let q = req.into_inner();
        let store = &self.0.store;
        reply(
            async {
                let mut machines = Vec::new();
                for m in store.machines()? {
                    if !matches(&m.name, &q.matching)
                        || q.on.as_deref().is_some_and(|n| n != NODE)
                        || q.network.as_ref().is_some_and(|n| n != &m.network)
                        || q.disk
                            .as_ref()
                            .is_some_and(|d| d != &m.disk && Some(d) != m.data.as_ref())
                        || q.kind.is_some_and(|k| k != model::Kind::Oci as i32)
                    {
                        continue;
                    }
                    let value = placed(store, &m).await?;
                    if q.phase.is_none_or(|p| p == value.phase) {
                        machines.push(value);
                    }
                }
                Ok(api::ListAnswer { machines })
            }
            .await,
        )
    }
    async fn get(&self, req: Request<api::GetRequest>) -> Answer<Placed> {
        let store = &self.0.store;
        reply(async { placed(store, &store.machine(&req.into_inner().machine)?).await }.await)
    }
    async fn capture(&self, req: Request<api::CaptureRequest>) -> Answer<model::Point> {
        let q = req.into_inner();
        self.change(move |store| async move {
            let id = requested(q.described, "snapshot")?;
            store.capture(&q.machine, &id).await?;
            Ok(point_wire(store.point(&id)?))
        })
        .await
    }
    async fn remove(&self, req: Request<api::RemoveRequest>) -> Answer<api::RemoveAnswer> {
        let removed = req.into_inner().machine;
        self.change(move |store| async move {
            let m = store.machine(&removed)?;
            store.remove("machines", &removed).await?;
            Ok(api::RemoveAnswer {
                removed,
                left: std::iter::once(m.disk).chain(m.data).collect(),
            })
        })
        .await
    }
    async fn start(&self, req: Request<api::StartRequest>) -> Answer<Wanted> {
        self.transition(req.into_inner().machine, Phase::Running, false, None)
            .await
    }
    async fn stop(&self, req: Request<api::StopRequest>) -> Answer<Wanted> {
        let q = req.into_inner();
        self.transition(q.machine, Phase::Stopped, q.force.unwrap_or(false), q.grace)
            .await
    }
    async fn pause(&self, req: Request<api::PauseRequest>) -> Answer<Wanted> {
        self.transition(req.into_inner().machine, Phase::Paused, false, None)
            .await
    }
    async fn resume(&self, req: Request<api::ResumeRequest>) -> Answer<Wanted> {
        self.transition(req.into_inner().machine, Phase::Running, false, None)
            .await
    }
}
