use super::super::catalog::{Catalog, Disk, MIB, Network, Point, list, publish};
use super::{Answer, Local, disk, made, matches, mib, model, network, point, reply, requested};
use anyhow::{Context, Result, ensure};
use std::path::PathBuf;
use tonic::Request;

fn wire_network(net: Network) -> model::Network {
    model::Network {
        range: Some(format!("{}/24", net.ip(0))),
        id: net.name.clone(),
        name: net.name,
        made: made(net.created),
        ..Default::default()
    }
}

#[tonic::async_trait]
impl network::network_server::Network for Local {
    async fn create(&self, req: Request<network::CreateRequest>) -> Answer<model::Network> {
        let q = req.into_inner();
        self.change(move |store| async move {
            ensure!(
                q.range.is_none(),
                "the local worker assigns its own private subnet"
            );
            Ok(wire_network(store.add_network(
                &requested(q.described, "net")?,
                false,
                false,
            )?))
        })
        .await
    }
    async fn get(&self, req: Request<network::GetRequest>) -> Answer<model::Network> {
        reply(
            self.0
                .store
                .network(&req.into_inner().network)
                .map(wire_network),
        )
    }
    async fn list(&self, req: Request<network::ListRequest>) -> Answer<network::ListAnswer> {
        let q = req.into_inner();
        reply(
            list::<Network>(&self.0.store.home.join("networks")).map(|nets| network::ListAnswer {
                networks: nets
                    .into_iter()
                    .filter(|net| matches(&net.name, &q.matching))
                    .map(wire_network)
                    .collect(),
            }),
        )
    }
    async fn remove(&self, req: Request<network::RemoveRequest>) -> Answer<network::RemoveAnswer> {
        let removed = req.into_inner().network;
        self.change(move |store| async move {
            store.remove("networks", &removed).await?;
            Ok(network::RemoveAnswer { removed })
        })
        .await
    }
}
fn disk_wire(d: Disk, frozen: bool) -> model::Disk {
    model::Disk {
        id: d.name.clone(),
        name: d.name,
        size: d.size_mib * MIB,
        made: made(d.created),
        ready: true,
        frozen,
        says: d.image.map(|mut i| {
            let args = i.command.split_off(i.entrypoint.min(i.command.len()));
            model::ImageSays {
                image: i.reference,
                command: i.command,
                args,
                env: i.env.into_iter().collect(),
                workdir: i.workdir,
                user: i.user,
                stop_signal: i.stop_signal,
            }
        }),
        ..Default::default()
    }
}

fn frozen_disks(point: &Point) -> impl Iterator<Item = Disk> + '_ {
    std::iter::once(("boot", &point.disk))
        .chain(point.data.iter().map(|d| ("data", d)))
        .map(|(role, d)| Disk {
            name: format!("point.{}.{role}", point.name),
            created: point.created,
            restore: (role == "boot").then(|| (point.name.clone(), point.serial)),
            ..d.clone()
        })
}

fn resolve(store: &Catalog, id: &str) -> Result<(Disk, PathBuf, bool)> {
    if let Some(key) = id.strip_prefix("point.") {
        let (point, role) = key
            .split_once('.')
            .context("expected point.NAME.boot or point.NAME.data")?;
        let meta = store.point(point)?;
        let disk = frozen_disks(&meta)
            .find(|d| d.name == id)
            .context("no such point disk")?;
        return Ok((
            disk,
            store.dir("points", point)?.join(format!("{role}.ext4")),
            true,
        ));
    }
    Ok((store.disk(id)?, store.volume(id)?, false))
}

#[tonic::async_trait]
impl disk::disk_server::Disk for Local {
    async fn create(&self, req: Request<disk::CreateRequest>) -> Answer<model::Disk> {
        let q = req.into_inner();
        self.change(move |store| async move {
            let name = requested(q.described, "disk")?;
            let size = mib(q.size)?;
            let d =
                tokio::task::spawn_blocking(move || store.add_disk(&name, size, None)).await??;
            Ok(disk_wire(d, false))
        })
        .await
    }
    async fn from_image(&self, req: Request<disk::FromImageRequest>) -> Answer<model::Disk> {
        let q = req.into_inner();
        self.change(move |store| async move {
            ensure!(
                q.credentials.is_none() && q.credential.is_none(),
                "local mode accepts public images only"
            );
            let name = requested(q.described, "boot")?;
            let d =
                tokio::task::spawn_blocking(move || store.add_disk(&name, 1024, Some(&q.image)))
                    .await??;
            Ok(disk_wire(d, false))
        })
        .await
    }
    async fn copy(&self, req: Request<disk::CopyRequest>) -> Answer<model::Disk> {
        let q = req.into_inner();
        self.change(move |store| async move {
            let name = requested(q.described, "copy")?;
            let (source, path, frozen) = resolve(&store, &q.disk)?;
            if !frozen {
                store.unused(&source.name)?;
            }
            tokio::task::spawn_blocking(move || {
                let staged = store.disk_from(&path, &source, &name)?;
                publish(staged, &store.dir("disks", &name)?)?;
                Ok(disk_wire(store.disk(&name)?, false))
            })
            .await?
        })
        .await
    }
    async fn get(&self, req: Request<disk::GetRequest>) -> Answer<model::Disk> {
        reply(
            resolve(&self.0.store, &req.into_inner().disk)
                .map(|(d, _, frozen)| disk_wire(d, frozen)),
        )
    }
    async fn ready(&self, req: Request<disk::ReadyRequest>) -> Answer<model::Disk> {
        reply(
            resolve(&self.0.store, &req.into_inner().disk)
                .map(|(d, _, frozen)| disk_wire(d, frozen)),
        )
    }
    async fn list(&self, req: Request<disk::ListRequest>) -> Answer<disk::ListAnswer> {
        let q = req.into_inner();
        let store = &self.0.store;
        reply((|| {
            let machines = store.machines()?;
            let mut disks = Vec::new();
            if q.frozen != Some(true) {
                for d in list::<Disk>(&store.home.join("disks"))? {
                    let used = machines
                        .iter()
                        .any(|m| m.disk == d.name || m.data.as_ref() == Some(&d.name));
                    if q.unused != Some(used) && matches(&d.name, &q.matching) {
                        disks.push(disk_wire(d, false));
                    }
                }
            }
            if q.frozen != Some(false) && q.unused != Some(true) {
                for p in list::<Point>(&store.home.join("points"))? {
                    disks.extend(
                        frozen_disks(&p)
                            .filter(|d| matches(&d.name, &q.matching))
                            .map(|d| disk_wire(d, true)),
                    );
                }
            }
            Ok(disk::ListAnswer { disks })
        })())
    }
    async fn remove(&self, req: Request<disk::RemoveRequest>) -> Answer<disk::RemoveAnswer> {
        let removed = req.into_inner().disk;
        self.change(move |store| async move {
            store.remove("disks", &removed).await?;
            Ok(disk::RemoveAnswer { removed })
        })
        .await
    }
}

pub(super) fn point_wire(p: Point) -> model::Point {
    let disks = frozen_disks(&p)
        .map(|d| model::PointDisk {
            name: if d.restore.is_some() {
                "boot".into()
            } else {
                "data".into()
            },
            disk: d.name,
        })
        .collect();
    model::Point {
        shape: Some(super::machines::shape(&p.machine, None, false)),
        inside: Some(super::machines::inside(&p.machine, &p.disk)),
        id: p.name.clone(),
        name: p.name,
        of: p.machine.name,
        made: made(p.created),
        ready: true,
        disks,
        ..Default::default()
    }
}

#[tonic::async_trait]
impl point::point_server::Point for Local {
    async fn list(&self, req: Request<point::ListRequest>) -> Answer<point::ListAnswer> {
        let q = req.into_inner();
        reply(
            list::<Point>(&self.0.store.home.join("points")).map(|items| point::ListAnswer {
                points: items
                    .into_iter()
                    .filter(|p| {
                        q.of.as_ref().is_none_or(|id| id == &p.machine.name)
                            && matches(&p.name, &q.matching)
                    })
                    .map(point_wire)
                    .collect(),
            }),
        )
    }
    async fn get(&self, req: Request<point::GetRequest>) -> Answer<model::Point> {
        reply(self.0.store.point(&req.into_inner().point).map(point_wire))
    }
    async fn ready(&self, req: Request<point::ReadyRequest>) -> Answer<model::Point> {
        reply(self.0.store.point(&req.into_inner().point).map(point_wire))
    }
    async fn remove(&self, req: Request<point::RemoveRequest>) -> Answer<point::RemoveAnswer> {
        let removed = req.into_inner().point;
        self.change(move |store| async move {
            store.remove("points", &removed).await?;
            Ok(point::RemoveAnswer { removed })
        })
        .await
    }
}
