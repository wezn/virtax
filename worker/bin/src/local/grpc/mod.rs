//! Serve the native Virtax control protocol to the local operator. The
//! socket and its parent are private. There is no TCP listener for gRPC.
mod files;
mod guest;
mod machines;
mod resources;

use super::{
    Service,
    catalog::{Catalog, name},
    run,
};
use anyhow::{Result, ensure};
use std::{
    fs,
    os::unix::fs::{FileTypeExt, PermissionsExt},
    sync::Arc,
};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Response, Status};
use virtax_control_api::{disk, inside, machine, network, point};
use virtax_machine::proto as model;

#[derive(Clone)]
struct Local(Arc<Service>);
type Answer<T> = Result<Response<T>, Status>;

pub(super) async fn serve(service: Arc<Service>) -> Result<()> {
    let path = service.store.home.join("control.sock");
    // The exclusive worker lock covers the stale socket check.
    if let Ok(meta) = fs::symlink_metadata(&path) {
        ensure!(meta.file_type().is_socket(), "control.sock is not a socket");
        fs::remove_file(&path)?;
    }
    let socket = UnixListener::bind(&path)?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    let local = Local(service);
    tonic::transport::Server::builder()
        .add_service(machine::machine_server::MachineServer::new(local.clone()))
        .add_service(disk::disk_server::DiskServer::new(local.clone()))
        .add_service(network::network_server::NetworkServer::new(local.clone()))
        .add_service(point::point_server::PointServer::new(local.clone()))
        .add_service(virtax_control_api::fs::fs_server::FsServer::new(
            local.clone(),
        ))
        .add_service(inside::inside_server::InsideServer::new(local))
        .serve_with_incoming(UnixListenerStream::new(socket))
        .await?;
    Ok(())
}

fn status(err: anyhow::Error) -> Status {
    let message = format!("{err:#}");
    if message.starts_with("no such resource") {
        Status::not_found(message)
    } else if message.contains("already exists") {
        Status::already_exists(message)
    } else {
        Status::failed_precondition(message)
    }
}
fn reply<T>(result: Result<T>) -> Answer<T> {
    result.map(Response::new).map_err(status)
}
impl Local {
    async fn change<T, F, Fut>(&self, op: F) -> Answer<T>
    where
        T: Send + 'static,
        F: FnOnce(Catalog) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        reply(self.0.mutate(op).await)
    }
}

fn made(at: u64) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp {
        seconds: at as i64,
        nanos: 0,
    })
}
fn matches(id: &str, filter: &Option<model::Matching>) -> bool {
    filter.as_ref().is_none_or(|f| {
        f.name.as_deref().is_none_or(|n| n == id) && f.labels.is_empty() && f.tags.is_empty()
    })
}
fn requested(desc: Option<model::Described>, prefix: &str) -> Result<String> {
    let desc = desc.unwrap_or_default();
    ensure!(
        desc.labels.is_none() && desc.tags.is_none(),
        "labels and tags require the cluster control plane"
    );
    if let Some(id) = desc.name.filter(|s| !s.is_empty()) {
        name(&id)?;
        return Ok(id);
    }
    let num = getrandom::u64().map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(format!("{prefix}-{num:012x}"))
}
fn mib(bytes: u64) -> Result<u64> {
    ensure!(
        bytes.is_multiple_of(super::catalog::MIB),
        "size must be a whole number of MiB"
    );
    Ok(bytes / super::catalog::MIB)
}
