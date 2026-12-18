//! Single-host worker for KVM machines with ordinary files as disk and RAM
//! backing. It uses the same VMM orders and guest RPCs as a cluster worker.
mod api;
mod catalog;
mod grpc;
mod network;
mod points;
mod run;
mod terminal;

use anyhow::{Context, Result, ensure};
use catalog::{Catalog, Machine, name, now, publish, stage, write};
use serde::Deserialize;
use std::{
    fs::{self, File},
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    sync::Arc,
};

#[derive(clap::Args)]
pub struct Flags {
    /// Private directory containing bin, guest and console.
    #[arg(long)]
    home: PathBuf,
    /// Loopback port of the dashboard and local JSON API.
    #[arg(long, default_value_t = 7412)]
    port: u16,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Create {
    pub name: String,
    pub image: Option<String>,
    pub disk: Option<String>,
    pub data: Option<String>,
    pub network: Option<String>,
    pub network_serial: Option<String>,
    pub cpus: Option<u32>,
    pub memory_mib: Option<u64>,
    pub disk_mib: Option<u64>,
    pub command: Option<Vec<String>>,
    pub start: Option<bool>,
    #[serde(default)]
    pub process: catalog::Process,
}

impl Catalog {
    pub fn create(&self, spec: Create) -> Result<Machine> {
        let id = &spec.name;
        let path = self.dir("machines", id)?;
        ensure!(!path.exists(), "machine {id} already exists");
        let (network, host) =
            self.attachment(spec.network.as_deref(), spec.network_serial.as_deref())?;
        let cpus = spec.cpus.unwrap_or(1);
        let memory_mib = spec.memory_mib.unwrap_or(512);
        ensure!((1..=8).contains(&cpus), "select 1–8 vCPUs");
        ensure!(
            (256..=16384).contains(&memory_mib),
            "select 256–16384 MiB of RAM"
        );
        if let Some(data) = &spec.data {
            self.unused(data)?;
            ensure!(
                self.disk(data)?.image.is_none(),
                "the data volume must be a data disk"
            );
        }
        let command = spec.command.unwrap_or_default();
        ensure!(
            command.first().is_none_or(|arg| !arg.is_empty())
                && command.iter().all(|arg| !arg.contains('\0')),
            "invalid command"
        );
        ensure!(
            (0..=2).contains(&spec.process.restart),
            "invalid restart policy"
        );
        ensure!(
            spec.process
                .env
                .iter()
                .all(|(k, v)| !k.is_empty() && !k.contains(['=', '\0']) && !v.contains('\0')),
            "invalid guest environment"
        );
        let (disk, staged_disk) = match (spec.image, spec.disk) {
            (Some(image), None) => {
                let (disk, temp) =
                    self.stage_disk(id, spec.disk_mib.unwrap_or(1024), Some(&image))?;
                (disk, Some(temp))
            }
            (None, Some(existing)) => {
                self.unused(&existing)?;
                ensure!(
                    spec.disk_mib.is_none(),
                    "disk_mib only applies to a new image"
                );
                (self.disk(&existing)?, None)
            }
            _ => anyhow::bail!("supply one image or one existing boot disk"),
        };
        let source = disk
            .image
            .context("the boot volume must have an OCI image")?;
        ensure!(
            !command.is_empty() || !source.command.is_empty(),
            "the image needs a command"
        );
        let m = Machine {
            name: id.clone(),
            disk: disk.name,
            data: spec.data,
            network,
            host,
            cpus,
            memory_mib,
            command,
            created: now(),
            origin: None,
            process: spec.process,
        };
        let t = stage(&self.home.join("machines"))?;
        write(t.path(), &m)?;
        // Converting the image may reveal a missing entrypoint. Do not leave
        // an orphaned boot disk if the new machine fails validation.
        if let Some(temp) = staged_disk {
            publish(temp, &self.dir("disks", &m.disk)?)?;
        }
        publish(t, &path)?;
        Ok(m)
    }
    pub async fn remove(&self, kind: &str, id: &str) -> Result<()> {
        name(id)?;
        let path = self.dir(kind, id)?;
        match kind {
            "machines" => {
                self.machine(id)?;
                let socket = self.socket(id)?;
                ensure!(
                    run::phase(&socket).await? == "stopped",
                    "stop the machine first"
                );
                if crate::vmm::listened(&socket) {
                    crate::vmm::end(&socket, crate::vmm::ENDING).await?;
                }
                // An unlinked socket alone does not prove the VMM is gone.
                // Do not release its disk ownership while it still holds RAM.
                let ram = path.join("ram.raw");
                if ram.try_exists()? {
                    File::open(ram)?
                        .try_lock()
                        .context("machine memory is still in use")?;
                }
            }
            "disks" => {
                self.unused(id)?;
                self.disk(id)?;
            }
            "points" => {
                self.point(id)?;
            }
            "networks" => {
                let net = self.network(id)?;
                ensure!(
                    !self.machines()?.iter().any(|m| m.network == id),
                    "the network still has machines"
                );
                if let Ok(reply) = self
                    .gateway(&net, serde_json::json!({"shutdown":true}))
                    .await
                {
                    ensure!(
                        reply["stopped"] == true,
                        "the network keeper still has VMMs"
                    );
                }
            }
            _ => anyhow::bail!("unknown resource type"),
        }
        fs::remove_dir_all(path)?;
        Ok(())
    }
}

struct Service {
    store: Catalog,
    token: String,
    mutation: tokio::sync::Mutex<()>,
    _lock: File,
}
impl Service {
    // Keep one writer for both frontends. Let a mutation finish even if
    // its caller disconnects during a capture, shutdown or disk transfer.
    async fn mutate<T, F, Fut>(self: &Arc<Self>, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Catalog) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let state = Arc::clone(self);
        tokio::spawn(async move {
            let _guard = state.mutation.lock().await;
            op(state.store.clone()).await
        })
        .await?
    }
}
#[cfg(target_arch = "aarch64")]
const GUEST_KERNEL: &str = "guest/Image";
#[cfg(target_arch = "x86_64")]
const GUEST_KERNEL: &str = "guest/bzImage";

pub async fn serve(flags: Flags) -> Result<()> {
    ensure!(
        !nix::unistd::getuid().is_root(),
        "run the worker as an ordinary user"
    );
    let home = fs::canonicalize(flags.home)?;
    ensure!(
        home.as_os_str().len() + "/networks/".len() + 32 + "/control.sock".len() < 108,
        "choose a shorter path for Unix sockets"
    );
    ensure!(
        home.metadata()?.permissions().mode() & 0o077 == 0,
        "the worker home must be private (mode 0700)"
    );
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(home.join("worker.lock"))?;
    lock.try_lock()
        .context("another local worker is running here")?;
    for item in [
        "bin/virtax-vmm",
        "bin/gateway.py",
        GUEST_KERNEL,
        "guest/initramfs.cpio",
        "console/index.html",
    ] {
        ensure!(
            home.join(item).is_file(),
            "missing {item}, run the local installer"
        );
    }
    for area in [
        "machines", "disks", "points", "networks", "images", "assets",
    ] {
        fs::create_dir_all(home.join(area))?;
    }
    let store = Catalog { home };
    if !store.dir("networks", "lab")?.exists() {
        store.add_network("lab", false, false)?;
    }
    let token_path = store.home.join("token");
    if !token_path.exists() {
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("{e}"))?;
        fs::write(
            &token_path,
            bytes.iter().map(|b| format!("{b:02x}")).collect::<String>(),
        )?;
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600))?;
    }
    let token = fs::read_to_string(token_path)?.trim().to_owned();
    ensure!(
        token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid local API token"
    );
    let listener =
        tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, flags.port)).await?;
    let url = format!("http://{}", listener.local_addr()?);
    fs::write(store.home.join("url"), &url)?;
    let launch = store.home.join("open.html");
    fs::write(
        &launch,
        format!(
            "<!doctype html><meta charset=utf-8><title>Virtax Local</title><meta name=referrer content=no-referrer><meta http-equiv=refresh content=\"0;url={url}/#{token}\"><a href=\"{url}/#{token}\">Open Virtax Local</a>"
        ),
    )?;
    fs::set_permissions(launch, fs::Permissions::from_mode(0o600))?;
    let state = Arc::new(Service {
        store,
        token,
        mutation: tokio::sync::Mutex::new(()),
        _lock: lock,
    });
    tracing::info!(%url,"local worker is ready");
    let http = axum::serve(listener, api::router(state.clone()));
    tokio::select! {
        result = grpc::serve(state) => result?,
        result = std::future::IntoFuture::into_future(http) => result?,
    }
    Ok(())
}
