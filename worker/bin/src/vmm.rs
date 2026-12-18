use std::future::Future;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use anyhow::{Context, bail};
use tonic::transport::Channel;
use virtax_program::telemetry::grpc::{GrpcClientService, measured_channel, orders_trace_mode};
use virtax_program::telemetry::{BatchKind, VmmBatch, VmmForwarder};
use virtax_vmm::vmm_client::VmmClient;

const STARTING: Duration = Duration::from_secs(20);
/// How long a vmm is given to exit once it is told to, before it is killed.
pub const ENDING: Duration = Duration::from_secs(10);
const _: () = assert!(
    virtax_vmm::STOPS_WITHIN.as_secs() < ENDING.as_secs(),
    "a vmm must end by itself before the worker kills it"
);
/// How long a vmm whose machine is stopped is given to exit: it has nothing
/// left to do, and exits at once.
pub const STOPPED: Duration = Duration::from_secs(1);
const DEVICE_NAME: usize = 15;

pub type Orders = VmmClient<GrpcClientService<Channel>>;

pub fn orders(socket: &Path) -> Orders {
    VmmClient::new(measured_channel(
        virtax_program::unix_channel(socket),
        virtax_vmm::proto::METHODS,
        orders_trace_mode,
    ))
}

pub fn spawn_telemetry_pump(
    mut orders: Orders,
    forwarder: VmmForwarder,
    socket: PathBuf,
    attached: Arc<Mutex<BTreeSet<PathBuf>>>,
) {
    {
        let mut guard = attached
            .lock()
            .expect("the attached vmm telemetry sockets are not poisoned");
        if !guard.insert(socket.clone()) {
            return;
        }
    }
    tokio::spawn(async move {
        let request = virtax_vmm::TelemetryRequest {
            traces: forwarder.traces(),
            logs: forwarder.logs(),
        };
        match orders.telemetry(request).await {
            Ok(response) => {
                let mut stream = response.into_inner();
                loop {
                    match stream.message().await {
                        Ok(Some(batch)) => {
                            let kind = match virtax_vmm::telemetry_batch::Kind::try_from(batch.kind)
                            {
                                Ok(virtax_vmm::telemetry_batch::Kind::Traces) => BatchKind::Traces,
                                Ok(virtax_vmm::telemetry_batch::Kind::Logs) => BatchKind::Logs,
                                Ok(virtax_vmm::telemetry_batch::Kind::Unspecified) | Err(_) => {
                                    continue;
                                }
                            };
                            forwarder.submit(VmmBatch {
                                kind,
                                bytes: batch.bytes,
                            });
                        }
                        Ok(None) => break,
                        Err(status) => {
                            tracing::debug!(
                                socket = %socket.display(),
                                %status,
                                "vmm telemetry stream ended"
                            );
                            break;
                        }
                    }
                }
            }
            Err(status) => {
                tracing::debug!(
                    socket = %socket.display(),
                    %status,
                    "vmm telemetry stream failed to open"
                );
            }
        }
        attached
            .lock()
            .expect("the attached vmm telemetry sockets are not poisoned")
            .remove(&socket);
    });
}

pub trait Processes: Send + Sync + 'static {
    fn spawn(&self, socket: &Path) -> anyhow::Result<()>;

    /// Ends the vmm listening on `socket`, which is killed when it has not
    /// exited `within` that time.
    fn end(
        &self,
        socket: &Path,
        within: Duration,
    ) -> impl Future<Output = anyhow::Result<()>> + Send;

    fn make_tap(&self, tap: &str) -> anyhow::Result<()>;

    fn remove_tap(&self, tap: &str);

    /// Whether the tap `tap` is on this host: what tells a worker without
    /// packet programs of its own that a net is here.
    fn has_tap(&self, tap: &str) -> bool {
        Path::new("/sys/class/net").join(tap).exists()
    }

    /// Where the vmms keep the assets they made, gained or were given.
    fn assets(&self) -> PathBuf {
        PathBuf::from(virtax_vmm::assets::CACHE)
    }
}

pub struct Program {
    pub program: PathBuf,
    pub blocks: PathBuf,
    pub assets: Option<PathBuf>,
}

impl Processes for Program {
    fn assets(&self) -> PathBuf {
        self.assets
            .clone()
            .unwrap_or_else(|| PathBuf::from(virtax_vmm::assets::CACHE))
    }

    fn spawn(&self, socket: &Path) -> anyhow::Result<()> {
        let log = std::fs::File::create(socket.with_extension("log"))?;
        let mut command = tokio::process::Command::new(&self.program);
        command
            .arg("--orders")
            .arg(socket)
            .arg("--storage")
            .arg(&self.blocks)
            .args(
                self.assets
                    .iter()
                    .flat_map(|assets| [std::ffi::OsStr::new("--assets"), assets.as_os_str()]),
            )
            .env(
                "VIRTAX_LOG",
                std::env::var("VIRTAX_LOG").unwrap_or_else(|_| "info".into()),
            )
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        // SAFETY: setsid is async-signal-safe and touches nothing of the parent's memory.
        unsafe {
            command.as_std_mut().pre_exec(|| {
                nix::unistd::setsid()?;
                Ok(())
            });
        }
        let mut child = command
            .spawn()
            .with_context(|| format!("{} does not start", self.program.display()))?;
        tokio::spawn(async move {
            let ended = child.wait().await;
            tracing::info!(?ended, "a vmm ended");
        });
        Ok(())
    }

    async fn end(&self, socket: &Path, within: Duration) -> anyhow::Result<()> {
        end(socket, within).await
    }

    fn make_tap(&self, tap: &str) -> anyhow::Result<()> {
        make_tap(tap)
    }

    fn remove_tap(&self, tap: &str) {
        remove_tap(tap);
    }
}

/// Whether something listens on a vmm's socket: false only when the socket is
/// not there or its connection is refused, as when the process it belonged
/// to is gone. A vmm that is slow, busy or answers with an error listens.
pub fn listened(socket: &Path) -> bool {
    match std::os::unix::net::UnixStream::connect(socket) {
        Ok(_) => true,
        Err(error) => !matches!(
            error.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
        ),
    }
}

pub async fn connect(socket: &Path) -> anyhow::Result<Orders> {
    let started = Instant::now();
    while !socket.exists() {
        if started.elapsed() > STARTING {
            bail!("the vmm never listened on {}", socket.display());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(orders(socket))
}

fn peer(socket: &Path) -> anyhow::Result<nix::unistd::Pid> {
    let stream = std::os::unix::net::UnixStream::connect(socket)
        .with_context(|| format!("nothing listens on {}", socket.display()))?;
    let credentials =
        nix::sys::socket::getsockopt(&stream, nix::sys::socket::sockopt::PeerCredentials)?;
    Ok(nix::unistd::Pid::from_raw(credentials.pid()))
}

pub(crate) async fn end(socket: &Path, within: Duration) -> anyhow::Result<()> {
    let pid = match peer(socket) {
        Ok(pid) => pid,
        Err(error) => {
            tracing::warn!("{error:#}");
            let _ = std::fs::remove_file(socket);
            return Ok(());
        }
    };
    nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM)?;
    let started = Instant::now();
    while nix::sys::signal::kill(pid, None).is_ok() && started.elapsed() < within {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if nix::sys::signal::kill(pid, None).is_ok() {
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL)?;
    }
    let _ = std::fs::remove_file(socket);
    tracing::info!(%pid, socket = %socket.display(), "a vmm is ended");
    Ok(())
}

fn ip(arguments: &[&str]) -> anyhow::Result<()> {
    let status = std::process::Command::new("ip")
        .args(arguments)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .context("ip does not run")?;
    match status.success() {
        true => Ok(()),
        false => bail!("ip {} failed: {status}", arguments.join(" ")),
    }
}

pub fn tap_name(prefix: &str, machine: &str, net: &str) -> String {
    let hash = format!("{machine}/{net}")
        .bytes()
        .fold(0x811c_9dc5_u32, |hash, byte| {
            (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
        });
    let mut name = format!("{prefix}{hash:08x}");
    name.truncate(DEVICE_NAME);
    name
}

fn make_tap(name: &str) -> anyhow::Result<()> {
    let _ = ip(&["link", "del", name]);
    ip(&[
        "tuntap",
        "add",
        "dev",
        name,
        "mode",
        "tap",
        "multi_queue",
        "vnet_hdr",
    ])?;
    ip(&["link", "set", name, "up"])
}

fn remove_tap(name: &str) {
    if let Err(error) = ip(&["link", "del", name]) {
        tracing::debug!("{error:#}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tap_is_named_the_same_for_the_same_net_of_the_same_machine() {
        let one = tap_name("vx", "m1", "eth0");
        assert_eq!(one, tap_name("vx", "m1", "eth0"));
        assert_ne!(one, tap_name("vx", "m2", "eth0"));
        assert_eq!(one.len(), 10);
        assert_eq!(tap_name("virtax-x", "m1", "eth0").len(), 15);
    }
}
