use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use tokio_util::sync::CancellationToken;
use virtax_cluster::configuration::{HostService, Variable};

use super::guest::{Fetch, Says};
use super::said;

const FILES: &str = "files";
const CONFIG: &str = "config.json";
const LOG: &str = "log";
pub const WORKER_SOCKET: &str = "worker.sock";
const PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
const WATCH: Duration = Duration::from_secs(1);
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);
const STEADY: Duration = Duration::from_secs(60);

/// The user a host service runs as, and making it own its directory.
pub trait Users: Send + Sync + 'static {
    /// The user and group of `service`, made when they are not there yet;
    /// `None` runs it as the worker's own user.
    fn user(&self, service: &str) -> anyhow::Result<Option<(u32, u32)>>;
}

/// A system user of each service's own, `virtax-<service>`.
pub struct System;

impl System {
    fn name(service: &str) -> String {
        let mut name: String = format!("virtax-{service}")
            .chars()
            .map(|character| match character {
                'a'..='z' | '0'..='9' | '-' | '_' => character,
                'A'..='Z' => character.to_ascii_lowercase(),
                _ => '-',
            })
            .collect();
        name.truncate(32);
        name
    }

    fn id(flag: &str, user: &str) -> anyhow::Result<u32> {
        let said = Command::new("id").args([flag, user]).output()?;
        if !said.status.success() {
            bail!("{user} has no id");
        }
        Ok(String::from_utf8(said.stdout)?.trim().parse()?)
    }
}

impl Users for System {
    fn user(&self, service: &str) -> anyhow::Result<Option<(u32, u32)>> {
        let user = Self::name(service);
        if Self::id("-u", &user).is_err() {
            let made = Command::new("useradd")
                .args([
                    "--system",
                    "--no-create-home",
                    "--user-group",
                    "--shell",
                    "/usr/sbin/nologin",
                    &user,
                ])
                .status()?;
            if !made.success() {
                bail!("the user {user} could not be made");
            }
            tracing::info!(service, user, "made the host service's user");
        }
        Ok(Some((Self::id("-u", &user)?, Self::id("-g", &user)?)))
    }
}

/// Runs every host service as the worker's own user: for tests.
#[cfg(test)]
pub struct Unchanged;

#[cfg(test)]
impl Users for Unchanged {
    fn user(&self, _: &str) -> anyhow::Result<Option<(u32, u32)>> {
        Ok(None)
    }
}

pub type SecretOf = Arc<dyn Fn(&str, &str) -> Option<Vec<u8>> + Send + Sync>;

/// Keeps every host service of the configuration running on this worker.
pub struct Hosts {
    pub root: PathBuf,
    pub pids: PathBuf,
    pub fetch: Arc<dyn Fetch>,
    pub users: Arc<dyn Users>,
    pub secret: SecretOf,
    pub answering: Option<super::hosted::Answering>,
}

struct Place {
    directory: PathBuf,
    pid: PathBuf,
}

impl Place {
    fn files(&self) -> PathBuf {
        self.directory.join(FILES)
    }
}

enum Process {
    Child(Child),
    Found(u32),
}

impl Process {
    fn pid(&self) -> u32 {
        match self {
            Self::Child(child) => child.id(),
            Self::Found(pid) => *pid,
        }
    }

    fn ended(&mut self) -> Option<String> {
        match self {
            Self::Child(child) => match child.try_wait() {
                Ok(Some(status)) => Some(status.to_string()),
                Ok(None) => None,
                Err(error) => Some(error.to_string()),
            },
            Self::Found(pid) => started_at(*pid).is_none().then(|| "it is gone".to_owned()),
        }
    }
}

/// When the process `pid` started, in the kernel's ticks since boot; none when
/// there is no such process.
pub(crate) fn started_at(pid: u32) -> Option<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let after_name = stat.rsplit_once(')')?.1;
    after_name.split_whitespace().nth(19)?.parse().ok()
}

impl Hosts {
    pub fn keep(self: Arc<Self>, configured: &[HostService], stop: &CancellationToken) {
        for service in configured {
            let (hosts, service, stop) = (Arc::clone(&self), service.clone(), stop.clone());
            tokio::spawn(async move { hosts.run(service, stop).await });
        }
    }

    fn place(&self, service: &HostService) -> Place {
        let name = service.name.as_str();
        Place {
            directory: self.root.join(name),
            pid: self.pids.join(name),
        }
    }

    async fn run(self: Arc<Self>, service: HostService, stop: CancellationToken) {
        let name = service.name.to_string();
        let place = self.place(&service);
        let mut pause = FIRST_PAUSE;
        if let Some(answering) = &self.answering {
            match fs::create_dir_all(&place.directory) {
                Ok(()) => {
                    tokio::spawn(super::hosted::serve(
                        answering.clone(),
                        place.directory.join(WORKER_SOCKET),
                        stop.clone(),
                    ));
                }
                Err(error) => said::host_service_waits(
                    &name,
                    &format!("its directory cannot be made: {error}"),
                ),
            }
        }
        loop {
            let prepared = {
                let (hosts, service) = (Arc::clone(&self), service.clone());
                tokio::task::spawn_blocking(move || hosts.prepare(&service)).await
            };
            let process = match prepared {
                Ok(Ok(process)) => {
                    said::host_service_goes_on(&name);
                    Some(process)
                }
                Ok(Err(why)) => {
                    said::host_service_waits(&name, &format!("{why:#}"));
                    None
                }
                Err(error) => {
                    tracing::error!(service = name, "{error}");
                    None
                }
            };
            if let Some(mut process) = process {
                let since = std::time::Instant::now();
                let ended = loop {
                    if let Some(ended) = process.ended() {
                        break ended;
                    }
                    tokio::select! {
                        () = stop.cancelled() => return,
                        () = tokio::time::sleep(WATCH) => {}
                    }
                };
                let _ = fs::remove_file(&place.pid);
                tracing::warn!(
                    service = name,
                    pid = process.pid(),
                    ended,
                    "a host service ended; it is started again"
                );
                if since.elapsed() >= STEADY {
                    pause = FIRST_PAUSE;
                }
            }
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(LONGEST_PAUSE);
        }
    }

    /// The files, the user, the config and the variables of `service`, and
    /// then its process: the one that still runs from before, or a new one.
    fn prepare(&self, service: &HostService) -> anyhow::Result<Process> {
        let name = service.name.as_str();
        let place = self.place(service);
        fs::create_dir_all(&place.directory)?;
        fs::set_permissions(&place.directory, fs::Permissions::from_mode(0o700))?;
        fs::create_dir_all(&self.pids)?;
        if let Some(pid) = found(&place.pid) {
            tracing::info!(service = name, pid, "found the host service running");
            return Ok(Process::Found(pid));
        }
        on_this_worker(service)?;
        let says = keep_files(&place, service, &*self.fetch)?;
        let user = self.users.user(name)?;
        let variables = variables(service, &*self.secret)?;
        let config = place.directory.join(CONFIG);
        let text = service
            .config
            .as_ref()
            .map_or_else(|| "null".to_owned(), ToString::to_string);
        fs::write(&config, text)?;
        fs::set_permissions(&config, fs::Permissions::from_mode(0o600))?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(place.directory.join(LOG))?;
        if let Some((uid, gid)) = user {
            own(&place.directory, uid, gid)?;
        }
        let argv = argv(service, &says);
        let (program, args) = argv
            .split_first()
            .context("neither the configuration nor the image says what to run")?;
        let files = place.files();
        let path = inside(&files, program);
        if user.is_some() {
            may_listen_on_low_ports(&files, &path)?;
        }
        let mut command = Command::new(&path);
        command
            .args(args)
            .arg(format!("--listen={}", service.at))
            .arg(format!("--config={}", config.display()))
            .arg(format!(
                "--worker={}",
                place.directory.join(WORKER_SOCKET).display()
            ))
            .current_dir(&files)
            .env_clear()
            .env("PATH", PATH)
            .envs(variables)
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .process_group(0);
        if let Some((uid, gid)) = user {
            command.uid(uid).gid(gid);
        }
        let child = command
            .spawn()
            .with_context(|| format!("{program} could not be started"))?;
        let pid = child.id();
        let started = started_at(pid).context("the host service ended at once")?;
        fs::write(&place.pid, format!("{pid} {started}"))?;
        tracing::info!(service = name, pid, at = %service.at, "a host service runs");
        Ok(Process::Child(child))
    }
}

const CAP_NET_BIND_SERVICE: u32 = 10;
const VFS_CAP_REVISION_2: u32 = 0x0200_0000;
const VFS_CAP_FLAGS_EFFECTIVE: u32 = 0x0000_0001;

/// The file capability that lets a program listen on a port below 1024, and
/// gives it nothing else: `CAP_NET_BIND_SERVICE`, permitted and effective.
fn low_ports() -> Vec<u8> {
    [
        VFS_CAP_REVISION_2 | VFS_CAP_FLAGS_EFFECTIVE,
        1 << CAP_NET_BIND_SERVICE,
        0,
        0,
        0,
    ]
    .iter()
    .flat_map(|word| word.to_le_bytes())
    .collect()
}

/// Lets the service's program, which lies inside its files, listen on a port
/// below 1024, its address's own ports being the service's to serve; the
/// capability goes with the file, so it is set again after the files change
/// hands.
fn may_listen_on_low_ports(files: &Path, program: &Path) -> anyhow::Result<()> {
    let real = fs::canonicalize(program)
        .with_context(|| format!("{} cannot be found", program.display()))?;
    if !real.starts_with(fs::canonicalize(files)?) {
        bail!("{} leads outside the service's files", program.display());
    }
    let path = std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(real.as_os_str()))?;
    let value = low_ports();
    // SAFETY: the path and the name are NUL-terminated and live across the call,
    // and the value is a live buffer of the length given.
    let set = unsafe {
        libc::setxattr(
            path.as_ptr(),
            c"security.capability".as_ptr(),
            value.as_ptr().cast(),
            value.len(),
            0,
        )
    };
    if set != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("{} cannot be let listen on a low port", real.display()));
    }
    Ok(())
}

/// Whether the service's address is one of this worker's, so that it can
/// listen there; it is not while the worker's network is off or has not put
/// the address on the host yet.
fn on_this_worker(service: &HostService) -> anyhow::Result<()> {
    let at: std::net::IpAddr = service
        .at
        .as_str()
        .parse()
        .with_context(|| format!("its address {} is no address", service.at))?;
    match std::net::TcpListener::bind((at, 0)) {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AddrNotAvailable => bail!(
            "its address {at} is not on this worker: the worker's network is off or has not put it there yet"
        ),
        Err(error) => Err(error).with_context(|| format!("its address {at} cannot be listened on")),
    }
}

/// The process named in `pidfile`, when it still runs: the same process, with
/// the start the file recorded, and not another that took its number since.
fn found(pidfile: &Path) -> Option<u32> {
    let text = fs::read_to_string(pidfile).ok()?;
    let (pid, started) = text.trim().split_once(' ')?;
    let (pid, started): (u32, u64) = (pid.parse().ok()?, started.parse().ok()?);
    (started_at(pid)? == started).then_some(pid)
}

fn keep_files(place: &Place, service: &HostService, fetch: &dyn Fetch) -> anyhow::Result<Says> {
    let digest = fetch
        .resolve(service.image.as_str())
        .with_context(|| format!("its image {} cannot be had", service.image));
    let said = place.directory.join("says.json");
    let files = place.files();
    let digest = match digest {
        Ok(digest) => digest,
        Err(error) if files.is_dir() && said.is_file() => {
            tracing::warn!(service = %service.name, "{error:#}; the files kept before are used");
            return Ok(serde_json::from_slice(&fs::read(&said)?)?);
        }
        Err(error) => return Err(error),
    };
    let digest_file = place.directory.join("digest");
    if files.is_dir() && fs::read_to_string(&digest_file).is_ok_and(|kept| kept == digest) {
        return Ok(serde_json::from_slice(&fs::read(&said)?)?);
    }
    let making = place.directory.join(".files.making");
    if making.exists() {
        fs::remove_dir_all(&making)?;
    }
    let says = fetch
        .unpack(service.image.as_str(), &digest, &making)
        .with_context(|| format!("its image {} cannot be had", service.image))?;
    if files.exists() {
        fs::remove_dir_all(&files)?;
    }
    fs::rename(&making, &files)?;
    fs::write(&said, serde_json::to_vec(&says)?)?;
    fs::write(&digest_file, &digest)?;
    Ok(says)
}

fn variables(
    service: &HostService,
    secret: &dyn Fn(&str, &str) -> Option<Vec<u8>>,
) -> anyhow::Result<BTreeMap<String, String>> {
    service
        .variables
        .iter()
        .map(|(key, variable)| match variable {
            Variable::Text(text) => Ok((key.clone(), text.clone())),
            Variable::Secret(reference) => {
                let (store, name) = (reference.store.as_str(), reference.name.as_str());
                let value = secret(store, name).with_context(|| {
                    format!("the secret {store}/{name} of {key} does not exist")
                })?;
                Ok((
                    key.clone(),
                    String::from_utf8(value)
                        .with_context(|| format!("the secret {store}/{name} is not text"))?,
                ))
            }
        })
        .collect()
}

fn argv(service: &HostService, says: &Says) -> Vec<String> {
    let command = service
        .command
        .clone()
        .unwrap_or_else(|| says.command.clone());
    let args = if service.args.is_empty() && service.command.is_none() {
        says.args.clone()
    } else {
        service.args.clone()
    };
    command.into_iter().chain(args).collect()
}

/// `program` taken inside `files`, never outside it.
fn inside(files: &Path, program: &str) -> PathBuf {
    let relative: PathBuf = Path::new(program)
        .components()
        .filter(|part| matches!(part, std::path::Component::Normal(_)))
        .collect();
    files.join(relative)
}

fn own(directory: &Path, uid: u32, gid: u32) -> anyhow::Result<()> {
    let mut pending = vec![directory.to_path_buf()];
    while let Some(path) = pending.pop() {
        std::os::unix::fs::lchown(&path, Some(uid), Some(gid))
            .with_context(|| format!("{} cannot be given to the service's user", path.display()))?;
        if fs::symlink_metadata(&path)?.is_dir() {
            for entry in fs::read_dir(&path)? {
                pending.push(entry?.path());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
