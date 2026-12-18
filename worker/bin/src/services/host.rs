use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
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
/// How long a copy that is ended has to end of itself before it is killed.
const PATIENCE: Duration = Duration::from_secs(10);
/// How often a copy found running is compared again while what the
/// configuration says of it cannot be known yet.
const RECHECK: Duration = Duration::from_secs(5);
/// Beside the pid files: what each copy was started with, and the key that
/// stands a secret's value in for it there.
const STARTED: &str = ".started";
const KEY: &str = ".key";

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
    record: PathBuf,
}

impl Place {
    fn files(&self) -> PathBuf {
        self.directory.join(FILES)
    }
}

enum Process {
    Child(Child),
    Found { pid: u32, started: u64 },
}

/// What a copy of a service was started with: the image's digest, its whole
/// command line, its config's digest and its variables, a secret's by its
/// reference and a keyed digest of its value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Started {
    image: String,
    argv: Vec<String>,
    config: String,
    variables: BTreeMap<String, Kept>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kept {
    Text(String),
    Secret {
        store: String,
        name: String,
        value: String,
    },
}

impl Started {
    /// What of `self` differs from `now`, in words.
    fn differs(&self, now: &Self) -> Vec<&'static str> {
        if self.image != now.image {
            return vec!["image"];
        }
        [
            (self.argv != now.argv, "command line"),
            (self.config != now.config, "config"),
            (self.variables != now.variables, "variables"),
        ]
        .into_iter()
        .filter_map(|(differs, what)| differs.then_some(what))
        .collect()
    }
}

/// A copy found running, held against what the configuration says now.
enum Compared {
    Same,
    Differs(String),
    Unknown(String),
}

/// A copy that runs, and why it has not been compared yet when it has not.
struct Running {
    process: Process,
    unchecked: Option<String>,
}

impl Process {
    fn pid(&self) -> u32 {
        match self {
            Self::Child(child) => child.id(),
            Self::Found { pid, .. } => *pid,
        }
    }

    fn ended(&mut self) -> Option<String> {
        match self {
            Self::Child(child) => match child.try_wait() {
                Ok(Some(status)) => Some(status.to_string()),
                Ok(None) => None,
                Err(error) => Some(error.to_string()),
            },
            Self::Found { pid, started } => {
                (!alive(*pid, *started)).then(|| "it is gone".to_owned())
            }
        }
    }
}

/// When the process `pid` started, in the kernel's ticks since boot; none when
/// there is no such process.
pub(crate) fn started_at(pid: u32) -> Option<u64> {
    stat(pid).map(|stat| stat.started)
}

struct Stat {
    state: char,
    group: u32,
    started: u64,
}

fn stat(pid: u32) -> Option<Stat> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    Some(Stat {
        state: fields.first()?.chars().next()?,
        group: fields.get(2)?.parse().ok()?,
        started: fields.get(19)?.parse().ok()?,
    })
}

/// Whether the process `pid` that started at `started` still runs: not gone,
/// not another that took its number, not a zombie waiting to be reaped.
fn alive(pid: u32, started: u64) -> bool {
    stat(pid).is_some_and(|stat| stat.started == started && !matches!(stat.state, 'Z' | 'X'))
}

/// Ends a copy as a stop ends a process: its group is asked to end, given
/// PATIENCE, and killed if it is still there.
fn end(service: &str, pid: u32, started: u64) {
    let Some(stat) = stat(pid).filter(|stat| stat.started == started) else {
        return;
    };
    let Ok(raw) = i32::try_from(pid) else {
        return;
    };
    let target = nix::unistd::Pid::from_raw(raw);
    let send = |signal| {
        let _ = if stat.group == pid {
            nix::sys::signal::killpg(target, signal)
        } else {
            nix::sys::signal::kill(target, signal)
        };
    };
    send(nix::sys::signal::Signal::SIGTERM);
    let since = Instant::now();
    while alive(pid, started) && since.elapsed() < PATIENCE {
        std::thread::sleep(Duration::from_millis(50));
    }
    if alive(pid, started) {
        tracing::warn!(
            service,
            pid,
            "a host service did not end in time; it is killed"
        );
        send(nix::sys::signal::Signal::SIGKILL);
        while alive(pid, started) && since.elapsed() < PATIENCE * 2 {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    tracing::info!(service, pid, "a host service is ended");
}

impl Hosts {
    pub fn keep(self: Arc<Self>, configured: &[HostService], stop: &CancellationToken) {
        let listed: BTreeSet<String> = configured
            .iter()
            .map(|service| service.name.to_string())
            .collect();
        let hosts = Arc::clone(&self);
        tokio::task::spawn_blocking(move || hosts.end_unlisted(&listed));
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
            record: self.pids.join(STARTED).join(name),
        }
    }

    /// Ends every copy of a service the configuration no longer lists, and
    /// removes its directory and what was kept of it.
    fn end_unlisted(&self, listed: &BTreeSet<String>) {
        for directory in [self.pids.clone(), self.pids.join(STARTED)] {
            if directory.is_dir()
                && let Err(error) = private_directory(&directory)
            {
                tracing::warn!("{error:#}");
            }
        }
        let unlisted = |directory: &Path| -> Vec<(String, PathBuf)> {
            fs::read_dir(directory)
                .into_iter()
                .flatten()
                .filter_map(Result::ok)
                .filter_map(|entry| {
                    let name = entry.file_name().into_string().ok()?;
                    (!name.starts_with('.') && !listed.contains(&name))
                        .then(|| (name, entry.path()))
                })
                .collect()
        };
        for (name, pidfile) in unlisted(&self.pids) {
            if let Some((pid, started)) = found(&pidfile) {
                tracing::info!(
                    service = name,
                    pid,
                    "a host service the configuration no longer lists is ended"
                );
                end(&name, pid, started);
            }
            if let Err(error) = fs::remove_file(&pidfile) {
                tracing::warn!(service = name, "its pid file cannot be removed: {error}");
            }
        }
        for (_, record) in unlisted(&self.pids.join(STARTED)) {
            let _ = fs::remove_file(record);
        }
        for (name, directory) in unlisted(&self.root) {
            match fs::remove_dir_all(&directory) {
                Ok(()) => tracing::info!(
                    service = name,
                    "the directory of a host service the configuration no longer lists is removed"
                ),
                Err(error) => {
                    tracing::warn!(service = name, "its directory cannot be removed: {error}");
                }
            }
        }
    }

    /// The key that stands a secret's value in for it in what a copy was
    /// started with; made once, kept by the worker alone.
    fn key(&self) -> anyhow::Result<Vec<u8>> {
        let key = self.pids.join(KEY);
        if let Ok(kept) = fs::read(&key)
            && kept.len() == 32
        {
            return Ok(kept);
        }
        let mut fresh = vec![0_u8; 32];
        std::io::Read::read_exact(&mut fs::File::open("/dev/urandom")?, &mut fresh)?;
        let making = self.pids.join(format!(
            "{KEY}.{}.{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&making)
            .and_then(|mut file| std::io::Write::write_all(&mut file, &fresh))?;
        let linked = fs::hard_link(&making, &key);
        let _ = fs::remove_file(&making);
        match linked {
            Ok(()) => Ok(fresh),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(fs::read(&key)?),
            Err(error) => Err(error.into()),
        }
    }

    /// What `service` would be started with now, as far as it can be told
    /// without changing anything: none of its files are fetched, and its
    /// command line is left empty when its image is not the one kept.
    fn wanted(&self, service: &HostService, place: &Place) -> anyhow::Result<Started> {
        let kept = fs::read_to_string(place.directory.join(DIGEST)).ok();
        let said = place.directory.join(SAYS);
        let image = match self.fetch.resolve(service.image.as_str()) {
            Ok(digest) => digest,
            Err(error) => kept.clone().filter(|_| said.is_file()).ok_or_else(|| {
                error.context(format!("its image {} cannot be had", service.image))
            })?,
        };
        let argv = if kept.as_deref() == Some(image.as_str()) {
            let says: Says = serde_json::from_slice(&fs::read(&said)?)?;
            command_line(service, &says, place)
        } else {
            Vec::new()
        };
        let (_, variables) = variables(service, &*self.secret, &self.key()?)?;
        Ok(Started {
            image,
            argv,
            config: hex(&Sha256::digest(config_text(service))),
            variables,
        })
    }

    /// The copy found running of `service` held against what the
    /// configuration says of it now.
    fn compare(&self, service: &HostService) -> Compared {
        let place = self.place(service);
        let recorded: Option<Started> = fs::read(&place.record)
            .ok()
            .and_then(|text| serde_json::from_slice(&text).ok());
        let Some(recorded) = recorded else {
            return Compared::Differs("nothing says what it was started with".to_owned());
        };
        match self.wanted(service, &place) {
            Ok(now) if now == recorded => Compared::Same,
            Ok(now) => {
                Compared::Differs(format!("its {} changed", recorded.differs(&now).join(", ")))
            }
            Err(why) => Compared::Unknown(format!("{why:#}")),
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
            let running = match prepared {
                Ok(Ok(running)) => {
                    said::host_service_goes_on(&name);
                    Some(running)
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
            if let Some(Running {
                mut process,
                mut unchecked,
            }) = running
            {
                let since = Instant::now();
                let mut compared_at = Instant::now();
                let ended = loop {
                    if let Some(ended) = process.ended() {
                        break Some(ended);
                    }
                    if unchecked.is_some() && compared_at.elapsed() >= RECHECK {
                        compared_at = Instant::now();
                        let (hosts, service) = (Arc::clone(&self), service.clone());
                        let pid = process.pid();
                        let compared =
                            tokio::task::spawn_blocking(move || hosts.compare(&service)).await;
                        match compared {
                            Ok(Compared::Same) => {
                                tracing::info!(
                                    service = name,
                                    pid,
                                    "the host service found running was started as the configuration says now; it is kept"
                                );
                                unchecked = None;
                            }
                            Ok(Compared::Differs(what)) => {
                                tracing::info!(
                                    service = name,
                                    pid,
                                    what,
                                    "the host service found running differs from the configuration; it is replaced"
                                );
                                pause = FIRST_PAUSE;
                                break None;
                            }
                            Ok(Compared::Unknown(why)) => unchecked = Some(why),
                            Err(error) => tracing::error!(service = name, "{error}"),
                        }
                    }
                    tokio::select! {
                        () = stop.cancelled() => return,
                        () = tokio::time::sleep(WATCH) => {}
                    }
                };
                let Some(ended) = ended else {
                    // Replaced by `prepare`, which ends the copy by the start
                    // its pid file holds once the new one is ready to start.
                    continue;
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
    /// then its process: the one that still runs from before when it was
    /// started as the configuration says now, or a new one.
    fn prepare(&self, service: &HostService) -> anyhow::Result<Running> {
        let name = service.name.as_str();
        let place = self.place(service);
        fs::create_dir_all(&place.directory)?;
        fs::set_permissions(&place.directory, fs::Permissions::from_mode(0o700))?;
        private_directory(&self.pids)?;
        private_directory(&self.pids.join(STARTED))?;
        let mut replacing = None;
        if let Some((pid, started)) = found(&place.pid) {
            let process = Process::Found { pid, started };
            match self.compare(service) {
                Compared::Same => {
                    tracing::info!(
                        service = name,
                        pid,
                        "found the host service running as the configuration says; it is kept"
                    );
                    return Ok(Running {
                        process,
                        unchecked: None,
                    });
                }
                Compared::Unknown(why) => {
                    tracing::warn!(
                        service = name,
                        pid,
                        why,
                        "found the host service running; it is kept until it can be held against the configuration"
                    );
                    return Ok(Running {
                        process,
                        unchecked: Some(why),
                    });
                }
                Compared::Differs(what) => {
                    tracing::info!(
                        service = name,
                        pid,
                        what,
                        "found the host service running other than the configuration says; it is ended once the new one is ready"
                    );
                    replacing = Some((pid, started));
                }
            }
        }
        on_this_worker(service)?;
        let (image, says) = keep_files(&place, service, &*self.fetch)?;
        let user = self.users.user(name)?;
        let (variables, kept) = variables(service, &*self.secret, &self.key()?)?;
        let config = place.directory.join(CONFIG);
        let text = config_text(service);
        fs::write(&config, &text)?;
        fs::set_permissions(&config, fs::Permissions::from_mode(0o600))?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(place.directory.join(LOG))?;
        if let Some((uid, gid)) = user {
            own(&place.directory, uid, gid)?;
        }
        let started_with = Started {
            image,
            argv: command_line(service, &says, &place),
            config: hex(&Sha256::digest(&text)),
            variables: kept,
        };
        let argv = argv(service, &says);
        let (program, _) = argv
            .split_first()
            .context("neither the configuration nor the image says what to run")?;
        let files = place.files();
        let path = inside(&files, program);
        if user.is_some() {
            may_listen_on_low_ports(&files, &path)?;
        }
        let mut command = Command::new(&path);
        command
            .args(&started_with.argv[1..])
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
        if let Some((pid, started)) = replacing {
            end(name, pid, started);
            let _ = fs::remove_file(&place.pid);
        }
        let child = command
            .spawn()
            .with_context(|| format!("{program} could not be started"))?;
        let pid = child.id();
        let started = started_at(pid).context("the host service ended at once")?;
        write_private(&place.record, &serde_json::to_vec(&started_with)?)?;
        write_private(&place.pid, format!("{pid} {started}").as_bytes())?;
        tracing::info!(service = name, pid, at = %service.at, "a host service runs");
        Ok(Running {
            process: Process::Child(child),
            unchecked: None,
        })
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
fn found(pidfile: &Path) -> Option<(u32, u64)> {
    let text = fs::read_to_string(pidfile).ok()?;
    let (pid, started) = text.trim().split_once(' ')?;
    let (pid, started): (u32, u64) = (pid.parse().ok()?, started.parse().ok()?);
    alive(pid, started).then_some((pid, started))
}

/// `directory`, made when it is not there, open to the worker's user alone
/// however it was made before.
fn private_directory(directory: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(directory)?;
    fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
        .with_context(|| format!("{} cannot be kept private", directory.display()))
}

/// Writes `bytes` to `path` readable by the worker's user alone, replacing
/// what was there whatever its mode.
fn write_private(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    let name = path.file_name().context("a file has a name")?;
    let making = path.with_file_name(format!(".{}.making", name.to_string_lossy()));
    let _ = fs::remove_file(&making);
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&making)
        .and_then(|mut file| std::io::Write::write_all(&mut file, bytes))?;
    fs::rename(&making, path)?;
    Ok(())
}

const DIGEST: &str = "digest";
const SAYS: &str = "says.json";

/// The service's files as its image has them, and the image's digest.
fn keep_files(
    place: &Place,
    service: &HostService,
    fetch: &dyn Fetch,
) -> anyhow::Result<(String, Says)> {
    let digest = fetch
        .resolve(service.image.as_str())
        .with_context(|| format!("its image {} cannot be had", service.image));
    let said = place.directory.join(SAYS);
    let files = place.files();
    let digest_file = place.directory.join(DIGEST);
    let digest = match digest {
        Ok(digest) => digest,
        Err(error) if files.is_dir() && said.is_file() => {
            tracing::warn!(service = %service.name, "{error:#}; the files kept before are used");
            let kept = fs::read_to_string(&digest_file).unwrap_or_default();
            return Ok((kept, serde_json::from_slice(&fs::read(&said)?)?));
        }
        Err(error) => return Err(error),
    };
    if files.is_dir() && fs::read_to_string(&digest_file).is_ok_and(|kept| kept == digest) {
        return Ok((digest, serde_json::from_slice(&fs::read(&said)?)?));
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
    Ok((digest, says))
}

fn config_text(service: &HostService) -> String {
    service
        .config
        .as_ref()
        .map_or_else(|| "null".to_owned(), ToString::to_string)
}

/// The whole command line of `service`: its own, then the worker's.
fn command_line(service: &HostService, says: &Says, place: &Place) -> Vec<String> {
    let mut line = argv(service, says);
    line.extend([
        format!("--listen={}", service.at),
        format!("--config={}", place.directory.join(CONFIG).display()),
        format!("--worker={}", place.directory.join(WORKER_SOCKET).display()),
    ]);
    line
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

const BLOCK: usize = 64;

/// HMAC-SHA-256 of `message` under `key`.
fn keyed(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0_u8; BLOCK];
    if key.len() > BLOCK {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let pad = |with: u8| block.map(|byte| byte ^ with);
    let inner = Sha256::new()
        .chain_update(pad(0x36))
        .chain_update(message)
        .finalize();
    Sha256::new()
        .chain_update(pad(0x5c))
        .chain_update(inner)
        .finalize()
        .into()
}

/// The service's variables as they are set, and as they are kept in what its
/// copy was started with: a secret by its reference and a keyed digest of its
/// value, never the value.
fn variables(
    service: &HostService,
    secret: &dyn Fn(&str, &str) -> Option<Vec<u8>>,
    key: &[u8],
) -> anyhow::Result<(BTreeMap<String, String>, BTreeMap<String, Kept>)> {
    let mut set = BTreeMap::new();
    let mut kept = BTreeMap::new();
    for (name, variable) in &service.variables {
        match variable {
            Variable::Text(text) => {
                set.insert(name.clone(), text.clone());
                kept.insert(name.clone(), Kept::Text(text.clone()));
            }
            Variable::Secret(reference) => {
                let (store, secret_name) = (reference.store.as_str(), reference.name.as_str());
                let value = secret(store, secret_name).with_context(|| {
                    format!("the secret {store}/{secret_name} of {name} does not exist")
                })?;
                let digest = hex(&keyed(key, &value));
                let value = String::from_utf8(value)
                    .with_context(|| format!("the secret {store}/{secret_name} is not text"))?;
                set.insert(name.clone(), value);
                kept.insert(
                    name.clone(),
                    Kept::Secret {
                        store: store.to_owned(),
                        name: secret_name.to_owned(),
                        value: digest,
                    },
                );
            }
        }
    }
    Ok((set, kept))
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
