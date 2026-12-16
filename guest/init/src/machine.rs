use std::collections::BTreeMap;
use std::ffi::CString;
use std::io;
use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::watch;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, Streaming};
use virtax_init_proto::init::init_server::{Init, InitServer};
use virtax_init_proto::init::{
    AcceptRequest, BeginAnswer, BeginRequest, Chunk, ExecRequest, JoinRequest, Line, ListenAnswer,
    ListenRequest, LogsRequest, Mount, StopAnswer, StopRequest, Stream, TunnelRequest, WhenItEnds,
    Written,
};
use virtax_init_proto::init::{CallRequest, Hook, ToldAnswer, ToldRequest};

use crate::children::{Children, KILLED};
use crate::disks::{self, Devices};
use crate::environment;
use crate::files;
use crate::handoff::{self, Handoff};
use crate::log::{self, Log};
use crate::services::{self, Services};
use crate::signals::StopSignal;
use crate::spawn::{self, Ending, Plan, Stdio};
use crate::tunnel::Waiting;
use crate::users::{self, User};

const AGAIN: Duration = Duration::from_secs(1);
const FIT: Duration = Duration::from_secs(2);
const HANDING: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ran {
    Now,
    Before,
}

struct Running {
    pid: i32,
    pidfd: OwnedFd,
    output: OwnedFd,
    errors: OwnedFd,
}

#[derive(Default)]
struct State {
    begun: Option<BeginRequest>,
    known: crate::nets::Known,
    dropped: bool,
    mounted: Vec<Mount>,
    stopping: bool,
    runs: u32,
    command: Option<Running>,
    unanswered: Option<Ending>,
}

struct Changed {
    known: crate::nets::Known,
    dropped: bool,
    mounted: Vec<Mount>,
    unmounted: Vec<Mount>,
}

#[derive(Debug, thiserror::Error)]
enum Unmade {
    #[error("the disk {block} at {at} is in use inside the machine")]
    Busy { block: String, at: String },
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl Changed {
    fn make(
        &mut self,
        wanted: Vec<Mount>,
        gone: Vec<Mount>,
        files: &[virtax_init_proto::init::File],
        nets: &[virtax_init_proto::init::NetSettings],
        host: &str,
        before: Option<&str>,
    ) -> Result<(), Unmade> {
        crate::hostname::set(host)?;
        self.known.set(nets).map_err(io::Error::other)?;
        let devices = Devices::open()?;
        if !self.dropped {
            disks::drop_into_image(&devices)?;
            self.dropped = true;
        }
        crate::hostname::write(Path::new("/"), host, before)?;
        for mount in gone {
            match disks::unmount(Path::new(&mount.at)) {
                Ok(how) => {
                    tracing::info!(block = %mount.block, at = %mount.at, ?how, "a disk is let go");
                    self.unmounted.push(mount);
                }
                Err(disks::Unmounting::Busy(_)) => {
                    return Err(Unmade::Busy {
                        block: mount.block,
                        at: mount.at,
                    });
                }
                Err(disks::Unmounting::Io(error)) => return Err(Unmade::Io(error)),
            }
        }
        for mount in wanted {
            disks::mount_at(&devices, &mount.block, Path::new(&mount.at))?;
            self.mounted.push(mount);
        }
        self.known.name_servers(Path::new("/"))?;
        Ok(write_files(files)?)
    }
}

pub struct Machine {
    state: Mutex<State>,
    services: Services,
    serial: tokio::sync::Mutex<()>,
    log: Arc<Log>,
    children: Arc<Children>,
    ends: watch::Sender<u32>,
    waiting: Arc<Waiting>,
}

fn policy(state: &State) -> WhenItEnds {
    state
        .begun
        .as_ref()
        .and_then(|begun| begun.run.as_ref())
        .and_then(|run| WhenItEnds::try_from(run.when_it_ends).ok())
        .unwrap_or(WhenItEnds::Stop)
}

fn strangers(known: &[i32]) -> Vec<i32> {
    let parent = i32::try_from(std::process::id()).unwrap_or(i32::MAX);
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    entries
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().to_str()?.parse::<i32>().ok())
        .filter(|pid| !known.contains(pid))
        .filter(|pid| {
            std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .ok()
                .and_then(|stat| {
                    let (_, after) = stat.rsplit_once(')')?;
                    let mut fields = after.split_whitespace();
                    let living = fields.next()? != "Z";
                    let child = fields.next()?.parse::<i32>().ok()? == parent;
                    Some(living && child)
                })
                .unwrap_or(false)
        })
        .collect()
}

fn internal(why: impl std::fmt::Display) -> Status {
    Status::internal(why.to_string())
}

pub type Variables = BTreeMap<String, Vec<u8>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unset {
    pub name: String,
    pub why: &'static str,
}

impl std::fmt::Display for Unset {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.name, self.why)
    }
}

pub fn settable(given: impl IntoIterator<Item = (String, Vec<u8>)>) -> (Variables, Vec<Unset>) {
    let mut set = Variables::new();
    let mut unset = Vec::new();
    for (name, value) in given {
        let why = if name.is_empty() {
            Some("the name is empty")
        } else if name.contains(['=', '\0']) {
            Some("the name has an equals sign or a zero byte")
        } else if value.contains(&0) {
            Some("the value has a zero byte")
        } else {
            None
        };
        match why {
            Some(why) => unset.push(Unset { name, why }),
            None => {
                set.insert(name, value);
            }
        }
    }
    (set, unset)
}

pub fn program(name: &str, variables: &Variables) -> PathBuf {
    if name.contains('/') {
        return PathBuf::from(name);
    }
    let path = variables
        .get("PATH")
        .map(|path| String::from_utf8_lossy(path).into_owned());
    path.as_deref()
        .unwrap_or(environment::STANDARD_PATH)
        .split(':')
        .map(|directory| Path::new(directory).join(name))
        .find(|candidate| {
            candidate
                .metadata()
                .is_ok_and(|found| found.is_file() && found.permissions().mode() & 0o111 != 0)
        })
        .unwrap_or_else(|| PathBuf::from(name))
}

pub fn text(value: impl AsRef<[u8]>) -> io::Result<CString> {
    CString::new(value.as_ref()).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
}

pub fn plan(
    command: &[String],
    variables: &Variables,
    cwd: &Path,
    user: User,
    stdio: Stdio,
) -> io::Result<Plan> {
    let first = command
        .first()
        .ok_or_else(|| io::Error::other("there is no command to run"))?;
    Ok(Plan {
        program: text(program(first, variables).as_os_str().as_bytes())?,
        argv: command.iter().map(text).collect::<io::Result<_>>()?,
        envp: variables
            .iter()
            .map(|(name, value)| {
                let mut pair = name.as_bytes().to_vec();
                pair.push(b'=');
                pair.extend_from_slice(value);
                text(&pair)
            })
            .collect::<io::Result<_>>()?,
        cwd: text(cwd.as_os_str().as_bytes())?,
        identity: user.identity,
        stdio,
    })
}

fn runtime_directory(user: &User) -> io::Result<()> {
    runtime_directory_in(Path::new("/"), user)
}

/// Makes `/run/user/UID` under `root` the user's alone (0700), reaching it by
/// descriptor: a link put at its place is refused, never followed.
fn runtime_directory_in(root: &Path, user: &User) -> io::Result<()> {
    use nix::fcntl::OFlag;
    let top = nix::fcntl::open(
        root,
        OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )?;
    let users = crate::way::directory(&top, b"run/user")?;
    let name = user.identity.uid.to_string();
    match nix::sys::stat::mkdirat(&users, name.as_str(), nix::sys::stat::Mode::S_IRWXU) {
        Ok(()) | Err(nix::errno::Errno::EEXIST) => {}
        Err(errno) => return Err(errno.into()),
    }
    let directory = nix::fcntl::openat(
        &users,
        name.as_str(),
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )?;
    nix::unistd::fchown(
        &directory,
        Some(nix::unistd::Uid::from_raw(user.identity.uid)),
        Some(nix::unistd::Gid::from_raw(user.identity.gid)),
    )?;
    nix::sys::stat::fchmod(&directory, nix::sys::stat::Mode::S_IRWXU)?;
    Ok(())
}

fn pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    nix::unistd::pipe2(nix::fcntl::OFlag::O_CLOEXEC).map_err(io::Error::from)
}

fn adopt(fd: i32) -> Option<OwnedFd> {
    // SAFETY: the previous library handed this descriptor over open, and nothing else owns it now.
    (fd >= 0).then(|| unsafe { OwnedFd::from_raw_fd(fd) })
}

fn write_files(files: &[virtax_init_proto::init::File]) -> io::Result<()> {
    for file in files {
        write_file(Path::new("/"), file)?;
    }
    Ok(())
}

/// Writes `file` at its path under `root` and nowhere else: its directory is
/// reached by descriptor ([`crate::way::directory`]), and the file is made
/// there under a staged name, given its owner and mode, written whole and
/// only then renamed to its own name, all by that directory's descriptor.
fn write_file(root: &Path, file: &virtax_init_proto::init::File) -> io::Result<()> {
    write_file_whole(root, file).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("the file {} is not written: {error}", file.path),
        )
    })
}

fn write_file_whole(root: &Path, file: &virtax_init_proto::init::File) -> io::Result<()> {
    use std::io::Write;

    let path = file.path.trim_start_matches('/').as_bytes();
    let (parent, name) = match path.iter().rposition(|byte| *byte == b'/') {
        Some(at) => (&path[..at], &path[at + 1..]),
        None => (&path[..0], path),
    };
    if name.is_empty() || name == b"." || name == b".." {
        return Err(io::Error::other(format!(
            "{} is not a file's path",
            file.path
        )));
    }
    let owner = match &file.user {
        Some(user) => Some(
            users::find(root, Some(user)).map_err(|users::NoSuchUser(user)| {
                io::Error::other(format!("the machine has no user {user}"))
            })?,
        ),
        None => None,
    };
    let top = nix::fcntl::open(
        root,
        nix::fcntl::OFlag::O_PATH | nix::fcntl::OFlag::O_DIRECTORY | nix::fcntl::OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )?;
    let directory = crate::way::directory(&top, parent)?;
    let mode = file.mode.unwrap_or(0o644);
    let mut staged = b".".to_vec();
    staged.extend_from_slice(name);
    staged.extend_from_slice(format!(".virtax-{}", std::process::id()).as_bytes());
    let gone = || {
        let _ = nix::unistd::unlinkat(
            &directory,
            staged.as_slice(),
            nix::unistd::UnlinkatFlags::NoRemoveDir,
        );
    };
    gone();
    let written = (|| {
        let mut handle = std::fs::File::from(nix::fcntl::openat(
            &directory,
            staged.as_slice(),
            nix::fcntl::OFlag::O_WRONLY
                | nix::fcntl::OFlag::O_CREAT
                | nix::fcntl::OFlag::O_EXCL
                | nix::fcntl::OFlag::O_NOFOLLOW
                | nix::fcntl::OFlag::O_CLOEXEC,
            nix::sys::stat::Mode::from_bits_truncate(0o600),
        )?);
        if let Some(owner) = &owner {
            std::os::unix::fs::fchown(&handle, Some(owner.identity.uid), Some(owner.identity.gid))?;
        }
        handle.set_permissions(std::fs::Permissions::from_mode(mode))?;
        handle.write_all(&file.bytes)?;
        handle.sync_all()?;
        nix::fcntl::renameat(&directory, staged.as_slice(), &directory, name)?;
        Ok(())
    })();
    if written.is_err() {
        gone();
    }
    written
}

impl Machine {
    pub fn resume(handoff: Handoff) -> Arc<Self> {
        let children = Children::start(
            handoff
                .command
                .iter()
                .map(|command| (command.pid, command.ended))
                .chain(
                    handoff
                        .services
                        .iter()
                        .filter_map(|service| Some((service.pid?, service.ended))),
                ),
        );
        let command = handoff.command.and_then(|command| {
            Some(Running {
                pid: command.pid,
                pidfd: adopt(command.pidfd)?,
                output: adopt(command.output)?,
                errors: adopt(command.errors)?,
            })
        });
        let machine = Arc::new(Self {
            state: Mutex::new(State {
                begun: handoff.begun,
                known: crate::nets::Known::default(),
                dropped: handoff.dropped,
                mounted: handoff.mounted,
                stopping: handoff.stopping,
                runs: handoff.runs,
                command: None,
                unanswered: None,
            }),
            services: Services::new(
                Path::new(services::FILES),
                Path::new(services::SOCKETS),
                Arc::clone(&children),
            ),
            serial: tokio::sync::Mutex::new(()),
            log: Log::new(handoff.lines),
            children,
            ends: watch::channel(0).0,
            waiting: Waiting::new(),
        });
        let begun = machine
            .state()
            .begun
            .as_ref()
            .map(|begun| begun.machine.clone());
        if let Some(name) = begun {
            machine.services.resume(&handoff.services, &name);
        }
        match (command, handoff.unanswered) {
            (Some(running), _) => machine.watch(running, Ran::Before),
            (None, Some(status)) => {
                let answering = Arc::clone(&machine);
                tokio::spawn(async move {
                    answering.ended(Ending::of(status)).await;
                });
            }
            (None, None) => machine.unfinished(
                &handoff
                    .services
                    .iter()
                    .filter_map(|service| service.pid)
                    .collect::<Vec<_>>(),
            ),
        }
        machine
    }

    #[cfg(test)]
    fn booted(handoff: Handoff) -> Arc<Self> {
        let begun = handoff.begun.clone();
        let machine = Self::resume(Handoff {
            begun: None,
            ..handoff
        });
        machine.state().begun = begun;
        machine
    }

    pub fn service(self: &Arc<Self>) -> InitServer<Service> {
        InitServer::new(Service(Arc::clone(self)))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub async fn hand_off(&self) -> Handoff {
        let until = tokio::time::Instant::now() + HANDING;
        let _serial = match tokio::time::timeout_at(until, self.serial.lock()).await {
            Ok(serial) => Some(serial),
            Err(_) => {
                tracing::warn!(
                    "the machine stayed busy for {}s; init hands off without waiting for it",
                    HANDING.as_secs()
                );
                None
            }
        };
        let seen = self.children.hand_off();
        let ended = |pid: i32| seen.get(&pid).copied().flatten();
        let mut state = self.state();
        let command = state.command.take().map(|running| handoff::Command {
            pid: running.pid,
            ended: ended(running.pid),
            pidfd: running.pidfd.into_raw_fd(),
            output: running.output.into_raw_fd(),
            errors: running.errors.into_raw_fd(),
        });
        Handoff {
            begun: state.begun.clone(),
            dropped: state.dropped,
            command,
            lines: self.log.kept(),
            mounted: state.mounted.clone(),
            stopping: state.stopping,
            runs: state.runs,
            unanswered: state.unanswered.map(Ending::status),
            services: self.services.hand_off(ended),
        }
    }

    pub fn world(&self) -> Option<OwnedFd> {
        self.state()
            .command
            .as_ref()
            .and_then(|running| running.pidfd.try_clone().ok())
    }

    pub async fn fit(self: Arc<Self>) {
        let mut fitting = match disks::Fitting::open() {
            Ok(fitting) => fitting,
            Err(error) => {
                tracing::warn!(%error, "cannot watch the disks grow");
                return;
            }
        };
        let mut every = tokio::time::interval(FIT);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            every.tick().await;
            let _serial = self.serial.lock().await;
            let disks: Vec<disks::Mounted> = {
                let state = self.state();
                if state.stopping || !state.dropped {
                    Vec::new()
                } else {
                    std::iter::once(disks::Mounted::boot())
                        .chain(state.mounted.iter().map(|mount| disks::Mounted {
                            block: mount.block.clone(),
                            at: PathBuf::from(&mount.at),
                        }))
                        .collect()
                }
            };
            match tokio::task::spawn_blocking(move || {
                fitting.fit(&disks);
                fitting
            })
            .await
            {
                Ok(fitted) => fitting = fitted,
                Err(error) => {
                    tracing::warn!(%error, "the disks are no longer watched");
                    return;
                }
            }
        }
    }

    pub fn pid(&self) -> Option<i32> {
        self.state().command.as_ref().map(|running| running.pid)
    }

    pub fn waiting(&self) -> Arc<Waiting> {
        Arc::clone(&self.waiting)
    }

    pub fn place(&self) -> Result<files::Place, Status> {
        let (dropped, pid, user) = {
            let state = self.state();
            let user = state
                .begun
                .as_ref()
                .and_then(|begun| begun.run.as_ref())
                .and_then(|run| run.user.clone());
            (
                state.dropped,
                state.command.as_ref().map(|running| running.pid),
                user,
            )
        };
        if !dropped {
            return Err(files::not_begun());
        }
        let root = pid.map_or_else(
            || PathBuf::from("/"),
            |pid| PathBuf::from(format!("/proc/{pid}/root")),
        );
        let root = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_PATH | libc::O_DIRECTORY)
            .open(&root)
            .map(OwnedFd::from)
            .map_err(|error| internal(format!("cannot open the machine's root: {error}")))?;
        let user =
            users::find(Path::new("/"), user.as_deref()).map_err(|users::NoSuchUser(user)| {
                internal(format!("the machine has no user {user}"))
            })?;
        Ok(files::Place::new(
            root,
            files::User {
                name: user.name,
                uid: user.identity.uid,
                gid: user.identity.gid,
                groups: user.identity.groups,
                home: user.home.as_os_str().as_bytes().to_vec(),
            },
        ))
    }

    pub fn variables(&self) -> Variables {
        self.state()
            .begun
            .as_ref()
            .map(|begun| settable(begun.env.clone()).0)
            .unwrap_or_default()
    }

    fn watch(self: &Arc<Self>, running: Running, ran: Ran) {
        let pid = running.pid;
        let reads = [
            (Stream::Output, running.output.try_clone()),
            (Stream::Errors, running.errors.try_clone()),
        ];
        {
            let mut state = self.state();
            if ran == Ran::Now {
                if self.children.handed() {
                    // SAFETY: kill takes plain numbers; init no longer reaps, so the pid is still the command's.
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                    tracing::warn!(
                        pid,
                        "the command started as init handed off and is ended; the next library starts it"
                    );
                    return;
                }
                state.runs += 1;
                state.unanswered = None;
            }
            state.command = Some(running);
        }
        for (stream, read) in reads {
            match read.and_then(|read| log::pump(Arc::clone(&self.log), stream, read)) {
                Ok(_) => {}
                Err(error) => tracing::warn!(%error, "cannot read what the command writes"),
            }
        }
        let machine = Arc::clone(self);
        tokio::spawn(async move {
            let status = machine.children.wait(pid).await;
            machine.ended(Ending::of(status)).await;
        });
    }

    async fn begin(self: &Arc<Self>, mut request: BeginRequest) -> Result<BeginAnswer, Status> {
        let _serial = self.serial.lock().await;
        if let Some(wake) = request.wake.take() {
            crate::comeback::wake(wake).map_err(internal)?;
        }
        let (dropped, mounted, stopping, known, before) = {
            let state = self.state();
            (
                state.dropped,
                state.mounted.clone(),
                state.stopping,
                state.known.clone(),
                state.begun.as_ref().map(|begun| {
                    crate::hostname::chosen(begun.name.as_deref(), &begun.machine).to_owned()
                }),
            )
        };
        if stopping {
            return Err(Status::unavailable("the machine is stopping"));
        }
        StopSignal::of(&request).map_err(|error| Status::invalid_argument(error.to_string()))?;
        let wanted: Vec<Mount> = request
            .mounts
            .iter()
            .filter(|mount| !mounted.contains(mount))
            .cloned()
            .collect();
        let gone: Vec<Mount> = mounted
            .iter()
            .filter(|mount| !request.mounts.contains(mount))
            .cloned()
            .collect();
        let files = request.files.clone();
        let nets = request.nets.clone();
        let host = crate::hostname::chosen(request.name.as_deref(), &request.machine).to_owned();
        let changed = tokio::task::spawn_blocking(move || {
            let mut changed = Changed {
                known,
                dropped,
                mounted: Vec::new(),
                unmounted: Vec::new(),
            };
            let done = changed.make(wanted, gone, &files, &nets, &host, before.as_deref());
            (changed, done)
        })
        .await
        .map_err(internal)?;
        let newly = {
            let mut state = self.state();
            let (changed, done) = changed;
            state.dropped = changed.dropped;
            state.known = changed.known;
            state
                .mounted
                .retain(|mount| !changed.unmounted.contains(mount));
            state.mounted.extend(changed.mounted);
            done.map_err(|unmade| match unmade {
                Unmade::Busy { block, at } => virtax_guest_program::failure(
                    tonic::Code::FailedPrecondition,
                    format!("the disk {block} at {at} is in use inside the machine"),
                    "virtax.init.DiskBusy",
                    &virtax_init_proto::init::DiskBusy { block, at },
                ),
                Unmade::Io(error) => internal(error),
            })?;
            state.begun = Some(request.clone());
            state.runs == 0
        };
        self.services.keep(&request.services, &request.machine);
        if newly {
            self.run().await;
        }
        let (_, unset) = settable(request.env.clone());
        for variable in &unset {
            tracing::warn!(%variable, "a variable is not set");
        }
        Ok(BeginAnswer {
            began: request.machine,
            unset: unset.iter().map(ToString::to_string).collect(),
        })
    }

    fn cannot_start(self: &Arc<Self>) {
        {
            let mut state = self.state();
            if self.children.handed() {
                return;
            }
            state.runs += 1;
            state.unanswered = Some(Ending::Code(127));
        }
        let machine = Arc::clone(self);
        tokio::spawn(async move {
            machine.ended(Ending::Code(127)).await;
        });
    }

    async fn run(self: &Arc<Self>) {
        let begun = {
            let state = self.state();
            state.begun.clone().filter(|_| !self.children.handed())
        };
        let Some(begun) = begun else {
            return;
        };
        match crate::locale::ensure(Path::new("/")) {
            Ok(crate::locale::Wrote::Nothing) => {}
            Ok(wrote) => tracing::info!(?wrote, "the image is given the locale C.UTF-8"),
            Err(error) => tracing::warn!(%error, "cannot give the image a locale"),
        }
        let machine = Arc::clone(self);
        let started = tokio::task::spawn_blocking(move || machine.start(&begun))
            .await
            .unwrap_or_else(|error| Err(io::Error::other(error)));
        match started {
            Ok(running) => self.watch(running, Ran::Now),
            Err(_) if self.children.handed() => {
                tracing::info!("the start is left to the next library");
            }
            Err(error) => {
                self.log.write(
                    Stream::Errors,
                    format!("cannot run the command: {error}").as_bytes(),
                );
                self.cannot_start();
            }
        }
    }

    fn start(&self, begun: &BeginRequest) -> io::Result<Running> {
        let run = begun.run.clone().unwrap_or_default();
        let user = users::find(Path::new("/"), run.user.as_deref()).map_err(
            |users::NoSuchUser(user)| io::Error::other(format!("the machine has no user {user}")),
        )?;
        let (machine, _) = settable(begun.env.clone());
        let host = crate::hostname::chosen(begun.name.as_deref(), &begun.machine);
        let variables = environment::of_the_command(&machine, &user, host);
        if user.identity.uid != 0 {
            runtime_directory(&user)?;
        }
        let command: Vec<String> = run.command.iter().chain(&run.args).cloned().collect();
        let cwd = PathBuf::from(run.workdir.as_deref().unwrap_or("/"));
        let (output, output_end) = pipe()?;
        let (errors, errors_end) = pipe()?;
        let plan = plan(
            &command,
            &variables,
            &cwd,
            user,
            Stdio::Logged {
                output: output_end,
                errors: errors_end,
            },
        )?;
        let (pid, pidfd) = self
            .children
            .spawn(|| spawn::command(&plan).map(|started| (started.pid, started.pidfd)))?;
        drop(plan);
        tracing::info!(pid, command = ?command, "the command runs");
        Ok(Running {
            pid,
            pidfd,
            output,
            errors,
        })
    }

    fn unfinished(self: &Arc<Self>, known: &[i32]) {
        let (runs, policy) = {
            let state = self.state();
            if state.begun.is_none() || state.stopping {
                return;
            }
            (state.runs, policy(&state))
        };
        let first = runs == 0;
        if !first && policy == WhenItEnds::RestartOnFailure {
            tracing::warn!(
                "the previous library handed over a command that had ended without saying how; whether it failed cannot be told, so it is not started again"
            );
            return;
        }
        let strangers = strangers(known);
        if !strangers.is_empty() {
            let said = match first {
                true => format!(
                    "the previous library handed over a machine whose first run had not finished, and init has children it was not told of (pids {strangers:?}): the command may still be starting, so it is not started"
                ),
                false => format!(
                    "the previous library handed over a command that had ended without saying how, and init has children it was not told of (pids {strangers:?}): the command may still be starting, so it is neither started again nor is the machine stopped"
                ),
            };
            tracing::warn!("{said}");
            self.log.write(Stream::Errors, said.as_bytes());
            return;
        }
        let machine = Arc::clone(self);
        match first {
            true => {
                tracing::info!(
                    "the previous library handed over a machine whose first run had not finished"
                );
                tokio::spawn(async move {
                    let _serial = machine.serial.lock().await;
                    let still = {
                        let state = machine.state();
                        state.begun.is_some()
                            && !state.stopping
                            && !machine.children.handed()
                            && state.runs == 0
                            && state.command.is_none()
                    };
                    if still {
                        machine.run().await;
                    }
                });
            }
            false => {
                tracing::info!(
                    ?policy,
                    "the previous library handed over a command that had ended without saying how"
                );
                tokio::spawn(async move {
                    machine.ended(Ending::Code(0)).await;
                });
            }
        }
    }

    async fn ended(self: &Arc<Self>, ending: Ending) {
        let policy = {
            let mut state = self.state();
            state.command = None;
            let policy = policy(&state);
            let policy = (!state.stopping).then_some(policy);
            if policy.is_some() {
                state.unanswered = Some(ending);
            }
            policy
        };
        self.ends.send_modify(|ends| *ends += 1);
        tracing::info!(?ending, "the command ended");
        let Some(policy) = policy else {
            return;
        };
        let again = match (ending.asked(), policy) {
            (Some(off), _) => Err(off),
            (None, WhenItEnds::Restart) => Ok(()),
            (None, WhenItEnds::RestartOnFailure) if ending.failed() => Ok(()),
            (None, WhenItEnds::RestartOnFailure | WhenItEnds::Stop) => Err(disks::Off::PowerOff),
        };
        match again {
            Ok(()) => {
                tokio::time::sleep(AGAIN).await;
                let _serial = self.serial.lock().await;
                let again = {
                    let state = self.state();
                    !state.stopping && !self.children.handed()
                };
                if again {
                    Box::pin(self.run()).await;
                }
            }
            Err(off) => {
                let _serial = self.serial.lock().await;
                {
                    let state = self.state();
                    if state.stopping || self.children.handed() {
                        return;
                    }
                }
                tracing::info!(?off, "the machine goes off");
                let _ = self.release().await;
                disks::turn(off);
            }
        }
    }

    async fn release(&self) -> bool {
        let left = self.services.stop().await;
        for service in &left {
            let said = format!(
                "the guest service {service} did not end within {}s of SIGKILL; the disks are let go without it",
                KILLED.as_secs()
            );
            self.log.write(Stream::Errors, said.as_bytes());
        }
        let mounted: Vec<Mount> = {
            let mut state = self.state();
            state.stopping = true;
            state.mounted.clone()
        };
        let dropped = self.state().dropped;
        let released = tokio::task::spawn_blocking(move || {
            nix::unistd::sync();
            for mount in mounted.iter().rev() {
                if let Err(error) = disks::let_go(Path::new(&mount.at)) {
                    tracing::warn!(at = %mount.at, %error, "cannot let go of a disk");
                }
            }
            if dropped && let Err(error) = disks::let_go(Path::new("/")) {
                tracing::warn!(%error, "cannot let go of the boot disk");
            }
        })
        .await;
        if let Err(error) = released {
            tracing::error!(%error, "cannot let go of the disks");
        }
        left.is_empty()
    }

    async fn stop(&self, grace: f64) -> StopAnswer {
        let _serial = self.serial.lock().await;
        let (pid, signal) = {
            let mut state = self.state();
            state.stopping = true;
            let signal = state
                .begun
                .as_ref()
                .and_then(|begun| StopSignal::of(begun).ok())
                .unwrap_or(StopSignal::TERM);
            (state.command.as_ref().map(|running| running.pid), signal)
        };
        let mut whole = true;
        if let Some(pid) = pid {
            let mut ends = self.ends.subscribe();
            let gone = |machine: &Self| machine.state().command.is_none();
            // SAFETY: kill takes plain numbers.
            unsafe { libc::kill(pid, signal.number()) };
            let pid = nix::unistd::Pid::from_raw(pid);
            let grace = Duration::try_from_secs_f64(grace).unwrap_or_default();
            let waited = tokio::time::timeout(grace, async {
                while !gone(self) {
                    if ends.changed().await.is_err() {
                        return;
                    }
                }
            })
            .await;
            if waited.is_err() {
                let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL);
                let killed = tokio::time::timeout(KILLED, async {
                    while !gone(self) {
                        if ends.changed().await.is_err() {
                            return;
                        }
                    }
                })
                .await;
                if killed.is_err() {
                    let said = format!(
                        "the command (pid {pid}) did not end within {}s of SIGKILL; the disks are let go without it",
                        KILLED.as_secs()
                    );
                    tracing::warn!("{said}");
                    self.log.write(Stream::Errors, said.as_bytes());
                    whole = false;
                }
            }
        }
        whole &= self.release().await;
        StopAnswer { stopped: whole }
    }

    fn logs(&self, request: &LogsRequest) -> BoxStream<Line> {
        let (lines, mut following) = self.log.read(request.tail);
        let follow = request.follow.unwrap_or(false);
        let (send, receive) = tokio::sync::mpsc::channel(256);
        tokio::spawn(async move {
            for line in lines {
                if send.send(Ok(line)).await.is_err() {
                    return;
                }
            }
            if !follow {
                return;
            }
            loop {
                match following.recv().await {
                    Ok(line) => {
                        if send.send(Ok(line)).await.is_err() {
                            return;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
            }
        });
        Box::pin(ReceiverStream::new(receive))
    }
}

pub struct Service(Arc<Machine>);

#[tonic::async_trait]
impl Init for Service {
    async fn begin(&self, request: Request<BeginRequest>) -> Result<Response<BeginAnswer>, Status> {
        self.0.begin(request.into_inner()).await.map(Response::new)
    }

    async fn exec(
        &self,
        request: Request<Streaming<ExecRequest>>,
    ) -> Result<Response<BoxStream<Written>>, Status> {
        crate::exec::exec(Arc::clone(&self.0), request.into_inner())
            .await
            .map(Response::new)
    }

    async fn join(
        &self,
        request: Request<Streaming<JoinRequest>>,
    ) -> Result<Response<BoxStream<Written>>, Status> {
        crate::exec::join(request.into_inner())
            .await
            .map(Response::new)
    }

    async fn tunnel(
        &self,
        request: Request<Streaming<TunnelRequest>>,
    ) -> Result<Response<BoxStream<Chunk>>, Status> {
        crate::tunnel::tunnel(&self.0, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn listen(
        &self,
        request: Request<ListenRequest>,
    ) -> Result<Response<BoxStream<ListenAnswer>>, Status> {
        crate::tunnel::listen(&self.0, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn accept(
        &self,
        request: Request<Streaming<AcceptRequest>>,
    ) -> Result<Response<BoxStream<Chunk>>, Status> {
        crate::tunnel::accept(&self.0, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn logs(
        &self,
        request: Request<LogsRequest>,
    ) -> Result<Response<BoxStream<Line>>, Status> {
        Ok(Response::new(self.0.logs(request.get_ref())))
    }

    async fn call(
        &self,
        request: Request<Streaming<CallRequest>>,
    ) -> Result<Response<BoxStream<virtax_init_proto::init::Chunk>>, Status> {
        self.0.services.call(request.into_inner()).await
    }

    async fn told(&self, request: Request<ToldRequest>) -> Result<Response<ToldAnswer>, Status> {
        let moment = Hook::try_from(request.get_ref().moment)
            .map_err(|_| Status::invalid_argument("no such moment"))?;
        Ok(Response::new(self.0.services.told(moment).await))
    }

    async fn stop(&self, request: Request<StopRequest>) -> Result<Response<StopAnswer>, Status> {
        Ok(Response::new(self.0.stop(request.get_ref().grace).await))
    }
}

#[cfg(test)]
mod ending;

#[cfg(test)]
mod writing {
    use std::os::unix::fs::MetadataExt;

    use super::*;

    fn file(path: &str, bytes: &[u8], mode: Option<u32>) -> virtax_init_proto::init::File {
        virtax_init_proto::init::File {
            path: path.into(),
            bytes: bytes.to_vec(),
            mode,
            user: None,
        }
    }

    #[test]
    fn a_file_is_only_ever_seen_whole_and_with_its_own_mode() {
        let root = tempfile::tempdir().unwrap();
        write_file(
            root.path(),
            &file("/run/secrets/token", b"first", Some(0o600)),
        )
        .unwrap();
        let path = root.path().join("run/secrets/token");
        let first = std::fs::metadata(&path).unwrap();
        assert_eq!(first.mode() & 0o777, 0o600);
        assert_eq!(std::fs::read(&path).unwrap(), b"first");

        write_file(
            root.path(),
            &file("/run/secrets/token", b"second", Some(0o600)),
        )
        .unwrap();
        let second = std::fs::metadata(&path).unwrap();
        assert_ne!(
            first.ino(),
            second.ino(),
            "a rewrite replaces the file at once"
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"second");
        let left: Vec<_> = std::fs::read_dir(root.path().join("run/secrets"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(left, vec![std::ffi::OsString::from("token")]);
    }

    #[test]
    fn a_file_whose_way_runs_through_a_link_someone_else_put_there_is_not_written() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("home/ada")).unwrap();
        std::fs::create_dir(root.path().join("etc")).unwrap();
        std::os::unix::fs::symlink("../../etc", root.path().join("home/ada/.config")).unwrap();
        let refused = write_file(
            root.path(),
            &file("/home/ada/.config/token", b"secret", Some(0o600)),
        )
        .expect_err("the way cannot be trusted");
        assert_eq!(
            refused.to_string(),
            "the file /home/ada/.config/token is not written: the way to /home/ada/.config \
             cannot be trusted: /home/ada/.config is a link in a directory someone other than \
             root can change"
        );
        assert_eq!(
            std::fs::read_dir(root.path().join("etc")).unwrap().count(),
            0
        );
    }

    /// The session's user of the race below, and how many times init writes.
    const NOBODY: (u32, u32) = (65534, 65534);
    const RACE_ROUNDS: usize = 3000;
    const RACE_FOR: std::time::Duration = std::time::Duration::from_secs(3);

    /// Turns `.config` from a directory into a link to `etc` and back, as fast
    /// as it can, until told to stop.
    const ATTACKER: &str = r#"
import itertools, os, sys
home, stop, started = sys.argv[1:4]
config = os.path.join(home, ".config")
for turn in itertools.count():
    if turn == 1:
        open(started, "w").close()
    if os.path.exists(stop):
        break
    try:
        if os.path.islink(config):
            os.unlink(config)
        elif os.path.exists(config):
            os.rename(config, os.path.join(home, "moved-%d" % turn))
    except OSError:
        pass
    try:
        if turn % 2:
            os.symlink("../../etc", config)
        else:
            os.mkdir(config)
    except OSError:
        pass
"#;

    #[test]
    #[ignore = "needs root: ./check runs it with sudo"]
    fn as_root_a_user_racing_the_way_to_a_file_never_has_it_written_elsewhere() {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::process::CommandExt;
        assert_eq!(
            std::fs::metadata("/proc/self").unwrap().uid(),
            0,
            "the test acts as two users, so it runs as root"
        );
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let home = root.path().join("home/nobody");
        std::fs::create_dir_all(&home).unwrap();
        std::os::unix::fs::chown(&home, Some(NOBODY.0), Some(NOBODY.1)).unwrap();
        std::fs::create_dir(root.path().join("etc")).unwrap();
        let stop = root.path().join("stop");
        let mut attacker = std::process::Command::new("python3")
            .uid(NOBODY.0)
            .gid(NOBODY.1)
            .args([
                "-c".as_ref(),
                ATTACKER.as_ref(),
                home.as_os_str(),
                stop.as_os_str(),
                home.join("started").as_os_str(),
            ])
            .spawn()
            .unwrap();
        let waiting = std::time::Instant::now();
        while !home.join("started").exists() {
            assert!(
                waiting.elapsed() < std::time::Duration::from_secs(30),
                "the attacker starts"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let racing = std::time::Instant::now();
        let mut written = 0;
        let mut refused = 0;
        while written + refused < RACE_ROUNDS || racing.elapsed() < RACE_FOR {
            match write_file(
                root.path(),
                &file("/home/nobody/.config/token", b"secret", Some(0o600)),
            ) {
                Ok(()) => written += 1,
                Err(_) => refused += 1,
            }
        }
        std::fs::write(&stop, b"").unwrap();
        assert!(attacker.wait().unwrap().success());
        eprintln!(
            "{} rounds in {:?}: {written} written, {refused} refused",
            written + refused,
            racing.elapsed()
        );
        let leaked: Vec<_> = std::fs::read_dir(root.path().join("etc"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert!(
            leaked.is_empty(),
            "nothing is ever written through the link: {leaked:?}"
        );
    }

    fn me() -> User {
        let this = std::fs::metadata("/proc/self").unwrap();
        User {
            name: String::from("me"),
            identity: crate::spawn::Identity {
                uid: this.uid(),
                gid: this.gid(),
                groups: Vec::new(),
            },
            home: PathBuf::from("/"),
        }
    }

    #[test]
    fn a_users_runtime_directory_is_theirs_alone() {
        let root = tempfile::tempdir().unwrap();
        let user = me();
        runtime_directory_in(root.path(), &user).unwrap();
        let made =
            std::fs::symlink_metadata(root.path().join(format!("run/user/{}", user.identity.uid)))
                .unwrap();
        assert!(made.is_dir());
        assert_eq!(made.mode() & 0o7777, 0o700);
        assert_eq!(made.uid(), user.identity.uid);
    }

    #[test]
    fn a_link_put_at_a_users_runtime_directory_is_refused_and_left_alone() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let user = me();
        let elsewhere = root.path().join("elsewhere");
        std::fs::create_dir(&elsewhere).unwrap();
        std::fs::set_permissions(&elsewhere, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::create_dir_all(root.path().join("run/user")).unwrap();
        std::os::unix::fs::symlink(
            "../../elsewhere",
            root.path().join(format!("run/user/{}", user.identity.uid)),
        )
        .unwrap();
        runtime_directory_in(root.path(), &user).expect_err("a link is not followed");
        let left = std::fs::metadata(&elsewhere).unwrap();
        assert_eq!(
            left.mode() & 0o7777,
            0o755,
            "what the link points at is left alone"
        );
    }

    #[test]
    fn a_file_without_a_mode_is_readable_by_all() {
        let root = tempfile::tempdir().unwrap();
        write_file(root.path(), &file("/etc/motd", b"hello", None)).unwrap();
        let written = std::fs::metadata(root.path().join("etc/motd")).unwrap();
        assert_eq!(written.mode() & 0o777, 0o644);
    }
}

#[cfg(test)]
mod handed;
