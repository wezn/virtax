use std::collections::HashMap;
use std::fmt::Write;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use nix::sys::socket::{getsockopt, sockopt::PeerCredentials};
use sha2::{Digest, Sha256};
use tokio::io::unix::AsyncFd;
use tonic::transport::server::UdsConnectInfo;
use tonic::{Request, Response, Status};
use virtax_machine::{BlockName, VolumeName};
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use crate::engine::{Disk, Engine, EngineError};
use crate::link::Link;
use crate::vhost;

const SOCKET_NAME: usize = 32;
const SOCKET_PATH: usize = 107;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Pid(i32);

impl std::fmt::Display for Pid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

struct Ending {
    stop: EventFd,
    stopped: AtomicBool,
    connection: Mutex<Option<UnixStream>>,
    channel: vhost::Channel,
    mapped: Arc<vhost::Mapped>,
}

impl Ending {
    fn end(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.mapped.let_go();
        if let Err(error) = self.stop.write(1) {
            tracing::error!(%error, "cannot stop serving a volume");
        }
        if let Some(connection) = locked(&self.connection).as_ref() {
            let _ = connection.shutdown(std::net::Shutdown::Both);
        }
    }
}

struct Attachment {
    pid: Pid,
    generation: u64,
    /// The number the last Attach of this vmm was answered, which a Detach
    /// names: a new one at every Attach, also by a vmm that has the volume.
    number: u64,
    ending: Arc<Ending>,
    thread: Option<JoinHandle<()>>,
    watcher: Option<tokio::task::AbortHandle>,
}

/// How long a stop waits for the serving threads of all its attachments.
pub const SERVED: Duration = Duration::from_secs(5);

impl Attachment {
    fn end(self) {
        self.ending.end();
        self.wait(Instant::now() + SERVED);
    }

    /// Waits until `until` for its serving thread, once its ending is told;
    /// a thread still working then is left to end by itself.
    fn wait(mut self, until: Instant) {
        if let Some(thread) = self.thread.take() {
            while !thread.is_finished() && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(10));
            }
            match thread.is_finished() {
                true => {
                    let _ = thread.join();
                }
                false => {
                    tracing::warn!(pid = %self.pid, "the volume's serving thread still waits for requests in flight; the machine's memory is let go and the thread is left to end by itself")
                }
            }
        }
    }
}

impl Drop for Attachment {
    fn drop(&mut self) {
        if let Some(watcher) = self.watcher.take() {
            watcher.abort();
        }
    }
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

struct Inner {
    engine: Arc<Engine>,
    link: Arc<Link>,
    watcher: Arc<vhost::Watcher>,
    vhost: PathBuf,
    queues: u16,
    attached: Mutex<HashMap<VolumeName, Attachment>>,
    generations: AtomicU64,
    changing: tokio::sync::Mutex<()>,
}

impl Inner {
    fn release(&self, volume: &VolumeName, generation: u64) -> Option<Attachment> {
        let mut attached = locked(&self.attached);
        match attached.get(volume) {
            Some(attachment) if attachment.generation == generation => attached.remove(volume),
            _ => None,
        }
    }
}

pub struct Blocks {
    inner: Arc<Inner>,
}

impl Blocks {
    pub fn open_count(&self) -> u64 {
        locked(&self.inner.attached).len() as u64
    }
}

#[derive(Debug, thiserror::Error)]
enum Cause {
    #[error("the storage server is stopping")]
    Stopping,
    #[error("the socket's path is too long for a unix socket: {0}")]
    LongPath(String),
    #[error(transparent)]
    Io(std::io::Error),
    #[error(transparent)]
    Engine(EngineError),
}

#[derive(Debug, thiserror::Error)]
enum Refused {
    #[error("no such volume")]
    NoSuchVolume,
    #[error("the volume cannot be served now")]
    CannotServe(#[source] Cause),
    #[error("the caller cannot be told apart from other programs on the worker")]
    UnknownCaller,
}

impl From<Cause> for Refused {
    fn from(cause: Cause) -> Self {
        Self::CannotServe(cause)
    }
}

fn io(error: std::io::Error) -> Refused {
    Refused::CannotServe(Cause::Io(error))
}

impl Refused {
    fn status(&self, volume: &VolumeName) -> Status {
        let volume = volume.as_str().to_owned();
        match self {
            Self::NoSuchVolume => virtax_program::failure(
                tonic::Code::NotFound,
                self,
                "virtax.storage.NoSuchVolume",
                &crate::NoSuchVolume { volume },
            ),
            Self::CannotServe(cause) => {
                tracing::warn!(%volume, %cause, "a volume cannot be served");
                virtax_program::failure(
                    tonic::Code::Unavailable,
                    self,
                    "virtax.storage.CannotServe",
                    &crate::CannotServe { volume },
                )
            }
            Self::UnknownCaller => virtax_program::failure(
                tonic::Code::PermissionDenied,
                self,
                "virtax.storage.UnknownCaller",
                &crate::UnknownCaller {},
            ),
        }
    }
}

fn peer<T>(request: &Request<T>) -> Result<Pid, Refused> {
    request
        .extensions()
        .get::<UdsConnectInfo>()
        .and_then(|info| info.peer_cred)
        .and_then(|credentials| credentials.pid())
        .map(Pid)
        .ok_or(Refused::UnknownCaller)
}

pub fn socket_name(volume: &VolumeName) -> String {
    let digest = Sha256::digest(volume.as_str().as_bytes());
    let mut name = String::with_capacity(SOCKET_NAME + 5);
    for byte in &digest[..SOCKET_NAME / 2] {
        let _ = write!(name, "{byte:02x}");
    }
    name.push_str(".sock");
    name
}

pub fn socket(vhost: &Path, volume: &VolumeName) -> PathBuf {
    vhost.join(socket_name(volume))
}

fn pidfd(pid: Pid) -> std::io::Result<OwnedFd> {
    // SAFETY: pidfd_open takes a pid and flags and returns a new descriptor or -1.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid.0, 0) };
    match i32::try_from(fd) {
        Ok(fd) if fd >= 0 => {
            // SAFETY: the kernel just returned this descriptor, and nothing else owns it.
            Ok(unsafe { OwnedFd::from_raw_fd(fd) })
        }
        _ => Err(std::io::Error::last_os_error()),
    }
}

impl Blocks {
    pub fn new(
        engine: Arc<Engine>,
        link: Arc<Link>,
        watcher: Arc<vhost::Watcher>,
        vhost: PathBuf,
        queues: u16,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                engine,
                link,
                watcher,
                vhost,
                queues,
                attached: Mutex::new(HashMap::new()),
                generations: AtomicU64::new(started_numbering()),
                changing: tokio::sync::Mutex::new(()),
            }),
        }
    }

    pub fn stop(&self) {
        let all: Vec<Attachment> = locked(&self.inner.attached)
            .drain()
            .map(|(_, a)| a)
            .collect();
        // Every attachment is told to end first, then all are waited for
        // within one bound, so however many are stuck the stop waits once.
        for attachment in &all {
            attachment.ending.end();
        }
        let until = Instant::now() + SERVED;
        for attachment in all {
            attachment.wait(until);
        }
    }

    /// How many queues of `volume`'s vmm run now, taking requests: none
    /// when no vmm has it.
    pub fn rings(&self, volume: &VolumeName) -> usize {
        locked(&self.inner.attached)
            .get(volume)
            .map_or(0, |attachment| attachment.ending.mapped.rings())
    }

    pub fn let_go(&self, volume: &VolumeName) {
        let attachment = locked(&self.inner.attached).remove(volume);
        if let Some(attachment) = attachment {
            tracing::warn!(%volume, pid = %attachment.pid, "the volume is dropped while a vmm has it; it is no longer served, and its vmm must attach again to have it back");
            attachment.end();
        }
    }

    pub fn grown(&self, volume: &VolumeName) {
        let ending = locked(&self.inner.attached)
            .get(volume)
            .map(|attachment| attachment.ending.clone());
        let Some(ending) = ending else {
            return;
        };
        match ending.channel.config_changed() {
            Ok(true) => tracing::info!(%volume, "the vmm is told that the volume grew"),
            Ok(false) => {
                tracing::warn!(%volume, "the vmm gave no channel to be told on; its machine sees the new size once it reads the disk's configuration again")
            }
            Err(error) => {
                tracing::warn!(%volume, %error, "the vmm cannot be told that the volume grew")
            }
        }
    }

    /// Serves `volume` to the vmm `pid` and answers the attachment's number:
    /// never 0, and greater than any answered before, also by this storage
    /// server before it was started again. A vmm that has the volume already
    /// keeps its link and gets a new number, so that a Detach of the number it
    /// had, still on its way, lets go of nothing.
    async fn attach(&self, pid: Pid, volume: VolumeName, block: BlockName) -> Result<u64, Refused> {
        let engine = self.inner.engine.clone();
        let warming = volume.clone();
        let disk = tokio::task::spawn_blocking(move || engine.warm(&warming))
            .await
            .map_err(|_| Cause::Stopping)?
            .map_err(|error| match error {
                EngineError::NoSuchVolume(_) => Refused::NoSuchVolume,
                EngineError::Unanswered(_) | EngineError::Stopped => Cause::Stopping.into(),
                other => Cause::Engine(other).into(),
            })?;
        let _changing = self.inner.changing.lock().await;
        let earlier = {
            let mut attached = locked(&self.inner.attached);
            match attached.get_mut(&volume) {
                Some(attachment) if attachment.pid == pid => {
                    attachment.number = self.inner.generations.fetch_add(1, Ordering::Relaxed) + 1;
                    tracing::info!(%volume, %pid, attachment = attachment.number, "the vmm attaches again: the same link is served under a new number");
                    return Ok(attachment.number);
                }
                Some(_) => attached.remove(&volume),
                None => None,
            }
        };
        if let Some(earlier) = earlier {
            tracing::info!(%volume, earlier = %earlier.pid, %pid, "another vmm takes the volume");
            tokio::task::spawn_blocking(move || earlier.end())
                .await
                .map_err(|_| Cause::Stopping)?;
        }
        let process = pidfd(pid).map_err(io)?;
        let generation = self.inner.generations.fetch_add(1, Ordering::Relaxed);
        let path = socket(&self.inner.vhost, &volume);
        if path.as_os_str().len() > SOCKET_PATH {
            return Err(Cause::LongPath(path.display().to_string()).into());
        }
        std::fs::create_dir_all(&self.inner.vhost).map_err(io)?;
        match std::fs::remove_file(&path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(io(error));
            }
            _ => {}
        }
        let listener = UnixListener::bind(&path).map_err(io)?;
        listener.set_nonblocking(true).map_err(io)?;
        let ending = Arc::new(Ending {
            stop: EventFd::new(EFD_NONBLOCK).map_err(io)?,
            stopped: AtomicBool::new(false),
            connection: Mutex::new(None),
            channel: vhost::Channel::default(),
            mapped: Arc::new(vhost::Mapped::default()),
        });
        let held = disk.held();
        let serving = Serving {
            inner: self.inner.clone(),
            volume: volume.clone(),
            block,
            pid,
            generation,
            disk,
            listener,
            path,
            ending: ending.clone(),
        };
        let thread = std::thread::Builder::new()
            .name("virtax-blk".into())
            .spawn(move || serving.run())
            .map_err(io)?;
        let watcher = watch(self.inner.clone(), volume.clone(), generation, process);
        locked(&self.inner.attached).insert(
            volume.clone(),
            Attachment {
                pid,
                generation,
                number: generation + 1,
                ending,
                thread: Some(thread),
                watcher: Some(watcher),
            },
        );
        tracing::info!(%volume, %pid, attachment = generation + 1, "attached");
        self.inner
            .link
            .attached_unsaid(&volume, self.inner.engine.live_of(&volume), held);
        Ok(generation + 1)
    }

    /// Lets go of the attachment numbered `named` of `volume` (its current
    /// one for 0), and answers whether a later attachment had superseded the
    /// one named, which is then left as it is.
    async fn detach(&self, pid: Pid, volume: VolumeName, named: u64) -> Result<bool, Refused> {
        let _changing = self.inner.changing.lock().await;
        let attachment = {
            let mut attached = locked(&self.inner.attached);
            let current = attached.get(&volume).map(|attachment| attachment.number);
            if named != 0 && current != Some(named) {
                tracing::info!(%volume, %pid, named, ?current, "a detach of an attachment a later one superseded lets nothing go");
                return Ok(true);
            }
            match attached.get(&volume) {
                Some(attachment) if attachment.pid == pid => attached.remove(&volume),
                _ => None,
            }
        }
        .ok_or(Refused::NoSuchVolume)?;
        tokio::task::spawn_blocking(move || attachment.end())
            .await
            .map_err(|_| Cause::Stopping)?;
        tracing::info!(%volume, %pid, "detached");
        if let Some(disk) = self.inner.engine.disk(&volume) {
            disk.log_chunks();
        }
        Ok(false)
    }
}

/// Where this storage server's attachment numbers begin: the time in
/// nanoseconds since the epoch, so that they go on growing across a restart.
fn started_numbering() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |since| {
            u64::try_from(since.as_nanos()).unwrap_or(u64::MAX / 2)
        })
}

fn watch(
    inner: Arc<Inner>,
    volume: VolumeName,
    generation: u64,
    process: OwnedFd,
) -> tokio::task::AbortHandle {
    tokio::spawn(async move {
        // SAFETY: the pidfd is owned by the AsyncFd alone and is neither replaced nor closed while
        // it is registered.
        match unsafe { AsyncFd::register(process) } {
            Ok(process) => {
                if let Err(error) = process.readable().await {
                    tracing::warn!(%error, "cannot watch a vmm");
                    return;
                }
            }
            Err(error) => {
                tracing::warn!(%error, "cannot watch a vmm");
                return;
            }
        }
        if let Some(attachment) = inner.release(&volume, generation) {
            tracing::info!(%volume, pid = %attachment.pid, "the vmm is gone; the volume is let go");
            let _ = tokio::task::spawn_blocking(move || attachment.end()).await;
            if let Some(disk) = inner.engine.disk(&volume) {
                disk.log_chunks();
            }
        }
    })
    .abort_handle()
}

struct Serving {
    inner: Arc<Inner>,
    volume: VolumeName,
    block: BlockName,
    pid: Pid,
    generation: u64,
    disk: Arc<Disk>,
    listener: UnixListener,
    path: PathBuf,
    ending: Arc<Ending>,
}

impl Serving {
    fn run(self) {
        if let Some(stream) = self.accept() {
            tracing::info!(volume = %self.volume, pid = %self.pid, "the vmm connected");
            let id = vhost::id(self.block.as_str());
            match vhost::serve(
                stream,
                self.disk.clone(),
                id,
                self.inner.queues,
                vhost::Around {
                    channel: &self.ending.channel,
                    watcher: &self.inner.watcher,
                    volume: self.volume.as_str(),
                    mapped: &self.ending.mapped,
                },
            ) {
                Ok(()) => tracing::info!(volume = %self.volume, "the vmm disconnected"),
                Err(error) => {
                    tracing::warn!(volume = %self.volume, %error, "the vmm's connection ended")
                }
            }
        }
        if let Err(error) = std::fs::remove_file(&self.path) {
            tracing::warn!(path = %self.path.display(), %error, "cannot remove a volume's socket");
        }
        drop(self.inner.release(&self.volume, self.generation));
    }

    fn accept(&self) -> Option<UnixStream> {
        loop {
            let mut polled = [
                libc::pollfd {
                    fd: self.listener.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: self.ending.stop.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: polled is an array of two pollfd that outlives the call.
            let polling = unsafe { libc::poll(polled.as_mut_ptr(), 2, -1) };
            if polling < 0 {
                if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                tracing::error!(volume = %self.volume, "cannot wait for the vmm");
                return None;
            }
            if polled[1].revents != 0 {
                return None;
            }
            let stream = match self.listener.accept() {
                Ok((stream, _)) => stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(error) => {
                    tracing::warn!(volume = %self.volume, %error, "cannot accept a connection");
                    continue;
                }
            };
            let from =
                getsockopt(&stream, PeerCredentials).map(|credentials| Pid(credentials.pid()));
            match from {
                Ok(from) if from == self.pid => {}
                Ok(from) => {
                    tracing::warn!(volume = %self.volume, %from, attached = %self.pid, "a connection from another process is refused");
                    continue;
                }
                Err(error) => {
                    tracing::warn!(volume = %self.volume, %error, "a connection whose process cannot be told is refused");
                    continue;
                }
            }
            if let Err(error) = stream.set_nonblocking(false) {
                tracing::warn!(volume = %self.volume, %error, "cannot use a connection");
                continue;
            }
            let mut connection = locked(&self.ending.connection);
            if self.ending.stopped.load(Ordering::SeqCst) {
                return None;
            }
            match stream.try_clone() {
                Ok(clone) => *connection = Some(clone),
                Err(error) => {
                    tracing::warn!(volume = %self.volume, %error, "cannot use a connection");
                    continue;
                }
            }
            return Some(stream);
        }
    }
}

fn block_name(volume: &VolumeName, given: &str) -> BlockName {
    if given.is_empty() {
        tracing::warn!(%volume, "the vmm named no block; the volume's name is the serial number");
        BlockName::from(volume.as_str())
    } else {
        BlockName::from(given)
    }
}

#[tonic::async_trait]
impl crate::storage_server::Storage for Blocks {
    async fn serving(
        &self,
        _: Request<crate::ServingRequest>,
    ) -> Result<Response<crate::ServingAnswer>, Status> {
        let names = |volumes: Vec<VolumeName>| -> Vec<String> {
            volumes.into_iter().map(String::from).collect()
        };
        let poisoned = |poisoned: crate::engine::Poisoned| Status::internal(poisoned.to_string());
        let mut attached: Vec<VolumeName> = self
            .inner
            .attached
            .lock()
            .map_err(|_| poisoned(crate::engine::Poisoned("attached volumes")))?
            .keys()
            .cloned()
            .collect();
        attached.sort();
        Ok(Response::new(crate::ServingAnswer {
            warm: names(self.inner.engine.warm_volumes().map_err(poisoned)?),
            followed: names(self.inner.engine.followed_volumes().map_err(poisoned)?),
            attached: names(attached),
        }))
    }

    async fn attach(
        &self,
        request: Request<crate::AttachRequest>,
    ) -> Result<Response<crate::AttachAnswer>, Status> {
        let volume = VolumeName::from(request.get_ref().volume.clone());
        let block = block_name(&volume, &request.get_ref().r#as);
        let attached = async {
            let pid = peer(&request)?;
            Blocks::attach(self, pid, volume.clone(), block).await
        }
        .await;
        let attachment = attached.map_err(|refused| refused.status(&volume))?;
        Ok(Response::new(crate::AttachAnswer {
            attached: volume.into(),
            attachment,
        }))
    }

    async fn detach(
        &self,
        request: Request<crate::DetachRequest>,
    ) -> Result<Response<crate::DetachAnswer>, Status> {
        let volume = VolumeName::from(request.get_ref().volume.clone());
        let named = request.get_ref().attachment;
        let detached = async {
            let pid = peer(&request)?;
            Blocks::detach(self, pid, volume.clone(), named).await
        }
        .await;
        let superseded = detached.map_err(|refused| refused.status(&volume))?;
        Ok(Response::new(crate::DetachAnswer {
            detached: volume.into(),
            superseded,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage_server::Storage as _;

    struct Plenty;

    impl vhost::Room for Plenty {
        fn free(&self) -> std::io::Result<vhost::Free> {
            Ok(vhost::Free {
                free: 1 << 40,
                total: 1 << 40,
            })
        }
    }

    fn poisoned<T: Send>(mutex: &Mutex<T>) {
        std::thread::scope(|scope| {
            let _ = scope
                .spawn(|| {
                    let _held = mutex.lock();
                    panic!("a panic while the lock is held");
                })
                .join();
        });
        assert!(mutex.is_poisoned());
    }

    /// A storage server whose engine or attachments a panic left half
    /// changed answers no list of what it serves, never an empty one: an
    /// empty answer is the one that lets a rollout go on.
    #[tokio::test]
    async fn a_storage_server_with_a_poisoned_lock_does_not_say_it_serves_nothing() {
        let directory = tempfile::tempdir().unwrap();
        let link = crate::link::Link::new();
        let engine = crate::engine::Engine::new(crate::engine::EngineConfig {
            node: crate::engine::NodeName::from("worker-test"),
            local: directory.path().to_path_buf(),
            pools: std::collections::HashMap::new(),
            chunk: crate::engine::CHUNK,
            segment: crate::engine::SEGMENT,
            cluster: link.clone(),
            pieces: 4,
        })
        .unwrap();
        let blocks = Blocks::new(
            engine.clone(),
            link.clone(),
            vhost::Watcher::start(Arc::new(Plenty), vhost::BUDGET).unwrap(),
            directory.path().join("vhost"),
            1,
        );
        let answer = blocks
            .serving(Request::new(crate::ServingRequest {}))
            .await
            .expect("answered")
            .into_inner();
        assert!(answer.warm.is_empty() && answer.followed.is_empty() && answer.attached.is_empty());
        poisoned(&blocks.inner.attached);
        let refused = blocks
            .serving(Request::new(crate::ServingRequest {}))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Internal, "{refused:?}");
        assert!(engine.warm_volumes().is_ok() && engine.followed_volumes().is_ok());
    }

    #[test]
    fn the_serial_number_is_the_block_name_the_vmm_gives() {
        let volume = VolumeName::from("dsk_a91xz-live-0123456789");
        assert_eq!(
            &vhost::id(block_name(&volume, "boot").as_str())[..5],
            b"boot\0"
        );
        assert_eq!(
            vhost::id(block_name(&volume, "").as_str()),
            vhost::id(volume.as_str())
        );
    }

    #[test]
    fn a_caller_without_credentials_is_an_unknown_caller() {
        let refused = peer(&Request::new(())).unwrap_err();
        let status = refused.status(&VolumeName::from("any"));
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        let detail: Option<crate::UnknownCaller> =
            virtax_program::failure_detail(&status, "virtax.storage.UnknownCaller");
        assert_eq!(detail, Some(crate::UnknownCaller {}));
    }
}
