use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;

use tokio::sync::{broadcast, mpsc, watch};
use tokio_stream::wrappers::{BroadcastStream, WatchStream};
use tokio_stream::{Stream, StreamExt};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Response, Status, Streaming};
use virtax_machine::{
    Bytes, CannotSave, CannotStart, Machine, Most, NoBootBlock, OverMost, Phase, WrongPhase,
};
use virtax_program::failure;

use crate::assets::{SeenName, Shown, Ungained, Unmade, Unseen, Within};
use crate::fitting::{Fittings, Largest, Mismatch, Saved, Tap, TapName};
use crate::proto::{self, vmm_server};
use crate::storage::Storage;
use crate::vm::bus::lock;
use crate::vm::{
    Backing, Beginning, Ending, NotRestored, Prepared, Room, Setup, Shape, Unresizable, Vm,
};

const CONSOLE_BACKLOG: usize = 4096;
const TYPING_PAUSE: Duration = Duration::from_millis(2);

struct Held {
    machine: Machine,
    fittings: Fittings,
    phase: Phase,
    run: u64,
    boots: u64,
    vm: Option<Vm>,
    assets: Option<Shown>,
    channel: Option<(u64, tonic::transport::Channel)>,
    prepared: Option<(Prepared, mpsc::UnboundedReceiver<Ending>)>,
    /// The machine ended itself and its disks are being let go: it is not
    /// yet stopped, and nothing more may be done with it until it is.
    ending: bool,
}

enum Holding {
    Spare,
    Busy(Box<Held>),
}

struct Shared {
    ram_file: Option<PathBuf>,
    storage: Storage,
    assets: PathBuf,
    holding: Mutex<Holding>,
    /// Told whenever a machine that ended itself is stopped, for what waits
    /// for that without holding `holding`.
    ended: std::sync::Condvar,
    changes: watch::Sender<proto::HoldingAnswer>,
    out: mpsc::UnboundedSender<Vec<u8>>,
    runs: std::sync::atomic::AtomicU64,
    telemetry: Option<virtax_program::telemetry::VmmSink>,
}

#[derive(Clone)]
pub struct Orders {
    shared: Arc<Shared>,
    console: broadcast::Sender<Vec<u8>>,
    stopping: CancellationToken,
}

fn answer(holding: &Holding) -> proto::HoldingAnswer {
    proto::HoldingAnswer {
        holding: Some(match holding {
            Holding::Spare => proto::holding_answer::Holding::Spare(proto::Spare {}),
            Holding::Busy(held) => proto::holding_answer::Holding::Busy(Box::new(busy(held))),
        }),
    }
}

fn busy(held: &Held) -> proto::Busy {
    let shape = match (&held.vm, &held.prepared) {
        (Some(vm), _) => Some((vm.shape(), vm.shown().to_string())),
        (None, Some((prepared, _))) => Some((prepared.shape().clone(), String::new())),
        (None, None) => None,
    };
    let built = shape.map(|(shape, shown)| {
        Box::new(proto::AsBuilt {
            assets: held.assets.as_ref().map(|shown| shown.name().to_string()),
            shown,
            ..as_built(&shape)
        })
    });
    proto::Busy {
        holding: Some(held.machine.clone().into()),
        phase: virtax_machine::proto::Phase::from(held.phase).into(),
        boots: held.boots,
        built,
        prepared: held.prepared.is_some(),
        lost: held.vm.as_ref().map_or_else(Vec::new, Vm::lost),
        reset: held.vm.as_ref().map_or_else(Vec::new, Vm::reset),
    }
}

fn as_built(shape: &Shape) -> proto::AsBuilt {
    proto::AsBuilt {
        memory: shape.size,
        room_cpus: u32::from(shape.room.cpus),
        room_memory: shape.room.memory,
        queues: u32::from(shape.queues),
        present: shape
            .present
            .iter()
            .enumerate()
            .filter(|(_, present)| **present)
            .filter_map(|(id, _)| u32::try_from(id).ok())
            .collect(),
        reporting: shape.reporting,
        blocks: shape
            .blocks
            .iter()
            .map(|(name, queues)| proto::BlockQueues {
                name: name.clone(),
                queues: u32::from(*queues),
            })
            .collect(),
        assets: None,
        shown: String::new(),
    }
}

fn shape_of(built: &proto::AsBuilt) -> Result<Shape, Status> {
    let cpus = u8::try_from(built.room_cpus)
        .ok()
        .filter(|cpus| *cpus > 0)
        .ok_or_else(|| Status::invalid_argument("a machine is built with 1 to 255 processors"))?;
    let queues = u8::try_from(built.queues)
        .ok()
        .filter(|queues| *queues > 0)
        .ok_or_else(|| Status::invalid_argument("a machine's devices have 1 to 255 queues"))?;
    Ok(Shape {
        size: built.memory,
        queues,
        room: Room {
            cpus,
            memory: built.room_memory,
        },
        present: (0..u32::from(cpus))
            .map(|id| built.present.contains(&id))
            .collect(),
        reporting: built.reporting,
        blocks: {
            let mut blocks = built
                .blocks
                .iter()
                .map(|block| {
                    u16::try_from(block.queues)
                        .ok()
                        .filter(|queues| *queues > 0)
                        .map(|queues| (block.name.clone(), queues))
                        .ok_or_else(|| {
                            Status::invalid_argument("a disk's device has 1 to 65535 queues")
                        })
                })
                .collect::<Result<Vec<_>, Status>>()?;
            blocks.sort();
            blocks
        },
    })
}

fn not_as_built(prepared: &Shape) -> Status {
    failure(
        Code::FailedPrecondition,
        "the state is of a machine built otherwise than the one prepared",
        "virtax.vmm.NotAsBuilt",
        &proto::NotAsBuilt {
            prepared: Some(as_built(prepared)),
        },
    )
}

fn unoccupied() -> Status {
    failure(
        Code::FailedPrecondition,
        "this vmm has no machine",
        "virtax.vmm.Unoccupied",
        &proto::Unoccupied {},
    )
}

fn ending() -> Status {
    Status::failed_precondition(
        "the machine is ending: it ended itself, and its disks are being let go",
    )
}

fn wrong_phase(phase: Phase) -> Status {
    failure(
        Code::FailedPrecondition,
        WrongPhase { phase },
        "virtax.machine.WrongPhase",
        &virtax_machine::proto::WrongPhase {
            phase: virtax_machine::proto::Phase::from(phase).into(),
            toward: None,
        },
    )
}

fn over_most(most: Most) -> Status {
    failure(
        Code::InvalidArgument,
        OverMost { most },
        "virtax.machine.OverMost",
        &virtax_machine::proto::OverMost {
            most: Some(most.into()),
        },
    )
}

fn sized(held: &mut Held) {
    if let Some(vm) = &held.vm {
        let size = vm.size();
        held.machine.cpus = size.cpus;
        held.machine.memory = Bytes(size.memory);
    }
}

/// A machine that cannot run on because these blocks cannot be had back
/// from the storage server.
fn blocks_lost(lost: &[String]) -> Status {
    cannot_start(format!(
        "the block{} {} cannot be had back from the storage server",
        if lost.len() == 1 { "" } else { "s" },
        lost.join(", ")
    ))
}

fn cannot_start(why: String) -> Status {
    failure(
        Code::Unavailable,
        format!("{}: {why}", CannotStart { why: why.clone() }),
        "virtax.machine.CannotStart",
        &virtax_machine::proto::CannotStart { why },
    )
}

fn cannot_save(why: String) -> Status {
    failure(
        Code::Unavailable,
        format!("{}: {why}", CannotSave { why: why.clone() }),
        "virtax.machine.CannotSave",
        &virtax_machine::proto::CannotSave { why },
    )
}

fn no_assets() -> Status {
    failure(
        Code::FailedPrecondition,
        "the machine was given no assets",
        "virtax.vmm.NoAssets",
        &proto::NoAssets {},
    )
}

fn other_assets(taken: &SeenName, handed: Option<&SeenName>) -> Status {
    let said = match handed {
        Some(handed) => format!(
            "the state was taken on the assets {taken}, and the ones handed over with it are {handed}"
        ),
        None => {
            format!("the state was taken on the assets {taken}, and none were handed over with it")
        }
    };
    failure(
        Code::FailedPrecondition,
        said,
        "virtax.vmm.OtherAssets",
        &proto::OtherAssets {
            taken: taken.to_string(),
            handed: handed.map(ToString::to_string),
        },
    )
}

fn cannot_show(lacks: Vec<String>) -> Status {
    failure(
        Code::Unavailable,
        format!(
            "this host's processors lack what the machine's processors show it: {}",
            lacks.join(", ")
        ),
        "virtax.vmm.CannotShow",
        &proto::CannotShow { lacks },
    )
}

/// Whether a host that can show a machine `host` can show it `shown`, the
/// machine's own from where it started.
fn shows(shown: &crate::vm::arch::Shown, host: &crate::vm::arch::Shown) -> Result<(), Status> {
    match shown.lacks(host) {
        lacks if lacks.is_empty() => Ok(()),
        lacks => Err(cannot_show(lacks)),
    }
}

/// [`shows`] on this host; what this build cannot read, and a host whose KVM
/// cannot be asked, are not compared and left to the restore, in its own
/// words.
fn shows_here(shown: &str) -> Result<(), Status> {
    let shown: crate::vm::arch::Shown = match shown.parse() {
        Ok(shown) => shown,
        Err(error) => {
            tracing::warn!(
                %error,
                "what the machine is shown is not compared with this host before it is built: its restore decides whether it can run here"
            );
            return Ok(());
        }
    };
    match crate::vm::arch::Shown::here() {
        Ok(host) => shows(&shown, &host),
        Err(error) => {
            tracing::warn!(
                error = format!("{error:#}"),
                "what this host can show a machine is not known: the machine is not compared with it before it is built"
            );
            Ok(())
        }
    }
}

fn unseen(error: Unseen) -> Status {
    Status::unavailable(format!("{:#}", anyhow::Error::from(error)))
}

/// The assets a state named `taken` was taken on: the handed ones, the ones
/// made from the machine's directories, or the ones this worker kept under
/// that name, whichever is the very same; never others.
pub fn carried(
    fittings: &Fittings,
    taken: &SeenName,
    cache: &std::path::Path,
) -> Result<Shown, Status> {
    let found = found_for(fittings, taken, cache);
    match &found {
        Ok((_, from)) => {
            tracing::info!(assets = %taken, from = %from, "the machine is carried on over the very assets its state was taken on");
        }
        Err(status) => {
            tracing::warn!(assets = %taken, why = %status.message(), "the machine is not carried on: its state was taken on assets this vmm does not have");
        }
    }
    found.map(|(shown, _)| shown)
}

fn found_for(
    fittings: &Fittings,
    taken: &SeenName,
    cache: &std::path::Path,
) -> Result<(Shown, String), Status> {
    if let Some(seen) = &fittings.seen {
        if seen.assets != *taken {
            return Err(other_assets(taken, Some(&seen.assets)));
        }
        return Shown::open_as(&seen.file, taken)
            .map(|shown| {
                (
                    shown,
                    format!("the ones handed with it, {}", seen.file.display()),
                )
            })
            .map_err(|error| match error {
                Unmade::Unseen(Unseen::Other { found, .. }) => other_assets(taken, Some(&found)),
                error => unshown(error),
            });
    }
    let own = match &fittings.assets {
        Some(assets) => Some(assets.shown(cache).map_err(unshown)?),
        None => None,
    };
    if let Some(own) = own {
        if own.name() == taken {
            return Ok((
                own,
                "its own directories, which make the very same".to_owned(),
            ));
        }
        let kept_here = || {
            format!(
                "the ones this worker kept, its own directories making {}",
                own.name()
            )
        };
        return match Shown::kept(cache, taken) {
            Some(Ok(kept)) => Ok((kept, kept_here())),
            Some(Err(error)) => {
                tracing::warn!(assets = %taken, error = %anyhow::Error::from(error), "the assets kept under this name cannot be shown");
                Err(other_assets(taken, Some(own.name())))
            }
            None => Err(other_assets(taken, Some(own.name()))),
        };
    }
    match Shown::kept(cache, taken) {
        Some(Ok(kept)) => Ok((kept, "the ones this worker kept".to_owned())),
        Some(Err(error)) => Err(unshown(error)),
        None => Err(other_assets(taken, None)),
    }
}

/// The assets the state in `fittings` was taken on, for a machine that has
/// assets; refused when such a state names none, for it could only be
/// carried on over other assets than it was taken on.
fn taken_on(fittings: &Fittings) -> Result<Option<SeenName>, Status> {
    let Some(saved) = fittings.state.as_ref() else {
        return Ok(None);
    };
    let Ok(state) = crate::saved::decode(&saved.0) else {
        return Ok(None);
    };
    if state.assets.is_empty() {
        return match fittings.assets.is_some() {
            true => Err(failure(
                Code::FailedPrecondition,
                "the state names no assets: it was saved before states named the assets they were taken on, and it is carried on over no others",
                "virtax.vmm.OtherAssets",
                &proto::OtherAssets {
                    taken: String::new(),
                    handed: None,
                },
            )),
            false => Ok(None),
        };
    }
    match state.assets.parse() {
        Ok(name) => Ok(Some(name)),
        Err(error) => Err(Status::invalid_argument(format!(
            "the state names its assets wrongly: {error}"
        ))),
    }
}

fn ungained(at: &str, error: Ungained) -> Status {
    match error {
        Ungained::AlreadyThere => failure(
            Code::FailedPrecondition,
            Ungained::AlreadyThere,
            "virtax.vmm.AlreadyThere",
            &proto::AlreadyThere { at: at.to_owned() },
        ),
        Ungained::Full(_) => failure(
            Code::ResourceExhausted,
            error,
            "virtax.vmm.AssetsFull",
            &proto::AssetsFull { at: at.to_owned() },
        ),
        Ungained::Unreadable(_) | Ungained::Special { .. } => {
            bad_place(at, format!("{:#}", anyhow::Error::from(error)))
        }
        Ungained::Unwritable(_) => Status::internal(format!("{:#}", anyhow::Error::from(error))),
    }
}

fn bad_place(at: &str, reason: impl std::fmt::Display) -> Status {
    failure(
        Code::InvalidArgument,
        reason,
        "virtax.vmm.BadPlace",
        &proto::BadPlace { at: at.to_owned() },
    )
}

fn unshown(error: Unmade) -> Status {
    Status::unavailable(format!("{:#}", anyhow::Error::from(error)))
}

impl Held {
    fn shown(&mut self, cache: &std::path::Path) -> Result<Option<&mut Shown>, Unmade> {
        let Some(assets) = &self.fittings.assets else {
            return Ok(None);
        };
        let shown = match self.assets.take() {
            Some(shown) => shown,
            None => assets.shown(cache)?,
        };
        Ok(Some(self.assets.insert(shown)))
    }
}

impl Orders {
    pub fn new(storage: Storage, assets: PathBuf, stopping: CancellationToken) -> Self {
        Self::with_telemetry(storage, assets, stopping, None)
    }

    pub fn with_telemetry(
        storage: Storage,
        assets: PathBuf,
        stopping: CancellationToken,
        telemetry: Option<virtax_program::telemetry::VmmSink>,
    ) -> Self {
        Self::configured(storage, assets, stopping, telemetry, None)
    }

    pub fn configured(
        storage: Storage,
        assets: PathBuf,
        stopping: CancellationToken,
        telemetry: Option<virtax_program::telemetry::VmmSink>,
        ram_file: Option<PathBuf>,
    ) -> Self {
        let (out, mut written) = mpsc::unbounded_channel::<Vec<u8>>();
        let (console, _) = broadcast::channel(CONSOLE_BACKLOG);
        let forwarding = console.clone();
        tokio::spawn(async move {
            while let Some(mut bytes) = written.recv().await {
                while let Ok(more) = written.try_recv() {
                    bytes.extend_from_slice(&more);
                }
                let _ = forwarding.send(bytes);
            }
        });
        let holding = Holding::Spare;
        let (changes, _) = watch::channel(answer(&holding));
        Self {
            shared: Arc::new(Shared {
                ram_file,
                storage,
                assets,
                holding: Mutex::new(holding),
                ended: std::sync::Condvar::new(),
                changes,
                out,
                runs: std::sync::atomic::AtomicU64::new(0),
                telemetry,
            }),
            console,
            stopping,
        }
    }

    async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Arc<Shared>) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let shared = self.shared.clone();
        tokio::task::spawn_blocking(move || work(&shared))
            .await
            .map_err(|error| Status::internal(format!("an order failed: {error}")))?
    }

    async fn politely(&self, grace: Duration) -> Result<Option<Response<proto::Busy>>, Status> {
        let run = self
            .blocking(move |shared| {
                let holding = shared.settled("a stop asked gently");
                let Holding::Busy(held) = &*holding else {
                    return Err(unoccupied());
                };
                match (held.phase, &held.vm) {
                    (Phase::Running, Some(vm)) => {
                        vm.press_power().map_err(|error| {
                            Status::unavailable(format!("cannot press the machine's power button: {error}"))
                        })?;
                        tracing::info!(machine = %held.machine.id, ?grace, "the machine's power button is pressed");
                        Ok(Some(held.run))
                    }
                    _ => Ok(None),
                }
            })
            .await?;
        let Some(run) = run else {
            return Ok(None);
        };
        let deadline = tokio::time::Instant::now() + grace;
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let off = self
                .blocking(move |shared| match &*lock(&shared.holding) {
                    Holding::Busy(held) if held.ending => Ok(None),
                    Holding::Busy(held) if held.run == run && held.phase == Phase::Running => {
                        Ok(None)
                    }
                    Holding::Busy(held) => Ok(Some(busy(held))),
                    Holding::Spare => Err(unoccupied()),
                })
                .await?;
            if let Some(answer) = off {
                tracing::info!("the machine powered itself off when asked");
                return Ok(Some(Response::new(answer)));
            }
        }
        tracing::info!("the machine did not power itself off in its grace; it is ended");
        Ok(None)
    }

    pub async fn finish(&self) {
        let _ = self
            .blocking(|shared| {
                if let Holding::Busy(held) = &mut *lock(&shared.holding)
                    && held.vm.take().is_some()
                {
                    tracing::info!(machine = %held.machine.id, "the vmm ends, and its machine with it");
                }
                Ok(())
            })
            .await;
    }
}

impl Shared {
    fn publish(&self, holding: &Holding) {
        let current = answer(holding);
        self.changes.send_if_modified(|seen| {
            let changed = *seen != current;
            *seen = current;
            changed
        });
    }

    fn backing(&self, held: &Held) -> anyhow::Result<Backing> {
        if let Some(path) = &self.ram_file {
            anyhow::ensure!(
                held.fittings.memory.is_none(),
                "cannot combine a local RAM file with module memory"
            );
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .with_context(|| format!("opening local RAM file {}", path.display()))?;
            anyhow::ensure!(
                file.metadata()?.is_file(),
                "RAM backing must be a regular file"
            );
            file.try_lock()
                .context("local RAM file is already in use")?;
            Ok(Backing::File(Arc::new(file)))
        } else if let Some(name) = &held.fittings.memory
            && let Some(files) = virtax_storage::memory::files::Files::selected()?
        {
            let file = files
                .take(name.as_str(), false)
                .context("cannot take the machine's RAM file")?;
            Ok(Backing::WorkerFile(Arc::new(file)))
        } else {
            Ok(held
                .fittings
                .memory
                .clone()
                .map_or(Backing::Plain, Backing::Module))
        }
    }

    fn boot(
        self: &Arc<Self>,
        held: &mut Held,
        state: Option<&Saved>,
        paused: bool,
    ) -> anyhow::Result<()> {
        let named: Vec<&str> = held
            .fittings
            .taps
            .values()
            .map(|tap| tap.tap.as_str())
            .collect();
        let began = std::time::Instant::now();
        crate::vm::virtio::tap::keep_only(&named);
        let (endings, ended) = mpsc::unbounded_channel();
        let assets = held
            .shown(&self.assets)
            .context("cannot make the machine's assets")?
            .map(|shown| shown.mapping());
        let shown_us = began.elapsed().as_micros();
        let memory = self.backing(held)?;
        let setup = Setup {
            machine: &held.machine,
            fittings: &held.fittings,
            memory: &memory,
            storage: &self.storage,
            assets,
            out: self.out.clone(),
            endings,
        };
        let start = if paused { Vm::start_paused } else { Vm::start };
        let vm = match state {
            None => start(setup, Beginning::Boot)?,
            Some(saved) => {
                let decoding = std::time::Instant::now();
                let state = crate::saved::decode(&saved.0)
                    .map_err(|error| anyhow::anyhow!("the state cannot be read: {error}"))?;
                tracing::info!(
                    assets_us = shown_us,
                    decoded_us = decoding.elapsed().as_micros(),
                    bytes = saved.0.len(),
                    "the machine's state is read"
                );
                start(setup, Beginning::Carry(&state))?
            }
        };
        self.install(held, vm, ended);
        Ok(())
    }

    /// Builds the machine `held` names as `shape`, with all but its state,
    /// and keeps it there until it is restored or stopped.
    fn prepare(self: &Arc<Self>, held: &mut Held, shape: Shape) -> anyhow::Result<()> {
        let named: Vec<&str> = held
            .fittings
            .taps
            .values()
            .map(|tap| tap.tap.as_str())
            .collect();
        crate::vm::virtio::tap::keep_only(&named);
        let (endings, ended) = mpsc::unbounded_channel();
        let assets = held
            .shown(&self.assets)
            .context("cannot make the machine's assets")?
            .map(|shown| shown.mapping());
        let memory = self.backing(held)?;
        let setup = Setup {
            machine: &held.machine,
            fittings: &held.fittings,
            memory: &memory,
            storage: &self.storage,
            assets,
            out: self.out.clone(),
            endings,
        };
        let prepared = Vm::prepare(setup, shape)?;
        held.prepared = Some((prepared, ended));
        Ok(())
    }

    /// Restores the prepared machine `held` has from `saved`, and lets it run
    /// or holds it paused.
    fn restore(
        self: &Arc<Self>,
        held: &mut Held,
        saved: &[u8],
        paused: bool,
    ) -> Result<(), Status> {
        let Some((prepared, ended)) = held.prepared.take() else {
            return Err(wrong_phase(held.phase));
        };
        let decoding = std::time::Instant::now();
        let state = crate::saved::decode(saved)
            .map_err(|error| cannot_start(format!("the state cannot be read: {error}")))?;
        tracing::info!(
            decoded_us = decoding.elapsed().as_micros(),
            bytes = saved.len(),
            "the machine's state is read"
        );
        if let Some(taken) = (!state.assets.is_empty())
            .then(|| state.assets.parse::<SeenName>().ok())
            .flatten()
        {
            let prepared_on = held.assets.as_ref().map(Shown::name);
            if prepared_on != Some(&taken) {
                let refused = other_assets(&taken, prepared_on);
                held.prepared = Some((prepared, ended));
                return Err(refused);
            }
        }
        match prepared.restore(&state, paused) {
            Ok(vm) => {
                self.install(held, vm, ended);
                Ok(())
            }
            Err(NotRestored::NotAsBuilt(shape)) => Err(not_as_built(&shape)),
            Err(NotRestored::Failed(error)) => Err(cannot_start(format!("{error:#}"))),
        }
    }

    /// Makes `vm` the machine `held` runs, and follows its size and its end.
    fn install(
        self: &Arc<Self>,
        held: &mut Held,
        vm: Vm,
        mut ended: mpsc::UnboundedReceiver<Ending>,
    ) {
        let run = self.runs.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        let mut told = vm.told();
        let reach = vm.reach();
        held.machine.most = virtax_machine::Most {
            cpus: reach.cpus,
            memory: virtax_machine::Bytes(reach.memory),
        };
        held.vm = Some(vm);
        held.run = run;
        held.boots += 1;
        sized(held);
        let runtime = tokio::runtime::Handle::current();
        let shared = self.clone();
        runtime.spawn(async move {
            while told.changed().await.is_ok() {
                let shared = shared.clone();
                let _ = tokio::task::spawn_blocking(move || shared.resized(run)).await;
            }
        });
        let shared = self.clone();
        runtime.spawn(async move {
            if let Some(ending) = ended.recv().await {
                let _ = tokio::task::spawn_blocking(move || shared.end(run, ending)).await;
            }
        });
    }

    fn resized(&self, run: u64) {
        let mut holding = lock(&self.holding);
        let Holding::Busy(held) = &mut *holding else {
            return;
        };
        if held.run != run {
            return;
        }
        sized(held);
        self.publish(&holding);
    }

    /// Takes back the machine of `run`, which ended itself. Its disks are let
    /// go, which waits on the storage server, without holding what this vmm
    /// holds: an order that looks at it meanwhile waits for nothing else.
    fn end(self: &Arc<Self>, run: u64, ending: Ending) {
        tracing::debug!(run, ?ending, "the machine ended");
        let vm = {
            let mut holding = lock(&self.holding);
            let Holding::Busy(held) = &mut *holding else {
                return;
            };
            if held.run != run {
                return;
            }
            let vm = held.vm.take();
            held.ending = vm.is_some();
            vm
        };
        let Some(vm) = vm else {
            return;
        };
        self.let_go(run, vm);
        let mut holding = lock(&self.holding);
        let Holding::Busy(held) = &mut *holding else {
            self.ended.notify_all();
            return;
        };
        held.ending = false;
        if held.run != run || held.vm.is_some() {
            self.ended.notify_all();
            return;
        }
        match ending {
            Ending::Reset if held.phase != Phase::Running => {
                tracing::info!(machine = %held.machine.id, "the machine restarted itself as it was being stopped; it stays stopped");
                held.phase = Phase::Stopped;
            }
            Ending::Reset => {
                tracing::info!(machine = %held.machine.id, "the machine restarts itself");
                if let Err(error) = self.boot(held, None, false) {
                    tracing::error!(
                        error = format!("{error:#}"),
                        "the machine cannot start again"
                    );
                    held.phase = Phase::Stopped;
                }
            }
            Ending::PowerOff => {
                tracing::info!(machine = %held.machine.id, "the machine powered itself off");
                held.phase = Phase::Stopped;
            }
            Ending::Crash(reason) => {
                tracing::error!(machine = %held.machine.id, %reason, "the machine crashed");
                held.phase = Phase::Stopped;
            }
        }
        self.publish(&holding);
        self.ended.notify_all();
    }

    /// Drops what `end` took of the machine of `run` (its devices, which let
    /// its disks go). Should that panic, the machine is said stopped and what
    /// waits for its end is woken all the same, never left waiting.
    fn let_go<T>(&self, run: u64, taken: T) {
        let mut guard = Ended {
            shared: self,
            run,
            armed: true,
        };
        drop(taken);
        guard.armed = false;
    }

    /// What this vmm holds, once a machine that ended itself is stopped:
    /// while its disks are let go this waits, and lets go of `holding`
    /// meanwhile. `who` is said in the log when it waited.
    fn settled(&self, who: &str) -> std::sync::MutexGuard<'_, Holding> {
        let began = std::time::Instant::now();
        let mut holding = lock(&self.holding);
        let mut waited = false;
        while matches!(&*holding, Holding::Busy(held) if held.ending) {
            waited = true;
            holding = self
                .ended
                .wait(holding)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        if waited {
            tracing::info!(
                waited_ms = began.elapsed().as_millis(),
                "{who} waited for the disks of a machine that ended itself to be let go"
            );
        }
        holding
    }
}

/// The window of `end` for the machine of `run`, closed however it is left:
/// armed, it says the machine stopped and wakes what waits for it.
struct Ended<'a> {
    shared: &'a Shared,
    run: u64,
    armed: bool,
}

impl Drop for Ended<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut holding = lock(&self.shared.holding);
        if let Holding::Busy(held) = &mut *holding
            && held.run == self.run
            && held.ending
        {
            held.ending = false;
            held.phase = Phase::Stopped;
            tracing::error!(machine = %held.machine.id, "letting go of the machine that ended itself failed; it is stopped as it is");
            self.shared.publish(&holding);
        }
        drop(holding);
        self.shared.ended.notify_all();
    }
}

type Answers<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Whether a call failed on its way to init rather than in init.
fn broken(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable | Code::Cancelled | Code::Unknown
    )
}

fn until_stopped<T: Send + 'static>(
    answers: impl Stream<Item = Result<T, Status>> + Send + 'static,
    stopping: &CancellationToken,
) -> Answers<T> {
    let stopping = stopping.clone();
    let stopped = tokio_stream::once(()).then(move |()| {
        let stopping = stopping.clone();
        async move {
            stopping.cancelled().await;
            None
        }
    });
    Box::pin(answers.map(Some).merge(stopped).map_while(|answer| answer))
}

#[tonic::async_trait]
impl vmm_server::Vmm for Orders {
    async fn holding(
        &self,
        _request: Request<proto::HoldingRequest>,
    ) -> Result<Response<proto::HoldingAnswer>, Status> {
        self.blocking(|shared| Ok(Response::new(answer(&lock(&shared.holding)))))
            .await
    }

    async fn hold(
        &self,
        request: Request<proto::HoldRequest>,
    ) -> Result<Response<proto::Spare>, Status> {
        let taps = request.into_inner().taps;
        self.blocking(move |shared| {
            let holding = lock(&shared.holding);
            if matches!(*holding, Holding::Busy(_)) {
                return Err(failure(
                    Code::FailedPrecondition,
                    "this vmm already has a machine",
                    "virtax.vmm.Occupied",
                    &proto::Occupied {},
                ));
            }
            for tap in &taps {
                if let Err(error) = crate::vm::virtio::tap::hold(tap) {
                    return Err(failure(
                        Code::InvalidArgument,
                        format!("the tap {tap} cannot be opened: {error}"),
                        "virtax.machine.NoTap",
                        &virtax_machine::proto::NoTap { net: tap.clone() },
                    ));
                }
                tracing::info!(%tap, "a tap is held for the machine on its way");
            }
            Ok(Response::new(proto::Spare {}))
        })
        .await
    }

    async fn take(
        &self,
        request: Request<proto::TakeRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        let began = std::time::Instant::now();
        let request = request.into_inner();
        let machine = Machine::try_from(request.machine.unwrap_or_default())
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let fittings = Fittings::try_from(request.fittings.unwrap_or_default())
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        check_storage_volumes(&machine, &fittings, None)?;
        let assets = match taken_on(&fittings)? {
            Some(taken) => {
                let (fittings, cache) = (fittings.clone(), self.shared.assets.clone());
                let shown = tokio::task::spawn_blocking(move || carried(&fittings, &taken, &cache))
                    .await
                    .map_err(|error| Status::internal(format!("an order failed: {error}")))??;
                Some(shown)
            }
            None => None,
        };
        self.blocking(move |shared| {
            let mut holding = lock(&shared.holding);
            if matches!(*holding, Holding::Busy(_)) {
                return Err(failure(
                    Code::FailedPrecondition,
                    "this vmm already has a machine",
                    "virtax.vmm.Occupied",
                    &proto::Occupied {},
                ));
            }
            if !machine
                .blocks
                .iter()
                .any(|block| block.name == machine.boot.block)
            {
                let block = machine.boot.block.clone();
                return Err(failure(
                    Code::InvalidArgument,
                    NoBootBlock {
                        block: block.clone(),
                    },
                    "virtax.machine.NoBootBlock",
                    &virtax_machine::proto::NoBootBlock {
                        block: block.into(),
                    },
                ));
            }
            match fittings.suit(&machine) {
                Ok(()) => {}
                Err(Mismatch::NoTap(missing)) => {
                    let net = missing.net.to_string();
                    return Err(failure(
                        Code::InvalidArgument,
                        missing,
                        "virtax.machine.NoTap",
                        &virtax_machine::proto::NoTap { net },
                    ));
                }
                Err(Mismatch::WrongFittings(wrong)) => {
                    return Err(failure(
                        Code::InvalidArgument,
                        wrong,
                        "virtax.machine.WrongFittings",
                        &virtax_machine::proto::WrongFittings {},
                    ));
                }
            }
            let held = Held {
                machine,
                fittings,
                phase: Phase::Stopped,
                run: 0,
                boots: 0,
                vm: None,
                assets,
                channel: None,
                prepared: None,
                ending: false,
            };
            if let Some(sink) = &shared.telemetry {
                sink.set_machine(Some(held.machine.id.as_str().to_owned()));
            }
            let reply = busy(&held);
            *holding = Holding::Busy(Box::new(held));
            shared.publish(&holding);
            tracing::info!(
                took_us = began.elapsed().as_micros(),
                "the machine is taken"
            );
            Ok(Response::new(reply))
        })
        .await
    }

    async fn start(
        &self,
        request: Request<proto::StartRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        let began = std::time::Instant::now();
        let paused = request.into_inner().paused.unwrap_or(false);
        let runtime = tokio::runtime::Handle::current();
        self.blocking(move |shared| {
            let _entered = runtime.enter();
            let mut holding = shared.settled("a start");
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if held.phase != Phase::Stopped {
                return Err(wrong_phase(held.phase));
            }
            let state = held.fittings.state.take();
            if let Err(error) = shared.boot(held, state.as_ref(), paused) {
                held.fittings.state = state;
                return Err(cannot_start(format!("{error:#}")));
            }
            held.phase = if paused {
                Phase::Paused
            } else {
                Phase::Running
            };
            let reply = busy(held);
            shared.publish(&holding);
            tracing::info!(
                took_us = began.elapsed().as_micros(),
                paused,
                "the machine is started"
            );
            Ok(Response::new(reply))
        })
        .await
    }

    async fn prepare(
        &self,
        request: Request<proto::PrepareRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        let began = std::time::Instant::now();
        let request = request.into_inner();
        let built = request.built.unwrap_or_default();
        let shape = shape_of(&built)?;
        if !built.shown.is_empty() {
            let shown = built.shown.clone();
            tokio::task::spawn_blocking(move || shows_here(&shown))
                .await
                .map_err(|error| Status::internal(format!("an order failed: {error}")))??;
        }
        let assets = match &built.assets {
            Some(named) => {
                let taken: SeenName = named.parse().map_err(|error| {
                    Status::invalid_argument(format!("the assets are named wrongly: {error}"))
                })?;
                let fittings = Fittings::try_from(request.fittings.clone().unwrap_or_default())
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let cache = self.shared.assets.clone();
                let shown = tokio::task::spawn_blocking(move || carried(&fittings, &taken, &cache))
                    .await
                    .map_err(|error| Status::internal(format!("an order failed: {error}")))??;
                Some(shown)
            }
            None => None,
        };
        self.take(Request::new(proto::TakeRequest {
            machine: request.machine,
            fittings: request.fittings,
        }))
        .await?;
        let runtime = tokio::runtime::Handle::current();
        self.blocking(move |shared| {
            let _entered = runtime.enter();
            let mut holding = lock(&shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if assets.is_some() {
                held.assets = assets;
            }
            if let Err(error) = shared.prepare(held, shape) {
                *holding = Holding::Spare;
                shared.publish(&holding);
                return Err(cannot_start(format!("{error:#}")));
            }
            let reply = busy(held);
            shared.publish(&holding);
            tracing::info!(
                took_us = began.elapsed().as_micros(),
                "the machine is prepared"
            );
            Ok(Response::new(reply))
        })
        .await
    }

    async fn restore(
        &self,
        request: Request<proto::RestoreRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        let began = std::time::Instant::now();
        let request = request.into_inner();
        let paused = request.paused.unwrap_or(false);
        let runtime = tokio::runtime::Handle::current();
        self.blocking(move |shared| {
            let _entered = runtime.enter();
            let mut holding = lock(&shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if held.phase != Phase::Stopped || held.prepared.is_none() {
                return Err(wrong_phase(held.phase));
            }
            let restored = shared.restore(held, &request.state, paused);
            if let Err(status) = restored {
                shared.publish(&holding);
                return Err(status);
            }
            held.phase = if paused {
                Phase::Paused
            } else {
                Phase::Running
            };
            let reply = busy(held);
            shared.publish(&holding);
            tracing::info!(
                took_us = began.elapsed().as_micros(),
                paused,
                "the machine is restored"
            );
            Ok(Response::new(reply))
        })
        .await
    }

    async fn throttle(
        &self,
        request: Request<proto::ThrottleRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        let share = request.into_inner().share;
        if !(share > 0.0 && share <= 1.0) {
            return Err(Status::invalid_argument(
                "a machine's processors run a share of the time from just above 0 to 1",
            ));
        }
        self.blocking(move |shared| {
            let holding = lock(&shared.holding);
            let Holding::Busy(held) = &*holding else {
                return Err(unoccupied());
            };
            if held.ending {
                return Err(ending());
            }
            let (Phase::Running | Phase::Paused, Some(vm)) = (held.phase, &held.vm) else {
                return Err(wrong_phase(held.phase));
            };
            vm.throttle(share);
            tracing::info!(share, "the machine's processors run a share of the time");
            Ok(Response::new(busy(held)))
        })
        .await
    }

    async fn stop(
        &self,
        request: Request<proto::StopRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        let grace = request
            .into_inner()
            .grace
            .filter(|grace| grace.is_finite() && *grace > 0.0)
            .map(Duration::from_secs_f64);
        if let Some(grace) = grace
            && let Some(answer) = self.politely(grace).await?
        {
            return Ok(answer);
        }
        self.blocking(|shared| {
            let mut holding = shared.settled("a stop");
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if held.prepared.take().is_some() {
                held.phase = Phase::Stopped;
                let reply = busy(held);
                shared.publish(&holding);
                return Ok(Response::new(reply));
            }
            if !matches!(held.phase, Phase::Running | Phase::Paused) {
                return Err(wrong_phase(held.phase));
            }
            held.vm = None;
            held.phase = Phase::Stopped;
            let reply = busy(held);
            shared.publish(&holding);
            Ok(Response::new(reply))
        })
        .await
    }

    async fn pause(
        &self,
        _request: Request<proto::PauseRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        self.blocking(|shared| {
            let mut holding = lock(&shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if held.ending {
                return Err(ending());
            }
            let (Phase::Running, Some(vm)) = (held.phase, &held.vm) else {
                return Err(wrong_phase(held.phase));
            };
            vm.pause();
            held.phase = Phase::Paused;
            let reply = busy(held);
            shared.publish(&holding);
            Ok(Response::new(reply))
        })
        .await
    }

    async fn resume(
        &self,
        _request: Request<proto::ResumeRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        self.blocking(|shared| {
            let mut holding = lock(&shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if held.ending {
                return Err(ending());
            }
            let (Phase::Paused, Some(vm)) = (held.phase, &held.vm) else {
                return Err(wrong_phase(held.phase));
            };
            if let Err(lost) = vm.resume() {
                shared.publish(&holding);
                return Err(blocks_lost(&lost));
            }
            held.phase = Phase::Running;
            let reply = busy(held);
            shared.publish(&holding);
            Ok(Response::new(reply))
        })
        .await
    }

    async fn save(
        &self,
        _request: Request<proto::SaveRequest>,
    ) -> Result<Response<proto::Saved>, Status> {
        self.blocking(|shared| {
            let mut holding = lock(&shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if held.ending {
                return Err(ending());
            }
            let (Phase::Paused, Some(vm)) = (held.phase, &held.vm) else {
                return Err(wrong_phase(held.phase));
            };
            let started = std::time::Instant::now();
            let (mut state, mut steps) = vm
                .save_timed()
                .map_err(|error| cannot_save(format!("{error:#}")))?;
            let mut last = std::time::Instant::now();
            if let Some(shown) = held.shown(&shared.assets).map_err(unshown)? {
                let (name, _) = shown.seen(&shared.assets).map_err(unseen)?;
                state.assets = name.to_string();
            }
            steps.push((String::from("assets"), last.elapsed().as_micros()));
            last = std::time::Instant::now();
            let bytes = crate::saved::encode(&state);
            steps.push((String::from("encode"), last.elapsed().as_micros()));
            let steps: Vec<String> = steps
                .iter()
                .map(|(step, us)| format!("{step}={us}"))
                .collect();
            tracing::info!(
                machine = %held.machine.id,
                bytes = bytes.len(),
                total_us = started.elapsed().as_micros(),
                steps_us = steps.join(" "),
                "the machine's state is taken"
            );
            Ok(Response::new(proto::Saved { bytes }))
        })
        .await
    }

    async fn seen(
        &self,
        _request: Request<proto::SeenRequest>,
    ) -> Result<Response<proto::Seen>, Status> {
        self.blocking(|shared| {
            let mut holding = lock(&shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            let shown = held
                .shown(&shared.assets)
                .map_err(unshown)?
                .ok_or_else(no_assets)?;
            let (name, file) = shown.seen(&shared.assets).map_err(unseen)?;
            Ok(Response::new(proto::Seen {
                assets: name.to_string(),
                file: file.display().to_string(),
            }))
        })
        .await
    }

    async fn changes(
        &self,
        _request: Request<proto::ChangesRequest>,
    ) -> Result<Response<Answers<proto::ChangesAnswer>>, Status> {
        let stream = WatchStream::new(self.shared.changes.subscribe()).map(|answer| {
            Ok(proto::ChangesAnswer {
                holding: answer.holding.map(|holding| match holding {
                    proto::holding_answer::Holding::Spare(spare) => {
                        proto::changes_answer::Holding::Spare(spare)
                    }
                    proto::holding_answer::Holding::Busy(busy) => {
                        proto::changes_answer::Holding::Busy(busy)
                    }
                }),
            })
        });
        Ok(Response::new(until_stopped(stream, &self.stopping)))
    }

    async fn console(
        &self,
        request: Request<Streaming<proto::ConsoleRequest>>,
    ) -> Result<Response<Answers<proto::Characters>>, Status> {
        let mut typed = request.into_inner();
        let shared = self.shared.clone();
        let stopping = self.stopping.clone();
        tokio::spawn(async move {
            while let Some(Ok(request)) = tokio::select! {
                () = stopping.cancelled() => None,
                request = typed.next() => request,
            } {
                let Some(characters) = request.typed else {
                    continue;
                };
                let mut rest: Vec<u8> = characters.bytes;
                while !rest.is_empty() {
                    let (shared, typed_in) = (shared.clone(), rest.clone());
                    let taken =
                        tokio::task::spawn_blocking(move || match &*lock(&shared.holding) {
                            Holding::Busy(held) => match &held.vm {
                                Some(vm) => vm.type_in(&typed_in),
                                None => typed_in.len(),
                            },
                            Holding::Spare => typed_in.len(),
                        })
                        .await
                        .unwrap_or(rest.len());
                    rest.drain(..taken);
                    if !rest.is_empty() {
                        tokio::time::sleep(TYPING_PAUSE).await;
                    }
                }
            }
        });
        let stream = BroadcastStream::new(self.console.subscribe())
            .filter_map(|written| written.ok().map(|bytes| Ok(proto::Characters { bytes })));
        Ok(Response::new(until_stopped(stream, &self.stopping)))
    }

    async fn call(
        &self,
        request: Request<Streaming<proto::CallRequest>>,
    ) -> Result<Response<Answers<proto::Characters>>, Status> {
        let (run, channel) = self
            .blocking(|shared| {
                let mut holding = lock(&shared.holding);
                let Holding::Busy(held) = &mut *holding else {
                    return Err(unoccupied());
                };
                if held.ending {
                    return Err(ending());
                }
                let (Phase::Running, Some(vm)) = (held.phase, &held.vm) else {
                    return Err(wrong_phase(held.phase));
                };
                let channel = match &held.channel {
                    Some((run, channel)) if *run == held.run => channel.clone(),
                    _ => {
                        let channel = crate::call::channel(vm.connector());
                        held.channel = Some((held.run, channel.clone()));
                        channel
                    }
                };
                Ok((held.run, channel))
            })
            .await?;
        let parent = request
            .extensions()
            .get::<virtax_program::telemetry::grpc::ExtractedContext>()
            .map(|cx| cx.0.clone());
        let called = crate::call::call_with_parent(channel, request.into_inner(), parent).await;
        if let Err(status) = &called
            && broken(status)
        {
            let status = status.clone();
            let _ = self
                .blocking(move |shared| {
                    let mut holding = lock(&shared.holding);
                    if let Holding::Busy(held) = &mut *holding
                        && held.channel.as_ref().is_some_and(|(of, _)| *of == run)
                    {
                        tracing::info!(%status, "the connection to init failed; the next call opens a new one");
                        held.channel = None;
                    }
                    Ok(())
                })
                .await;
        }
        called
    }

    async fn telemetry(
        &self,
        request: Request<proto::TelemetryRequest>,
    ) -> Result<Response<Answers<proto::TelemetryBatch>>, Status> {
        let req = request.into_inner();
        let Some(sink) = &self.shared.telemetry else {
            return Ok(Response::new(Box::pin(tokio_stream::empty())));
        };
        let rx = sink.subscribe(req.traces, req.logs);
        let stream = tokio_stream::wrappers::ReceiverStream::new(rx).map(|batch| {
            Ok(proto::TelemetryBatch {
                kind: match batch.kind {
                    virtax_program::telemetry::BatchKind::Traces => {
                        proto::telemetry_batch::Kind::Traces as i32
                    }
                    virtax_program::telemetry::BatchKind::Logs => {
                        proto::telemetry_batch::Kind::Logs as i32
                    }
                },
                bytes: batch.bytes,
            })
        });
        Ok(Response::new(Box::pin(stream)))
    }

    async fn gain(
        &self,
        request: Request<proto::GainRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        let proto::GainRequest { file, at } = request.into_inner();
        let within: Within = at
            .parse()
            .map_err(|error: crate::assets::Outside| bad_place(&at, error))?;
        self.blocking(move |shared| {
            let mut holding = lock(&shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if held.ending {
                return Err(ending());
            }
            match held.phase {
                Phase::Stopped | Phase::Running | Phase::Paused => {}
                Phase::Hibernated => return Err(wrong_phase(held.phase)),
            }
            let shown = held
                .shown(&shared.assets)
                .map_err(unshown)?
                .ok_or_else(no_assets)?;
            shown
                .gain(std::path::Path::new(&file), &within)
                .map_err(|error| ungained(&at, error))?;
            shown.seen(&shared.assets).map_err(unseen)?;
            Ok(Response::new(busy(held)))
        })
        .await
    }

    async fn resize(
        &self,
        request: Request<proto::ResizeRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        let proto::ResizeRequest { cpus, memory } = request.into_inner();
        self.blocking(move |shared| {
            let mut holding = lock(&shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if held.ending {
                return Err(ending());
            }
            let most = held.machine.most;
            if cpus.is_some_and(|cpus| cpus > most.cpus)
                || memory.is_some_and(|memory| memory > most.memory.0)
            {
                return Err(over_most(most));
            }
            if cpus == Some(0) {
                return Err(Status::invalid_argument(
                    "a machine has at least one processor",
                ));
            }
            if memory == Some(0) {
                return Err(Status::invalid_argument("a machine has some memory"));
            }
            match (held.phase, &held.vm) {
                (Phase::Running, Some(vm)) => {
                    if let Some(memory) = memory
                        && memory != vm.size().memory
                    {
                        vm.resize_memory(memory).map_err(|error| match error {
                            Unresizable::NoRoom => Status::unavailable(error.to_string()),
                            Unresizable::Failed(error) => Status::unavailable(format!(
                                "cannot change the machine's memory: {error}"
                            )),
                        })?;
                    }
                    if let Some(cpus) = cpus {
                        let cpus = u8::try_from(cpus).map_err(|_| over_most(most))?;
                        vm.resize_processors(cpus).map_err(|error| {
                            Status::unavailable(format!(
                                "cannot change the machine's processors: {error}"
                            ))
                        })?;
                    }
                    sized(held);
                }
                (Phase::Stopped, _) => {
                    if let Some(cpus) = cpus {
                        held.machine.cpus = cpus;
                    }
                    if let Some(memory) = memory {
                        held.machine.memory = Bytes(memory);
                    }
                }
                (phase, _) => return Err(wrong_phase(phase)),
            }
            let reply = busy(held);
            shared.publish(&holding);
            Ok(Response::new(reply))
        })
        .await
    }

    async fn plug(
        &self,
        request: Request<proto::PlugRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        let plug = request
            .into_inner()
            .plug
            .ok_or_else(|| Status::invalid_argument("the plug names no block and no net"))?;
        self.blocking(move |shared| {
            let mut holding = lock(&shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if held.ending {
                return Err(ending());
            }
            let running = match (held.phase, &held.vm) {
                (Phase::Running, Some(vm)) => Some(vm),
                (Phase::Stopped, _) => None,
                (phase, _) => return Err(wrong_phase(phase)),
            };
            match plug {
                proto::plug_request::Plug::Block(proto::PlugBlock { block, file }) => {
                    let block = block
                        .ok_or_else(|| Status::invalid_argument("the plug's block is missing"))?;
                    let block = virtax_machine::Block {
                        name: block.name.into(),
                        volume: block.volume.into(),
                    };
                    if in_use(&held.machine, block.name.as_str()) {
                        return Err(name_in_use(block.name.as_str()));
                    }
                    if file.is_none() {
                        check_storage_volumes(&held.machine, &held.fittings, Some(&block))?;
                    }
                    let file = file.map(virtax_machine::HostFile::from);
                    if let Some(vm) = running {
                        vm.plug_block(&block, file.as_ref(), &shared.storage)
                            .map_err(|error| {
                                Status::unavailable(format!(
                                    "cannot plug the block {}: {error:#}",
                                    block.name
                                ))
                            })?;
                    }
                    if let Some(file) = file {
                        held.fittings.files.insert(block.name.clone(), file);
                    }
                    held.machine.blocks.rest.push(block);
                }
                proto::plug_request::Plug::Net(proto::PlugNet { net, tap }) => {
                    let net =
                        net.ok_or_else(|| Status::invalid_argument("the plug's net is missing"))?;
                    let net = virtax_machine::Net {
                        name: net.name.into(),
                        address: net.address.into(),
                    };
                    if in_use(&held.machine, net.name.as_str()) {
                        return Err(name_in_use(net.name.as_str()));
                    }
                    let tap = Tap {
                        tap: TapName::from(tap),
                        largest: Largest::USUAL,
                    };
                    if let Some(vm) = running {
                        vm.plug_net(&net, &tap).map_err(|error| {
                            Status::unavailable(format!(
                                "cannot plug the net {}: {error:#}",
                                net.name
                            ))
                        })?;
                    }
                    held.fittings.taps.insert(net.name.clone(), tap);
                    held.machine.nets.push(net);
                }
            }
            let reply = busy(held);
            shared.publish(&holding);
            Ok(Response::new(reply))
        })
        .await
    }

    async fn unplug(
        &self,
        request: Request<proto::UnplugRequest>,
    ) -> Result<Response<proto::Busy>, Status> {
        let unplug = request
            .into_inner()
            .unplug
            .ok_or_else(|| Status::invalid_argument("the unplug names no block and no net"))?;
        self.blocking(move |shared| {
            let mut holding = lock(&shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                return Err(unoccupied());
            };
            if held.ending {
                return Err(ending());
            }
            let running = match (held.phase, &held.vm) {
                (Phase::Running, Some(vm)) => Some(vm),
                (Phase::Stopped, _) => None,
                (phase, _) => return Err(wrong_phase(phase)),
            };
            let (kind, name) = match &unplug {
                proto::unplug_request::Unplug::Block(name) => {
                    if held.machine.boot.block.as_str() == name {
                        return Err(failure(
                            Code::FailedPrecondition,
                            "the boot block stays",
                            "virtax.machine.BootBlockStays",
                            &virtax_machine::proto::BootBlockStays {
                                block: name.clone(),
                            },
                        ));
                    }
                    if !held
                        .machine
                        .blocks
                        .rest
                        .iter()
                        .any(|block| block.name.as_str() == name)
                    {
                        return Err(no_such_device(name));
                    }
                    (crate::proto::saved::Kind::Block, name)
                }
                proto::unplug_request::Unplug::Net(name) => {
                    if !held
                        .machine
                        .nets
                        .iter()
                        .any(|net| net.name.as_str() == name)
                    {
                        return Err(no_such_device(name));
                    }
                    (crate::proto::saved::Kind::Net, name)
                }
            };
            if let Some(vm) = running {
                match vm.unplug(kind, name) {
                    Ok(ejected) => tracing::info!(device = %name, ?ejected, "unplugged"),
                    Err(crate::vm::Unplugging::Missing(_)) => {
                        tracing::warn!(device = %name, "the machine had no such device to unplug")
                    }
                    Err(crate::vm::Unplugging::Failed(error)) => {
                        return Err(Status::unavailable(format!(
                            "cannot unplug {name}: {error}"
                        )));
                    }
                }
            }
            match kind {
                crate::proto::saved::Kind::Block => {
                    held.machine
                        .blocks
                        .rest
                        .retain(|block| block.name.as_str() != name);
                    held.fittings
                        .files
                        .retain(|block, _| block.as_str() != name);
                }
                _ => {
                    held.machine.nets.retain(|net| net.name.as_str() != name);
                    held.fittings.taps.retain(|net, _| net.as_str() != name);
                }
            }
            let reply = busy(held);
            shared.publish(&holding);
            Ok(Response::new(reply))
        })
        .await
    }
}

/// A new attachment for the same VMM and volume rejoins the existing link.
/// A second device would wait for that link while the first still owns it.
fn check_storage_volumes(
    machine: &Machine,
    fittings: &Fittings,
    adding: Option<&virtax_machine::Block>,
) -> Result<(), Status> {
    let mut volumes = std::collections::BTreeSet::new();
    for block in machine
        .blocks
        .iter()
        .filter(|block| !fittings.files.contains_key(&block.name))
        .chain(adding)
    {
        if !volumes.insert(&block.volume) {
            let reason = format!(
                "the machine already has a block for volume {}",
                block.volume
            );
            return Err(if adding.is_some() {
                Status::failed_precondition(reason)
            } else {
                Status::invalid_argument(reason)
            });
        }
    }
    Ok(())
}

fn in_use(machine: &Machine, name: &str) -> bool {
    machine
        .blocks
        .iter()
        .any(|block| block.name.as_str() == name)
        || machine.nets.iter().any(|net| net.name.as_str() == name)
}

fn name_in_use(name: &str) -> Status {
    failure(
        Code::FailedPrecondition,
        "the machine has a block or a net of this name already",
        "virtax.machine.NameInUse",
        &virtax_machine::proto::NameInUse {
            name: name.to_owned(),
        },
    )
}

fn no_such_device(name: &str) -> Status {
    failure(
        Code::NotFound,
        "the machine has no block or net of this name",
        "virtax.machine.NoSuchDevice",
        &virtax_machine::proto::NoSuchDevice {
            name: name.to_owned(),
        },
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod lost;
