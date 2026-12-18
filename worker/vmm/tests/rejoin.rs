//! A block whose link to the storage server goes down is joined again before
//! its machine's processors next run, and goes on from where its requests
//! stood; one that cannot be had back is never left silent.

use std::fs::File;
use std::net::Shutdown;
use std::os::unix::fs::FileExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, VolumeName,
};
use virtax_storage::storage_server::{self, StorageServer};
use virtax_storage::vhost;
use virtax_storage::{AttachAnswer, AttachRequest, DetachAnswer, DetachRequest};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::proto::saved;
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, Prepared, Setup, Shape, Vm, memory};

const BOOT: Duration = Duration::from_secs(60);
const UP: &str = "virtax-guest: up";
const VOLUME: &str = "virtax-try-rejoin";
const NEEDS_RESET: u32 = 0x40;
const RING_EVENT_IDX: u64 = 1 << 29;
/// The machine writes only when its programs ask it to: no periodic
/// writeback and no periodic journal commit, so that nothing but what it was
/// told can wake a machine waiting on its disk.
const QUIET: &str = "console=ttyS0 root=/dev/vda rw rootflags=commit=600 sysctl.vm.dirty_writeback_centisecs=0 init=/init panic=-1";
/// How far ahead of the used ring the machine is made to ask for its next
/// interrupt, so that what is answered meanwhile is not told.
const UNTOLD: u16 = 0x4000;
const WRITER: &str = "(i=0; while true; do dd if=/dev/urandom of=/w.$i bs=64k count=8 conv=fsync 2>/dev/null && sha256sum /w.$i >> /sums; i=$((i + 1)); done) & echo $! > /writer";

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

/// Whether the storage server's answers are held back.
#[derive(Default)]
struct Gate {
    held: Mutex<bool>,
    freed: Condvar,
}

impl Gate {
    fn pass(&self) {
        let mut held = self.held.lock().expect("the lock is not poisoned");
        while *held {
            held = self.freed.wait(held).expect("the lock is not poisoned");
        }
    }

    fn hold(&self, held: bool) {
        *self.held.lock().expect("the lock is not poisoned") = held;
        self.freed.notify_all();
    }
}

/// The volume's blocks in a file, as one link of the storage server serves
/// them: a request it takes is answered once its gate lets it pass.
struct FileBlock {
    file: Arc<File>,
    size: u64,
    gate: Arc<Gate>,
}

impl vhost::Block for FileBlock {
    type Error = std::io::Error;

    fn size(&self) -> u64 {
        self.size
    }

    fn read(&self, at: u64, into: &mut [u8]) -> std::io::Result<()> {
        self.gate.pass();
        self.file.read_exact_at(into, at)
    }

    fn write(&self, at: u64, data: &[u8]) -> std::io::Result<()> {
        self.gate.pass();
        self.file.write_all_at(data, at)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> std::io::Result<()> {
        self.gate.pass();
        let zeroes = vec![0u8; usize::try_from(len).map_err(std::io::Error::other)?];
        self.file.write_all_at(&zeroes, at)
    }

    fn discard(&self, _at: u64, _len: u64) -> std::io::Result<()> {
        self.gate.pass();
        Ok(())
    }

    fn flush(&self) -> std::io::Result<()> {
        self.gate.pass();
        self.file.sync_data()
    }
}

/// Room enough for every write the try makes, whatever the disk under it
/// holds.
struct Plenty;

impl vhost::Room for Plenty {
    fn free(&self) -> std::io::Result<vhost::Free> {
        Ok(vhost::Free {
            free: 1 << 40,
            total: 1 << 40,
        })
    }
}

/// One link the volume is served on: its end of the vmm's connection and the
/// gate of its answers.
struct Serving {
    stream: Option<UnixStream>,
    gate: Arc<Gate>,
}

/// The storage server as the vmm sees it: it serves the volume again
/// whenever it is attached, with the storage server's own vhost-user server,
/// and can be told to refuse it.
#[derive(Clone)]
struct StandIn {
    disk: Arc<File>,
    socket: PathBuf,
    watcher: Arc<vhost::Watcher>,
    serving: Arc<Mutex<Option<Arc<Mutex<Serving>>>>>,
    refusing: Arc<AtomicBool>,
    attached: Arc<Mutex<usize>>,
    /// Holds each attach unanswered while set, as a wedged storage server.
    stalling: Arc<AtomicBool>,
    detached: Arc<Mutex<usize>>,
}

impl StandIn {
    fn serving(&self) -> Arc<Mutex<Serving>> {
        self.serving
            .lock()
            .expect("the lock is not poisoned")
            .clone()
            .expect("the volume is served")
    }

    /// Holds back the answers to what the link takes from now on, or lets
    /// them go.
    fn hold(&self, held: bool) {
        let gate = self
            .serving()
            .lock()
            .expect("the lock is not poisoned")
            .gate
            .clone();
        gate.hold(held);
    }

    /// Lets the volume go, as the storage server does when its worker lets a
    /// moving machine's disks go: the link to the vmm is closed, and what it
    /// held back is never answered.
    fn let_go(&self) {
        let Some(serving) = self
            .serving
            .lock()
            .expect("the lock is not poisoned")
            .take()
        else {
            return;
        };
        let stream = serving
            .lock()
            .expect("the lock is not poisoned")
            .stream
            .take();
        if let Some(stream) = stream {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    /// Listens for the vmm on the volume's socket and serves each connection
    /// in turn on a link of its own, until the volume is let go.
    fn listen(&self) -> Arc<Mutex<Serving>> {
        let _ = std::fs::remove_file(&self.socket);
        let listener = UnixListener::bind(&self.socket).expect("the stand-in listens");
        let gate = Arc::new(Gate::default());
        let serving = Arc::new(Mutex::new(Serving {
            stream: None,
            gate: gate.clone(),
        }));
        let block = Arc::new(FileBlock {
            size: self.disk.metadata().expect("the disk is there").len(),
            file: self.disk.clone(),
            gate,
        });
        let (watcher, kept) = (self.watcher.clone(), serving.clone());
        std::thread::spawn(move || {
            while let Ok((stream, _)) = listener.accept() {
                let block = {
                    let mut kept = kept.lock().expect("the lock is not poisoned");
                    kept.stream = Some(stream.try_clone().expect("the stream is kept"));
                    kept.gate = Arc::new(Gate::default());
                    Arc::new(FileBlock {
                        file: block.file.clone(),
                        size: block.size,
                        gate: kept.gate.clone(),
                    })
                };
                let mapped = Arc::new(vhost::Mapped::default());
                let around = vhost::Around {
                    channel: &vhost::Channel::default(),
                    watcher: &watcher,
                    volume: VOLUME,
                    mapped: &mapped,
                };
                let _ = vhost::serve(stream, block, [7; vhost::ID_BYTES], 2, around);
                if kept
                    .lock()
                    .expect("the lock is not poisoned")
                    .stream
                    .is_none()
                {
                    return;
                }
            }
        });
        serving
    }
}

#[tonic::async_trait]
impl storage_server::Storage for StandIn {
    async fn attach(
        &self,
        request: Request<AttachRequest>,
    ) -> Result<Response<AttachAnswer>, Status> {
        let volume = request.into_inner().volume;
        if volume != VOLUME {
            return Err(Status::not_found("no such volume"));
        }
        if self.refusing.load(Ordering::SeqCst) {
            return Err(Status::unavailable("the volume is held by another worker"));
        }
        while self.stalling.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let stand_in = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut serving = stand_in.serving.lock().expect("the lock is not poisoned");
            if serving.is_none() {
                *serving = Some(stand_in.listen());
            }
        })
        .await
        .expect("the try is set up");
        *self.attached.lock().expect("the lock is not poisoned") += 1;
        Ok(Response::new(AttachAnswer {
            attached: volume,
            ..Default::default()
        }))
    }

    async fn detach(
        &self,
        request: Request<DetachRequest>,
    ) -> Result<Response<DetachAnswer>, Status> {
        *self.detached.lock().expect("the lock is not poisoned") += 1;
        Ok(Response::new(DetachAnswer {
            detached: request.into_inner().volume,
            ..Default::default()
        }))
    }
}

struct Console {
    seen: Arc<Mutex<String>>,
    cursor: usize,
}

impl Console {
    fn open() -> (Self, mpsc::UnboundedSender<Vec<u8>>) {
        let (out, mut written) = mpsc::unbounded_channel::<Vec<u8>>();
        let seen = Arc::new(Mutex::new(String::new()));
        let filling = seen.clone();
        tokio::spawn(async move {
            while let Some(bytes) = written.recv().await {
                let text = String::from_utf8_lossy(&bytes).into_owned();
                print!("{text}");
                filling
                    .lock()
                    .expect("the lock is not poisoned")
                    .push_str(&text);
            }
        });
        (Self { seen, cursor: 0 }, out)
    }

    fn find(&mut self, wanted: &str) -> Option<String> {
        let seen = self.seen.lock().expect("the lock is not poisoned");
        let at = seen[self.cursor..].find(wanted)?;
        let end = self.cursor + at + seen[self.cursor + at..].find('\n')?;
        let line = seen[self.cursor + at..end].trim_end().to_owned();
        self.cursor = end;
        Some(line)
    }

    async fn wait(&mut self, wanted: &str) -> String {
        let started = Instant::now();
        loop {
            if let Some(line) = self.find(wanted) {
                return line;
            }
            assert!(
                started.elapsed() < BOOT,
                "the machine never wrote {wanted:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn run(&mut self, vm: &Vm, command: &str, mark: &str) -> String {
        type_line(
            vm,
            &format!("echo virtax-try: {mark}-$((40 + 2)) $({command})"),
        )
        .await;
        self.wait(&format!("virtax-try: {mark}-42")).await
    }
}

async fn type_line(vm: &Vm, line: &str) {
    let line = format!("{line}\n");
    let mut rest = line.as_bytes();
    while !rest.is_empty() {
        rest = &rest[vm.type_in(rest)..];
        if !rest.is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

fn number(line: &str) -> u64 {
    line.split_whitespace()
        .nth(2)
        .and_then(|count| count.parse().ok())
        .unwrap_or_else(|| panic!("no number in {line:?}"))
}

/// A machine whose root disk is the stand-in's volume, and what it needs.
struct Try {
    _directory: tempfile::TempDir,
    machine: Machine,
    fittings: Fittings,
    backing: Backing,
    storage: Storage,
    stand_in: StandIn,
    stop: CancellationToken,
}

impl Try {
    async fn new() -> Self {
        static LOGS: std::sync::Once = std::sync::Once::new();
        LOGS.call_once(virtax_program::logs);
        let directory = tempfile::tempdir().expect("the try is set up");
        let disk = directory.path().join("root.ext4");
        std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the try is set up");
        let blocks = directory.path().join("blocks.sock");
        let vhost = directory.path().join("vhost");
        std::fs::create_dir(&vhost).expect("the try is set up");
        let stand_in = StandIn {
            socket: virtax_vmm::storage::socket(&vhost, &VolumeName::from(VOLUME)),
            disk: Arc::new(
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&disk)
                    .expect("the try is set up"),
            ),
            watcher: vhost::Watcher::start(Arc::new(Plenty), vhost::BUDGET)
                .expect("the try is set up"),
            serving: Arc::default(),
            refusing: Arc::default(),
            stalling: Arc::default(),
            detached: Arc::default(),
            attached: Arc::default(),
        };
        let stop = CancellationToken::new();
        {
            let (blocks, stop) = (blocks.clone(), stop.clone());
            let router = Server::builder().add_service(StorageServer::new(stand_in.clone()));
            tokio::spawn(async move { virtax_program::serve_unix(router, &blocks, stop).await });
        }
        while !blocks.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let storage = Storage::new(&blocks, tokio::runtime::Handle::current());
        let size = 512 << 20;
        let root = BlockName::from("root");
        let machine = Machine {
            id: MachineId::from("virtax-try-rejoin"),
            cpus: 2,
            memory: Bytes(size),
            most: Most {
                cpus: 2,
                memory: Bytes(size),
            },
            blocks: Blocks {
                first: Block {
                    name: root.clone(),
                    volume: VolumeName::from(VOLUME),
                },
                rest: Vec::new(),
            },
            boot: Boot {
                by: By::Kernel,
                block: root,
            },
            nets: Vec::new(),
        };
        let fittings = Fittings {
            seen: None,
            boot: fitting::Boot::Kernel {
                kernel: wanted("VIRTAX_TRY_KERNEL").into(),
                command_line: QUIET.into(),
                initramfs: None,
            },
            taps: Default::default(),
            memory: None,
            files: Default::default(),
            state: None,
            assets: None,
        };
        Self {
            _directory: directory,
            machine,
            fittings,
            backing: Backing::File(Arc::new(memory::plain(size).expect("the try is set up"))),
            storage,
            stand_in,
            stop,
        }
    }

    async fn start(&self, state: Option<saved::State>) -> anyhow::Result<(Vm, Console)> {
        let (console, out) = Console::open();
        let (machine, fittings, backing, storage) = (
            self.machine.clone(),
            self.fittings.clone(),
            self.backing.clone(),
            self.storage.clone(),
        );
        let vm = tokio::task::spawn_blocking(move || {
            let (endings, _ended) = mpsc::unbounded_channel::<Ending>();
            let setup = Setup {
                machine: &machine,
                fittings: &fittings,
                memory: &backing,
                storage: &storage,
                assets: None,
                out,
                endings,
            };
            match &state {
                Some(state) => Vm::start(setup, Beginning::Carry(state)),
                None => Vm::start(setup, Beginning::Boot),
            }
        })
        .await
        .expect("the try is set up")?;
        Ok((vm, console))
    }

    fn memory(&self) -> &File {
        match &self.backing {
            Backing::File(file) => file,
            _ => unreachable!("the try's memory is a file"),
        }
    }

    // The saved virtqueue pointers are guest physical addresses. RAM on
    // ARM starts above the device window, while the file begins at zero.
    fn offset(&self, at: u64) -> u64 {
        let span = virtax_vmm::vm::arch::ram(self.machine.memory.0)
            .into_iter()
            .find(|span| (span.at..span.at + span.size).contains(&at))
            .expect("the virtqueue lies in RAM");
        span.offset + (at - span.at)
    }

    fn read16(&self, at: u64) -> u16 {
        let mut bytes = [0u8; 2];
        self.memory()
            .read_exact_at(&mut bytes, self.offset(at))
            .expect("the machine's memory reads");
        u16::from_le_bytes(bytes)
    }

    fn write16(&self, at: u64, value: u16) {
        self.memory()
            .write_all_at(&value.to_le_bytes(), self.offset(at))
            .expect("the machine's memory is written");
    }

    async fn booted_and_writing(&self) -> (Vm, Console) {
        let (vm, mut console) = self.start(None).await.expect("the machine boots");
        console.wait(UP).await;
        type_line(&vm, WRITER).await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        (vm, console)
    }
}

/// One of the block's queues, where it lies in the machine's memory.
#[derive(Debug, Clone, Copy)]
struct Ring {
    avail: u64,
    used: u64,
    size: u64,
    /// How many of its answers the machine was not told of.
    untold: u16,
}

impl Ring {
    fn asked(self, machine: &Try) -> u16 {
        machine.read16(self.avail + 2)
    }

    fn answered(self, machine: &Try) -> u16 {
        machine.read16(self.used + 2)
    }

    /// Where the machine says after which answer it wants its next interrupt.
    fn wanted_at(self) -> u64 {
        self.avail + 4 + 2 * self.size
    }
}

fn rings(state: &saved::State) -> Vec<Ring> {
    let transport = state
        .devices
        .iter()
        .find(|device| device.kind() == saved::Kind::Block)
        .and_then(|block| block.transport.as_ref())
        .expect("the state has the block");
    assert_ne!(
        transport.driver_features & RING_EVENT_IDX,
        0,
        "the machine asks for interrupts by the used ring's index"
    );
    transport
        .queues
        .iter()
        .filter(|queue| queue.enabled)
        .map(|queue| Ring {
            avail: queue.avail,
            used: queue.used,
            size: u64::from(queue.size),
            untold: 0,
        })
        .collect()
}

/// Leaves the machine paused with requests the storage server answered and
/// the machine was never told of, as a link that dies between an answer and
/// its interrupt leaves it: the machine waits on them. A ring that took no
/// answer meanwhile is left asking as the machine asked.
async fn answered_untold(machine: &Try, vm: &Vm) -> Vec<Ring> {
    vm.pause();
    let mut rings = rings(&saved(vm));
    vm.resume().expect("the machine resumes");
    tokio::time::sleep(Duration::from_millis(300)).await;
    machine.stand_in.hold(true);
    tokio::time::sleep(Duration::from_secs(1)).await;
    vm.pause();
    let before: Vec<u16> = rings.iter().map(|ring| ring.answered(machine)).collect();
    let wanted: Vec<u16> = rings
        .iter()
        .map(|ring| machine.read16(ring.wanted_at()))
        .collect();
    for (ring, answered) in rings.iter().zip(&before) {
        machine.write16(ring.wanted_at(), answered.wrapping_add(UNTOLD));
    }
    machine.stand_in.hold(false);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut untold = 0;
    for (ring, before) in rings.iter_mut().zip(&before) {
        assert_eq!(
            ring.asked(machine),
            ring.answered(machine),
            "the storage server answers all that was asked"
        );
        ring.untold = ring.answered(machine).wrapping_sub(*before);
        untold += ring.untold;
    }
    for (ring, wanted) in rings.iter().zip(&wanted) {
        if ring.untold == 0 {
            machine.write16(ring.wanted_at(), *wanted);
        }
    }
    assert!(
        untold > 0,
        "no request was answered while the machine waited"
    );
    println!("\nvirtax-try: {untold} requests answered and not told");
    rings
}

/// That the machine has not been told of the answers since `answered_untold`.
fn still_untold(machine: &Try, rings: &[Ring]) {
    for ring in rings.iter().filter(|ring| ring.untold > 0) {
        assert_ne!(
            machine.read16(ring.wanted_at()),
            ring.answered(machine),
            "the machine was told of its answers before its block was joined again"
        );
    }
}

/// What each ring had answered when the block came back.
fn answered_now(machine: &Try, rings: &[Ring]) -> Vec<u16> {
    rings.iter().map(|ring| ring.answered(machine)).collect()
}

/// That the machine is told, within moments of its block coming back, of
/// every answer it had been left waiting on: nothing else would tell it.
async fn told_at_once(machine: &Try, rings: &[Ring], answered: &[u16]) {
    let started = Instant::now();
    loop {
        let told = rings
            .iter()
            .zip(answered)
            .filter(|(ring, _)| ring.untold > 0)
            .all(|(ring, answered)| {
                machine.read16(ring.wanted_at()).wrapping_sub(*answered) < 0x1000
            });
        if told {
            println!(
                "virtax-try: the machine is told of its answers {} ms after its block came back",
                started.elapsed().as_millis()
            );
            return;
        }
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "the machine is not told of the answers it waits on: {:?}",
            rings
                .iter()
                .zip(answered)
                .map(|(ring, answered)| (
                    *answered,
                    ring.asked(machine),
                    ring.answered(machine),
                    machine.read16(ring.wanted_at())
                ))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// How many files the writer has written so far.
async fn written(vm: &Vm, console: &mut Console, mark: &str) -> u64 {
    number(&console.run(vm, "wc -l < /sums", mark).await)
}

/// Stops the writer, drops every cache, and says how many of the files it
/// wrote read back as written, and how many do not.
async fn read_back(vm: &Vm, console: &mut Console) -> (u64, u64) {
    console
        .run(
            vm,
            "kill $(cat /writer); sleep 1; sync; echo 3 > /proc/sys/vm/drop_caches; echo",
            "stopped",
        )
        .await;
    let good = number(
        &console
            .run(
                vm,
                "sha256sum -c /sums 2>/dev/null | grep -c ': OK$'",
                "good",
            )
            .await,
    );
    let bad = number(
        &console
            .run(
                vm,
                "sha256sum -c /sums 2>/dev/null | grep -vc ': OK$'",
                "bad",
            )
            .await,
    );
    let errors = number(
        &console
            .run(
                vm,
                "dmesg | grep -ciE 'i/o error|ext4-fs error|blk_update'",
                "errors",
            )
            .await,
    );
    assert_eq!(errors, 0, "the machine saw errors on its disk");
    (good, bad)
}

/// Goes on writing for a while and checks that the writes went on and that
/// every file reads back.
async fn goes_on(vm: &Vm, console: &mut Console, before: u64) {
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after = written(vm, console, "after").await;
    println!("\nvirtax-try: {before} files written before, {after} after");
    assert!(
        after > before,
        "the writes did not go on: {before} then {after}"
    );
    let (good, bad) = read_back(vm, console).await;
    println!("virtax-try: {good} files read back as written, {bad} not");
    assert_eq!(bad, 0, "some files do not read back as written");
    assert!(good >= after, "{good} files read back of {after}");
}

async fn drop_vm(vm: Vm) {
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the try is set up");
}

fn saved(vm: &Vm) -> saved::State {
    virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .expect("the try is set up")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_block_let_go_while_its_machine_is_paused_is_joined_again_on_resume() {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let before = written(&vm, &mut console, "before").await;
    vm.pause();
    machine.stand_in.let_go();
    tokio::time::sleep(Duration::from_millis(500)).await;
    vm.resume()
        .expect("the block is joined again and the machine resumes");
    assert!(vm.lost().is_empty());
    goes_on(&vm, &mut console, before).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}

/// A block let go while its machine is held, as for a move or a point, is
/// not asked of the storage server again, however long the hold: an attach
/// from the machine left behind would take the volume from the vmm taking
/// it over. The resume asks for it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_block_let_go_while_its_machine_is_held_is_asked_for_only_at_the_resume() {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let before = written(&vm, &mut console, "before").await;
    let attached = || {
        *machine
            .stand_in
            .attached
            .lock()
            .expect("the lock is not poisoned")
    };
    vm.pause();
    let held = attached();
    machine.stand_in.let_go();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        attached(),
        held,
        "the volume is asked for while the machine is held"
    );
    vm.resume()
        .expect("the block is joined again and the machine resumes");
    assert_eq!(attached(), held + 1, "the resume asks for the volume once");
    goes_on(&vm, &mut console, before).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}

/// A block's link breaks while its machine runs, and the storage server holds
/// the block's attach unanswered, as a wedged one does: a pause meanwhile, as
/// a move's hold begins with, returns at once, and the attach, answered
/// once the machine is held, is let go again at once. The resume joins the
/// block.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_pause_never_waits_on_a_wedged_attach_and_what_it_answers_late_is_let_go() {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let before = written(&vm, &mut console, "before").await;
    let count = |of: &Arc<Mutex<usize>>| *of.lock().expect("the lock is not poisoned");
    let (attached, detached) = (
        count(&machine.stand_in.attached),
        count(&machine.stand_in.detached),
    );
    machine.stand_in.stalling.store(true, Ordering::SeqCst);
    machine.stand_in.let_go();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let asked = Instant::now();
    vm.pause();
    let took = asked.elapsed();
    assert!(
        took < Duration::from_millis(100),
        "the pause waited {took:?} on an attach"
    );
    machine.stand_in.stalling.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), async {
        while count(&machine.stand_in.detached) == detached {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the attach answered to a held machine is let go");
    assert_eq!(count(&machine.stand_in.attached), attached + 1);
    vm.resume()
        .expect("the block is joined again and the machine resumes");
    assert_eq!(
        count(&machine.stand_in.attached),
        attached + 2,
        "the resume attaches it"
    );
    goes_on(&vm, &mut console, before).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_block_let_go_before_its_machine_is_saved_goes_on_where_it_is_carried_on() {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let before = written(&vm, &mut console, "before").await;
    vm.pause();
    machine.stand_in.let_go();
    let state = saved(&vm);
    drop_vm(vm).await;
    let (vm, mut console) = machine
        .start(Some(state))
        .await
        .expect("the machine carries on");
    goes_on(&vm, &mut console, before).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_state_saved_with_its_block_needing_a_reset_goes_on_where_the_requests_stood() {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let before = written(&vm, &mut console, "before").await;
    let rings = answered_untold(&machine, &vm).await;
    let mut state = saved(&vm);
    drop_vm(vm).await;
    machine.stand_in.let_go();
    let block = state
        .devices
        .iter_mut()
        .find(|device| device.kind() == saved::Kind::Block)
        .expect("the state has the block");
    let transport = block.transport.as_mut().expect("the block has a transport");
    transport.status |= NEEDS_RESET;
    for queue in &mut transport.queues {
        queue.position = None;
    }
    println!(
        "virtax-try: the state says the block needs a reset, holds no positions, and holds answers the machine was not told of"
    );
    let answered = answered_now(&machine, &rings);
    let (vm, mut console) = machine
        .start(Some(state))
        .await
        .expect("the machine carries on");
    told_at_once(&machine, &rings, &answered).await;
    goes_on(&vm, &mut console, before).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_block_whose_link_breaks_while_its_machine_runs_is_joined_again() {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let attached = *machine
        .stand_in
        .attached
        .lock()
        .expect("the lock is not poisoned");
    machine.stand_in.let_go();
    tokio::time::timeout(Duration::from_secs(10), async {
        while *machine
            .stand_in
            .attached
            .lock()
            .expect("the lock is not poisoned")
            == attached
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the vmm asks for the block again");
    let before = written(&vm, &mut console, "before").await;
    assert!(vm.lost().is_empty());
    goes_on(&vm, &mut console, before).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_running_machine_recovers_when_the_storage_server_is_absent_at_first() {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let before = written(&vm, &mut console, "before").await;
    machine.stand_in.refusing.store(true, Ordering::SeqCst);
    machine.stand_in.let_go();
    tokio::time::timeout(Duration::from_secs(10), async {
        while vm.lost().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(vm.lost(), ["root"]);
        machine.stand_in.refusing.store(false, Ordering::SeqCst);
        while !vm.lost().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the block goes on without pausing or resuming the machine");
    goes_on(&vm, &mut console, before).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_block_that_cannot_be_had_back_is_named_and_its_machine_does_not_run_on() {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let before = written(&vm, &mut console, "before").await;
    vm.pause();
    machine.stand_in.refusing.store(true, Ordering::SeqCst);
    machine.stand_in.let_go();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let lost = vm
        .resume()
        .expect_err("a block that cannot be had back stops the resume");
    assert_eq!(lost, ["root"]);
    assert_eq!(vm.lost(), ["root"]);
    println!("\nvirtax-try: the resume is refused for the lost block {lost:?}");
    machine.stand_in.refusing.store(false, Ordering::SeqCst);
    vm.resume()
        .expect("the block is had back and the machine resumes");
    assert!(vm.lost().is_empty());
    goes_on(&vm, &mut console, before).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}

#[path = "rejoin/untold.rs"]
mod untold;

impl Try {
    /// Builds the machine ahead as `shape`, over the same memory and disk,
    /// with all but its state, and says how long that took.
    async fn prepare(&self, shape: Shape) -> (Prepared, Console, Duration) {
        let (console, out) = Console::open();
        let (machine, fittings, backing, storage) = (
            self.machine.clone(),
            self.fittings.clone(),
            self.backing.clone(),
            self.storage.clone(),
        );
        let (prepared, took) = tokio::task::spawn_blocking(move || {
            let (endings, _ended) = mpsc::unbounded_channel::<Ending>();
            let started = Instant::now();
            let prepared = Vm::prepare(
                Setup {
                    machine: &machine,
                    fittings: &fittings,
                    memory: &backing,
                    storage: &storage,
                    assets: None,
                    out,
                    endings,
                },
                shape,
            );
            (prepared, started.elapsed())
        })
        .await
        .expect("the try is set up");
        (prepared.expect("the machine is built ahead"), console, took)
    }
}

/// What a move's switch adds on the worker the machine arrives in: a machine
/// carried on the old way is taken and started from its state, and one built
/// ahead is only restored, with its disk joined to the storage server then.
/// Both go on writing their disk; the vmm's "the machine is made" lines say
/// each step, and this test says the whole of each.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_machine_built_ahead_is_restored_with_its_disk_joined_in_milliseconds() {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let before = written(&vm, &mut console, "before").await;
    vm.pause();
    machine.stand_in.let_go();
    let state = saved(&vm);
    let shape = vm.shape();
    drop_vm(vm).await;
    let started = Instant::now();
    let (vm, mut console) = machine
        .start(Some(state))
        .await
        .expect("the machine carries on");
    let carried = started.elapsed();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let between = written(&vm, &mut console, "between").await;
    assert!(
        between > before,
        "the writes did not go on after the carry-on"
    );
    vm.pause();
    machine.stand_in.let_go();
    let state = saved(&vm);
    drop_vm(vm).await;
    let (prepared, mut console, built) = machine.prepare(shape).await;
    let started = Instant::now();
    let vm = tokio::task::spawn_blocking(move || prepared.restore(&state, false).ok())
        .await
        .expect("the try is set up")
        .expect("the machine built ahead is restored");
    let restored = started.elapsed();
    println!(
        "\nvirtax-try: taken and started from the state in {} us; built ahead in {} us, then restored in {} us",
        carried.as_micros(),
        built.as_micros(),
        restored.as_micros()
    );
    goes_on(&vm, &mut console, between).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}
