use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, VolumeName,
};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, NotRestored, Prepared, Setup, Shape, Vm, memory};

const PATIENCE: Duration = Duration::from_secs(60);
const UP: &str = "virtax-guest: up";
const TOLD: &str = "virtax-init: told";

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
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
                started.elapsed() < PATIENCE,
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

fn seconds(line: &str) -> u64 {
    line.split_whitespace()
        .nth(2)
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or_else(|| panic!("no seconds in {line:?}"))
}

fn host_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the host's clock is after 1970")
        .as_secs()
}

fn start(
    machine: &Machine,
    fittings: &Fittings,
    backing: &Backing,
    storage: &Storage,
    out: mpsc::UnboundedSender<Vec<u8>>,
    state: Option<&virtax_vmm::proto::saved::State>,
    paused: bool,
) -> Vm {
    let (endings, _ended) = mpsc::unbounded_channel::<Ending>();
    let setup = Setup {
        machine,
        fittings,
        memory: backing,
        storage,
        assets: None,
        out,
        endings,
    };
    let beginning = match state {
        Some(state) => Beginning::Carry(state),
        None => Beginning::Boot,
    };
    match paused {
        true => Vm::start_paused(setup, beginning),
        false => Vm::start(setup, beginning),
    }
    .expect("the machine starts")
}

static LOGS: std::sync::Once = std::sync::Once::new();

struct Try {
    _directory: tempfile::TempDir,
    machine: Machine,
    fittings: Fittings,
    storage: Storage,
    backing: Backing,
}

impl Try {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("a directory is made");
        let disk = directory.path().join("boot.ext4");
        std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
        let size = 512 << 20;
        let boot = BlockName::from("boot");
        let machine = Machine {
            id: MachineId::from("virtax-try-comeback"),
            cpus: 2,
            memory: Bytes(size),
            most: Most {
                cpus: 2,
                memory: Bytes(size),
            },
            blocks: Blocks {
                first: Block {
                    name: boot.clone(),
                    volume: VolumeName::from("virtax-try-comeback"),
                },
                rest: Vec::new(),
            },
            boot: Boot {
                by: By::Kernel,
                block: boot.clone(),
            },
            nets: Vec::new(),
        };
        let fittings = Fittings {
            boot: fitting::Boot::Kernel {
                kernel: wanted("VIRTAX_TRY_KERNEL").into(),
                command_line: "console=ttyS0 root=/dev/vda rw init=/init panic=-1".into(),
                initramfs: None,
            },
            taps: Default::default(),
            memory: None,
            files: [(boot, disk.display().to_string().into())].into(),
            state: None,
            seen: None,
            assets: None,
        };
        let storage = Storage::new(
            &directory.path().join("no-storage.sock"),
            tokio::runtime::Handle::current(),
        );
        let backing = Backing::File(Arc::new(memory::plain(size).expect("memory is made")));
        Self {
            _directory: directory,
            machine,
            fittings,
            storage,
            backing,
        }
    }

    // The generation page is reserved RAM. Strict /dev/mem on arm64 denies
    // reads even to guest root. Read the actual bytes backing the guest and
    // independently check that Linux processed the interrupt in dmesg.
    fn generation(&self) -> [u8; 16] {
        use std::os::unix::fs::FileExt;
        use virtax_vmm::vm::arch::{GENERATION, ram};

        let Backing::File(file) = &self.backing else {
            unreachable!()
        };
        let region = ram(self.machine.memory.0)
            .into_iter()
            .find(|r| (r.at..r.at + r.size).contains(&GENERATION))
            .expect("the generation page is in RAM");
        let mut id = [0; 16];
        file.read_exact_at(&mut id, region.offset + (GENERATION - region.at))
            .expect("the generation ID is readable");
        assert_ne!(id, [0; 16]);
        id
    }

    async fn start(
        &self,
        state: Option<virtax_vmm::proto::saved::State>,
        paused: bool,
    ) -> (Vm, Console) {
        let (console, out) = Console::open();
        let (machine, fittings, backing, storage) = (
            self.machine.clone(),
            self.fittings.clone(),
            self.backing.clone(),
            self.storage.clone(),
        );
        let vm = tokio::task::spawn_blocking(move || {
            start(
                &machine,
                &fittings,
                &backing,
                &storage,
                out,
                state.as_ref(),
                paused,
            )
        })
        .await
        .expect("the machine's start is not cancelled");
        (vm, console)
    }
}

impl Try {
    async fn prepare(&self, shape: Shape) -> (Prepared, Console) {
        let (console, out) = Console::open();
        let (machine, fittings, backing, storage) = (
            self.machine.clone(),
            self.fittings.clone(),
            self.backing.clone(),
            self.storage.clone(),
        );
        let prepared = tokio::task::spawn_blocking(move || {
            let (endings, _ended) = mpsc::unbounded_channel::<Ending>();
            Vm::prepare(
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
            )
        })
        .await
        .expect("the machine's preparing is not cancelled")
        .expect("the machine is prepared");
        (prepared, console)
    }
}

async fn loaded(vm: &Vm, console: &mut Console) {
    console.wait(UP).await;
    let loaded = console
        .run(
            vm,
            "insmod /virtax_guest.ko && cat /sys/kernel/virtax/restored",
            "loaded",
        )
        .await;
    println!("\nvirtax-try: the guest module is loaded: {loaded}");
}

fn saved(vm: &Vm) -> virtax_vmm::proto::saved::State {
    virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .expect("the state comes back as it was saved")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_carried_on_is_told_and_puts_its_clock_and_randomness_right() {
    LOGS.call_once(virtax_program::logs);
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let first = machine.generation();
    let before = seconds(&console.run(&vm, "date +%s", "before").await);

    vm.pause();
    let state = saved(&vm);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    println!(
        "\nvirtax-try: the machine is saved at {before} and gone; carrying it on in {asleep:?}"
    );
    tokio::time::sleep(asleep).await;

    let host = host_seconds();
    let (vm, mut console) = machine.start(Some(state), false).await;
    let told = console.wait(TOLD).await;
    println!("\nvirtax-try: init was told: {told}");
    let after = seconds(&console.run(&vm, "date +%s", "after").await);
    println!("virtax-try: the clock was {before} before, {after} after, the host's {host}");
    assert!(
        after >= host && after <= host + 5,
        "the clock is not the host's"
    );
    assert!(after >= before + asleep.as_secs(), "the clock did not jump");
    let second = machine.generation();
    println!("virtax-try: the generation id was {first:x?} and is {second:x?}");
    assert_ne!(first, second);
    let restored = console
        .run(&vm, "cat /sys/kernel/virtax/restored", "restored")
        .await;
    assert!(restored.ends_with("1 carried"), "{restored}");
    let logged = console
        .run(
            &vm,
            "dmesg | grep -E 'virtax_guest|virtual machine fork' | tr '\\n' '|'",
            "logged",
        )
        .await;
    println!("virtax-try: the kernel logged {logged}");
    assert!(logged.contains("carried 1: clock set"), "{logged}");
    assert!(
        logged.contains("crng reseeded due to virtual machine fork"),
        "{logged}"
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

async fn dmesg(vm: &Vm, console: &mut Console) -> String {
    let logged = console
        .run(
            vm,
            "dmesg | grep -E 'virtax_guest|virtual machine fork|NMI' | tr '\\n' '|'",
            "logged",
        )
        .await;
    println!("virtax-try: the kernel logged {logged}");
    logged
}

fn told(console: &Console) -> usize {
    console
        .seen
        .lock()
        .expect("the lock is not poisoned")
        .matches(TOLD)
        .count()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_resumed_after_a_pause_has_the_host_s_clock_and_nothing_more() {
    LOGS.call_once(virtax_program::logs);
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let first = machine.generation();
    let before = seconds(&console.run(&vm, "date +%s", "before").await);

    vm.pause();
    println!("\nvirtax-try: paused at {before}; resuming in {asleep:?}");
    tokio::time::sleep(asleep).await;
    let host = host_seconds();
    vm.resume().expect("the machine resumes");
    let after = seconds(&console.run(&vm, "date +%s", "after").await);
    println!("virtax-try: the clock was {before} before, {after} after, the host's {host}");
    assert!(
        after >= host && after <= host + 2,
        "the clock is not the host's"
    );
    let second = machine.generation();
    assert_eq!(first, second, "a resume changed the generation");
    let restored = console
        .run(&vm, "cat /sys/kernel/virtax/restored", "restored")
        .await;
    assert!(restored.ends_with("0 booted"), "{restored}");
    let logged = dmesg(&vm, &mut console).await;
    assert!(logged.contains("resumed 1: clock set"), "{logged}");
    assert!(!logged.contains("random bytes given"), "{logged}");
    assert!(!logged.contains("virtual machine fork"), "{logged}");
    assert!(
        !logged.contains("NMI received for unknown reason"),
        "{logged}"
    );
    assert_eq!(told(&console), 0, "init was told of a resume");
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_carried_on_paused_and_resumed_is_told_once_with_the_host_s_clock() {
    LOGS.call_once(virtax_program::logs);
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let before = seconds(&console.run(&vm, "date +%s", "before").await);
    vm.pause();
    let state = saved(&vm);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    let (vm, mut console) = machine.start(Some(state), true).await;
    println!("\nvirtax-try: carried on paused at {before}; resuming in {asleep:?}");
    tokio::time::sleep(asleep).await;
    let host = host_seconds();
    vm.resume().expect("the machine resumes");
    let told_line = console.wait(TOLD).await;
    println!("\nvirtax-try: init was told: {told_line}");
    let after = seconds(&console.run(&vm, "date +%s", "after").await);
    println!("virtax-try: the clock was {before} before, {after} after, the host's {host}");
    assert!(
        after >= host && after <= host + 2,
        "the clock is not the host's"
    );
    let logged = dmesg(&vm, &mut console).await;
    assert!(logged.contains("carried 1: clock set"), "{logged}");
    assert!(!logged.contains("resumed 1:"), "{logged}");
    assert!(
        !logged.contains("NMI received for unknown reason"),
        "{logged}"
    );
    assert_eq!(told(&console), 1, "init was told other than once");
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_prepared_and_restored_runs_on_with_the_host_s_clock_and_is_told_as_a_resume() {
    LOGS.call_once(virtax_program::logs);
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let before = seconds(&console.run(&vm, "date +%s", "before").await);
    let shape = vm.shape();
    vm.pause();
    let state = saved(&vm);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    let mut other = shape.clone();
    other.reporting = !other.reporting;
    let (wrong, _) = machine.prepare(other.clone()).await;
    let refused = {
        let state = state.clone();
        tokio::task::spawn_blocking(move || wrong.restore(&state, false).err())
            .await
            .unwrap()
    };
    assert!(
        matches!(&refused, Some(NotRestored::NotAsBuilt(prepared)) if *prepared == other),
        "a state of a machine built otherwise is not restored"
    );

    let (prepared, mut console) = machine.prepare(shape).await;
    println!("\nvirtax-try: prepared at {before}; restoring in {asleep:?}");
    tokio::time::sleep(asleep).await;
    let host = host_seconds();
    let started = std::time::Instant::now();
    let vm = tokio::task::spawn_blocking(move || prepared.restore(&state, false).ok())
        .await
        .unwrap()
        .expect("the machine is restored");
    let took = started.elapsed();
    println!("virtax-try: the machine was restored in {took:?}");
    let after = seconds(&console.run(&vm, "date +%s", "after").await);
    println!("virtax-try: the clock was {before} before, {after} after, the host's {host}");
    assert!(
        after >= host && after <= host + 2,
        "the clock is not the host's"
    );
    let logged = dmesg(&vm, &mut console).await;
    assert!(logged.contains("resumed 1: clock set"), "{logged}");
    assert!(!logged.contains("carried"), "{logged}");
    assert_eq!(told(&console), 0, "init was told of a restore");
    assert!(took < Duration::from_millis(50), "restoring took {took:?}");
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_throttled_machine_runs_a_share_of_the_time_and_its_clock_keeps_time() {
    LOGS.call_once(virtax_program::logs);
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let busy = "i=0; end=$(( $(date +%s) + 3 )); while [ $(date +%s) -lt $end ]; do i=$((i + 1)); done; echo $i";
    let count = |line: String| -> u64 {
        line.split_whitespace()
            .nth(2)
            .and_then(|count| count.parse().ok())
            .unwrap_or_else(|| panic!("no count in {line:?}"))
    };
    let free = count(console.run(&vm, busy, "free").await);
    vm.throttle(0.25);
    let before = host_seconds();
    let throttled = count(console.run(&vm, busy, "throttled").await);
    let after = host_seconds();
    vm.throttle(1.0);
    let again = count(console.run(&vm, busy, "again").await);
    println!(
        "virtax-try: busy turns in 3 s: {free} free, {throttled} at a quarter, {again} free again; the throttled run took {} s of the host's",
        after - before
    );
    assert!(
        throttled * 2 < free,
        "a quarter share ran {throttled} turns against {free} free"
    );
    assert!(
        again * 3 > free * 2,
        "free again ran {again} turns against {free}"
    );
    assert!(
        after - before <= 5,
        "the guest's 3 seconds took {} of the host's: its clock kept time",
        after - before
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}
