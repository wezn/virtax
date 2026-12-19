use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, VolumeName,
};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, Setup, Vm, memory};

const PATIENCE: Duration = Duration::from_secs(60);
const UP: &str = "virtax-guest: up";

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

fn start(
    machine: &Machine,
    fittings: &Fittings,
    backing: &Backing,
    storage: &Storage,
    out: mpsc::UnboundedSender<Vec<u8>>,
    state: Option<&virtax_vmm::proto::saved::State>,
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
    Vm::start(setup, beginning).expect("the machine starts")
}

const GIB: u64 = 1 << 30;
const SIZE: &str =
    "echo $(nproc) $(free -m | awk '/Mem:/ {print $2}') $(cat /sys/devices/system/cpu/online)";

async fn resize(vm: &Arc<Vm>, cpus: u8, size: u64) -> Duration {
    let asked = Instant::now();
    let vm = vm.clone();
    tokio::task::spawn_blocking(move || {
        vm.resize_memory(size).expect("the memory changes");
        vm.resize_processors(cpus).expect("the processors change");
    })
    .await
    .expect("the resize ends");
    asked.elapsed()
}

/// What the machine itself says of its size: processors running, MiB of
/// memory and the list of processors online.
#[derive(Debug, PartialEq)]
struct Said {
    processors: u8,
    mib: u64,
    online: String,
}

async fn said(console: &mut Console, vm: &Vm) -> Said {
    let line = console.run(vm, SIZE, "size").await;
    let words: Vec<&str> = line
        .trim_start_matches("virtax-try: size-42")
        .split_whitespace()
        .collect();
    let [processors, mib, online] = words[..] else {
        panic!("the machine said {line:?}");
    };
    Said {
        processors: processors.parse().expect("a count of processors"),
        mib: mib.parse().expect("MiB"),
        online: online.to_owned(),
    }
}

fn online(processors: u8) -> String {
    match processors {
        1 => "0".to_owned(),
        processors => format!("0-{}", processors - 1),
    }
}

/// The machine's memory as the kernel counts it: what the vmm gives it, less
/// at most 128 MiB the kernel keeps for itself.
fn fits(mib: u64, memory: u64) -> bool {
    mib <= memory >> 20 && mib + 128 >= memory >> 20
}

/// Waits up to 20 s for the machine to say it has `cpus` processors online
/// and `memory`, and asserts that it does and that the vmm says the same.
async fn show(
    console: &mut Console,
    vm: &Arc<Vm>,
    held: &std::fs::File,
    when: &str,
    cpus: u8,
    memory: u64,
) {
    let size = vm.size();
    assert_eq!(
        (size.cpus, size.memory),
        (u32::from(cpus), memory),
        "{when}: the vmm's processors and memory"
    );
    let started = Instant::now();
    let seen = loop {
        let seen = said(console, vm).await;
        let there =
            seen.processors == cpus && seen.online == online(cpus) && fits(seen.mib, memory);
        if there || started.elapsed() > Duration::from_secs(20) {
            break seen;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let blocks = console
        .run(
            vm,
            "echo $(cat /sys/devices/system/memory/memory*/online | grep -c 1) memory blocks online",
            "blocks",
        )
        .await;
    let allocated = std::os::unix::fs::MetadataExt::blocks(
        &held.metadata().expect("the memory's file has metadata"),
    ) * 512;
    println!(
        "\nvirtax-try: {when}: the vmm has {} processors and {} MiB; the machine says {} processors ({} online) and {} MiB; {blocks}; the host holds {} MiB for its memory",
        size.cpus,
        size.memory >> 20,
        seen.processors,
        seen.online,
        seen.mib,
        allocated >> 20
    );
    assert_eq!(
        (seen.processors, seen.online.as_str()),
        (cpus, online(cpus).as_str()),
        "{when}: the processors the machine has online"
    );
    assert!(
        fits(seen.mib, memory),
        "{when}: the machine says {} MiB, given {} MiB",
        seen.mib,
        memory >> 20
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine: needs KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT"]
async fn a_running_machine_grows_and_shrinks_and_carries_on_at_its_size() {
    virtax_program::logs();
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let boot = BlockName::from("boot");
    let mut machine = Machine {
        id: MachineId::from("virtax-inside-resize"),
        cpus: 1,
        memory: Bytes(GIB),
        most: Most {
            cpus: 4,
            memory: Bytes(4 * GIB),
        },
        blocks: Blocks {
            first: Block {
                name: boot.clone(),
                volume: VolumeName::from("virtax-inside-resize"),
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
        seen: None,
        boot: fitting::Boot::Kernel {
            kernel: wanted("VIRTAX_TRY_KERNEL").into(),
            command_line: "console=ttyS0 root=/dev/vda rw init=/init panic=-1".into(),
            initramfs: None,
        },
        taps: [].into(),
        memory: None,
        files: [(boot, disk.display().to_string().into())].into(),
        state: None,
        assets: None,
    };
    let storage = Storage::new(
        &directory.path().join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let held = Arc::new(memory::plain(4 * GIB).unwrap());
    let backing = Backing::File(held.clone());

    let (mut console, out) = Console::open();
    let vm = {
        let (machine, fittings, backing, storage) = (
            machine.clone(),
            fittings.clone(),
            backing.clone(),
            storage.clone(),
        );
        tokio::task::spawn_blocking(move || {
            start(&machine, &fittings, &backing, &storage, out, None)
        })
        .await
        .unwrap()
    };
    let vm = Arc::new(vm);
    console.wait(UP).await;
    show(&mut console, &vm, &held, "booted at 1 and 1 GiB", 1, GIB).await;

    let took = resize(&vm, 2, 2 * GIB).await;
    println!("virtax-try: growing to 2 and 2 GiB took {took:?}");
    show(&mut console, &vm, &held, "grown", 2, 2 * GIB).await;
    let filled = console
        .run(
            &vm,
            "mount -t tmpfs -o size=1800m tmpfs /mnt && dd if=/dev/zero of=/mnt/fill bs=1M count=1700 2>&1 | tail -1 && rm /mnt/fill && umount /mnt",
            "filled",
        )
        .await;
    println!("virtax-try: the machine wrote and let go of 1700 MiB: {filled}");
    show(&mut console, &vm, &held, "grown and used", 2, 2 * GIB).await;

    let took = resize(&vm, 1, GIB).await;
    println!("virtax-try: shrinking to 1 and 1 GiB took {took:?}");
    show(&mut console, &vm, &held, "shrunk", 1, GIB).await;

    let took = resize(&vm, 3, 3 * GIB).await;
    println!("virtax-try: growing to 3 and 3 GiB took {took:?}");
    show(&mut console, &vm, &held, "grown again", 3, 3 * GIB).await;

    vm.pause();
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .unwrap();
    let size = vm.size();
    drop(console);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    machine.cpus = size.cpus;
    machine.memory = Bytes(size.memory);
    machine.most = Most {
        cpus: 8,
        memory: Bytes(8 * GIB),
    };
    let (mut console, out) = Console::open();
    let vm = {
        let (machine, fittings, backing, storage) = (
            machine.clone(),
            fittings.clone(),
            backing.clone(),
            storage.clone(),
        );
        tokio::task::spawn_blocking(move || {
            start(&machine, &fittings, &backing, &storage, out, Some(&state))
        })
        .await
        .unwrap()
    };
    let vm = Arc::new(vm);
    let reach = vm.reach();
    println!(
        "virtax-try: carried on with most 8 and 8 GiB named, the machine reaches {} processors and {} MiB, as its state allows",
        reach.cpus,
        reach.memory >> 20
    );
    assert_eq!((reach.cpus, reach.memory), (4, 4 * GIB));
    show(&mut console, &vm, &held, "carried on", 3, 3 * GIB).await;

    let took = resize(&vm, 1, GIB).await;
    println!("virtax-try: after carrying on, shrinking to 1 and 1 GiB took {took:?}");
    show(&mut console, &vm, &held, "shrunk after carrying on", 1, GIB).await;
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}
