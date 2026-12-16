use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, HostFile, Machine, MachineAddress, MachineId, Most,
    Net, NetName, VolumeName,
};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, Setup, Vm, memory};

const BOOT: Duration = Duration::from_secs(300);
const ANSWER: Duration = Duration::from_secs(60);
const LOGIN: &str = "login:";

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

#[derive(Debug, Clone, Copy)]
enum Until {
    Line,
    Prompt,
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

    fn find(&mut self, wanted: &str, until: Until) -> Option<String> {
        let seen = self.seen.lock().expect("the lock is not poisoned");
        let at = seen[self.cursor..].find(wanted)?;
        let start = self.cursor + at;
        let end = match (seen[start..].find('\n'), until) {
            (Some(end), _) => start + end,
            (None, Until::Prompt) => start + wanted.len(),
            (None, Until::Line) => return None,
        };
        let line = seen[start..end].trim_end().to_owned();
        self.cursor = end;
        Some(line)
    }

    async fn wait(&mut self, wanted: &str, patience: Duration) -> String {
        self.wait_until(wanted, Until::Line, patience).await
    }

    async fn prompt(&mut self, wanted: &str, patience: Duration) -> String {
        self.wait_until(wanted, Until::Prompt, patience).await
    }

    async fn wait_until(&mut self, wanted: &str, until: Until, patience: Duration) -> String {
        let started = Instant::now();
        loop {
            if let Some(line) = self.find(wanted, until) {
                return line;
            }
            assert!(
                started.elapsed() < patience,
                "the machine never wrote {wanted:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn run(&mut self, vm: &Vm, command: &str, mark: &str) -> String {
        type_line(
            vm,
            &format!("echo virtax-try: {mark}-$((40 + 2)) $({command})"),
        )
        .await;
        self.wait(&format!("virtax-try: {mark}-42"), ANSWER).await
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

fn hardware_addresses(line: &str) -> std::collections::BTreeSet<&str> {
    line.split_whitespace()
        .filter(|word| word.len() == 17 && word.matches(':').count() == 5)
        .filter(|word| *word != "00:00:00:00:00:00")
        .collect()
}

fn machine(cpus: u32, memory: u64, seed: bool, address: Option<&str>) -> Machine {
    let block = |name: &str| Block {
        name: BlockName::from(name),
        volume: VolumeName::from(name),
    };
    Machine {
        id: MachineId::from("virtax-inside-firmware"),
        cpus,
        memory: Bytes(memory),
        most: Most {
            cpus,
            memory: Bytes(memory),
        },
        blocks: Blocks {
            first: block("root"),
            rest: seed.then(|| block("seed")).into_iter().collect(),
        },
        boot: Boot {
            by: By::Firmware,
            block: BlockName::from("root"),
        },
        nets: address
            .map(|address| Net {
                name: NetName::from("eth0"),
                address: MachineAddress::from(address),
            })
            .into_iter()
            .collect(),
    }
}

fn start(
    machine: &Machine,
    fittings: &Fittings,
    backing: &Backing,
    out: mpsc::UnboundedSender<Vec<u8>>,
    state: Option<&virtax_vmm::proto::saved::State>,
) -> (Vm, mpsc::UnboundedReceiver<Ending>) {
    let (endings, ended) = mpsc::unbounded_channel();
    let storage = Storage::new(
        std::path::Path::new("/nowhere"),
        tokio::runtime::Handle::current(),
    );
    let setup = Setup {
        machine,
        fittings,
        memory: backing,
        storage: &storage,
        assets: None,
        out,
        endings,
    };
    let beginning = match state {
        Some(state) => Beginning::Carry(state),
        None => Beginning::Boot,
    };
    (
        Vm::start(setup, beginning).expect("the machine starts"),
        ended,
    )
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a cloud image by firmware: needs root, KVM and the files that VIRTAX_TRY_* name"]
async fn a_machine_boots_by_firmware_and_carries_on_from_its_state() {
    virtax_program::logs();
    let cpus: u32 = optional("VIRTAX_TRY_CPUS").map_or(2, |cpus| cpus.parse().unwrap());
    let size: u64 =
        optional("VIRTAX_TRY_MEMORY_MIB").map_or(2048, |mib| mib.parse().unwrap()) << 20;
    let seed = optional("VIRTAX_TRY_SEED");
    let tap = optional("VIRTAX_TRY_TAP");
    let address = tap.as_ref().map(|_| wanted("VIRTAX_TRY_ADDRESS"));
    let user = optional("VIRTAX_TRY_USER").unwrap_or_else(|| "debian".to_owned());
    let password = optional("VIRTAX_TRY_PASSWORD").unwrap_or_else(|| "virtax".to_owned());

    let mut files = BTreeMap::from([(
        BlockName::from("root"),
        HostFile::from(wanted("VIRTAX_TRY_DISK")),
    )]);
    if let Some(seed) = &seed {
        files.insert(BlockName::from("seed"), HostFile::from(seed.clone()));
    }
    let fittings = Fittings {
        seen: None,
        boot: fitting::Boot::Firmware {
            firmware: HostFile::from(wanted("VIRTAX_TRY_FIRMWARE")),
        },
        taps: tap
            .iter()
            .map(|tap| {
                (
                    NetName::from("eth0"),
                    fitting::Tap {
                        tap: fitting::TapName::from(tap.clone()),
                        largest: fitting::Largest::USUAL,
                    },
                )
            })
            .collect(),
        memory: None,
        files,
        state: None,
        assets: None,
    };
    let first = machine(cpus, size, seed.is_some(), address.as_deref());
    let backing = Backing::File(Arc::new(memory::plain(size).unwrap()));

    let (mut console, out) = Console::open();
    let started = Instant::now();
    let (vm, _ended) = {
        let (machine, fittings, backing) = (first.clone(), fittings.clone(), backing.clone());
        tokio::task::spawn_blocking(move || start(&machine, &fittings, &backing, out, None))
            .await
            .unwrap()
    };
    if seed.is_some() {
        console.wait("virtax-try: cloud-init ran", BOOT).await;
    }
    let login = console.prompt(LOGIN, BOOT).await;
    println!(
        "\nvirtax-try: booted by firmware to {login:?} in {:?}",
        started.elapsed()
    );
    type_line(&vm, &user).await;
    console.prompt("assword:", ANSWER).await;
    type_line(&vm, &password).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let efi = console
        .run(
            &vm,
            "test -d /sys/firmware/efi && echo efi; cat /sys/class/dmi/id/sys_vendor /sys/class/dmi/id/product_name /sys/class/dmi/id/bios_vendor",
            "firmware",
        )
        .await;
    println!("\nvirtax-try: {efi}");
    assert!(efi.contains(" efi virtax virtax machine virtax"), "{efi}");
    let processors = console.run(&vm, "getconf _NPROCESSORS_ONLN", "cpus").await;
    assert_eq!(
        processors.split_whitespace().nth(2),
        Some(cpus.to_string().as_str()),
        "{processors}"
    );
    let before = console
        .run(&vm, "cut -d' ' -f1 /proc/uptime", "uptime")
        .await;
    let links = console
        .run(&vm, "ip -br link | tr '\\n' ' '", "links")
        .await;

    vm.pause();
    let state =
        virtax_vmm::saved::decode(&virtax_vmm::saved::encode(&vm.save().expect("saved"))).unwrap();
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    println!("\nvirtax-try: the first machine is saved and gone");

    let moved = optional("VIRTAX_TRY_CARRIED_ADDRESS");
    let second = machine(
        cpus,
        size,
        seed.is_some(),
        moved.as_deref().or(address.as_deref()),
    );
    let (mut console, out) = Console::open();
    let carried = Instant::now();
    let (vm, mut ended) =
        tokio::task::spawn_blocking(move || start(&second, &fittings, &backing, out, Some(&state)))
            .await
            .unwrap();
    println!(
        "\nvirtax-try: carried on from the state in {:?}",
        carried.elapsed()
    );
    let after = console
        .run(&vm, "cut -d' ' -f1 /proc/uptime", "carried")
        .await;
    let seconds = |line: &str| -> f64 {
        line.split_whitespace()
            .nth(2)
            .and_then(|seconds| seconds.parse().ok())
            .unwrap_or_else(|| panic!("no uptime in {line:?}"))
    };
    assert!(
        seconds(&after) >= seconds(&before),
        "the machine started again"
    );
    if moved.is_some() {
        let swapped = Instant::now();
        loop {
            let now = console
                .run(&vm, "ip -br link | tr '\\n' ' '", "links")
                .await;
            let seen = hardware_addresses(&now);
            if !seen.is_empty() && seen != hardware_addresses(&links) {
                println!(
                    "\nvirtax-try: the net was swapped within {:?}: {now}",
                    swapped.elapsed()
                );
                break;
            }
            assert!(swapped.elapsed() < ANSWER, "the net was not swapped: {now}");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    let pressed = Instant::now();
    vm.press_power().expect("the power button is pressed");
    let ending = tokio::time::timeout(Duration::from_secs(60), ended.recv())
        .await
        .expect("the machine powers itself off within a minute of its button");
    println!(
        "\nvirtax-try: the power button was pressed; {:?} later the machine ended by itself: {ending:?}",
        pressed.elapsed()
    );
    assert_eq!(ending, Some(Ending::PowerOff));
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}
