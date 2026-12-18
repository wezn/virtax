use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, VolumeName,
};
use virtax_vmm::assets::{Assets, Shown, Within};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, Setup, Vm};

const BOOT: Duration = Duration::from_secs(60);
const UP: &str = "virtax-guest: up";

static LOGS: std::sync::Once = std::sync::Once::new();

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
        let line = self.wait(&format!("virtax-try: {mark}-42")).await;
        line.split_once("-42")
            .map(|(_, rest)| rest.trim().to_owned())
            .unwrap_or_default()
    }

    async fn show(&mut self, vm: &Vm, command: &str, mark: &str) {
        type_line(
            vm,
            &format!("{command}; echo virtax-try: {mark}-$((40 + 2))"),
        )
        .await;
        self.wait(&format!("virtax-try: {mark}-42")).await;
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

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn sample(root: &Path) -> Vec<u8> {
    fs::create_dir_all(root.join("init/lib")).expect("the sample is written");
    fs::create_dir_all(root.join("services/web/bin")).expect("the sample is written");
    let program: Vec<u8> = (0..3_000_000u32)
        .map(|n| (n.wrapping_mul(2_654_435_761) >> 24) as u8)
        .collect();
    fs::write(root.join("init/root"), &program).expect("the sample is written");
    fs::write(root.join("init/lib/libc.so.6"), b"a library\n").expect("the sample is written");
    symlink("libc.so.6", root.join("init/lib/libc.so")).expect("the sample is written");
    fs::write(
        root.join("services/web/bin/hello"),
        b"hello from the assets\n",
    )
    .expect("the sample is written");
    program
}

fn machine(memory: u64) -> Machine {
    let root = Block {
        name: BlockName::from("root"),
        volume: VolumeName::from("virtax-try-root"),
    };
    Machine {
        id: MachineId::from("virtax-inside-assets"),
        cpus: 2,
        memory: Bytes(memory),
        most: Most {
            cpus: 2,
            memory: Bytes(memory),
        },
        blocks: Blocks {
            first: root,
            rest: Vec::new(),
        },
        boot: Boot {
            by: By::Kernel,
            block: BlockName::from("root"),
        },
        nets: Vec::new(),
    }
}

fn fittings(command_line: &str, disk: &Path, from: &Path) -> Fittings {
    Fittings {
        seen: None,
        boot: fitting::Boot::Kernel {
            kernel: wanted("VIRTAX_TRY_KERNEL").into(),
            command_line: command_line.into(),
            initramfs: None,
        },
        taps: Default::default(),
        memory: None,
        files: [(BlockName::from("root"), disk.to_path_buf().into())]
            .into_iter()
            .collect(),
        state: None,
        assets: Some(Assets {
            from: vec![from.to_path_buf()],
        }),
    }
}

fn shown(fittings: &Fittings, cache: &Path) -> Shown {
    fittings
        .assets
        .as_ref()
        .expect("the machine is given assets")
        .shown(cache)
        .expect("the assets are shown")
}

async fn start(
    fittings: Fittings,
    shown: &Shown,
) -> (Vm, Console, mpsc::UnboundedReceiver<Ending>) {
    let storage = Storage::new(
        Path::new("/nowhere/no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let machine = machine(1 << 30);
    let (console, out) = Console::open();
    let (endings, ended) = mpsc::unbounded_channel();
    let mapping = shown.mapping();
    let vm = tokio::task::spawn_blocking(move || {
        Vm::start(
            Setup {
                machine: &machine,
                fittings: &fittings,
                memory: &Backing::Plain,
                storage: &storage,
                assets: Some(mapping),
                out,
                endings,
            },
            Beginning::Boot,
        )
        .expect("the machine starts")
    })
    .await
    .expect("the machine was started");
    (vm, console, ended)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine: needs root, KVM, VIRTAX_TRY_KERNEL with virtio-pmem, DAX and EROFS built in, VIRTAX_TRY_ROOT and VIRTAX_TRY_BUSYBOX, a static busybox"]
async fn a_machine_boots_from_its_assets() {
    LOGS.call_once(virtax_program::logs);
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("root.ext4");
    fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let from = directory.path().join("assets");
    sample(&from);
    fs::copy(wanted("VIRTAX_TRY_BUSYBOX"), from.join("init/sh")).unwrap();
    let made = std::process::Command::new("mknod")
        .arg(from.join("init/console"))
        .args(["c", "5", "1"])
        .status()
        .unwrap();
    assert!(made.success());
    let script = "exec >/init/console 2>&1; echo virtax-try: booted from the assets; for f in /* /init/* /services/web/bin/*; do echo virtax-try: has $f; done; read line </services/web/bin/hello; echo virtax-try: read $line; echo virtax-try: done; while :; do read line </init/console; done";
    let fittings = fittings(
        &format!(
            "console=ttyS0 root=/dev/pmem0 rootfstype=erofs rootflags=dax ro init=/init/sh panic=-1 -- -c \"{script}\""
        ),
        &disk,
        &from,
    );
    let shown = shown(&fittings, &directory.path().join("cache"));
    let (vm, mut console, _ended) = start(fittings, &shown).await;
    let mounted = console.wait("VFS: Mounted root").await;
    assert!(mounted.contains("erofs"), "{mounted}");
    console.wait("virtax-try: booted from the assets").await;
    let mut has = Vec::new();
    loop {
        let line = console.wait("virtax-try: ").await;
        if let Some(path) = line.strip_prefix("virtax-try: has ") {
            has.push(path.to_owned());
        } else if let Some(read) = line.strip_prefix("virtax-try: read ") {
            assert_eq!(read, "hello from the assets");
        } else if line == "virtax-try: done" {
            break;
        }
    }
    assert_eq!(
        has,
        [
            "/init",
            "/services",
            "/init/console",
            "/init/lib",
            "/init/root",
            "/init/sh",
            "/services/web/bin/hello"
        ]
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    println!("\nvirtax-try: the machine booted from its assets");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine: needs root, KVM, VIRTAX_TRY_KERNEL with virtio-pmem, DAX and EROFS built in, and VIRTAX_TRY_ROOT"]
async fn a_machine_reads_its_assets_with_direct_access() {
    LOGS.call_once(virtax_program::logs);
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("root.ext4");
    fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let from = directory.path().join("assets");
    let program = sample(&from);
    let cache = directory.path().join("cache");
    let fittings = fittings(
        "console=ttyS0 root=/dev/vda rw init=/init panic=-1",
        &disk,
        &from,
    );
    let mut shown = shown(&fittings, &cache);
    let (vm, mut console, _ended) = start(fittings.clone(), &shown).await;
    console.wait(UP).await;
    console
        .show(
            &vm,
            "mkdir -p /virtax && mount -t erofs -o ro,dax /dev/pmem0 /virtax && ls -lR /virtax && cat /virtax/services/web/bin/hello && grep pmem0 /proc/mounts && dmesg | grep -iE 'pmem|erofs|dax'",
            "mounted",
        )
        .await;
    let mounts = console.run(&vm, "grep pmem0 /proc/mounts", "mounts").await;
    assert!(mounts.contains("dax=always"), "{mounts}");
    let dax = console
        .run(&vm, "cat /sys/block/pmem0/queue/dax", "dax")
        .await;
    assert_eq!(dax, "1");
    let hello = console
        .run(&vm, "cat /virtax/services/web/bin/hello", "hello")
        .await;
    assert_eq!(hello, "hello from the assets");
    let digest = console
        .run(&vm, "sha256sum /virtax/init/root | cut -d' ' -f1", "root")
        .await;
    assert_eq!(digest, hex(&Sha256::digest(&program)));
    let link = console
        .run(&vm, "readlink /virtax/init/lib/libc.so", "link")
        .await;
    assert_eq!(link, "libc.so.6");

    let image = fs::read_dir(cache.join("seen"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|it| it == "assets"))
        .expect("the assets are kept in the cache");
    let cached = fs::read(&image).unwrap();
    let library: Vec<u8> = b"a newer library\n".repeat(1000);
    let name = hex(&Sha256::digest(&library));
    let gained = directory.path().join("gained");
    fs::create_dir_all(&gained).unwrap();
    fs::write(gained.join("library"), &library).unwrap();
    fs::write(gained.join("db"), b"a service given later\n").unwrap();
    let at = |path: &str| path.parse::<Within>().unwrap();
    shown
        .gain(&gained.join("library"), &at(&format!("init/{name}")))
        .unwrap();
    shown
        .gain(&gained.join("db"), &at("services/db/bin/db"))
        .unwrap();
    let tree = directory.path().join("tree");
    fs::create_dir_all(tree.join("bin")).unwrap();
    fs::create_dir_all(tree.join("share/doc")).unwrap();
    fs::write(tree.join("share/doc/readme"), b"a tree given later\n").unwrap();
    std::os::unix::fs::symlink("../share/doc/readme", tree.join("bin/readme")).unwrap();
    shown.gain(&tree, &at("services/tree")).unwrap();
    assert_eq!(fs::read(&image).unwrap(), cached);
    console
        .show(
            &vm,
            "echo 3 >/proc/sys/vm/drop_caches; ls -lR /virtax/init /virtax/services",
            "added",
        )
        .await;
    let read = console
        .run(
            &vm,
            &format!("sha256sum /virtax/init/{name} | cut -d' ' -f1"),
            "library",
        )
        .await;
    assert_eq!(read, name);
    let service = console
        .run(&vm, "cat /virtax/services/db/bin/db", "service")
        .await;
    assert_eq!(service, "a service given later");
    let through = console
        .run(&vm, "cat /virtax/services/tree/bin/readme", "through")
        .await;
    assert_eq!(through, "a tree given later");
    let target = console
        .run(&vm, "readlink /virtax/services/tree/bin/readme", "target")
        .await;
    assert_eq!(target, "../share/doc/readme");
    let unchanged = console
        .run(
            &vm,
            "sha256sum /virtax/init/root | cut -d' ' -f1",
            "unchanged",
        )
        .await;
    assert_eq!(unchanged, digest);
    let errors = console
        .run(&vm, "dmesg | grep -ciE 'erofs.*(error|corrupt)'", "errors")
        .await;
    assert_eq!(errors, "0");
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    let (vm, mut console, _ended) = start(fittings.clone(), &shown).await;
    console.wait(UP).await;
    let again = console
        .run(
            &vm,
            &format!("mkdir -p /virtax && mount -t erofs -o ro,dax /dev/pmem0 /virtax && sha256sum /virtax/init/{name} | cut -d' ' -f1"),
            "again",
        )
        .await;
    assert_eq!(again, name);
    let elsewhere = Assets {
        from: vec![directory.path().join("assets")],
    }
    .shown(&cache)
    .unwrap();
    let second = directory.path().join("second.ext4");
    fs::copy(wanted("VIRTAX_TRY_ROOT"), &second).unwrap();
    let mut theirs = fittings.clone();
    theirs.files = [(BlockName::from("root"), second.into())]
        .into_iter()
        .collect();
    let (other, mut console, _ended) = start(theirs, &elsewhere).await;
    console.wait(UP).await;
    let seen = console
        .run(
            &other,
            &format!("mkdir -p /virtax && mount -t erofs -o ro,dax /dev/pmem0 /virtax && ls /virtax/init/{name} 2>&1 | grep -c 'No such file'"),
            "elsewhere",
        )
        .await;
    assert_eq!(seen, "1");
    assert_eq!(fs::read(&image).unwrap(), cached);
    tokio::task::spawn_blocking(move || {
        drop(vm);
        drop(other);
    })
    .await
    .unwrap();
    println!(
        "\nvirtax-try: the machine read its assets with direct access, gained files and a tree while it ran and kept them when it started again; another machine shown the same image did not see them"
    );
}
