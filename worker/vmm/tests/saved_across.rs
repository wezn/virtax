//! A machine's saved state and memory carried between the vmm of the build
//! before (release/before) and this build's: a guest booted by one, held
//! still and saved, runs on in the other with its memory as it was; or, the
//! other way, the older vmm refuses a state of a newer version cleanly.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use virtax_machine::proto as machine;
use virtax_program::testing::{Running, unix};
use virtax_vmm::vmm_client::VmmClient;
use virtax_vmm::*;

const BOOT: Duration = Duration::from_secs(60);
const UP: &str = "virtax-guest: up";
const MEMORY: u64 = 256 << 20;

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// What a vmm's console writes, and a way to type into it.
struct Console {
    seen: Arc<Mutex<String>>,
    cursor: usize,
    typing: mpsc::Sender<ConsoleRequest>,
}

impl Console {
    async fn open(vmm: &mut VmmClient<tonic::transport::Channel>) -> Self {
        let (typing, typed) = mpsc::channel(16);
        let mut written = vmm
            .console(ReceiverStream::new(typed))
            .await
            .expect("the vmm opens its console")
            .into_inner();
        let seen = Arc::new(Mutex::new(String::new()));
        let filling = seen.clone();
        tokio::spawn(async move {
            while let Ok(Some(characters)) = written.message().await {
                let text = String::from_utf8_lossy(&characters.bytes).into_owned();
                print!("{text}");
                filling.lock().expect("not poisoned").push_str(&text);
            }
        });
        Self {
            seen,
            cursor: 0,
            typing,
        }
    }

    async fn type_line(&self, line: &str) {
        self.typing
            .send(ConsoleRequest {
                typed: Some(Characters {
                    bytes: format!("{line}\n").into_bytes(),
                }),
            })
            .await
            .expect("the console takes what is typed");
    }

    /// The first line written from the cursor on that holds `wanted`.
    async fn wait(&mut self, wanted: &str) -> String {
        let started = Instant::now();
        loop {
            {
                let seen = self.seen.lock().expect("not poisoned");
                if let Some(at) = seen[self.cursor..].find(wanted)
                    && let Some(end) = seen[self.cursor + at..].find('\n')
                {
                    let line = seen[self.cursor + at..self.cursor + at + end].to_owned();
                    self.cursor += at + end;
                    return line;
                }
            }
            assert!(
                started.elapsed() < BOOT,
                "the machine never wrote {wanted:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// What the guest says of its marker and counter: "mark count".
    async fn said(&mut self) -> (String, u64) {
        // A serial terminal echoes the command before the shell runs it.
        // Only its output must contain the complete prefix we wait for.
        self.type_line("printf 'virtax-%s: %s %s\\n' said $(cat /m/mark) $(cat /m/count)")
            .await;
        let line = self.wait("virtax-said: ").await;
        let mut words = line
            .trim_start_matches(|c| c != 'v')
            .trim_start_matches("virtax-said: ")
            .split_whitespace();
        let mark = words.next().expect("the guest's marker").to_owned();
        assert!(
            mark.len() == 32 && mark.bytes().all(|b| b.is_ascii_hexdigit()),
            "{line}"
        );
        let count = words
            .next()
            .expect("the guest's counter")
            .parse()
            .expect("the counter is a number");
        (mark, count)
    }
}

fn request(memory: &str, root: &std::path::Path, state: Option<Vec<u8>>) -> TakeRequest {
    TakeRequest {
        machine: Some(machine::Machine {
            id: "virtax-try-saved".into(),
            cpus: 1,
            memory: MEMORY,
            most: Some(machine::Most {
                cpus: 1,
                memory: MEMORY,
            }),
            blocks: vec![machine::Block {
                name: "root".into(),
                volume: "root".into(),
            }],
            boot: Some(machine::Boot {
                by: machine::boot::By::Kernel.into(),
                block: "root".into(),
            }),
            nets: Vec::new(),
        }),
        fittings: Some(Fittings {
            seen: None,
            boot: Some(fittings::Boot::Kernel(KernelBoot {
                kernel: wanted("VIRTAX_TRY_KERNEL"),
                command_line: "console=ttyS0 root=/dev/vda rw init=/init panic=-1".into(),
                initramfs: None,
            })),
            taps: Vec::new(),
            memory: Some(memory.to_owned()),
            assets: None,
            files: vec![File {
                block: "root".into(),
                file: root.display().to_string(),
            }],
            state: state.map(|bytes| Saved { bytes }),
        }),
    }
}

async fn vmm_at(
    program: &str,
    directory: &std::path::Path,
    name: &str,
) -> (Running, VmmClient<tonic::transport::Channel>) {
    let orders = directory.join(format!("{name}.sock"));
    let mut running = Running::start(
        program,
        &[
            "--orders",
            orders.to_str().expect("a socket path"),
            "--assets",
            directory.join("assets").to_str().expect("a cache path"),
        ],
    );
    let vmm = VmmClient::new(unix(&mut running, &orders).await);
    (running, vmm)
}

/// Boots the machine with the vmm `program` over `memory`, has the guest
/// keep a marker and a counter in a tmpfs, holds it still and saves it:
/// its state, its marker and the last count observed before the pause.
async fn boot_and_save(
    program: &str,
    directory: &std::path::Path,
    memory: &str,
    root: &std::path::Path,
) -> (Vec<u8>, String, u64) {
    let (_running, mut vmm) = vmm_at(program, directory, "first").await;
    let mut console = Console::open(&mut vmm).await;
    vmm.take(request(memory, root, None))
        .await
        .expect("the first vmm takes the machine");
    vmm.start(StartRequest::default())
        .await
        .expect("the first vmm starts it");
    console.wait(UP).await;
    console
        .type_line("mkdir -p /m && mount -t tmpfs m /m && head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \\n' > /m/mark; (i=0; while true; do i=$((i + 1)); echo $i > /m/new && mv /m/new /m/count; sleep 0.2; done) &")
        .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (mark, count) = console.said().await;
    assert!(count > 0, "the guest's counter started");
    vmm.pause(PauseRequest::default())
        .await
        .expect("the first vmm holds it still");
    let saved = vmm
        .save(SaveRequest::default())
        .await
        .expect("the first vmm saves it")
        .into_inner()
        .bytes;
    // Both VMMs use the same memory region. Resuming the first here would
    // leave the second with CPU state older than its stacks and page tables.
    (saved, mark, count)
}

/// Carries the machine on from `saved` with the vmm `program` over the same
/// memory: Ok with what the guest then says, or the vmm's refusal.
async fn carried_on(
    program: &str,
    directory: &std::path::Path,
    memory: &str,
    root: &std::path::Path,
    saved: Vec<u8>,
) -> Result<(String, u64), tonic::Status> {
    let (_running, mut vmm) = vmm_at(program, directory, "second").await;
    let mut console = Console::open(&mut vmm).await;
    vmm.take(request(memory, root, Some(saved))).await?;
    vmm.start(StartRequest::default()).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    Ok(console.said().await)
}

/// The region over which the two vmms run the machine, one after the other,
/// in the host module: (control, mapped name), kept for the whole test.
fn memory(name: &str) -> (virtax_host_module::Control, String) {
    let control = virtax_host_module::Control::open().expect("the host module is loaded");
    let region = control
        .create(
            virtax_machine::Bytes(MEMORY),
            &[],
            &virtax_host_module::MemoryLayerName::try_from(format!(
                "virtax-saved-{name}-{}",
                std::process::id()
            ))
            .expect("a layer name"),
        )
        .expect("the module answers")
        .expect("a region");
    let mapped = virtax_host_module::MemoryName::try_from(format!(
        "virtax-try-saved-{name}-{}",
        std::process::id()
    ))
    .expect("a memory name");
    control
        .map(&region.name, &mapped, virtax_machine::Bytes(0))
        .expect("the module answers")
        .expect("mapped");
    (control, mapped.to_string())
}

fn root_copy(directory: &std::path::Path) -> std::path::PathBuf {
    let root = directory.join("root.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &root).expect("the root is copied");
    root
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with two builds' vmms: needs KVM, the host module, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_BEFORE_VMM (release/before's vmm)"]
async fn a_state_saved_by_the_vmm_of_the_build_before_runs_on_in_this_builds() {
    let Some(before) = optional("VIRTAX_TRY_BEFORE_VMM") else {
        println!(
            "virtax-try: VIRTAX_TRY_BEFORE_VMM is not given (release/before's vmm): nothing is tried"
        );
        return;
    };
    let this =
        optional("VIRTAX_TRY_VMM").unwrap_or_else(|| env!("CARGO_BIN_EXE_virtax-vmm").into());
    let directory = tempfile::tempdir().expect("a directory");
    let root = root_copy(directory.path());
    let (_control, memory) = memory("forward");
    let (saved, mark, count) = boot_and_save(&before, directory.path(), &memory, &root).await;
    let (said_mark, said_count) = carried_on(&this, directory.path(), &memory, &root, saved)
        .await
        .expect("this build's vmm carries on a state of the build before");
    println!(
        "\nvirtax-try: saved by {before}, carried on by {this}: marker {said_mark}, count {count} then {said_count}"
    );
    assert_eq!(said_mark, mark, "the guest's memory is as it was saved");
    assert!(
        said_count > count,
        "the guest runs on: its counter goes on ({count} then {said_count})"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with two builds' vmms: needs KVM, the host module, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_BEFORE_VMM (release/before's vmm)"]
async fn a_state_saved_by_this_build_runs_on_in_the_vmm_of_the_build_before_or_is_refused_by_its_version()
 {
    let Some(before) = optional("VIRTAX_TRY_BEFORE_VMM") else {
        println!(
            "virtax-try: VIRTAX_TRY_BEFORE_VMM is not given (release/before's vmm): nothing is tried"
        );
        return;
    };
    let this =
        optional("VIRTAX_TRY_VMM").unwrap_or_else(|| env!("CARGO_BIN_EXE_virtax-vmm").into());
    let directory = tempfile::tempdir().expect("a directory");
    let root = root_copy(directory.path());
    let (_control, memory) = memory("back");
    let (saved, mark, count) = boot_and_save(&this, directory.path(), &memory, &root).await;
    match carried_on(&before, directory.path(), &memory, &root, saved).await {
        Ok((said_mark, said_count)) => {
            println!(
                "\nvirtax-try: saved by {this}, carried on by {before}: marker {said_mark}, count {count} then {said_count}"
            );
            assert_eq!(said_mark, mark, "the guest's memory is as it was saved");
            assert!(
                said_count > count,
                "the guest runs on ({count} then {said_count})"
            );
        }
        Err(status) => {
            println!(
                "\nvirtax-try: the vmm of the build before refused this build's state: {}",
                status.message()
            );
            assert!(
                status.message().contains("version"),
                "an older vmm refuses a newer state only by its version, cleanly: {status:?}"
            );
        }
    }
}
