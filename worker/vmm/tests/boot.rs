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

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

struct Console {
    seen: Arc<Mutex<String>>,
    cursor: usize,
    typing: mpsc::Sender<ConsoleRequest>,
    reading: tokio::task::JoinHandle<()>,
}

impl Drop for Console {
    fn drop(&mut self) {
        self.reading.abort();
    }
}

fn virtual_machines() -> std::collections::BTreeSet<std::path::PathBuf> {
    std::fs::read_dir("/sys/kernel/debug/kvm")
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .map(|entry| entry.path())
                .filter(|path| path.is_dir())
                .collect()
        })
        .unwrap_or_default()
}

fn injected(directory: Option<&std::path::Path>) -> Option<u64> {
    std::fs::read_to_string(directory?.join("irq_injections"))
        .ok()?
        .trim()
        .parse()
        .ok()
}

fn counted(line: &str) -> u64 {
    line.split_whitespace()
        .last()
        .and_then(|count| count.parse().ok())
        .unwrap_or_else(|| panic!("no count in {line:?}"))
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
        let reading = tokio::spawn(async move {
            while let Ok(Some(characters)) = written.message().await {
                let text = String::from_utf8_lossy(&characters.bytes).into_owned();
                print!("{text}");
                filling
                    .lock()
                    .expect("the console is not poisoned")
                    .push_str(&text);
            }
        });
        Self {
            seen,
            cursor: 0,
            typing,
            reading,
        }
    }

    async fn run(&mut self, command: &str, mark: &str) -> String {
        self.type_line(&format!("{command} && echo virtax-try: {mark}-$((40 + 2))"))
            .await;
        self.wait(&format!("virtax-try: {mark}-42"), BOOT).await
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

    fn find(&mut self, wanted: &str) -> Option<String> {
        let seen = self.seen.lock().expect("the console is not poisoned");
        let at = seen[self.cursor..].find(wanted)?;
        let end = self.cursor + at + seen[self.cursor + at..].find('\n')?;
        let line = seen[self.cursor + at..end].to_owned();
        self.cursor = end;
        Some(line)
    }

    async fn wait(&mut self, wanted: &str, patience: Duration) -> String {
        let started = Instant::now();
        loop {
            if let Some(line) = self.find(wanted) {
                return line;
            }
            assert!(
                started.elapsed() < patience,
                "the machine never wrote {wanted:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn quiet_for(&mut self, wanted: &str, time: Duration) {
        tokio::time::sleep(time).await;
        assert!(self.find(wanted).is_none(), "the machine wrote {wanted:?}");
    }
}

async fn told(changes: &mut tonic::Streaming<ChangesAnswer>) -> Busy {
    match changes
        .message()
        .await
        .expect("the vmm says what changed")
        .expect("the changes go on")
        .holding
    {
        Some(changes_answer::Holding::Busy(busy)) => *busy,
        other => panic!("expected the machine, got {other:?}"),
    }
}

async fn phase(changes: &mut tonic::Streaming<ChangesAnswer>) -> machine::Phase {
    told(changes).await.phase()
}

#[tokio::test]
#[ignore = "boots a machine: needs root, KVM and the files that VIRTAX_TRY_* name"]
async fn boots_a_machine_and_follows_what_it_does() {
    let program =
        optional("VIRTAX_TRY_VMM").unwrap_or_else(|| env!("CARGO_BIN_EXE_virtax-vmm").into());
    let kernel = wanted("VIRTAX_TRY_KERNEL");
    let root = wanted("VIRTAX_TRY_ROOT");
    let cpus: u32 = optional("VIRTAX_TRY_CPUS").map_or(2, |cpus| cpus.parse().unwrap());
    let memory: u64 =
        optional("VIRTAX_TRY_MEMORY_MIB").map_or(1024, |mib| mib.parse().unwrap()) << 20;
    let network = optional("VIRTAX_TRY_TAP")
        .map(|tap| (tap, wanted("VIRTAX_TRY_ADDRESS"), wanted("VIRTAX_TRY_HOST")));

    let directory = tempfile::tempdir().unwrap();
    let orders = directory.path().join("vmm.sock");
    let mut running = Running::start(&program, &["--orders", orders.to_str().unwrap()]);
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);
    let mut console = Console::open(&mut vmm).await;
    let mut changes = vmm
        .changes(ChangesRequest::default())
        .await
        .unwrap()
        .into_inner();
    changes.message().await.unwrap();

    let layered = optional("VIRTAX_TRY_MODULE").map(|_| {
        let control = virtax_host_module::Control::open().expect("the host module is loaded");
        let region = control
            .create(
                virtax_machine::Bytes(memory),
                &[],
                &virtax_host_module::MemoryLayerName::try_from(format!(
                    "virtax-boot-{}",
                    std::process::id()
                ))
                .unwrap(),
            )
            .unwrap()
            .unwrap();
        let name = virtax_host_module::MemoryName::try_from(format!(
            "virtax-try-{}",
            std::process::id()
        ))
        .unwrap();
        control
            .map(&region.name, &name, virtax_machine::Bytes(0))
            .unwrap()
            .unwrap();
        println!(
            "virtax-try: the machine's memory is {name} in the host module: region {} of {} MiB, own layer {}",
            region.name,
            region.size.0 >> 20,
            region.chain.own
        );
        (control, region, name)
    });
    let mut command_line = String::from("console=ttyS0 root=/dev/vda rw init=/init panic=-1");
    if let Some((_, address, _)) = &network {
        command_line.push_str(&format!(" virtax_address={address}"));
    }
    let busy = vmm
        .take(TakeRequest {
            machine: Some(machine::Machine {
                id: "virtax-try".into(),
                cpus,
                memory,
                most: Some(machine::Most { cpus, memory }),
                blocks: vec![machine::Block {
                    name: "root".into(),
                    volume: "root".into(),
                }],
                boot: Some(machine::Boot {
                    by: machine::boot::By::Kernel.into(),
                    block: "root".into(),
                }),
                nets: network
                    .iter()
                    .map(|(_, address, _)| machine::Net {
                        name: "eth0".into(),
                        address: address.clone(),
                    })
                    .collect(),
            }),
            fittings: Some(Fittings {
                seen: None,
                boot: Some(fittings::Boot::Kernel(KernelBoot {
                    kernel,
                    command_line,
                    initramfs: None,
                })),
                taps: network
                    .iter()
                    .map(|(tap, _, _)| Tap {
                        net: "eth0".into(),
                        tap: tap.clone(),
                        largest: None,
                    })
                    .collect(),
                memory: layered.as_ref().map(|(_, _, name)| name.to_string()),
                assets: None,
                files: vec![File {
                    block: "root".into(),
                    file: root,
                }],
                state: None,
            }),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(busy.phase(), machine::Phase::Stopped);
    assert_eq!(phase(&mut changes).await, machine::Phase::Stopped);

    let before = virtual_machines();
    let started = Instant::now();
    let busy = vmm
        .start(StartRequest::default())
        .await
        .unwrap()
        .into_inner();
    let ours: Vec<_> = virtual_machines().difference(&before).cloned().collect();
    let ours = match ours.as_slice() {
        [one] => Some(one.clone()),
        _ => None,
    };
    assert_eq!(busy.phase(), machine::Phase::Running);
    assert_eq!(phase(&mut changes).await, machine::Phase::Running);
    let up = console.wait(UP, BOOT).await;
    println!("\nvirtax-try: booted in {:?}: {up}", started.elapsed());
    assert!(up.contains(&format!("with {cpus} processors")), "{up}");

    console.run("cat /sys/block/vda/serial; echo", "disk").await;
    if let Some((control, region, _)) = &layered {
        let written = control.written(&region.name, region.size).unwrap().unwrap();
        let pages: u64 = written.iter().map(|run| run.size.0 / 4096).sum();
        println!(
            "\nvirtax-try: booting wrote {pages} of the region's {} pages ({} MiB), in {} runs, all into {}",
            region.size.0 / 4096,
            (pages * 4096) >> 20,
            written.len(),
            region.chain.own
        );
        assert!(pages > 0);
    }
    if let Some(command) = optional("VIRTAX_TRY_COMMAND") {
        console.run(&command, "command").await;
    }
    console
        .run(
            "dd if=/dev/zero of=/written bs=1M count=8 && sync && sha256sum /written",
            "wrote",
        )
        .await;

    if let Some((_, address, host)) = &network {
        console
            .run(&format!("ping -c 3 -W 2 {host}"), "reached-the-host")
            .await;
        let output = std::process::Command::new("ping")
            .args(["-c", "3", "-W", "2", address])
            .output()
            .unwrap();
        println!("{}", String::from_utf8_lossy(&output.stdout));
        assert!(output.status.success(), "the host cannot reach the machine");
        println!("virtax-try: the host reached the machine");

        let count = "awk '/virtio/ {for (i = 2; i <= NF; i++) if ($i ~ /^[0-9]+$/) s += $i} END {print s}' /proc/interrupts";
        console
            .type_line(&format!("echo virtax-try: before-$((40 + 2)) $({count})"))
            .await;
        let before = counted(&console.wait("virtax-try: before-42", BOOT).await);
        let injected_before = injected(ours.as_deref());
        let output = std::process::Command::new("ping")
            .args(["-q", "-c", "2000", "-i", "0.002", "-W", "2", address])
            .output()
            .unwrap();
        println!("{}", String::from_utf8_lossy(&output.stdout));
        assert!(output.status.success(), "the host lost the machine");
        console
            .type_line(&format!("echo virtax-try: after-$((40 + 2)) $({count})"))
            .await;
        let after = counted(&console.wait("virtax-try: after-42", BOOT).await);
        let injected_after = injected(ours.as_deref());
        console
            .run("grep -E 'CPU|virtio' /proc/interrupts", "interrupts")
            .await;
        println!(
            "\nvirtax-try: {} interrupts of the machine's devices during 2000 pings; KVM injected {} by event injection",
            after - before,
            match (injected_before, injected_after) {
                (Some(before), Some(after)) => format!(
                    "{} (its count went from {before} to {after})",
                    after - before
                ),
                _ => "an unknown number".into(),
            }
        );
    }

    if optional("VIRTAX_TRY_PAUSE").is_none_or(|pause| pause != "no") {
        let busy = vmm
            .pause(PauseRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(busy.phase(), machine::Phase::Paused);
        assert_eq!(phase(&mut changes).await, machine::Phase::Paused);
        console
            .type_line("echo virtax-try: paused-$((40 + 2))")
            .await;
        console
            .quiet_for("virtax-try: paused-42", Duration::from_secs(2))
            .await;
        println!("\nvirtax-try: paused, and nothing ran for 2 seconds");
        if let Some((control, region, _)) = &layered {
            let next =
                virtax_host_module::MemoryLayerName::try_from(format!("{}.next", region.chain.own))
                    .unwrap();
            let frozen = control.freeze(&region.name, &next).unwrap().unwrap();
            println!(
                "virtax-try: froze the region while paused: {:?} under the new own layer {}",
                frozen.chain.under, frozen.chain.own
            );
        }
        let busy = vmm
            .resume(ResumeRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(busy.phase(), machine::Phase::Running);
        assert_eq!(phase(&mut changes).await, machine::Phase::Running);
        console.wait("virtax-try: paused-42", BOOT).await;
        if let Some((control, region, _)) = &layered {
            console
                .run(
                    "mkdir -p /run/after && mount -t tmpfs after /run/after && dd if=/dev/urandom of=/run/after/random bs=1M count=16",
                    "after-freeze",
                )
                .await;
            let written = control.written(&region.name, region.size).unwrap().unwrap();
            let pages: u64 = written.iter().map(|run| run.size.0 / 4096).sum();
            println!(
                "virtax-try: after the freeze the machine runs on; it wrote {pages} pages ({} MiB) into its new own layer",
                (pages * 4096) >> 20
            );
            assert!(pages >= 4096);
        }
        println!("\nvirtax-try: resumed");
    }

    let restarts: u32 =
        optional("VIRTAX_TRY_RESTARTS").map_or(1, |restarts| restarts.parse().unwrap());
    let mut boots = match vmm
        .holding(HoldingRequest::default())
        .await
        .unwrap()
        .into_inner()
        .holding
    {
        Some(holding_answer::Holding::Busy(busy)) => busy.boots,
        other => panic!("expected the machine, got {other:?}"),
    };
    for _ in 0..restarts {
        console.type_line("reboot -f").await;
        let restarted = told(&mut changes).await;
        assert_eq!(restarted.phase(), machine::Phase::Running);
        assert_eq!(
            restarted.boots,
            boots + 1,
            "a restart is told as one boot more"
        );
        boots = restarted.boots;
        let up = console.wait(UP, BOOT).await;
        println!("\nvirtax-try: restarted itself in the same vmm: {up}");
    }
    let holding = vmm
        .holding(HoldingRequest::default())
        .await
        .unwrap()
        .into_inner();
    match holding.holding {
        Some(holding_answer::Holding::Busy(busy)) => {
            assert_eq!(busy.phase(), machine::Phase::Running)
        }
        other => panic!("expected the machine, got {other:?}"),
    }
    console.run("ls -la /written", "kept").await;

    console.type_line("poweroff -f").await;
    assert_eq!(phase(&mut changes).await, machine::Phase::Stopped);
    println!("\nvirtax-try: powered itself off, and the vmm holds it stopped");

    vmm.start(StartRequest::default()).await.unwrap();
    assert_eq!(phase(&mut changes).await, machine::Phase::Running);
    console.wait(UP, BOOT).await;
    let busy = vmm.stop(StopRequest::default()).await.unwrap().into_inner();
    assert_eq!(busy.phase(), machine::Phase::Stopped);
    assert_eq!(phase(&mut changes).await, machine::Phase::Stopped);
    println!("\nvirtax-try: started again and stopped by order");

    drop(changes);
    drop(console);
    drop(vmm);
    assert!(running.stop().await.success());
}
