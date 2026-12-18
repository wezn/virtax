use super::catalog::{Catalog, MIB, Machine, Network};
use crate::{inside, vmm};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{sleep, timeout};
use virtax_init_proto::init;
use virtax_machine::proto as model;
use virtax_vmm as vm;

const CONTROL: Duration = Duration::from_secs(15);

pub(super) fn call(method: &str, request: impl Message) -> vm::CallRequest {
    vm::CallRequest {
        method: format!("/virtax.init.Init/{method}"),
        said: Some(vm::Characters {
            bytes: request.encode_to_vec(),
        }),
    }
}
// Never truncate an active mapping if its VMM happens to lose its socket.
fn reset_ram(path: &Path, bytes: u64) -> Result<()> {
    let ram = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    ram.try_lock().context("machine memory is still in use")?;
    ram.set_len(0)?;
    ram.set_len(bytes)?;
    Ok(())
}

pub async fn phase(socket: &Path) -> Result<&'static str> {
    if !vmm::listened(socket) {
        return Ok("stopped");
    }
    let answer = timeout(
        Duration::from_secs(3),
        vmm::orders(socket).holding(vm::HoldingRequest {}),
    )
    .await??
    .into_inner();
    Ok(match answer.holding {
        Some(vm::holding_answer::Holding::Busy(b)) => match model::Phase::try_from(b.phase)? {
            model::Phase::Stopped => "stopped",
            model::Phase::Running => "running",
            model::Phase::Paused => "paused",
            model::Phase::Hibernated => "hibernated",
        },
        _ => "starting",
    })
}

impl Catalog {
    fn fittings(
        &self,
        m: &Machine,
        net: &Network,
        state: Option<vm::Saved>,
    ) -> Result<vm::TakeRequest> {
        let mut blocks = vec![];
        let mut files = vec![];
        for (name, id) in
            std::iter::once(("boot", &m.disk)).chain(m.data.as_ref().map(|d| ("data", d)))
        {
            let path = self.volume(id)?;
            ensure!(path.is_file(), "missing disk {id}");
            blocks.push(model::Block {
                name: name.into(),
                volume: id.to_owned(),
            });
            files.push(vm::File {
                block: name.into(),
                file: path.display().to_string(),
            });
        }
        let memory = m.memory_mib * MIB;
        Ok(vm::TakeRequest {
            machine: Some(model::Machine {
                id: m.name.clone(),
                cpus: m.cpus,
                memory,
                most: Some(model::Most {
                    cpus: m.cpus,
                    memory,
                }),
                blocks,
                boot: Some(model::Boot {
                    by: model::boot::By::Kernel.into(),
                    block: "boot".into(),
                }),
                nets: vec![model::Net {
                    name: "eth0".into(),
                    address: net.ip(m.host),
                }],
            }),
            fittings: Some(vm::Fittings {
                boot: Some(vm::fittings::Boot::Kernel(vm::KernelBoot {
                    kernel: self.home.join(super::GUEST_KERNEL).display().to_string(),
                    command_line: "console=ttyS0,115200n8 rdinit=/start panic=-1".into(),
                    initramfs: Some(self.home.join("guest/initramfs.cpio").display().to_string()),
                })),
                files,
                state,
                taps: vec![vm::Tap {
                    tap: format!("vxt{}", m.host),
                    net: "eth0".into(),
                    largest: Some(1500),
                }],
                ..Default::default()
            }),
        })
    }

    async fn begin(&self, m: &Machine, net: &Network) -> Result<()> {
        let image = self.disk(&m.disk)?.image.context("no OCI boot disk")?;
        let command = if m.command.is_empty() {
            image.command.clone()
        } else {
            m.command.clone()
        };
        ensure!(!command.is_empty(), "the image needs a command");
        let socket = self.socket(&m.name)?;
        let mut env: std::collections::HashMap<_, _> = image
            .env
            .into_iter()
            .map(|(k, v)| (k, v.into_bytes()))
            .collect();
        env.extend(
            m.process
                .env
                .iter()
                .map(|(k, v)| (k.clone(), v.as_bytes().to_vec())),
        );
        env.insert("VIRTAX_GATEWAY".to_owned(), net.ip(1).into_bytes());
        let mut request = init::BeginRequest {
            machine: m.name.clone(),
            name: Some(m.name.clone()),
            env,
            run: Some(init::Run {
                command,
                workdir: m.process.workdir.clone().or(image.workdir),
                user: m.process.user.clone().or(image.user),
                stop_signal: m.process.stop_signal.clone().or(image.stop_signal),
                when_it_ends: m.process.restart,
                ..Default::default()
            }),
            nets: vec![init::NetSettings {
                net: "eth0".into(),
                address: net.ip(m.host),
                gateway: net.ip(1),
                largest: 1500,
                name_servers: if net.internet {
                    vec!["10.0.2.3".into()]
                } else {
                    vec![]
                },
            }],
            mounts: m
                .data
                .iter()
                .map(|_| init::Mount {
                    block: "data".into(),
                    at: "/data".into(),
                })
                .collect(),
            ..Default::default()
        };
        // An early knock can race the guest's vsock driver. Retry transport
        // startup with a fresh time sample for each attempt.
        let started = std::time::Instant::now();
        loop {
            let mut seed = vec![0; 64];
            getrandom::fill(&mut seed).map_err(|e| anyhow::anyhow!("{e}"))?;
            request.wake = Some(init::Wake {
                unix_ns: u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?,
                seed,
            });
            match timeout(
                Duration::from_secs(5),
                inside::once(&socket, &request.encode_to_vec()),
            )
            .await
            {
                Ok(Ok(answer)) => {
                    ensure!(
                        answer.unset.is_empty(),
                        "guest rejected environment {:?}",
                        answer.unset
                    );
                    return Ok(());
                }
                Ok(Err(e)) if started.elapsed() > Duration::from_secs(12) => {
                    return Err(e.context("guest init failed"));
                }
                Err(_) if started.elapsed() > Duration::from_secs(12) => {
                    bail!("guest init timed out")
                }
                _ => sleep(Duration::from_millis(150)).await,
            }
        }
    }

    pub async fn start(&self, id: &str) -> Result<()> {
        let m = self.machine(id)?;
        let path = self.dir("machines", id)?;
        let sock = self.socket(id)?;
        ensure!(
            phase(&sock).await? == "stopped",
            "machine is already running"
        );
        if vmm::listened(&sock) {
            vmm::end(&sock, vmm::ENDING).await?;
        }
        if sock.exists() {
            fs::remove_file(&sock)?;
        }
        let network = self.network(&m.network)?;
        self.ensure_net(&network).await?;
        let pending = path.join("pending.bin");
        let state = if pending.exists() {
            Some(vm::Saved {
                bytes: fs::read(&pending)?,
            })
        } else {
            reset_ram(&path.join("ram.raw"), m.memory_mib * MIB)?;
            None
        };
        let request = self.fittings(&m, &network, state)?;
        // After any boot the volume can diverge from its source point.
        let mut disk = self.disk(&m.disk)?;
        if disk.restore.take().is_some() {
            super::write(&self.dir("disks", &m.disk)?, &disk)?;
        }
        self.gateway(&network, json!({"launch":id})).await?;
        let started = async {
            let mut orders = timeout(Duration::from_secs(8), vmm::connect(&sock)).await??;
            timeout(CONTROL, orders.take(request)).await??;
            timeout(CONTROL, orders.start(vm::StartRequest::default())).await??;
            if pending.exists() {
                fs::remove_file(&pending)?;
            }
            self.begin(&m, &network).await
        }
        .await;
        if let Err(e) = started {
            if vmm::listened(&sock) {
                let _ = vmm::end(&sock, vmm::ENDING).await;
            }
            return Err(e.context(format!(
                "starting {id}, see {}",
                path.join("vmm.log").display()
            )));
        }
        Ok(())
    }

    pub async fn stop(&self, id: &str, force: bool) -> Result<()> {
        self.shutdown(id, force, 3).await
    }
    pub async fn shutdown(&self, id: &str, force: bool, grace: u64) -> Result<()> {
        ensure!(grace <= 120, "stop grace must be at most 120 seconds");
        let _ = self.machine(id)?;
        let socket = self.socket(id)?;
        if !vmm::listened(&socket) {
            return Ok(());
        }
        if !force {
            let status = phase(&socket).await?;
            if status == "paused" {
                self.resume(id).await?;
            }
            if matches!(status, "running" | "paused") {
                inside::stop(&socket, Duration::from_secs(grace))
                    .await
                    .context("guest could not stop cleanly")?;
            }
            if status != "stopped" {
                timeout(
                    CONTROL,
                    vmm::orders(&socket).stop(vm::StopRequest::default()),
                )
                .await??;
            }
        }
        vmm::end(&socket, vmm::ENDING).await?;
        let path = self.dir("machines", id)?;
        if !path.join("pending.bin").exists() && path.join("ram.raw").exists() {
            fs::remove_file(path.join("ram.raw"))?;
        }
        Ok(())
    }

    pub async fn pause(&self, id: &str) -> Result<()> {
        timeout(
            CONTROL,
            vmm::orders(&self.socket(id)?).pause(vm::PauseRequest {}),
        )
        .await??;
        Ok(())
    }
    pub async fn resume(&self, id: &str) -> Result<()> {
        timeout(
            CONTROL,
            vmm::orders(&self.socket(id)?).resume(vm::ResumeRequest {}),
        )
        .await??;
        Ok(())
    }

    pub async fn exec(&self, id: &str, command: Vec<String>, seconds: u64) -> Result<Value> {
        ensure!(
            !command.is_empty() && (1..=120).contains(&seconds),
            "supply a guest command and a timeout of 1–120 seconds"
        );
        let socket = self.socket(id)?;
        ensure!(phase(&socket).await? == "running", "machine is not running");
        let run = async {
            use init::{exited::Exited, written::Written};
            let request = init::ExecRequest {
                command,
                timeout: Some(seconds as f64),
                ..Default::default()
            };
            let mut stream = vmm::orders(&socket)
                .call(tokio_stream::iter([call("Exec", request)]))
                .await?
                .into_inner();
            let (mut out, mut err) = (Vec::new(), Vec::new());
            let mut code = None;
            let mut signal = None;
            while let Some(chunk) = stream.message().await? {
                match init::Written::decode(&chunk.bytes[..])?.written {
                    Some(Written::Output(bytes)) => out.extend(bytes),
                    Some(Written::Errors(bytes)) => err.extend(bytes),
                    Some(Written::Exited(status)) => match status.exited {
                        Some(Exited::Code(n)) => code = Some(n),
                        Some(Exited::Signal(s)) => signal = Some(s),
                        None => {}
                    },
                    _ => {}
                }
                ensure!(
                    out.len() + err.len() <= 2 << 20,
                    "guest command output exceeded 2 MiB"
                );
            }
            ensure!(
                code.is_some() || signal.is_some(),
                "guest command did not return a status"
            );
            Ok(json!({
                "stdout": String::from_utf8_lossy(&out),
                "stderr": String::from_utf8_lossy(&err),
                "code": code,
                "signal": signal
            }))
        };
        timeout(Duration::from_secs(seconds + 5), run)
            .await
            .context("guest command timed out")?
    }

    pub async fn logs(&self, id: &str) -> Result<Value> {
        let mut lines = Vec::new();
        let mut orders = vmm::orders(&self.socket(id)?);
        let request = init::LogsRequest {
            follow: Some(false),
            tail: Some(100),
        };
        let mut stream = orders
            .call(tokio_stream::iter([call("Logs", request)]))
            .await?
            .into_inner();
        while let Some(chunk) = stream.message().await? {
            let line = init::Line::decode(&chunk.bytes[..])?;
            lines.push(
                json!({"at":line.at.map(|at|at.seconds),"stream":line.stream,"text":line.line}),
            );
        }
        Ok(json!({"lines":lines}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_lost_socket_cannot_truncate_live_memory() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("memory");
        fs::write(&path, b"live bytes").unwrap();
        let held = File::open(&path).unwrap();
        held.try_lock().unwrap();
        assert!(reset_ram(&path, 12).is_err());
        assert_eq!(fs::read(&path).unwrap(), b"live bytes");
        drop(held);
        reset_ram(&path, 12).unwrap();
        assert_eq!(fs::read(path).unwrap(), [0; 12]);
    }
}
