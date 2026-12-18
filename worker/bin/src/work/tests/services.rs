//! The worker's part in guest services and hooks, with stand-ins of its own so
//! that these tests do not change the ones in `work/tests.rs`.

use super::*;
use virtax_cluster::configuration::Hook;

/// The messages of init's proto as release/before has it (tests/init-before).
#[allow(dead_code, clippy::all, clippy::pedantic)]
mod before {
    include!(concat!(env!("OUT_DIR"), "/init_before/virtax.init.rs"));
}

/// The methods init's services had in release/before.
const BEFORE_METHODS: &[&str] = include!(concat!(env!("OUT_DIR"), "/init_before/methods.rs"));

#[derive(Default)]
struct Seen {
    holding: Option<(String, i32)>,
    assets: Vec<String>,
    gained: Vec<String>,
    library: Option<String>,
    asked_which: usize,
    replaced: Vec<String>,
    /// The machine's init is the build before's: it answers with that proto,
    /// and a call that proto has not is unimplemented.
    before: bool,
    told: Telltale,
}

/// A moment init answers only after a while, and what it was asked and
/// answered, in order.
#[derive(Default)]
struct Told {
    slow: Option<(init::Hook, Duration)>,
    said: Vec<String>,
}

type Telltale = Arc<Mutex<Told>>;

type Heard = Arc<Mutex<Vec<(String, init::Hook)>>>;

#[derive(Clone, Default)]
struct ServicesVmm(Arc<Mutex<Seen>>, Begun, Heard);

impl ServicesVmm {
    fn busy(&self) -> Result<Response<vmm::Busy>, Status> {
        let seen = self.0.lock().unwrap();
        let (id, phase) = seen
            .holding
            .clone()
            .ok_or_else(|| Status::failed_precondition("this vmm has no machine"))?;
        Ok(Response::new(vmm::Busy {
            holding: Some(machine::Machine {
                id,
                ..Default::default()
            }),
            phase,
            boots: 0,
            ..Default::default()
        }))
    }

    fn to(&self, phase: machine::Phase) -> Result<Response<vmm::Busy>, Status> {
        if let Some((_, now)) = &mut self.0.lock().unwrap().holding {
            *now = phase.into();
        }
        self.busy()
    }

    fn answer(bytes: Vec<u8>) -> Response<tonic::codegen::BoxStream<vmm::Characters>> {
        Response::new(Box::pin(tokio_stream::iter([Ok(vmm::Characters {
            bytes,
        })])))
    }
}

#[tonic::async_trait]
impl Vmm for ServicesVmm {
    async fn holding(
        &self,
        _: Request<vmm::HoldingRequest>,
    ) -> Result<Response<vmm::HoldingAnswer>, Status> {
        let holding = match self.busy() {
            Ok(busy) => vmm::holding_answer::Holding::Busy(Box::new(busy.into_inner())),
            Err(_) => vmm::holding_answer::Holding::Spare(vmm::Spare {}),
        };
        Ok(Response::new(vmm::HoldingAnswer {
            holding: Some(holding),
        }))
    }

    async fn take(
        &self,
        request: Request<vmm::TakeRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        let request = request.into_inner();
        {
            let mut seen = self.0.lock().unwrap();
            seen.assets = request
                .fittings
                .as_ref()
                .and_then(|fittings| fittings.assets.clone())
                .map(|assets| assets.from)
                .unwrap_or_default();
            seen.holding = Some((
                request
                    .machine
                    .map(|machine| machine.id)
                    .unwrap_or_default(),
                machine::Phase::Stopped.into(),
            ));
        }
        self.busy()
    }

    async fn start(&self, _: Request<vmm::StartRequest>) -> Result<Response<vmm::Busy>, Status> {
        self.to(machine::Phase::Running)
    }

    async fn stop(&self, _: Request<vmm::StopRequest>) -> Result<Response<vmm::Busy>, Status> {
        self.to(machine::Phase::Stopped)
    }

    async fn pause(&self, _: Request<vmm::PauseRequest>) -> Result<Response<vmm::Busy>, Status> {
        self.to(machine::Phase::Paused)
    }

    async fn resume(&self, _: Request<vmm::ResumeRequest>) -> Result<Response<vmm::Busy>, Status> {
        self.to(machine::Phase::Running)
    }

    /// As the real vmm: NoAssets for a machine given no assets, else a file
    /// of the assets it sees.
    async fn seen(&self, _: Request<vmm::SeenRequest>) -> Result<Response<vmm::Seen>, Status> {
        let assets = {
            let seen = self.0.lock().unwrap();
            if seen.holding.is_none() {
                return Err(Status::failed_precondition("this vmm has no machine"));
            }
            seen.assets.clone()
        };
        if assets.is_empty() {
            return Err(virtax_program::failure(
                tonic::Code::FailedPrecondition,
                "the machine was given no assets",
                "virtax.vmm.NoAssets",
                &vmm::NoAssets {},
            ));
        }
        let directory = std::env::temp_dir().join("virtax-services-seen");
        let name = assets.join("+").replace('/', "_");
        let file = directory.join(format!("{name}.assets"));
        std::fs::create_dir_all(&directory).map_err(|error| Status::internal(error.to_string()))?;
        std::fs::write(&file, format!("the assets {}\n", assets.join(" ")))
            .map_err(|error| Status::internal(error.to_string()))?;
        Ok(Response::new(vmm::Seen {
            file: file.display().to_string(),
            assets: name,
        }))
    }

    async fn save(&self, _: Request<vmm::SaveRequest>) -> Result<Response<vmm::Saved>, Status> {
        Ok(Response::new(vmm::Saved {
            bytes: vec![7, 7, 7],
        }))
    }

    async fn gain(
        &self,
        request: Request<vmm::GainRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        self.0.lock().unwrap().gained.push(request.into_inner().at);
        self.busy()
    }

    async fn call(
        &self,
        request: Request<Streaming<vmm::CallRequest>>,
    ) -> Result<Response<tonic::codegen::BoxStream<vmm::Characters>>, Status> {
        let said = request
            .into_inner()
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("init is asked nothing"))?;
        let bytes = said.said.unwrap_or_default().bytes;
        let machine = self.0.lock().unwrap().holding.clone().unwrap_or_default().0;
        if self.0.lock().unwrap().before {
            return self.as_before(&said.method, &bytes, machine);
        }
        match said.method.as_str() {
            "/virtax.init.Init/Begin" => {
                let begun = init::BeginRequest::decode(bytes.as_slice())
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let answer = init::BeginAnswer {
                    began: begun.machine.clone(),
                    unset: Vec::new(),
                };
                self.1.lock().unwrap().push(begun);
                Ok(Self::answer(answer.encode_to_vec()))
            }
            "/virtax.init.Init/Told" => {
                let asked = init::ToldRequest::decode(bytes.as_slice())
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let told = Arc::clone(&self.0.lock().unwrap().told);
                let moment = asked.moment();
                let slow = {
                    let mut told = told.lock().unwrap();
                    told.said.push(format!("asked {}", moment.as_str_name()));
                    told.slow.filter(|(slow, _)| *slow == moment)
                };
                if let Some((_, after)) = slow {
                    tokio::time::sleep(after).await;
                }
                told.lock()
                    .unwrap()
                    .said
                    .push(format!("answered {}", moment.as_str_name()));
                self.2.lock().unwrap().push((machine, moment));
                let answer = init::ToldAnswer {
                    answered: vec!["try-echo".to_owned()],
                };
                Ok(Self::answer(answer.encode_to_vec()))
            }
            "/virtax.init.Root/Which" => {
                let mut seen = self.0.lock().unwrap();
                seen.asked_which += 1;
                let library = seen
                    .library
                    .clone()
                    .unwrap_or_else(|| "init-old".to_owned());
                Ok(Self::answer(init::WhichAnswer { library }.encode_to_vec()))
            }
            "/virtax.init.Root/Replace" => {
                let asked = init::ReplaceRequest::decode(bytes.as_slice())
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let mut seen = self.0.lock().unwrap();
                seen.replaced.push(asked.library.clone());
                seen.library = Some(asked.library.clone());
                Ok(Self::answer(
                    init::ReplaceAnswer {
                        library: asked.library,
                    }
                    .encode_to_vec(),
                ))
            }
            "/virtax.init.Init/Stop" => Ok(Self::answer(
                init::StopAnswer { stopped: true }.encode_to_vec(),
            )),
            _ => Err(Status::invalid_argument("init is asked nothing it knows")),
        }
    }
}

impl ServicesVmm {
    /// What an init of the build before answers `method` with `bytes`, in
    /// that build's proto.
    fn as_before(
        &self,
        method: &str,
        bytes: &[u8],
        machine: String,
    ) -> Result<Response<tonic::codegen::BoxStream<vmm::Characters>>, Status> {
        if !BEFORE_METHODS.contains(&method) {
            return Err(Status::unimplemented(format!(
                "the init of the build before has no {method}"
            )));
        }
        let bad = |error: prost::DecodeError| Status::invalid_argument(error.to_string());
        match method {
            "/virtax.init.Init/Begin" => {
                let begun = before::BeginRequest::decode(bytes).map_err(bad)?;
                let answer = before::BeginAnswer {
                    began: begun.machine.clone(),
                    unset: Vec::new(),
                };
                let now =
                    init::BeginRequest::decode(begun.encode_to_vec().as_slice()).map_err(bad)?;
                self.1.lock().unwrap().push(now);
                Ok(Self::answer(answer.encode_to_vec()))
            }
            "/virtax.init.Init/Told" => {
                let asked = before::ToldRequest::decode(bytes).map_err(bad)?;
                let moment = init::ToldRequest::decode(asked.encode_to_vec().as_slice())
                    .map_err(bad)?
                    .moment();
                self.2.lock().unwrap().push((machine, moment));
                let answer = before::ToldAnswer {
                    answered: vec!["try-echo".to_owned()],
                };
                Ok(Self::answer(answer.encode_to_vec()))
            }
            "/virtax.init.Root/Which" => {
                let mut seen = self.0.lock().unwrap();
                seen.asked_which += 1;
                let library = seen
                    .library
                    .clone()
                    .unwrap_or_else(|| "init-before".to_owned());
                Ok(Self::answer(
                    before::WhichAnswer { library }.encode_to_vec(),
                ))
            }
            "/virtax.init.Root/Replace" => {
                let asked = before::ReplaceRequest::decode(bytes).map_err(bad)?;
                let mut seen = self.0.lock().unwrap();
                seen.replaced.push(asked.library.clone());
                seen.library = Some(asked.library.clone());
                Ok(Self::answer(
                    before::ReplaceAnswer {
                        library: asked.library,
                    }
                    .encode_to_vec(),
                ))
            }
            "/virtax.init.Init/Stop" => Ok(Self::answer(
                before::StopAnswer { stopped: true }.encode_to_vec(),
            )),
            _ => Err(Status::invalid_argument("init is asked nothing it knows")),
        }
    }
}

#[derive(Clone, Default)]
struct ServicesProcesses {
    running: Arc<Mutex<BTreeMap<PathBuf, (CancellationToken, ServicesVmm)>>>,
    begun: Begun,
    heard: Heard,
    /// Every machine's init is the build before's.
    before: bool,
    told: Telltale,
}

impl ServicesProcesses {
    fn seen(&self, machine: &str) -> Option<(Vec<String>, Vec<String>)> {
        self.running.lock().unwrap().values().find_map(|(_, vmm)| {
            let seen = vmm.0.lock().unwrap();
            seen.holding
                .as_ref()
                .filter(|(id, _)| id == machine)
                .map(|_| (seen.assets.clone(), seen.gained.clone()))
        })
    }

    fn heard(&self, machine: &str) -> Vec<init::Hook> {
        self.heard
            .lock()
            .unwrap()
            .iter()
            .filter(|(by, _)| by == machine)
            .map(|(_, moment)| *moment)
            .collect()
    }

    async fn until_heard(&self, machine: &str, times: usize) -> Vec<init::Hook> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let heard = self.heard(machine);
                if heard.len() >= times {
                    return heard;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the guest services of {machine} are told {times} times"))
    }
}

impl ServicesProcesses {
    fn said(&self) -> Vec<String> {
        self.told.lock().unwrap().said.clone()
    }

    async fn until_said(&self, what: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !self.said().iter().any(|said| said == what) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("init is never {what}"));
    }
}

impl Processes for ServicesProcesses {
    fn make_tap(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_tap(&self, _: &str) {}

    fn spawn(&self, socket: &Path) -> anyhow::Result<()> {
        let stop = CancellationToken::new();
        let vmm = ServicesVmm(
            Arc::new(Mutex::new(Seen {
                before: self.before,
                told: Arc::clone(&self.told),
                ..Seen::default()
            })),
            self.begun.clone(),
            self.heard.clone(),
        );
        self.running
            .lock()
            .unwrap()
            .insert(socket.to_owned(), (stop.clone(), vmm.clone()));
        let at = socket.to_owned();
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(VmmServer::new(vmm)),
                &at,
                stop,
            )
            .await
        });
        Ok(())
    }

    async fn end(&self, socket: &Path, _: Duration) -> anyhow::Result<()> {
        let ended = self.running.lock().unwrap().remove(socket);
        if let Some((stop, _)) = ended {
            stop.cancel();
            while socket.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        Ok(())
    }
}

fn begin_with(machine: &str, services: &[&str]) -> Vec<u8> {
    let mut begun = init::BeginRequest::decode(begin_of(machine, &[]).as_slice()).unwrap();
    begun.services = services
        .iter()
        .map(|service| init::UsesService {
            service: (*service).to_owned(),
            config: None,
        })
        .collect();
    begun.encode_to_vec()
}

fn begin(local: &Local, machine: &str, services: &[&str]) {
    local
        .change(|state| {
            if let Some(found) = state.machines.get_mut(&MachineId::from(machine)) {
                found.begin = Some(begin_with(machine, services));
            }
        })
        .unwrap();
}

fn service_part(root: &Path, service: &str) -> PathBuf {
    let part = root.join(service);
    std::fs::create_dir_all(part.join("services").join(service).join("bin")).unwrap();
    std::fs::write(part.join("services").join(format!("{service}.json")), "{}").unwrap();
    std::fs::write(
        part.join("services").join(service).join("bin/service"),
        "program",
    )
    .unwrap();
    part
}

struct Trial {
    directory: tempfile::TempDir,
    local: Arc<Local>,
    stop: CancellationToken,
    serving: tokio::task::JoinHandle<Result<(), virtax_program::Error>>,
    link_at: PathBuf,
}

impl Trial {
    fn new(stretches: Vec<Stretch>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(
            Local::open(
                "worker-0".into(),
                directory.path().join("record.json"),
                || State::new(64 * MIB, stretches.clone()),
            )
            .unwrap(),
        );
        let stop = CancellationToken::new();
        let link_at = directory.path().join("link.sock");
        let serving = {
            let (at, stop, storage) = (
                link_at.clone(),
                stop.clone(),
                FakeStorage {
                    cluster: local.clone(),
                    kept: Arc::default(),
                    here: Arc::default(),
                    lives: Arc::default(),
                },
            );
            tokio::spawn(async move {
                virtax_program::serve_unix(
                    tonic::transport::Server::builder()
                        .add_service(StorageLinkServer::new(storage)),
                    &at,
                    stop,
                )
                .await
            })
        };
        Self {
            directory,
            local,
            stop,
            serving,
            link_at,
        }
    }

    fn worker(
        &self,
        processes: &Arc<ServicesProcesses>,
        memory: FakeMemory,
        maker: Option<Arc<dyn Maker>>,
        guests: crate::services::Guests,
    ) -> Worker<Local, ServicesProcesses> {
        Worker::new(Parts {
            cluster: self.local.clone(),
            link: Link::open(self.link_at.clone(), self.local.clone()),
            memory: Arc::new(memory),
            processes: processes.clone(),
            paths: Paths {
                vmm: "virtax-vmm".into(),
                vmms: self.directory.path().join("vmm"),
                blocks: self.directory.path().join("blocks.sock"),
                held: self.directory.path().join("held.json"),
                taps: "vx".into(),
            },
            spare: 1,
            sockets: Sockets::default(),
            maker,
            network: None,
            nets: nets(),
        })
        .unwrap()
        .with_guests(guests)
    }

    async fn create(&self, machine: &str, volume: &str, assets: Option<PathBuf>) {
        want(
            &self.local,
            Want::Create {
                machine: machine.into(),
                shape: Shape {
                    cpus: 1,
                    memory: 64 * MIB,
                    boot: "root".into(),
                    nets: eth0("10.64.0.3"),
                },
                boot: Boot::Kernel {
                    kernel: "/kernel".into(),
                    command_line: String::new(),
                    assets,
                },
                disks: vec![Disk {
                    name: "root".into(),
                    volume: volume.into(),
                }],
            },
        )
        .await;
    }

    async fn end(self, working: tokio::task::JoinHandle<anyhow::Result<()>>) {
        self.stop.cancel();
        working.await.unwrap().unwrap();
        let _ = self.serving.await;
    }
}

#[tokio::test]
async fn a_machine_gets_its_guest_services_files_when_it_starts_and_gains_the_ones_it_is_given_later()
 {
    let trial = Trial::new(Vec::new());
    let parts = trial.directory.path().join("services");
    let echo = service_part(&parts, "echo");
    let later = service_part(&parts, "later");
    let guests = crate::services::Guests::default();
    guests.put("echo", echo.clone());
    let processes = Arc::new(ServicesProcesses::default());
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &["echo"]);
    let worker = trial.worker(&processes, FakeMemory::default(), None, guests.clone());
    let working = tokio::spawn(worker.work(trial.stop.clone()));

    want(&trial.local, phase_of("m", Phase::Running)).await;
    let (assets, gained) = processes.seen("m").unwrap();
    assert_eq!(assets, ["/assets".to_owned(), echo.display().to_string()]);
    assert!(gained.is_empty(), "{gained:?}");

    guests.put("later", later.clone());
    begin(&trial.local, "m", &["echo", "later"]);
    let told = told_times(&processes.begun, "m", 2).await;
    assert_eq!(told[1].services.len(), 2);
    let (_, gained) = processes.seen("m").unwrap();
    assert_eq!(gained, ["services"]);

    trial.end(working).await;
}

#[tokio::test]
async fn guest_services_are_told_before_a_capture_and_after_a_start_from_a_point_or_a_wake() {
    let trial = Trial::new(vec![Stretch {
        on: "pool".into(),
        from: 0,
        to: 1 << 30,
    }]);
    let processes = Arc::new(ServicesProcesses::default());
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", None).await;
    begin(&trial.local, "m", &[]);
    let worker = trial.worker(
        &processes,
        FakeMemory::default(),
        Some(Arc::new(FakeMaker)),
        crate::services::Guests::default(),
    );
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;
    assert!(processes.heard("m").is_empty());

    want(
        &trial.local,
        Want::Capture {
            machine: "m".into(),
            point: "p".into(),
        },
    )
    .await;
    want(&trial.local, until(Awaited::Ready { point: "p".into() })).await;
    assert_eq!(processes.heard("m"), [init::Hook::BeforeCapture]);

    want(
        &trial.local,
        Want::CarryOn {
            point: "p".into(),
            machine: "n".into(),
        },
    )
    .await;
    begin(&trial.local, "n", &[]);
    want(&trial.local, phase_of("n", Phase::Running)).await;
    assert_eq!(
        processes.until_heard("n", 1).await,
        [init::Hook::AfterStartFromPoint]
    );

    for phase in [Phase::Hibernated, Phase::Running] {
        want(
            &trial.local,
            Want::Want {
                machine: "m".into(),
                phase,
            },
        )
        .await;
        want(&trial.local, phase_of("m", phase)).await;
    }
    assert_eq!(
        processes.until_heard("m", 3).await,
        [
            init::Hook::BeforeCapture,
            init::Hook::BeforeCapture,
            init::Hook::AfterWake
        ]
    );
    trial.end(working).await;
}

/// A machine with a guest service, running, then hibernated, with init
/// answering after-wake only after `slow`.
async fn hibernated_with_a_slow_wake(
    slow: Duration,
    hooks: &[virtax_cluster::configuration::Hook],
) -> (
    Trial,
    Arc<ServicesProcesses>,
    crate::services::Guests,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let trial = Trial::new(vec![Stretch {
        on: "pool".into(),
        from: 0,
        to: 1 << 30,
    }]);
    let parts = trial.directory.path().join("services");
    let guests = crate::services::Guests::default();
    guests.put("echo", service_part(&parts, "echo"));
    guests.hears_of("echo", hooks);
    let processes = Arc::new(ServicesProcesses::default());
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &["echo"]);
    let worker = trial.worker(
        &processes,
        FakeMemory::default(),
        Some(Arc::new(FakeMaker)),
        guests.clone(),
    );
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;
    want(
        &trial.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&trial.local, phase_of("m", Phase::Hibernated)).await;
    processes.told.lock().unwrap().slow = Some((init::Hook::AfterWake, slow));
    (trial, processes, guests, working)
}

async fn wake(trial: &Trial) {
    want(
        &trial.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Running,
        },
    )
    .await;
}

#[tokio::test]
async fn a_begin_task_replaced_while_a_wake_is_told_tells_it_once_and_before_the_machine_runs() {
    let (trial, processes, guests, working) =
        hibernated_with_a_slow_wake(Duration::from_millis(1500), &[Hook::AfterWake]).await;
    let before = processes.said().len();
    wake(&trial).await;
    processes.until_said("asked HOOK_AFTER_WAKE").await;

    let parts = trial.directory.path().join("services");
    guests.put("later", service_part(&parts, "later"));
    begin(&trial.local, "m", &["echo", "later"]);
    want(&trial.local, phase_of("m", Phase::Running)).await;
    assert!(
        processes
            .said()
            .iter()
            .any(|said| said == "answered HOOK_AFTER_WAKE"),
        "the machine shows running before its services heard of the wake: {:?}",
        processes.said()
    );

    tokio::time::sleep(Duration::from_secs(2)).await;
    let wakes: Vec<String> = processes.said()[before..]
        .iter()
        .filter(|said| said.ends_with("HOOK_AFTER_WAKE"))
        .cloned()
        .collect();
    assert_eq!(wakes, ["asked HOOK_AFTER_WAKE", "answered HOOK_AFTER_WAKE"]);
    trial.end(working).await;
}

#[tokio::test]
async fn a_machine_whose_services_asked_for_no_wake_runs_without_waiting_for_one() {
    let (trial, processes, _guests, working) =
        hibernated_with_a_slow_wake(Duration::from_millis(3000), &[Hook::BeforeCapture]).await;
    let since = Instant::now();
    wake(&trial).await;
    want(&trial.local, phase_of("m", Phase::Running)).await;
    assert!(
        since.elapsed() < Duration::from_millis(2500),
        "it waited {:?} for a moment none of its services asked for",
        since.elapsed()
    );
    assert!(
        !processes
            .said()
            .iter()
            .any(|said| said == "answered HOOK_AFTER_WAKE"),
        "{:?}",
        processes.said()
    );
    trial.end(working).await;
}

#[tokio::test]
async fn a_capture_asked_while_a_wake_is_told_waits_for_it() {
    let (trial, processes, _guests, working) =
        hibernated_with_a_slow_wake(Duration::from_millis(1000), &[Hook::AfterWake]).await;
    let before = processes.said().len();
    wake(&trial).await;
    processes.until_said("asked HOOK_AFTER_WAKE").await;

    want(
        &trial.local,
        Want::Capture {
            machine: "m".into(),
            point: "p".into(),
        },
    )
    .await;
    want(&trial.local, until(Awaited::Ready { point: "p".into() })).await;
    assert_eq!(
        processes.said()[before..],
        [
            "asked HOOK_AFTER_WAKE",
            "answered HOOK_AFTER_WAKE",
            "asked HOOK_BEFORE_CAPTURE",
            "answered HOOK_BEFORE_CAPTURE",
        ]
    );
    trial.end(working).await;
}

#[tokio::test]
async fn a_running_machine_whose_init_is_another_version_gains_this_workers_library_and_uses_it() {
    let trial = Trial::new(Vec::new());
    let processes = Arc::new(ServicesProcesses::default());
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &[]);
    let library = crate::services::library::Library::in_assets(Path::new("/assets"), "init-new");
    let worker = trial
        .worker(
            &processes,
            FakeMemory::default(),
            None,
            crate::services::Guests::default(),
        )
        .with_library(Some(library));
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;

    let seen = |processes: &ServicesProcesses| {
        processes
            .running
            .lock()
            .unwrap()
            .values()
            .find_map(|(_, vmm)| {
                let seen = vmm.0.lock().unwrap();
                seen.holding
                    .is_some()
                    .then(|| (seen.gained.clone(), seen.replaced.clone(), seen.asked_which))
            })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while seen(&processes).is_none_or(|(_, replaced, _)| replaced.is_empty()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the root is told to use this worker's library");
    let (gained, replaced, asked) = seen(&processes).unwrap();
    assert_eq!(gained, ["init/init-new"]);
    assert_eq!(replaced, ["init-new"]);
    assert_eq!(asked, 1);

    begin(&trial.local, "m", &["nothing-new"]);
    told_times(&processes.begun, "m", 2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (_, replaced, asked) = seen(&processes).unwrap();
    assert_eq!((replaced.len(), asked), (1, 1));
    trial.end(working).await;
}

/// A machine whose init is the build before's (its proto as release/before has
/// it) is begun by this worker, asked which library it uses, given this
/// worker's and told to use it, all in that older proto.
#[tokio::test]
async fn a_machine_whose_init_is_the_build_befores_is_begun_and_replaced_up_to_this_workers_library()
 {
    let trial = Trial::new(Vec::new());
    let processes = Arc::new(ServicesProcesses {
        before: true,
        ..ServicesProcesses::default()
    });
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &[]);
    let library = crate::services::library::Library::in_assets(Path::new("/assets"), "init-new");
    let worker = trial
        .worker(
            &processes,
            FakeMemory::default(),
            None,
            crate::services::Guests::default(),
        )
        .with_library(Some(library));
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;
    told_times(&processes.begun, "m", 1).await;
    let seen = |processes: &ServicesProcesses| {
        processes
            .running
            .lock()
            .unwrap()
            .values()
            .find_map(|(_, vmm)| {
                let seen = vmm.0.lock().unwrap();
                seen.holding
                    .is_some()
                    .then(|| (seen.replaced.clone(), seen.asked_which))
            })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while seen(&processes).is_none_or(|(replaced, _)| replaced.is_empty()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the init of the build before is told to use this worker's library");
    assert_eq!(seen(&processes).unwrap(), (vec!["init-new".to_owned()], 1));
    trial.end(working).await;
}

/// tests/init-before is init's proto as release/before has it. Where git and
/// that commit are at hand (a checkout), a copy that differs fails with the
/// command that refreshes it; elsewhere (a source tarball) this says it is
/// skipped.
#[test]
fn init_before_is_the_proto_of_release_before() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = manifest.join("../..");
    let copy = manifest.join("tests/init-before");
    let Ok(commit) = std::fs::read_to_string(root.join("release/before")) else {
        println!("init-before: no release/before here; skipped");
        return;
    };
    let commit = commit.trim();
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(args)
            .output()
            .ok()
            .filter(|out| out.status.success())
            .map(|out| out.stdout)
    };
    let Some(listed) = git(&["ls-tree", "-r", "--name-only", commit, "guest/init/proto"]) else {
        println!("init-before: git or {commit} is not at hand; skipped");
        return;
    };
    let refresh = "worker/bin/tests/init-before/refresh";
    let mut wanted: Vec<String> = String::from_utf8_lossy(&listed)
        .lines()
        .filter(|file| file.ends_with(".proto"))
        .map(|file| file.trim_start_matches("guest/init/proto/").to_owned())
        .collect();
    wanted.sort();
    let mut have = Vec::new();
    let mut stack = vec![copy.clone()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("the copy is readable") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "proto") {
                have.push(
                    path.strip_prefix(&copy)
                        .expect("under the copy")
                        .display()
                        .to_string(),
                );
            }
        }
    }
    have.sort();
    assert_eq!(
        have, wanted,
        "tests/init-before does not hold the protos of {commit}: run {refresh}"
    );
    for file in &wanted {
        let theirs = git(&["show", &format!("{commit}:guest/init/proto/{file}")])
            .expect("a file git listed is shown");
        let ours = std::fs::read(copy.join(file)).expect("the copy's file is readable");
        assert!(
            ours == theirs,
            "tests/init-before/{file} is not as {commit} has it: run {refresh}"
        );
    }
}
