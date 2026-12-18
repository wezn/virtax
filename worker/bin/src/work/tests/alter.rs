use super::*;

fn did_of(processes: &FakeProcesses, id: &str) -> Vec<Did> {
    processes
        .running
        .lock()
        .unwrap()
        .values()
        .find_map(|(_, vmm)| {
            let held = vmm.0.lock().unwrap();
            held.holding
                .as_ref()
                .filter(|(machine, _)| machine.id == id)
                .map(|_| held.did.clone())
        })
        .unwrap_or_default()
}

async fn until_did(processes: &FakeProcesses, id: &str, done: impl Fn(&[Did]) -> bool) -> Vec<Did> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let did = did_of(processes, id);
            if done(&did) {
                return did;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the vmm of {id} did not get there: {:?}",
            did_of(processes, id)
        )
    })
}

fn began(nets: &[&str], mounts: &[&str]) -> Did {
    Did::Began {
        nets: nets.iter().map(|net| (*net).to_owned()).collect(),
        mounts: mounts.iter().map(|mount| (*mount).to_owned()).collect(),
    }
}

fn after(did: &[Did], first: &Did, then: &Did) -> bool {
    did.iter()
        .position(|one| one == first)
        .is_some_and(|at| did[at + 1..].contains(then))
}

fn begin_mounting(machine: &str, blocks: &[&str]) -> Vec<u8> {
    let mut begin = init::BeginRequest::decode(begin_of(machine, &[]).as_slice()).unwrap();
    begin.mounts = blocks
        .iter()
        .map(|block| init::Mount {
            block: (*block).to_owned(),
            at: format!("/{block}"),
        })
        .collect();
    begin.encode_to_vec()
}

struct Trial {
    directory: tempfile::TempDir,
    local: Arc<Local>,
    stop: CancellationToken,
    here: Arc<Mutex<Here>>,
    processes: Arc<FakeProcesses>,
    serving: tokio::task::JoinHandle<Result<(), virtax_program::Error>>,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
}

fn change_machine(local: &Local, change: &dyn Fn(&mut Machine)) {
    change_named(local, "m", change);
}

/// Changes machine `name` in the state, as the cluster does.
fn change_named(local: &Local, name: &str, change: &dyn Fn(&mut Machine)) {
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from(name)) {
                change(m);
            }
        })
        .unwrap();
}

impl Trial {
    async fn end(self) {
        self.stop.cancel();
        self.working.await.unwrap().unwrap();
        let _ = self.serving.await;
    }
}

async fn running(most: Option<crate::state::Most>) -> Trial {
    running_named("m", most).await
}

/// A worker running machine `name` on the fake storage server: a name of
/// its own for each test, since what holds a machine back is one map for
/// the whole process, by machine.
async fn running_named(name: &str, most: Option<crate::state::Most>) -> Trial {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let here: Arc<Mutex<Here>> = Arc::default();
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: here.clone(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    for volume in [format!("{name}.root"), format!("{name}.data")] {
        want(
            &local,
            Want::Volume {
                volume: volume.as_str().into(),
                size: 64 * MIB,
                over: Vec::new(),
            },
        )
        .await;
    }
    want(
        &local,
        Want::Create {
            machine: name.into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: format!("{name}.root").as_str().into(),
            }],
        },
    )
    .await;
    change_named(&local, name, &|m| {
        m.begin = Some(begin_mounting(name, &[]));
        m.most = most;
    });
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    want(&local, phase_of(name, Phase::Running)).await;
    Trial {
        directory,
        local,
        stop,
        here,
        processes,
        serving,
        working,
    }
}

#[tokio::test]
async fn a_mounted_volume_changes_block_name_only_after_init_and_the_vmm_let_go() {
    let trial = running(None).await;
    let (local, processes) = (&trial.local, &trial.processes);
    let mount = |block: &str, volume: &str| {
        change_machine(local, &|m| {
            m.disks.retain(|disk| disk.name == m.shape.boot);
            m.disks.push(Disk {
                name: block.into(),
                volume: volume.into(),
            });
            m.begin = Some(begin_mounting("m", &[block]));
        });
    };
    mount("data", "m.data");
    let mounted = began(&["eth0"], &["data"]);
    until_did(processes, "m", |did| did.contains(&mounted)).await;

    // Unplug and replug may reach the worker in the same revision.
    mount("spare", "m.data");
    let released = began(&["eth0"], &[]);
    let unplugged = Did::Unplugged("data".into());
    let plugged = Did::Plugged("spare".into());
    let next = began(&["eth0"], &["spare"]);
    let did = until_did(processes, "m", |did| {
        after(did, &mounted, &released) || did.contains(&plugged)
    })
    .await;
    assert!(
        !did.contains(&plugged) || after(&did, &unplugged, &plugged),
        "{did:?}"
    );
    change_machine(local, &|_| {});
    let did = until_did(processes, "m", |did| did.contains(&next)).await;
    assert!(after(&did, &released, &unplugged), "{did:?}");
    assert!(after(&did, &unplugged, &plugged), "{did:?}");
    assert!(after(&did, &plugged, &next), "{did:?}");

    // A new volume under the same name must also be unmounted first.
    want(
        local,
        Want::Volume {
            volume: "m.other".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    mount("spare", "m.other");
    until_did(processes, "m", |did| after(did, &next, &released)).await;
    change_machine(local, &|_| {});
    let unplugged = Did::Unplugged("spare".into());
    let did = until_did(processes, "m", |did| after(did, &unplugged, &next)).await;
    assert!(after(&did, &unplugged, &plugged), "{did:?}");
    trial.end().await;
}

#[tokio::test]
async fn blocks_and_nets_come_and_go_while_the_machine_runs_and_init_lets_go_of_a_block_first() {
    let trial = running(None).await;
    let (directory, local, here, processes) = (
        trial.directory.path().to_owned(),
        trial.local.clone(),
        trial.here.clone(),
        trial.processes.clone(),
    );
    let change = |change: &dyn Fn(&mut Machine)| change_machine(&local, change);
    until_did(&processes, "m", |did| did.contains(&began(&["eth0"], &[]))).await;

    change(&|m| {
        m.disks.push(Disk {
            name: "data".into(),
            volume: "m.data".into(),
        });
        m.begin = Some(begin_mounting("m", &["data"]));
    });
    let plugged = Did::Plugged("data".into());
    let mounted = began(&["eth0"], &["data"]);
    until_did(&processes, "m", |did| after(did, &plugged, &mounted)).await;

    local
        .change(|state| {
            if let Some(volume) = state.volumes.get_mut(&VolumeName::from("m.data")) {
                volume.size = 128 * MIB;
            }
        })
        .unwrap();
    let grown = ("m.data".to_owned(), 128 * MIB);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !here.lock().unwrap().grown.contains(&grown) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the grown volume is ordered served at its new size");
    change(&|_| {});
    tokio::time::sleep(Duration::from_millis(200)).await;
    let orders = here.lock().unwrap().grown.clone();
    assert_eq!(
        orders.iter().filter(|order| **order == grown).count(),
        1,
        "{orders:?}"
    );

    change(&|m| {
        m.shape.nets.push(Net {
            name: "eth1".into(),
            address: "10.64.1.3".into(),
            scope: None,
        });
    });
    let plugged = Did::Plugged("eth1".into());
    let set = began(&["eth0", "eth1"], &["data"]);
    until_did(&processes, "m", |did| after(did, &plugged, &set)).await;
    let held: HeldMachine = serde_json::from_slice::<BTreeMap<String, HeldMachine>>(
        &std::fs::read(directory.join("held.json")).unwrap(),
    )
    .unwrap()["m"]
        .clone();
    assert_eq!(held.taps.len(), 2);
    assert_eq!(
        held.volumes,
        vec![VolumeName::from("m.root"), "m.data".into()]
    );

    processes
        .silent
        .store(true, std::sync::atomic::Ordering::Release);
    change(&|m| {
        m.disks.retain(|disk| disk.name != BlockName::from("data"));
        m.begin = Some(begin_mounting("m", &[]));
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    change(&|_| {});
    tokio::time::sleep(Duration::from_millis(500)).await;
    let unplugged = Did::Unplugged("data".into());
    assert!(!did_of(&processes, "m").contains(&unplugged));
    assert!(!here.lock().unwrap().dropped.contains(&"m.data".to_owned()));
    processes
        .silent
        .store(false, std::sync::atomic::Ordering::Release);
    let let_go = began(&["eth0", "eth1"], &[]);
    until_did(&processes, "m", |did| did.contains(&let_go)).await;
    change(&|_| {});
    until_did(&processes, "m", |did| after(did, &let_go, &unplugged)).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !here.lock().unwrap().dropped.contains(&"m.data".to_owned()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the volume of the block that left is dropped");

    change(&|m| m.shape.nets.retain(|net| net.name != NetName::from("eth1")));
    let unplugged = Did::Unplugged("eth1".into());
    let unset = began(&["eth0"], &[]);
    until_did(&processes, "m", |did| after(did, &unplugged, &unset)).await;
    change(&|_| {});
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let held: BTreeMap<String, HeldMachine> =
                serde_json::from_slice(&std::fs::read(directory.join("held.json")).unwrap())
                    .unwrap();
            if held["m"].taps.len() == 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the tap of the net that left is taken away");

    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Paused)).await;
    change(&|m| {
        m.shape.nets.push(Net {
            name: "eth2".into(),
            address: "10.64.2.3".into(),
            scope: None,
        });
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let plugged = Did::Plugged("eth2".into());
    assert!(!did_of(&processes, "m").contains(&plugged));
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Running,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Running)).await;
    let set = began(&["eth0", "eth2"], &[]);
    until_did(&processes, "m", |did| after(did, &plugged, &set)).await;

    trial.end().await;
}

#[tokio::test]
async fn a_running_machine_is_resized_up_and_down_within_its_most_once_for_each_size() {
    let most = crate::state::Most {
        cpus: 4,
        memory: 256 * MIB,
    };
    let trial = running(Some(most)).await;
    let regions = trial.local.state().machines[&MachineId::from("m")]
        .regions
        .clone();
    assert_eq!(
        regions.iter().map(|region| region.size).sum::<u64>(),
        256 * MIB
    );

    change_machine(&trial.local, &|m| {
        m.shape.cpus = 3;
        m.shape.memory = 192 * MIB;
    });
    let up = Did::Resized {
        cpus: 3,
        memory: 192 * MIB,
    };
    until_did(&trial.processes, "m", |did| did.contains(&up)).await;

    change_machine(&trial.local, &|m| {
        m.shape.cpus = 1;
        m.shape.memory = 128 * MIB;
    });
    let down = Did::Resized {
        cpus: 1,
        memory: 128 * MIB,
    };
    until_did(&trial.processes, "m", |did| did.contains(&down)).await;

    change_machine(&trial.local, &|m| m.shape.cpus = 8);
    let id = MachineId::from("m");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !crate::waiting::holds(&id, crate::waiting::Source::Resize) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("why the machine is not resized is said");
    let resized = did_of(&trial.processes, "m")
        .into_iter()
        .filter(|did| matches!(did, Did::Resized { .. }))
        .count();
    assert_eq!(resized, 2);

    change_machine(&trial.local, &|m| m.shape.cpus = 1);
    tokio::time::timeout(Duration::from_secs(10), async {
        while crate::waiting::holds(&id, crate::waiting::Source::Resize) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the wait is said to be over");
    trial.end().await;
}

/// A volume served at a new size, and the storage server started again:
/// the size is given again on the new conversation, since the server may
/// have ended before it took it.
#[tokio::test]
async fn a_size_given_before_a_storage_restart_is_given_again() {
    let trial = running_named("m-grown", None).await;
    let (local, here) = (trial.local.clone(), trial.here.clone());
    local
        .change(|state| {
            if let Some(volume) = state.volumes.get_mut(&VolumeName::from("m-grown.root")) {
                volume.size = 128 * MIB;
            }
        })
        .unwrap();
    let grown = ("m-grown.root".to_owned(), 128 * MIB);
    let count = || {
        here.lock()
            .unwrap()
            .grown
            .iter()
            .filter(|order| **order == grown)
            .count()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while count() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the grown volume is ordered served at its new size");
    restart_storage(&here);
    tokio::time::timeout(Duration::from_secs(10), async {
        while count() < 2 {
            change_named(&local, "m-grown", &|_| {});
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the size is given again to the storage server started again");
    trial.end().await;
}
