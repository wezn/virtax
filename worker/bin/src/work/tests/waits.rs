use std::sync::atomic::AtomicUsize;

use super::*;

/// A stand-in cluster that counts the views of it made.
struct Viewed {
    local: Arc<Local>,
    views: AtomicUsize,
}

impl Cluster for Viewed {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn state(&self) -> Arc<State> {
        self.views.fetch_add(1, Ordering::SeqCst);
        self.local.state()
    }

    fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.local.changes()
    }

    fn position(&self) -> u64 {
        self.local.position()
    }

    fn register(&self, change: Change) {
        self.local.register(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.local.decide(change).await
    }

    async fn grant(
        &self,
        layer: &crate::state::AnyLayer,
    ) -> Result<crate::state::Placed, crate::state::Refused> {
        self.local.grant(layer).await
    }

    async fn usage(&self, usage: virtax_cluster::Usage) {
        self.local.usage(usage).await;
    }
}

/// A wait for what the storage server says makes no view of the cluster,
/// however often the cluster changes meanwhile.
#[tokio::test]
async fn a_wait_for_what_the_storage_server_says_makes_no_view_of_the_cluster() {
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
    let here: Arc<Mutex<Here>> = Arc::default();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let storage = FakeStorage {
            cluster: local.clone(),
            kept: Arc::default(),
            here: here.clone(),
            lives: Arc::default(),
        };
        let (at, stop) = (link_at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let viewed = Arc::new(Viewed {
        local: local.clone(),
        views: AtomicUsize::new(0),
    });
    let worker = Worker::new(Parts {
        cluster: viewed.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: Arc::new(FakeProcesses::default()),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let shared = Arc::clone(&worker.shared);
    let changing = |local: Arc<Local>, here: Arc<Mutex<Here>>| async move {
        for _ in 0..20 {
            local.change(|state| state.counter += 1).unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        here.lock().unwrap().dropping_slowly = false;
    };
    let volume = VolumeName::from("v");

    here.lock().unwrap().dropping_slowly = true;
    viewed.views.store(0, Ordering::SeqCst);
    let changes = tokio::spawn(changing(local.clone(), here.clone()));
    shared
        .drop_volumes(&MachineId::from("m"), std::slice::from_ref(&volume), false)
        .await
        .expect("the volume is let go");
    changes.await.unwrap();
    assert_eq!(
        viewed.views.load(Ordering::SeqCst),
        0,
        "no view of the cluster is made while waiting for the storage server"
    );

    stop.cancel();
    let _ = serving.await;
}

/// Two captures of one machine in one pass: what waits is said of every one
/// that failed, together, and a capture going through never clears the word
/// while another of the same pass still fails; once none fails it is gone.
#[test]
fn two_captures_of_one_machine_say_together_what_waits_and_one_going_through_hides_none() {
    let id = MachineId::from("mch-two-captures");
    let says = || crate::waiting::reason(&id, crate::waiting::Source::Capture);
    let a = PointId::from("pnt-a");
    let b = PointId::from("pnt-b");
    say_captures(
        &id,
        &[
            (a.clone(), Unthrough::Failed("a freeze timed out".into())),
            (
                b.clone(),
                Unthrough::Failed("the storage server refused".into()),
            ),
        ],
    );
    assert_eq!(
        says().as_deref(),
        Some(
            "its captures as points pnt-a (a freeze timed out), pnt-b (the storage server refused) have not gone through yet, and are tried again"
        ),
        "both are said"
    );
    say_captures(
        &id,
        &[(a.clone(), Unthrough::Failed("a freeze timed out".into()))],
    );
    assert_eq!(
        says().as_deref(),
        Some(
            "its capture as point pnt-a has not gone through yet, and is tried again: a freeze timed out"
        ),
        "b went through in this pass, and a, which still fails, is still said"
    );
    say_captures(&id, &[]);
    assert_eq!(says(), None, "none fails any more: nothing waits");
}

/// A capture said failing goes through in the next pass, and the machine no
/// longer runs here before the other is tried: the machine says the other,
/// not tried, and no longer the one that went through.
#[test]
fn a_capture_gone_through_is_never_said_again_when_the_machine_leaves_before_the_next() {
    let id = MachineId::from("mch-capture-left");
    let says = || crate::waiting::reason(&id, crate::waiting::Source::Capture);
    let a = PointId::from("pnt-left-a");
    let b = PointId::from("pnt-left-b");
    say_captures(
        &id,
        &[(a.clone(), Unthrough::Failed("a freeze timed out".into()))],
    );
    assert!(says().is_some_and(|said| said.contains("pnt-left-a")));
    say_captures(&id, &[(b.clone(), Unthrough::NotTried)]);
    assert_eq!(
        says().as_deref(),
        Some(
            "its capture as point pnt-left-b has not gone through yet, and is tried once it runs here again: not tried, as the machine does not run on this worker any more"
        ),
        "b, not tried, is said, and a, which went through, no longer"
    );
}

/// A worker that started again finds a vmm still running its machine: what it
/// told of the machine's `waiting` before went with it, and the cluster keeps
/// the last word. It tells the machine's reasons once, none here, so that a
/// wait over during the restart is not shown for ever.
#[tokio::test]
async fn a_worker_started_again_tells_once_what_holds_a_machine_it_finds_running() {
    let directory = tempfile::tempdir().unwrap();
    let id = MachineId::from("mch-found-after-a-start");
    let (mut worker, _, socket) = super::slowed::served(directory.path(), &id.0).await;
    crate::waiting::says(&id, crate::waiting::Source::Worker, "the disk is not ready");
    crate::waiting::forget(&id);
    let before = crate::waiting::told(&id).len();
    worker.take_in(socket).await;
    assert_eq!(crate::waiting::told(&id)[before..], [None]);
}
