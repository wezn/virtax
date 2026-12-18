//! A device whose link to its backend breaks while the machine runs is
//! joined again as soon as the backend can be had, however long that takes,
//! and the waiting is never done under the PCI root's lock: the machine's
//! processors take that lock on every PCI access.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use vm_memory::GuestAddress;

use super::*;
use virtio::{Activation, Position, Positions};

/// How long the backend's join waits for it before it gives up, as a
/// vhost-user block waits for its storage server's socket.
const PATIENCE: Duration = Duration::from_millis(600);

/// A backend that is away while `away`: joining it then waits its patience
/// and fails, as a block's does while its storage server is down.
struct Away {
    away: Arc<AtomicBool>,
    /// Holds the join, as an attach to a wedged storage server does, until
    /// it is let go.
    hung: Arc<AtomicBool>,
    /// Holds the start of its queues, as vhost-user messages to a wedged
    /// storage server do, until it is let go.
    starting_hung: Arc<AtomicBool>,
    /// The joins kept, and those let go as they came back to a held machine.
    kept: Arc<AtomicUsize>,
    undone: Arc<AtomicUsize>,
    rejoined: Arc<AtomicUsize>,
    /// Held while the backend is in the machine.
    here: Arc<()>,
    activated: Arc<AtomicUsize>,
    changes: Arc<Mutex<Option<Changes>>>,
}

fn wait_out(away: &AtomicBool) -> anyhow::Result<()> {
    if away.load(Ordering::SeqCst) {
        std::thread::sleep(PATIENCE);
        anyhow::bail!("the backend is away");
    }
    Ok(())
}

impl Backend for Away {
    fn id(&self) -> u16 {
        2
    }
    fn class(&self) -> u32 {
        0x01_8000
    }
    fn features(&self) -> u64 {
        1 << 32
    }
    fn queues(&self) -> u16 {
        1
    }
    fn queue_size(&self) -> u16 {
        256
    }
    fn read_config(&self, _offset: u64, data: &mut [u8]) {
        data.fill(0);
    }
    fn activate(&mut self, _activation: Activation) -> anyhow::Result<()> {
        wait_out(&self.away)?;
        while self.starting_hung.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
        self.activated.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        Ok(vec![Some(Position::settled(0))])
    }
    fn reset(&mut self) {}
    fn watch(&mut self, changes: Changes) {
        *lock(&self.changes) = Some(changes);
    }
    fn rejoiner(&self) -> Option<virtio::Rejoin> {
        let (away, hung, rejoined, kept, undone, here) = (
            self.away.clone(),
            self.hung.clone(),
            self.rejoined.clone(),
            self.kept.clone(),
            self.undone.clone(),
            Arc::downgrade(&self.here),
        );
        Some(Arc::new(move |keep: &virtio::Keep<'_>| {
            rejoined.fetch_add(1, Ordering::SeqCst);
            if here.upgrade().is_none() {
                return Err(virtio::Unjoined::Gone);
            }
            wait_out(&away).map_err(virtio::Unjoined::Failed)?;
            while hung.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            match keep(&mut || {
                kept.fetch_add(1, Ordering::SeqCst);
            }) {
                true => Ok(()),
                false => {
                    undone.fetch_add(1, Ordering::SeqCst);
                    Err(virtio::Unjoined::Held)
                }
            }
        }))
    }
}

/// Starts the device in `slot` as a driver does: one queue, then DRIVER_OK.
fn started(root: &Mutex<pci::Root>, slot: usize) {
    let mut root = lock(root);
    let function = root
        .functions()
        .nth(slot - 1)
        .expect("the device is placed");
    let mut write = |offset: u64, value: u32| function.bar_write(offset, &value.to_le_bytes());
    write(0x14, 1 | 2);
    write(0x14, 1 | 2 | 8);
    write(0x16, 0);
    write(0x18, 16);
    write(0x20, 0x1000);
    write(0x24, 0);
    write(0x28, 0x2000);
    write(0x30, 0x3000);
    write(0x1c, 1);
    write(0x14, 1 | 2 | 8 | 4);
}

/// A machine with one running block on the backend `Away`.
struct Rig {
    maker: Maker,
    slot: usize,
    away: Arc<AtomicBool>,
    hung: Arc<AtomicBool>,
    starting_hung: Arc<AtomicBool>,
    kept: Arc<AtomicUsize>,
    undone: Arc<AtomicUsize>,
    activated: Arc<AtomicUsize>,
    rejoined: Arc<AtomicUsize>,
    changes: Changes,
}

fn rig() -> Rig {
    let maker = Maker {
        joins: Arc::default(),
        routes: Arc::new(Routes::new(vm_with_irqchip()).expect("routes")),
        windows: Arc::new(Windows(Vec::new())),
        guest: vm_memory::GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 1 << 20)])
            .expect("memory"),
        root: Arc::new(Mutex::new(pci::Root::new())),
        cpus: 1,
    };
    let starting_hung = Arc::new(AtomicBool::new(false));
    let (hung, kept, undone) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    let (away, activated, rejoined, changes) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(Mutex::new(None)),
    );
    let slot = lock(&maker.root).free().expect("a free slot");
    maker
        .place(
            slot,
            Label {
                kind: saved::Kind::Block,
                name: "root".into(),
            },
            Box::new(Away {
                away: away.clone(),
                hung: hung.clone(),
                starting_hung: starting_hung.clone(),
                kept: kept.clone(),
                undone: undone.clone(),
                rejoined: rejoined.clone(),
                here: Arc::new(()),
                activated: activated.clone(),
                changes: changes.clone(),
            }),
        )
        .expect("placed");
    started(&maker.root, slot);
    assert_eq!(activated.load(Ordering::SeqCst), 1);
    let changes = lock(&changes).clone().expect("the device is watched");
    Rig {
        maker,
        slot,
        away,
        hung,
        starting_hung,
        kept,
        undone,
        activated,
        rejoined,
        changes,
    }
}

/// Says the link broke, on a thread of its own as the link's threads do, and
/// answers when the mend ended.
fn broken(rig: &Rig) -> std::sync::mpsc::Receiver<()> {
    let (ended, ends) = std::sync::mpsc::channel();
    let changes = rig.changes.clone();
    std::thread::spawn(move || {
        changes.broken();
        let _ = ended.send(());
    });
    ends
}

#[test]
#[ignore = "needs /dev/kvm"]
fn a_running_device_whose_backend_is_away_past_its_patience_is_joined_again_off_the_lock() {
    let rig = rig();
    rig.away.store(true, Ordering::SeqCst);
    let mended = broken(&rig);
    let outage = Instant::now();
    let mut longest = Duration::ZERO;
    while outage.elapsed() < PATIENCE * 4 {
        let asked = Instant::now();
        drop(lock(&rig.maker.root));
        longest = longest.max(asked.elapsed());
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        longest < PATIENCE / 4,
        "a processor waited {longest:?} for the PCI root while the backend was away"
    );
    assert_eq!(
        lock(&rig.maker.root).lost(),
        ["root"],
        "while its backend is away the device is lost, so that a resume meanwhile is refused"
    );

    rig.away.store(false, Ordering::SeqCst);
    let back = Instant::now();
    while rig.activated.load(Ordering::SeqCst) < 2 || !lock(&rig.maker.root).lost().is_empty() {
        assert!(
            back.elapsed() < Duration::from_secs(10),
            "the device is not joined again once its backend is back: lost {:?}",
            lock(&rig.maker.root).lost()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    mended
        .recv_timeout(Duration::from_secs(5))
        .expect("the mend ends once the device goes on");
}

/// The block is unplugged while its backend is away: the mend ends.
#[test]
#[ignore = "needs /dev/kvm"]
fn the_mend_of_a_device_taken_out_of_the_machine_while_its_backend_is_away_ends() {
    let rig = rig();
    rig.away.store(true, Ordering::SeqCst);
    let mended = broken(&rig);
    std::thread::sleep(PATIENCE * 2);
    drop(lock(&rig.maker.root).remove(rig.slot));
    mended
        .recv_timeout(PATIENCE + Duration::from_secs(5))
        .expect("the mend of a device no longer in the machine ends");
}

/// The link breaks while the machine is held, as for a move or a point:
/// nothing joins the backend again, however long the hold, until the resume,
/// which joins it.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_device_whose_link_breaks_while_its_machine_is_held_is_joined_only_at_its_resume() {
    let rig = rig();
    rig.maker.joins.hold();
    let mended = broken(&rig);
    mended
        .recv_timeout(Duration::from_secs(5))
        .expect("the mend ends at once while the machine is held");
    std::thread::sleep(PATIENCE * 3);
    assert_eq!(rig.rejoined.load(Ordering::SeqCst), 0, "a join while held");
    assert_eq!(
        rig.activated.load(Ordering::SeqCst),
        1,
        "a start while held"
    );
    assert_eq!(lock(&rig.maker.root).lost(), ["root"]);

    rig.maker.joins.let_go();
    lock(&rig.maker.root).repair_lost();
    assert_eq!(
        rig.activated.load(Ordering::SeqCst),
        2,
        "the resume joins it"
    );
    assert!(lock(&rig.maker.root).lost().is_empty());
}

/// Holds the machine while a join hangs, as an attach to a wedged storage
/// server does, and answers how long the hold took.
fn held_while_a_join_hangs(rig: &Rig) -> (Duration, std::sync::mpsc::Receiver<()>) {
    rig.hung.store(true, Ordering::SeqCst);
    let mended = broken(rig);
    let began = Instant::now();
    while rig.rejoined.load(Ordering::SeqCst) == 0 {
        assert!(
            began.elapsed() < Duration::from_secs(5),
            "the join never begins"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let asked = Instant::now();
    rig.maker.joins.hold();
    (asked.elapsed(), mended)
}

/// A hold never waits on a join in flight, however long it hangs: what the
/// join opened, back once the machine is held, is let go and never started;
/// the resume joins the device.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_hold_never_waits_on_a_join_in_flight_and_what_it_opens_late_is_let_go() {
    let rig = rig();
    let (took, mended) = held_while_a_join_hangs(&rig);
    assert!(took < Duration::from_millis(50), "the hold waited {took:?}");
    std::thread::sleep(PATIENCE * 2);
    rig.hung.store(false, Ordering::SeqCst);
    mended
        .recv_timeout(Duration::from_secs(5))
        .expect("the mend ends once its join came back to a held machine");
    assert_eq!(rig.kept.load(Ordering::SeqCst), 0, "a join kept while held");
    assert_eq!(
        rig.undone.load(Ordering::SeqCst),
        1,
        "the late join is let go"
    );
    assert_eq!(
        rig.activated.load(Ordering::SeqCst),
        1,
        "a start while held"
    );
    assert_eq!(lock(&rig.maker.root).lost(), ["root"]);

    rig.maker.joins.let_go();
    lock(&rig.maker.root).repair_lost();
    assert_eq!(
        rig.activated.load(Ordering::SeqCst),
        2,
        "the resume joins it"
    );
    assert!(lock(&rig.maker.root).lost().is_empty());
}

/// A join begun while the machine ran, out across a hold and its resume,
/// and back once the gate is open again: the resume found the device not yet
/// lost and left it, so the join is kept and the device goes on, never left
/// lost with no mend.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_join_out_across_a_hold_and_its_resume_joins_the_device() {
    let rig = rig();
    let (_, mended) = held_while_a_join_hangs(&rig);
    rig.maker.joins.let_go();
    lock(&rig.maker.root).repair_lost();
    assert_eq!(
        rig.activated.load(Ordering::SeqCst),
        1,
        "the resume found nothing lost"
    );
    rig.hung.store(false, Ordering::SeqCst);
    mended
        .recv_timeout(Duration::from_secs(5))
        .expect("the mend ends once the device goes on");
    assert_eq!(
        rig.kept.load(Ordering::SeqCst),
        1,
        "the join back to an open gate is kept"
    );
    assert_eq!(rig.undone.load(Ordering::SeqCst), 0);
    assert_eq!(
        rig.activated.load(Ordering::SeqCst),
        2,
        "the device is started on it"
    );
    assert!(lock(&rig.maker.root).lost().is_empty());
}

/// A join back while the machine is held is let go, and the resume comes
/// before the mend marks the device lost: the mend finds the gate open again
/// and joins the device itself.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_join_let_go_as_held_is_tried_again_when_the_resume_came_first() {
    let rig = rig();
    let (_, mended) = held_while_a_join_hangs(&rig);
    let root = lock(&rig.maker.root);
    rig.hung.store(false, Ordering::SeqCst);
    while rig.undone.load(Ordering::SeqCst) == 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    rig.maker.joins.let_go();
    drop(root);
    mended
        .recv_timeout(Duration::from_secs(5))
        .expect("the mend ends once the device goes on");
    assert_eq!(rig.undone.load(Ordering::SeqCst), 1);
    assert_eq!(
        rig.kept.load(Ordering::SeqCst),
        1,
        "joined again once the gate is open"
    );
    assert_eq!(rig.activated.load(Ordering::SeqCst), 2);
    assert!(lock(&rig.maker.root).lost().is_empty());
}

/// The start of the device's queues on the new link hangs, as vhost-user
/// messages to a wedged storage server do, under the PCI root's lock: a hold
/// meanwhile still returns at once, since the start is not done under the
/// gate.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_hold_never_waits_on_the_start_of_a_device_on_its_new_link() {
    let rig = rig();
    rig.starting_hung.store(true, Ordering::SeqCst);
    let mended = broken(&rig);
    while rig.kept.load(Ordering::SeqCst) == 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    std::thread::sleep(Duration::from_millis(50));
    let asked = Instant::now();
    rig.maker.joins.hold();
    let took = asked.elapsed();
    assert!(took < Duration::from_millis(50), "the hold waited {took:?}");
    rig.starting_hung.store(false, Ordering::SeqCst);
    mended
        .recv_timeout(Duration::from_secs(5))
        .expect("the mend ends");
}
