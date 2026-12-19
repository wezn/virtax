//! A driver's writes to a queue it started, and a device whose queues
//! cannot be taken up again after a pause or from a saved state.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use vm_memory::{Bytes, GuestAddress};

use super::*;

const MEMORY: u64 = 1 << 20;
const ACKNOWLEDGE: u8 = 1;
const DRIVER: u8 = 2;

fn memory() -> GuestMemoryMmap {
    GuestMemoryMmap::from_ranges(&[(GuestAddress(0), MEMORY as usize)]).expect("memory")
}

fn setting(desc: u64) -> Setting {
    Setting {
        size: 16,
        vector: NO_VECTOR,
        enabled: true,
        desc,
        avail: 0x2000,
        used: 0x3000,
    }
}

#[test]
fn a_queue_is_set_only_before_it_is_enabled_and_before_the_driver_is_ok() {
    let unset = Setting {
        enabled: false,
        ..setting(0x1000)
    };
    assert!(unset.writable(0), "before anything");
    assert!(unset.writable(ACKNOWLEDGE | DRIVER | FEATURES_OK));
    assert!(
        !unset.writable(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK),
        "not once the driver is ok"
    );
    assert!(
        !setting(0x1000).writable(0),
        "not once the queue is enabled"
    );
}

#[test]
fn a_queue_outside_the_machines_memory_or_across_two_regions_does_not_fit() {
    assert!(setting(0x1000).fits(256, &memory()).is_ok());
    assert!(setting(MEMORY + 0x1000).fits(256, &memory()).is_err());
    assert!(setting(0x1000).fits(256, &two_regions()).is_ok());
    assert!(
        setting(MEMORY - 128).fits(256, &two_regions()).is_err(),
        "a descriptor table of 256 bytes from 128 bytes before the second region"
    );
}

/// A backend that takes whatever it is given, counting its activations, or,
/// while `failing`, cannot start, as when the host cannot serve the device.
struct Taking {
    activated: Arc<AtomicUsize>,
    failing: Arc<AtomicBool>,
}

impl Backend for Taking {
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
        self.activated.fetch_add(1, Ordering::SeqCst);
        anyhow::ensure!(
            !self.failing.load(Ordering::SeqCst),
            "the host cannot serve the device"
        );
        Ok(())
    }
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        Ok(vec![Some(Position::settled(0))])
    }
    fn reset(&mut self) {}
}

fn transport(activated: &Arc<AtomicUsize>) -> Transport {
    transport_in(activated, memory())
}

/// Memory of two regions of 1 MiB each, the second straight after the
/// first, each a mapping of its own, as the machine's are.
fn two_regions() -> GuestMemoryMmap {
    GuestMemoryMmap::from_ranges(&[
        (GuestAddress(0), MEMORY as usize),
        (GuestAddress(MEMORY), MEMORY as usize),
    ])
    .expect("memory")
}

fn transport_in(activated: &Arc<AtomicUsize>, memory: GuestMemoryMmap) -> Transport {
    transport_of(
        Label {
            kind: saved::Kind::Block,
            name: String::from("root"),
        },
        activated,
        &Arc::new(AtomicBool::new(false)),
        memory,
    )
}

fn transport_of(
    label: Label,
    activated: &Arc<AtomicUsize>,
    failing: &Arc<AtomicBool>,
    memory: GuestMemoryMmap,
) -> Transport {
    let routes = Arc::new(Routes::new(crate::vm::vm_with_irqchip()).expect("routes"));
    Transport::new(
        label,
        Box::new(Taking {
            activated: Arc::clone(activated),
            failing: Arc::clone(failing),
        }),
        routes,
        Arc::new(Windows(Vec::new())),
        memory,
        0xe000_0000,
        8,
    )
    .expect("a transport")
}

/// Sets queue 0 at `desc` and starts the device, as a driver does.
fn started(transport: &mut Transport, desc: u64) {
    transport.write_common(0x14, u64::from(ACKNOWLEDGE | DRIVER));
    transport.write_common(0x14, u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK));
    transport.write_common(0x16, 0);
    transport.write_common(0x18, 16);
    transport.write_common(0x20, desc & 0xffff_ffff);
    transport.write_common(0x24, desc >> 32);
    transport.write_common(0x28, 0x2000);
    transport.write_common(0x30, 0x3000);
    transport.write_common(0x1c, 1);
    transport.write_common(
        0x14,
        u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK),
    );
}

/// A queue address written once the driver is ok is ignored: the device
/// is paused, saved, taken up again and restored as it was set.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_queue_address_written_once_the_driver_is_ok_changes_nothing_a_pause_or_a_restore_takes_up() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    started(&mut device, 0x1000);
    assert_eq!(activated.load(Ordering::SeqCst), 1, "started by its driver");
    device.write_common(0x16, 0);
    device.write_common(0x20, MEMORY + 0x1000);
    device.write_common(0x18, 4);
    device.write_common(0x1c, 0);
    assert_eq!(device.read_common(0x20), 0x1000, "the address is as set");
    assert_eq!(device.read_common(0x18), 16, "the size is as set");
    assert_eq!(device.read_common(0x1c), 1, "the queue stays enabled");
    let saved = device.save().expect("saved");
    device.thaw();
    assert!(
        !device.lost() && device.running(),
        "taken up after the pause"
    );
    let mut restored = transport(&activated);
    restored.restore(&saved).expect("restored");
    assert!(restored.running(), "it runs on from the state");
}

/// Queues that cannot be taken up again, as a state an earlier build saved
/// after such a write holds, leave the device needing a reset, not lost: the
/// machine runs on, and the state can be had back.
#[test]
#[ignore = "needs /dev/kvm"]
fn queues_that_cannot_be_taken_up_leave_the_device_needing_a_reset() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    started(&mut device, 0x1000);
    assert_eq!(device.needing_reset(), None, "a sound device is not named");
    device.quiesce().expect("paused");
    device.settings[0].desc = MEMORY + 0x1000;
    device.thaw();
    assert!(!device.lost(), "not lost: the machine can run on");
    assert_ne!(device.status & NEEDS_RESET, 0, "it needs a reset");
    assert!(!device.running());
    assert_eq!(
        device.needing_reset().as_deref(),
        Some("block root"),
        "it is named by its kind and name"
    );

    let mut saved = device.save().expect("saved");
    let transport_state = saved.transport.as_mut().expect("a transport");
    transport_state.status &= !u32::from(NEEDS_RESET);
    let mut restored = transport(&activated);
    restored.restore(&saved).expect("the state is had back");
    assert_ne!(
        restored.status & NEEDS_RESET,
        0,
        "it comes back needing a reset"
    );

    restored.write_common(
        0x14,
        u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK),
    );
    assert_ne!(
        restored.status & NEEDS_RESET,
        0,
        "the driver does not clear it but by a reset"
    );
    assert_eq!(restored.needing_reset().as_deref(), Some("block root"));
    restored.write_common(0x14, 0);
    assert_eq!(restored.status, 0, "reset");
    assert_eq!(restored.needing_reset(), None, "reset, it is named no more");
    started(&mut restored, 0x1000);
    assert!(restored.running(), "set anew, it runs");
}

/// A device the host cannot start when its driver starts it needs a reset,
/// but is not named as one the machine left so: the queues it set are sound,
/// and the fault is not the machine's. Nor is it named once had back from a
/// state saved so.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_device_the_host_cannot_start_is_not_named_as_left_needing_a_reset() {
    let activated = Arc::new(AtomicUsize::new(0));
    let failing = Arc::new(AtomicBool::new(true));
    let eth0 = || Label {
        kind: saved::Kind::Net,
        name: String::from("eth0"),
    };
    let mut device = transport_of(eth0(), &activated, &failing, memory());
    started(&mut device, 0x1000);
    assert_eq!(activated.load(Ordering::SeqCst), 1, "the backend was asked");
    assert_ne!(device.status & NEEDS_RESET, 0, "it needs a reset");
    assert!(!device.running());
    assert_eq!(device.needing_reset(), None, "not named: the host failed");

    let saved = device.save().expect("saved");
    failing.store(false, Ordering::SeqCst);
    let mut restored = transport_of(eth0(), &activated, &failing, memory());
    restored.restore(&saved).expect("restored");
    assert_ne!(restored.status & NEEDS_RESET, 0, "it still needs a reset");
    assert_eq!(restored.needing_reset(), None, "nor named once restored");
    restored.write_common(0x14, 0);
    started(&mut restored, 0x1000);
    assert!(restored.running(), "reset and set anew, it runs");
}

/// A saved device whose ring runs from one region of the machine's memory
/// into the next, as a state saved before such rings were refused can hold,
/// comes back needing a reset: the machine comes up, the device keeps the
/// settings it was saved with, and its driver can set it anew.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_restored_device_whose_ring_crosses_two_regions_comes_back_needing_a_reset() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport_in(&activated, two_regions());
    started(&mut device, 0x1000);
    let mut saved = device.save().expect("saved");
    let across = MEMORY - 128;
    saved.transport.as_mut().expect("a transport").queues[0].desc = across;
    let mut restored = transport_in(&activated, two_regions());
    let before = activated.load(Ordering::SeqCst);
    restored
        .restore(&saved)
        .expect("the machine comes up from the state");
    assert_ne!(restored.status & NEEDS_RESET, 0, "the device needs a reset");
    assert!(!restored.running() && !restored.lost());
    assert_eq!(
        activated.load(Ordering::SeqCst),
        before,
        "nothing is handed to the backend"
    );
    assert_eq!(
        restored.read_common(0x20),
        across,
        "its saved settings are kept"
    );
}

#[test]
fn a_device_is_shown_by_its_kind_and_name_and_the_only_one_of_its_kind_by_its_name() {
    let shown = |kind, name: &str| {
        Label {
            kind,
            name: name.to_owned(),
        }
        .shown()
    };
    assert_eq!(shown(saved::Kind::Net, "eth0"), "net eth0");
    assert_eq!(shown(saved::Kind::Block, "root"), "block root");
    assert_eq!(shown(saved::Kind::Vsock, "vsock"), "vsock");
    assert_eq!(shown(saved::Kind::Balloon, "balloon"), "balloon");
}

/// Where each activation of a device started its ring 0: how it was
/// activated, its next available and next used index.
type Starts = Arc<std::sync::Mutex<Vec<(Activated, u16, u16)>>>;

/// A backend that keeps where each of its activations starts ring 0, and,
/// while refusing, will not stop for requests still in flight.
struct Remembering(Starts, Arc<AtomicBool>);

impl Backend for Remembering {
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
    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        let queue = &activation.queues[0].as_ref().expect("ring 0").queue;
        self.0
            .lock()
            .unwrap()
            .push((activation.activated, queue.next_avail(), queue.next_used()));
        Ok(())
    }
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        if self.1.load(Ordering::SeqCst) {
            return Err(vhost_user::InFlight::for_tests().into());
        }
        Ok(vec![None])
    }
    fn reset(&mut self) {}
}

fn remembering(memory: &GuestMemoryMmap, refusing: bool) -> (Transport, Starts) {
    let routes = Arc::new(Routes::new(crate::vm::vm_with_irqchip()).expect("routes"));
    let starts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let device = Transport::new(
        Label {
            kind: saved::Kind::Block,
            name: String::from("root"),
        },
        Box::new(Remembering(
            starts.clone(),
            Arc::new(AtomicBool::new(refusing)),
        )),
        routes,
        Arc::new(Windows(Vec::new())),
        memory.clone(),
        0xe000_0000,
        8,
    )
    .expect("a transport");
    (device, starts)
}

/// A save refused because a block's storage server did not answer what it
/// took leaves no state, and the machine, resumed, goes on: the block from
/// the last request it was answered, on a new session.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_save_refused_for_requests_in_flight_leaves_the_block_going_on_from_what_was_answered() {
    let memory = memory();
    let (mut device, starts) = remembering(&memory, true);
    started(&mut device, 0x1000);
    memory.write_obj(7u16, GuestAddress(0x2002)).unwrap();
    memory.write_obj(4u16, GuestAddress(0x3002)).unwrap();
    let refused = device.save().expect_err("no state is taken");
    assert!(refused.downcast_ref::<vhost_user::InFlight>().is_some());
    assert!(device.lost(), "the block is to be joined again");
    device.thaw();
    device.repair();
    assert!(!device.lost() && device.running(), "it goes on");
    assert_eq!(
        starts.lock().unwrap().last().copied(),
        Some((Activated::AfterPause, 4, 4)),
        "from the last request the machine was answered"
    );
}

/// A block whose storage server went away with no save (it restarted, or
/// its link broke) while the machine wrote: the device goes on from the
/// used index in the machine's memory, so each request the machine gave
/// and was not answered is asked again, once, and none it was answered is.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_block_whose_link_broke_while_the_machine_wrote_asks_again_exactly_what_was_not_answered() {
    let memory = memory();
    let (mut device, starts) = remembering(&memory, false);
    started(&mut device, 0x1000);
    memory
        .write_obj(7u16, GuestAddress(0x2002))
        .expect("the machine gave 7 requests");
    memory
        .write_obj(4u16, GuestAddress(0x3002))
        .expect("and was answered 4");
    device.repair();
    assert!(device.running() && !device.lost(), "the device goes on");
    assert_eq!(
        *starts.lock().unwrap(),
        [(Activated::ByDriver, 0, 0), (Activated::AfterPause, 4, 4)],
        "requests 4, 5 and 6 are asked again; 0 to 3 are not"
    );
}
