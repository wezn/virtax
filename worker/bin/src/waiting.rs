use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock, PoisonError};

use crate::names::MachineId;

/// What can hold a machine back on this worker. A machine's `waiting` says
/// the reasons of all of them together, in this order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Source {
    /// The worker cannot make the machine as the state wants it.
    Worker,
    /// A capture of the machine asked for has not gone through on this
    /// worker yet: it is tried again on a later pass.
    Capture,
    /// A block of the machine cannot be had back from the storage server.
    Lost,
    /// A device the machine set up so that it cannot run waits for the
    /// machine to reset it; the machine runs on without it.
    Reset,
    /// A guest service of the machine cannot be started.
    GuestServices,
    /// A net or a disk cannot be given to the running machine or taken from it.
    Devices,
    /// A disk the state takes away is still in use inside the machine.
    DiskInUse,
    /// The vmm refuses the size the state wants the machine to have.
    Resize,
    /// Init could not set some of the variables of the machine's command.
    Variables,
    /// Init has not begun what the machine runs, though the worker keeps asking.
    Begin,
    /// The cluster refused a place in the pool the worker had granted for one
    /// of the machine's layers: what was written there is not safe.
    Pool,
    /// A disk's writes wait for what the disk holds in the pool to come
    /// within its bound.
    PoolRoom,
    /// The machine's processors were slowed for a move and its vmm has not
    /// yet let them run freely again, though the worker keeps asking.
    Slowed,
    /// A disk of the machine is not open on this worker in the cluster's
    /// state: the machine cannot move until it is.
    Open,
    /// The machine moved and the worker it moved to has not run it yet: this
    /// worker keeps it held still, with all of it, until it does.
    Moved,
    /// A disk of a machine that never ran here waits to be let go until the
    /// storage server says, on its new link, whether it holds such a disk.
    LinkWord,
    /// The machine's disks wait to be opened until this worker's view of the
    /// cluster has caught up, as it does right after the worker started, or
    /// until the worker can follow the cluster again.
    View,
}

const BETWEEN: &str = "; ";

type Report = Box<dyn Fn(&MachineId, Option<String>) + Send + Sync>;

#[derive(Default)]
struct Reasons(BTreeMap<MachineId, BTreeMap<Source, String>>);

impl Reasons {
    fn joined(&self, machine: &MachineId) -> Option<String> {
        self.0.get(machine).map(|reasons| {
            reasons
                .values()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(BETWEEN)
        })
    }

    /// Sets what `source` says for `machine`, nothing when `why` is `None`,
    /// and answers the machine's `waiting` to report when it is no longer
    /// what was reported.
    fn set(
        &mut self,
        machine: &MachineId,
        source: Source,
        why: Option<String>,
    ) -> Option<Option<String>> {
        let before = self.joined(machine);
        let reasons = self.0.entry(machine.clone()).or_default();
        match why.filter(|why| !why.is_empty()) {
            Some(why) => reasons.insert(source, why),
            None => reasons.remove(&source),
        };
        if reasons.is_empty() {
            self.0.remove(machine);
        }
        let after = self.joined(machine);
        (after != before).then_some(after)
    }
}

struct Waiting {
    reasons: Mutex<Reasons>,
    report: OnceLock<Report>,
}

fn waiting() -> &'static Waiting {
    static WAITING: OnceLock<Waiting> = OnceLock::new();
    WAITING.get_or_init(|| Waiting {
        reasons: Mutex::default(),
        report: OnceLock::new(),
    })
}

fn set(machine: &MachineId, source: Source, why: Option<String>) {
    let waiting = waiting();
    let mut reasons = waiting
        .reasons
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(now) = reasons.set(machine, source, why) {
        tell(waiting, machine, now);
    }
}

fn tell(waiting: &Waiting, machine: &MachineId, now: Option<String>) {
    #[cfg(test)]
    TOLD.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((machine.clone(), now.clone()));
    if let Some(report) = waiting.report.get() {
        report(machine, now);
    }
}

/// Every `waiting` told, in order, whatever reports it.
#[cfg(test)]
static TOLD: Mutex<Vec<(MachineId, Option<String>)>> = Mutex::new(Vec::new());

/// What was told of `machine`'s `waiting`, in order.
#[cfg(test)]
pub fn told(machine: &MachineId) -> Vec<Option<String>> {
    TOLD.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter(|(of, _)| of == machine)
        .map(|(_, now)| now.clone())
        .collect()
}

/// Has a machine's `waiting` told to the cluster: all its reasons together,
/// or `None` once none is left. Once set, it stays.
pub fn report_with(report: impl Fn(&MachineId, Option<String>) + Send + Sync + 'static) {
    let _ = waiting().report.set(Box::new(report));
}

/// Tells what holds `machine` back now, `None` when nothing does, though it
/// did not change here: a worker that started again and found the machine
/// running does not know what it told before, and the cluster keeps it.
pub fn found(machine: &MachineId) {
    let waiting = waiting();
    let reasons = waiting
        .reasons
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    tell(waiting, machine, reasons.joined(machine));
}

/// Says why `source` holds `machine` back, in place of what it said before.
/// The machine's `waiting` is reported when its text changes.
pub fn says(machine: &MachineId, source: Source, why: impl Into<String>) {
    set(machine, source, Some(why.into()));
}

/// Says that `source` no longer holds `machine` back. The machine's `waiting`
/// is reported when its text changes, and as over when no reason is left.
pub fn over(machine: &MachineId, source: Source) {
    set(machine, source, None);
}

/// Whether `source` holds `machine` back.
#[cfg(test)]
pub fn holds(machine: &MachineId, source: Source) -> bool {
    waiting()
        .reasons
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .0
        .get(machine)
        .is_some_and(|reasons| reasons.contains_key(&source))
}

/// What `source` says holds `machine` back.
pub fn reason(machine: &MachineId, source: Source) -> Option<String> {
    waiting()
        .reasons
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .0
        .get(machine)
        .and_then(|reasons| reasons.get(&source).cloned())
}

/// Drops what this worker said for `machine`, which is no longer here; nothing
/// is reported.
pub fn forget(machine: &MachineId) {
    waiting()
        .reasons
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .0
        .remove(machine);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reasons_of_every_source_are_reported_together_and_over_only_when_none_is_left() {
        let machine = MachineId::from("mch_waits");
        let mut reasons = Reasons::default();
        let mut told = Vec::new();
        let mut set = |source, why: Option<&str>| {
            if let Some(now) = reasons.set(&machine, source, why.map(str::to_owned)) {
                told.push(now);
            }
        };
        set(Source::GuestServices, None);
        set(Source::Resize, Some("the vmm refuses 4 processors"));
        set(
            Source::GuestServices,
            Some("the files of try-echo are not here yet"),
        );
        set(
            Source::GuestServices,
            Some("the files of try-echo are not here yet"),
        );
        set(Source::Worker, Some("the disk is not ready"));
        set(Source::GuestServices, None);
        set(Source::Worker, None);
        set(Source::Worker, None);
        set(Source::Resize, None);
        set(Source::Resize, None);
        assert_eq!(
            told,
            [
                Some("the vmm refuses 4 processors".to_owned()),
                Some(
                    "the files of try-echo are not here yet; the vmm refuses 4 processors"
                        .to_owned()
                ),
                Some(
                    "the disk is not ready; the files of try-echo are not here yet; the vmm refuses 4 processors"
                        .to_owned()
                ),
                Some("the disk is not ready; the vmm refuses 4 processors".to_owned()),
                Some("the vmm refuses 4 processors".to_owned()),
                None,
            ]
        );
    }

    #[test]
    fn an_empty_reason_is_no_reason() {
        let machine = MachineId::from("mch_empty");
        let mut reasons = Reasons::default();
        assert_eq!(
            reasons.set(&machine, Source::Variables, Some(String::new())),
            None
        );
        assert_eq!(
            reasons.set(
                &machine,
                Source::Variables,
                Some("variable A is not set: no".into())
            ),
            Some(Some("variable A is not set: no".into()))
        );
        assert_eq!(
            reasons.set(&machine, Source::Variables, Some(String::new())),
            Some(None)
        );
    }

    #[test]
    fn a_report_goes_out_through_the_one_place() {
        static TOLD: Mutex<Vec<(String, Option<String>)>> = Mutex::new(Vec::new());
        report_with(|machine, why| {
            TOLD.lock().unwrap().push((machine.to_string(), why));
        });
        let machine = MachineId::from("mch_one_place");
        says(&machine, Source::DiskInUse, "dsk_a is mounted at /data");
        assert!(holds(&machine, Source::DiskInUse));
        over(&machine, Source::DiskInUse);
        says(&machine, Source::Worker, "no room");
        forget(&machine);
        over(&machine, Source::Worker);
        let told: Vec<Option<String>> = TOLD
            .lock()
            .unwrap()
            .iter()
            .filter(|(by, _)| by == "mch_one_place")
            .map(|(_, why)| why.clone())
            .collect();
        assert_eq!(
            told,
            [
                Some("dsk_a is mounted at /data".to_owned()),
                None,
                Some("no room".to_owned()),
            ]
        );
    }
}
